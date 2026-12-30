import json
import subprocess
from datetime import timedelta
from typing import Any, Dict, Optional, Tuple, Union

import requests
import tenacity
from click import Context
from typing_extensions import Self

from ch_tools.common import logging
from ch_tools.common.clickhouse.client.query import Query
from ch_tools.common.clickhouse.client.sql import (
    quote_string,
)

from ..config import get_clickhouse_config
from ..config.clickhouse import ClickhousePort
from .client_config import client_config
from .error import ClickhouseError
from .parameters import Parameter, Parameters, encode_parameters
from .retry import _log_retry_attempt, is_transient_error
from .utils import render_template

PORTS_PRIORITY = [
    ClickhousePort.HTTPS,
    ClickhousePort.HTTP,
    ClickhousePort.TCP_SECURE,
    ClickhousePort.TCP,
]


class ClickhouseClient:  # pylint: disable=too-many-instance-attributes
    """
    ClickHouse client wrapper.
    """

    def __init__(
        self: Self,
        *,
        host: str,
        insecure: bool = False,
        user: Optional[str] = None,
        password: Optional[str] = None,
        ports: Dict[ClickhousePort, int],
        cert_path: Optional[str] = None,
        timeout: int,
        settings: Optional[Dict[str, Any]] = None,
        retry_max_attempts: int = 5,
        retry_max_interval: int = 5,
    ) -> None:
        self.host = host
        self.insecure = insecure
        self.user = user
        self.ports = ports
        self.cert_path = cert_path
        self.password = password
        self._settings = settings or {}
        self._timeout = timeout
        self._retry_max_attempts = retry_max_attempts
        self._retry_max_interval = retry_max_interval
        self._ch_version: Optional[str] = None

    def get_clickhouse_version(self) -> str:
        """
        Get ClickHouse server version.
        """
        if self._ch_version is None:
            self._ch_version = self.query("SELECT version()")

        return self._ch_version  # type: ignore

    def get_uptime(self) -> timedelta:
        """
        Get uptime of ClickHouse server.
        """
        seconds = int(self.query("SELECT uptime()"))
        return timedelta(seconds=seconds)

    def _execute_http(
        self,
        query: Optional[Query],
        format_: Optional[str],
        post_data: Any,
        timeout: Optional[int],
        stream: bool,
        per_query_settings: Dict[str, Any],
        host: str,
        port: ClickhousePort,
        parameters: Dict[str, str],
    ) -> Any:
        schema = "https" if port == ClickhousePort.HTTPS else "http"
        url = f"{schema}://{host}:{self.ports[port]}"
        headers = {}
        if self.user:
            headers["X-ClickHouse-User"] = self.user
        if self.password:
            headers["X-ClickHouse-Key"] = self.password
        verify = self.cert_path if port == ClickhousePort.HTTPS else None
        try:
            if query:
                body = query.render(masked=False).encode("utf-8")
                if post_data is not None:
                    body += b"\n" + json.dumps(post_data, allow_nan=False).encode(
                        "utf-8"
                    )
                # Form fields keep bound values and the query itself in the POST body.
                payload: Dict[str, Any] = {"data": body}
                url_params = {**self._settings, **per_query_settings}
                # In multipart requests ClickHouse reserves these suffixes for external tables.
                if parameters and any(
                    key.endswith(("_format", "_types", "_structure"))
                    for key in url_params
                ):
                    url_params.update({f"param_{k}": v for k, v in parameters.items()})
                elif parameters:
                    fields = {f"param_{k}": (None, v) for k, v in parameters.items()}
                    payload = {"files": {"query": (None, body), **fields}}
                response = requests.post(
                    url,
                    params=url_params,
                    headers=headers,
                    **payload,
                    timeout=timeout,
                    stream=stream,
                    verify=verify,
                )
            else:
                # Used for ping
                response = requests.get(
                    url,
                    headers=headers,
                    timeout=timeout,
                    verify=verify,
                )

            response.raise_for_status()

            # Return response for iterating over
            if stream:
                return response

            if format_ in ("JSON", "JSONCompact"):
                return response.json()

            return response.text.strip()
        except requests.exceptions.HTTPError as e:
            raise ClickhouseError(
                str(query),
                e.response,
                hide_response=bool(query and query.contains_secrets),
            ) from None

    def _execute_tcp(
        self,
        query: Optional[Query],
        format_: Optional[str],
        timeout: Optional[int],
        per_query_settings: Dict[str, Any],
        host: str,
        port: ClickhousePort,
        parameters: Dict[str, str],
    ) -> Any:
        """Run the client with credentials in private configuration properties."""
        if not query:
            raise RuntimeError(1, "Can't send empty query in tcp(s) port")

        cmd = [
            "clickhouse-client",
            "--host",
            host,
            "--port",
            str(self.ports[port]),
        ]
        if self.user is not None:
            cmd.extend(("--user", self.user))
        if port == ClickhousePort.TCP_SECURE:
            cmd.append("--secure")
        setting_args = [
            f"--{key}={value}"
            for key, value in {**self._settings, **per_query_settings}.items()
        ]
        with client_config(self.password) as (config_args, env, pass_fds):
            cmd.extend(config_args)
            parameter_args = [
                f"--param_{key}={value}" for key, value in parameters.items()
            ]
            with subprocess.Popen(
                [*cmd, *setting_args, *parameter_args],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env=env,
                pass_fds=pass_fds,
            ) as proc:
                try:
                    stdout, _stderr = proc.communicate(
                        input=query.render(masked=False).encode(), timeout=timeout
                    )
                except BaseException:
                    while True:
                        try:
                            proc.kill()
                            proc.wait()
                            break
                        except KeyboardInterrupt:
                            continue
                    raise

            if proc.returncode:
                raise RuntimeError(f'"{cmd}" failed with exit code {proc.returncode}')

        response = stdout.decode().strip()

        if format_ in ("JSON", "JSONCompact"):
            return json.loads(response)

        return response.strip()

    def query(
        self: Self,
        query: Optional[Union[str, Query]],
        query_args: Optional[Dict[str, Any]] = None,
        format_: Optional[str] = None,
        post_data: Any = None,
        timeout: Optional[int] = None,
        echo: bool = False,
        dry_run: bool = False,
        stream: bool = False,
        settings: Optional[dict] = None,
        host: Optional[str] = None,
        port: Optional[ClickhousePort] = None,
        log_query: bool = True,
        retry_max_attempts: Optional[int] = None,
        *,
        parameters: Optional[Parameters] = None,
    ) -> Any:
        """
        Execute query.

        ``query`` may be ``None`` to perform a connectivity check (used by
        :meth:`ping`); in that case an HTTP GET to the server root is issued.

        Choose how to pass a value according to its SQL position:

        1. For fixed SQL, use native placeholders and pass raw values separately::

               query("SELECT name FROM {tbl:Identifier} WHERE name = {n:String}",
                     parameters={"tbl": Identifier("users"), "n": "bob"})

        2. For optional Jinja clauses, bind values where the clause uses them::

               query("SELECT 1 {% if user %}WHERE currentUser() = {{ user|bind }}{% endif %}",
                     query_args={"user": "bob"})

           With ordinary values, the client sends a String parameter only when
           the clause is rendered. Use bind_identifier for an object name.

        3. Where the parser requires rendered SQL, quote each operand in place.
           For example, MOVE PARTITION uses
           ``TO TABLE {{ db|identifier }}.{{ tbl|identifier }}``.
           Use literal for a string. The Python equivalents are quote_identifier
           and quote_string.

        When echo is enabled, explicit parameters appear as SET statements and
        template values appear inline. Dry-run prints that SQL when echo is enabled.

        Keep credentials in a Query with a masked display and a private execution
        view. TCP bindings appear in argv and HTTP bindings can appear in the URL.
        Execute a masked Query directly with no query_args, or pass it as an SQL
        fragment in query_args (for example, ``FROM {{ source }}``). A masked
        Query cannot itself serve as the Jinja template.

        Retries transient errors using exponential back-off.
        ``retry_max_attempts`` overrides the configured number of attempts for
        this query only; 1 disables retries.
        """
        max_attempts = (
            self._retry_max_attempts
            if retry_max_attempts is None
            else retry_max_attempts
        )
        if max_attempts < 1:
            raise ValueError("retry_max_attempts must be at least 1")
        retrying = tenacity.Retrying(
            retry=tenacity.retry_if_exception(is_transient_error),
            wait=tenacity.wait_random_exponential(
                multiplier=0.5, max=self._retry_max_interval
            ),
            stop=tenacity.stop_after_attempt(max_attempts),
            before_sleep=_log_retry_attempt,
            reraise=True,
        )
        return retrying(
            self._execute_query_impl,
            query=query,
            query_args=query_args,
            format_=format_,
            post_data=post_data,
            timeout=timeout,
            echo=echo,
            dry_run=dry_run,
            stream=stream,
            settings=settings,
            host=host,
            port=port,
            log_query=log_query,
            parameters=parameters,
        )

    def _execute_query_impl(
        self: Self,
        query: Optional[Union[str, Query]],
        query_args: Optional[Dict[str, Any]] = None,
        format_: Optional[str] = None,
        post_data: Any = None,
        timeout: Optional[int] = None,
        echo: bool = False,
        dry_run: bool = False,
        stream: bool = False,
        settings: Optional[dict] = None,
        host: Optional[str] = None,
        port: Optional[ClickhousePort] = None,
        log_query: bool = True,
        *,
        parameters: Optional[Parameters] = None,
    ) -> Any:
        """
        Internal query execution logic (without retry).
        """
        bound = dict(parameters or {})
        if query is not None:
            if isinstance(query, str):
                query = Query(query)

            if echo:
                display = (
                    self._render_statement(query, query_args, None)
                    if query_args
                    else query
                )
                for key, value in encode_parameters(bound).items():
                    print(f"SET param_{key} = {quote_string(value)};")
                print(str(display) + (f" FORMAT {format_}" if format_ else ""), "\n")
            if not dry_run:
                if query_args:
                    query = self._render_statement(query, query_args, bound)
                if format_:
                    query += f" FORMAT {format_}"

        if dry_run:
            return None

        if timeout is None:
            timeout = self._timeout

        encoded = encode_parameters(bound)
        per_query_settings = settings or {}

        if port is None:
            for i_port in PORTS_PRIORITY:
                if self.check_port(i_port):
                    port = i_port
                    break

            if port is None:
                raise UserWarning(2, "Can't find any port in clickhouse-server config")

        host = host or self.host
        if log_query:
            logging.debug(f"Executing query: {query}\n on the host: {host}")
        if port in [ClickhousePort.HTTPS, ClickhousePort.HTTP]:
            return self._execute_http(
                query,
                format_,
                post_data,
                timeout,
                stream,
                per_query_settings,
                host,
                port,
                encoded,
            )
        return self._execute_tcp(
            query, format_, timeout, per_query_settings, host, port, encoded
        )

    def query_json_data(
        self: Self,
        query: Union[str, Query],
        query_args: Optional[Dict[str, Any]] = None,
        compact: bool = True,
        post_data: Any = None,
        timeout: Optional[int] = None,
        echo: bool = False,
        dry_run: bool = False,
        stream: bool = False,
        settings: Optional[dict] = None,
        host: Optional[str] = None,
        port: Optional[ClickhousePort] = None,
        *,
        parameters: Optional[Parameters] = None,
    ) -> Any:
        """
        Execute ClickHouse query formatted as JSON and return data.
        """
        format_ = "JSON"
        if compact:
            format_ = "JSONCompact"

        return self.query(
            query=query,
            query_args=query_args,
            post_data=post_data,
            timeout=timeout,
            format_=format_,
            echo=echo,
            dry_run=dry_run,
            stream=stream,
            settings=settings,
            host=host,
            port=port,
            parameters=parameters,
        )["data"]

    def query_json_data_first_row(self, **kwargs: Any) -> Any:
        return self.query_json_data(**kwargs)[0]

    def _render_statement(
        self, query: Query, args: Dict[str, Any], bound: Optional[dict[str, Parameter]]
    ) -> Query:
        # A deferred query already contains rendered SQL. Only fragments passed
        # as template values can contain secrets without becoming Jinja source.
        if query.contains_secrets:
            raise ValueError("Pass secret-bearing SQL as a template argument")
        source = str(query)
        if not any(
            isinstance(arg, Query) and arg.contains_secrets for arg in args.values()
        ):
            return Query(
                render_template(source, args, self.get_clickhouse_version, bound)
            )

        def render(masked: bool) -> str:
            # Insert fragments as data so braces in names and credentials survive.
            bindings = {
                key: arg.render(masked=masked) if isinstance(arg, Query) else arg
                for key, arg in args.items()
            }
            return self.render_query(source, **bindings)

        return Query(render)

    def render_query(self, query: str, **kwargs: Any) -> str:
        """Render standalone SQL for callers that consume or display the text."""
        return render_template(query, kwargs, self.get_clickhouse_version)

    def check_port(self, port: ClickhousePort) -> bool:
        return port in self.ports

    def get_port(self, port: ClickhousePort) -> int:
        return self.ports[port]

    def ping(self, port: ClickhousePort) -> str:
        return self.query(query=None, port=port)


def clickhouse_client(ctx: Context) -> ClickhouseClient:
    """
    Return ClickHouse client from the context if it exists.
    Init ClickHouse client and store to the context if it doesn't exist.
    """
    if not ctx.obj.get("chcli"):
        ch_server_config = get_clickhouse_config(ctx)
        tools_config = ctx.obj["config"]["clickhouse"]
        retries_cfg = tools_config["retries"]
        user, password = clickhouse_credentials(ctx)
        ctx.obj["chcli"] = ClickhouseClient(
            host=tools_config["host"],
            ports=ch_server_config.ports,
            user=user,
            password=password,
            cert_path=ch_server_config.cert_path,
            insecure=tools_config["insecure"],
            timeout=tools_config["timeout"],
            settings=tools_config["settings"],
            retry_max_attempts=retries_cfg["max_attempts"],
            retry_max_interval=retries_cfg["max_interval"],
        )

    return ctx.obj["chcli"]


def clickhouse_credentials(ctx: Context) -> Tuple[str, str]:
    """
    Return credentials to connect to ClickHouse.
    """
    config = ctx.obj["config"]["clickhouse"]

    user = config["user"]
    password = config["password"]
    if ctx.obj.get("monitoring", False) and config["monitoring_user"]:
        user = config["monitoring_user"]
        password = config["monitoring_password"]

    return user, password
