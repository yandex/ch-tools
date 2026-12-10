import fcntl
from contextlib import contextmanager
from typing import Iterator

from click import ClickException, Context, IntRange, Path, command, option, pass_context

from ch_tools.chadmin.internal.part import (
    drop_detached_part,
    list_detached_parts,
)
from ch_tools.common import logging


@contextmanager
def _cleanup_lock(lock_file: str) -> Iterator[bool]:
    # Keep the file after closing: unlinking it could let concurrent processes
    # lock different inodes under the same path.
    with open(lock_file, "a", encoding="utf-8") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            # Closing the descriptor releases the lock, including on exceptions.
            yield True


@command("detached-parts-cleanup")
@option(
    "--with-reason-retention",
    type=IntRange(min=0),
    help="Retention time for detached data parts with a reason in seconds. "
    "Zero disables cleanup of these parts.",
)
@option(
    "--without-reason-retention",
    type=IntRange(min=0),
    help="Retention time for detached data parts without a reason in seconds. "
    "Zero disables cleanup of these parts.",
)
@option(
    "-n",
    "--dry-run",
    is_flag=True,
    default=False,
    help="Enable dry run mode and do not perform any modifying actions.",
)
@option(
    "--lock-file",
    type=Path(dir_okay=False),
    default="/run/lock/chadmin-detached-parts-cleanup.lock",
    show_default=True,
    help="Local lock file preventing overlapping cleanup runs.",
)
@pass_context
def detached_parts_cleanup_command(
    ctx: Context,
    with_reason_retention: int,
    without_reason_retention: int,
    dry_run: bool,
    lock_file: str,
) -> None:
    """Clean up expired detached data parts."""
    if with_reason_retention == 0 and without_reason_retention == 0:
        logging.info("Detached parts cleanup is disabled")
        return

    reasons = (ctx.default_map or {}).get("excluded_reasons", [])
    if not isinstance(reasons, list):
        raise ClickException("excluded_reasons must be a list")

    for reason in reasons:
        if not isinstance(reason, str):
            raise ClickException(
                f"Expected a string in excluded_reasons, got {reason!r}"
            )
        if reason == "":
            raise ClickException("excluded_reasons contains an empty string")
        if reason != reason.strip():
            raise ClickException(
                f"Unexpected whitespace around excluded reason {reason!r}"
            )

    excluded_reasons = set(reasons)

    with _cleanup_lock(lock_file) as acquired:
        if not acquired:
            logging.info("Detached parts cleanup is already running; skipping")
            return

        parts = list_detached_parts(
            ctx,
            empty_reason_min_age=without_reason_retention,
            non_empty_reason_min_age=with_reason_retention,
            include_size=False,
        )
        eligible_parts = []
        skipped = 0
        for part in parts:
            if part["name"].startswith(("attaching_", "deleting_")):
                logging.warning("Skip service detached part: {}", part)
            elif int(part["disks_count"]) > 1:
                logging.warning(
                    "Skip detached part present on multiple disks: {}", part
                )
            elif excluded_reasons and part["reason"] in excluded_reasons:
                logging.info("Skip detached part with excluded reason: {}", part)
            else:
                eligible_parts.append(part)
                continue
            skipped += 1

        processed = failed = 0
        for part in eligible_parts:
            try:
                # Use the server's DROP/ATTACH coordination for every part. A lost
                # response must not trigger another DROP of a replacement part.
                drop_detached_part(
                    ctx,
                    part["database"],
                    part["table"],
                    part["name"],
                    dry_run=dry_run,
                    retry_max_attempts=1,
                )
                processed += 1
            except Exception as error:
                logging.error("Failed to delete detached part {}: {!r}", part, error)
                failed += 1

        logging.info(
            "Detached parts cleanup{}: processed={}, skipped={}, failed={}",
            " (dry run)" if dry_run else "",
            processed,
            skipped,
            failed,
        )
        if failed:
            raise ClickException(f"Failed to delete {failed} detached data part(s)")
