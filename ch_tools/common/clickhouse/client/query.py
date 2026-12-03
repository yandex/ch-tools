from typing import Callable


class Query:
    """Render SQL for display or execution. A callable supplies the two views for secrets."""

    mask = "*****"

    def __init__(self, value: str | Callable[[bool], str]):
        self._value = value

    @property
    def contains_secrets(self) -> bool:
        return callable(self._value)

    def render(self, *, masked: bool) -> str:
        return self._value(masked) if callable(self._value) else self._value

    def __str__(self) -> str:
        return self.render(masked=True)

    def __repr__(self) -> str:
        return f"Query({str(self)!r})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Query) and str(self) == str(other)

    def __hash__(self) -> int:
        return hash(str(self))

    def __add__(self, other: str) -> "Query":
        if callable(self._value):
            return Query(lambda masked: self.render(masked=masked) + other)
        return Query(self._value + other)
