"""Config layer: ``name=value`` pairs separated by commas, as an environment variable holds a mapping."""

from typing import Any


def comma_pairs(value: Any, setting: str, shape: str, example: str) -> Any:
    """``name=value,name=value`` from the environment; anything else (a mapping) is taken as it is. Each
    name once; a pair without ``=`` is refused in ``setting``'s words: its ``shape`` (such as
    ``name=claim``) and an ``example``."""
    if not isinstance(value, str):
        return value
    pairs: dict[str, str] = {}
    for part in (part.strip() for part in value.split(",")):
        if not part:
            continue
        name, sep, item = (side.strip() for side in part.partition("="))
        if not sep or not name or name in pairs:
            raise ValueError(
                f"{setting} takes {shape} pairs separated by commas, each {shape.partition('=')[0]} once, "
                f"such as {example}"
            )
        pairs[name] = item
    return pairs
