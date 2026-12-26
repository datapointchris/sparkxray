"""The rules a fixture's job, query or run must fire and keep silent, as its description states them.

A description reads `fires=<ids>; silent=<ids>; <what it does>`, with each list of rule ids
joined by commas. The fixture jobs write it into a job description or the application property.
The tests and the scripts beside them read it back from the log. The jobs run under
`spark-submit` with only this directory mounted, so this module imports nothing beyond the
standard library.
"""

import dataclasses as dc


@dc.dataclass(frozen=True)
class Expectation:
    fires: frozenset[str]
    silent: frozenset[str]
    what: str


def written(fires: tuple[str, ...], silent: tuple[str, ...], what: str) -> str:
    """The description naming `fires` and `silent`, then what the job, query or run does."""
    return f'fires={",".join(fires)}; silent={",".join(silent)}; {what}'


def read(description: str) -> Expectation:
    """What `description` expects. One not starting `fires=` names no rule, and all of it is what it does."""
    if not description.startswith('fires='):
        return Expectation(frozenset(), frozenset(), description)
    fires, silent, what = description.split('; ', 2)
    if not silent.startswith('silent='):
        raise ValueError(f'a fixture description names its silent rules second, as silent=<ids>: {description!r}')
    return Expectation(_ids(fires.removeprefix('fires=')), _ids(silent.removeprefix('silent=')), what)


def _ids(listed: str) -> frozenset[str]:
    return frozenset(rule_id for rule_id in listed.split(',') if rule_id)
