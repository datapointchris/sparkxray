"""The arguments and options more than one command takes, so each reads and helps the same way everywhere."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated
from typing import get_args

import typer
from sparkxray.rules import Severity
from sparkxray.rules.analysis import MAJOR_WALL_SHARE
from sparkxray.rules.analysis import MINOR_WALL_SHARE
from sparkxray.rules.rule import threshold_in_prose

LOG_HELP = (
    'A log file or directory, an s3:// URI to one, the http(s):// address of a History Server or driver UI or of an '
    'application on one, or the app id of a log already read.'
)
LogArgument = Annotated[str, typer.Argument(metavar='LOG', help=LOG_HELP, show_default=False)]
JsonOption = Annotated[bool, typer.Option('--json', help='Print JSON to stdout instead of a table, and a refusal as JSON on stderr.')]
LimitOption = Annotated[
    int | None,
    typer.Option('--limit', '-n', min=0, help='Keep only the first N rows. Every row by default.', show_default=False),
]
SortOption = Annotated[
    str | None,
    typer.Option(
        '--sort',
        metavar='COLUMN',
        help=(
            'Sort by this column, largest first: any name --json prints, which is the header with underscores for spaces, '
            'as wall_ms for the wall ms column. Its unit is the one the name ends in, whichever the table prints.'
        ),
        show_default=False,
    ),
]
ThresholdOption = Annotated[
    list[str] | None,
    typer.Option(
        '--threshold',
        metavar='RULE_ID.NAME=VALUE',
        help=(
            'Override one threshold. RULE_ID is the rule, as stage.task-skew, NAME one of its thresholds, as ratio, '
            "and VALUE the new value, as 8. A size takes a unit, as 512MiB. sparkxray rules show RULE_ID names a rule's "
            'thresholds. Repeat for more.'
        ),
        show_default=False,
    ),
]
# A severity option shows SEVERITY rather than its choices, which overflow the option column of an
# 80-column help screen. Its help names the levels instead, read from the type so they cannot drift.
_SEVERITIES = get_args(Severity)
SEVERITY_LEVELS_HELP = f'SEVERITY is {", ".join(_SEVERITIES[:-1])} or {_SEVERITIES[-1]}, lowest first.'
# How a finding's wall time moves its rule's grade, at the bars the rules engine weighs it by.
SEVERITY_WEIGHING_HELP = (
    f'down below {threshold_in_prose("fraction", MINOR_WALL_SHARE)}, up above {threshold_in_prose("fraction", MAJOR_WALL_SHARE)}. '
    'info never moves, and nothing drops below low.'
)
FailOnOption = Annotated[
    Severity,
    typer.Option(
        '--fail-on',
        metavar='SEVERITY',
        help=f'Exit 3 when a finding is at or above this severity, whether or not it is listed. {SEVERITY_LEVELS_HELP}',
    ),
]
ThresholdFileOption = Annotated[
    Path | None,
    typer.Option(
        '--thresholds',
        metavar='FILE',
        help='A TOML file of thresholds, one table per rule, as ["stage.shuffle-skew"] then ratio = 8. A --threshold beats it.',
        show_default=False,
    ),
]
