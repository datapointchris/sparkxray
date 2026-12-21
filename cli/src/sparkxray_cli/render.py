"""How the CLI prints: data to stdout as a table or as JSON, and progress, notes and errors to stderr.

A table shows each value in the unit its column's name ends in, as the Spark UI shows it: bytes as
`702.5 MiB`, a duration as `1.9 s`, an instant as local time. JSON keeps the raw numbers.
"""

from __future__ import annotations

import contextlib
import itertools
import json
import re
import sys
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from typing import Any
from typing import Literal

from rich import box
from rich.cells import cell_len
from rich.console import Console
from rich.console import JustifyMethod
from rich.console import OverflowMethod
from rich.containers import Lines
from rich.table import Table
from rich.text import Text
from sparkxray import spark_ui_format
from sparkxray.enrichment import Enrichment
from sparkxray.errors import SparkxrayError
from sparkxray.ingest import IngestManifest
from sparkxray.rules import Severity
from sparkxray.tables.manifest import TablesManifest
from sparkxray.tables.registry import column_unit
from sparkxray.tables.rows import Rows

stdout = Console(highlight=False)
stderr = Console(stderr=True, highlight=False)

SEVERITY_STYLES: Mapping[Severity, str] = {
    'info': 'dim',
    'low': 'cyan',
    'medium': 'yellow',
    'high': 'red',
    'critical': 'bold red',
}

# OSC up to its BEL or ST, CSI to its final byte, any other ESC sequence, then each C0 or C1 byte
# but newline and tab. Rich drops only BEL, BS, VT, FF and CR, so a plan, a description or an
# exception message printed as the log holds it could set the clipboard, retitle the window or hide
# the lines around it.
_CONTROL_SEQUENCE = re.compile(
    r'\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)?|(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]|\x1b[ -/]*[0-~]|[\x00-\x08\x0b-\x1f\x7f-\x9f]'
)


def emit_json(data: Any) -> None:
    """Print data as JSON with a bare print, so no markup or color reaches a pipe."""
    print(json.dumps(data, indent=2))


def emit_text(text: str) -> None:
    """Write rendered text to stdout as it is, so no markup or color reaches a pipe."""
    sys.stdout.write(text)


def strip_control_sequences(text: str) -> str:
    """Text a command did not write, with nothing left in it that a terminal would act on.

    Only what reaches the terminal passes through it. A stored value and `--json` keep the text
    as the log holds it.
    """
    return _CONTROL_SEQUENCE.sub('', text)


def shown(name: str, value: Any) -> str:
    """A value as a person reads it, in the unit its name ends in."""
    return shown_in(column_unit(name), value)


def shown_in(unit: str | None, value: Any) -> str:
    """A value as a person reads it, in a unit `column_unit` or a threshold names, an instant in local time."""
    return strip_control_sequences(spark_ui_format.shown_in(unit, value, local_time=True))


def table(*, title: str | None = None, show_header: bool = True) -> Table:
    """A table with no vertical rules and two spaces between columns, which leaves the width to the values."""
    return Table(
        title=title,
        title_justify='left',
        title_style='bold',
        show_header=show_header,
        box=box.SIMPLE_HEAD,
        show_edge=False,
        padding=(0, 1, 0, 0),
        pad_edge=False,
    )


def header(column: str) -> str:
    """A column's name with spaces for underscores, so a narrow column wraps it between words.

    A name that is no identifier is an expression a query computed, as `max(duration_ms)`, and
    prints as DuckDB gives it.
    """
    return column.replace('_', ' ') if column.isidentifier() else column


def is_handle(column: str) -> bool:
    """An id a person types back into another command, so its cell is never wrapped."""
    return column.endswith('_id')


def print_rows(rows: Rows, columns: Sequence[str] | None = None, *, title: str | None = None) -> None:
    """Print rows as a table of the named columns, or of all of them."""
    print_records(rows.to_json(), [column for column in (columns or rows.columns) if column in rows.columns], title=title)


def print_records(
    records: Sequence[Mapping[str, Any]],
    columns: Sequence[str],
    *,
    title: str | None = None,
    numbers: Sequence[str] = (),
) -> None:
    """Print mappings as a table of the named columns, numbers right-aligned, every row one line where the terminal is wide enough.

    A table wider than the terminal is laid out again. A number, a handle or a short one-word
    value then keeps its width, and only its header wraps, between words. The columns of longer
    text share the rest of the width, the widest giving up width first, and each of their cells
    wraps inside its own column, so every value prints whole. Where that would leave a text
    column under `_TEXT_FLOOR` characters, each record prints as its own block of field and value
    instead, as psql's expanded display does.

    `numbers` names columns whose values are numbers already shown as text, as when each row's
    unit differs. They print as numbers do.

    Every cell is a `Text`, so a bracket in a value, as in a plan's `Project [id#0L]`, prints
    as written rather than being read as a style.
    """
    cells = {column: [_cell(column, record.get(column)) for record in records] for column in columns}
    numeric = {column: column in numbers or any(_is_number(record.get(column)) for record in records) for column in columns}
    natural = _records_table(columns, cells, numeric, title, 'natural')
    if not records or _natural_width(natural) <= stdout.width:
        print_table(natural)
    elif _natural_width(_records_table(columns, cells, numeric, title, 'floored')) <= stdout.width:
        print_table(_records_table(columns, cells, numeric, title, 'fitted'))
    else:
        if title:
            stdout.print(Text(title, style='bold'))
        for record in records:
            print_record(record, columns)


# A one-word value up to this long keeps its width in a fitted table, as a status or a host does.
_KEPT_WORD_LENGTH = 20
# The fewest characters of a text column a fitted table shows, enough for a stage name's action.
_TEXT_FLOOR = 12

_Layout = Literal['natural', 'floored', 'fitted']


def _cell(column: str, value: Any) -> Text:
    """A value as a person reads it, which wraps only where its column does, at a space or a path's or name's own marks."""
    return _PathBreakingText(shown(column, value), style=_style(column, value), overflow='fold')


# Where a cell's line may end: after spaces, a `/`, a `;`, or a `.` or `,` with no digit after it,
# so a number such as `1024.0 MiB` or `1,024` stays whole.
_BREAK_AFTER = re.compile(r'\s+|[/;]|[.,](?!\d)')


class _PathBreakingText(Text):
    """Text that wraps at a space, and inside a path, class name or rule id after a `/`, `.`, `,` or `;`.

    Rich wraps only at spaces, so a long path or class name would fold wherever the column ends,
    as `org.apache.spar` / `k.api.python`. Here such a token folds only where one piece between
    those marks is itself wider than the column.
    """

    def wrap(
        self,
        console: Console,
        width: int,
        *,
        justify: JustifyMethod | None = None,
        overflow: OverflowMethod | None = None,
        tab_size: int = 8,
        no_wrap: bool | None = None,
    ) -> Lines:
        if no_wrap or (no_wrap is None and self.no_wrap):
            return super().wrap(console, width, justify=justify, overflow=overflow, tab_size=tab_size, no_wrap=no_wrap)
        pieces: list[Text] = []
        for line in self.split(allow_blank=True):
            pieces.extend(line.divide(_break_offsets(line.plain, width)))
        broken = self.blank_copy('\n').join(pieces)
        return Text.wrap(broken, console, width, justify=justify, overflow=overflow, tab_size=tab_size, no_wrap=no_wrap)


def _break_offsets(plain: str, width: int) -> list[int]:
    """Where a line `width` cells wide breaks, filling each line with as many pieces between break marks as fit."""
    offsets: list[int] = []
    start = last = 0
    for end in [match.end() for match in _BREAK_AFTER.finditer(plain)] + [len(plain)]:
        if start < last < end and cell_len(plain[start:end].rstrip()) > width:
            offsets.append(last)
            start = last
        last = end
    return offsets


def _style(column: str, value: Any) -> str:
    """A severity prints in its level's color, and every other value plain."""
    return SEVERITY_STYLES.get(value, '') if column == 'severity' else ''


def _records_table(
    columns: Sequence[str],
    cells: Mapping[str, Sequence[Text]],
    numeric: Mapping[str, bool],
    title: str | None,
    layout: _Layout,
) -> Table:
    """The table in one layout: every cell on one line, text columns held to `_TEXT_FLOOR`, or text columns wrapped to fit."""
    printed = table(title=title)
    for column in columns:
        justify: JustifyMethod = 'right' if numeric[column] else 'left'
        values = cells[column]
        if layout == 'natural':
            printed.add_column(header(column), justify=justify, no_wrap=True)
            continue
        heading = Text(header(column), no_wrap=False, overflow='fold')
        if numeric[column] or is_handle(column) or all(cell.cell_len <= _KEPT_WORD_LENGTH and ' ' not in cell.plain for cell in values):
            width = max([len(word) for word in header(column).split()] + [cell.cell_len for cell in values])
            printed.add_column(heading, justify=justify, no_wrap=True, max_width=width)
        else:
            printed.add_column(heading, justify=justify, max_width=_TEXT_FLOOR if layout == 'floored' else None)
    for row in zip(*(cells[column] for column in columns), strict=True):
        printed.add_row(*row)
    return printed


def _natural_width(printed: Table) -> int:
    """How wide a table prints with no terminal to fit, since a measure at the terminal's width stops at it."""
    return stdout.measure(printed, options=stdout.options.update_width(sys.maxsize)).maximum


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def print_record(record: Mapping[str, Any], keys: Sequence[str] | None = None, *, title: str | None = None) -> None:
    """Print one record as a table of field and value, each field under the name --json gives it."""
    printed = table(title=title, show_header=False)
    printed.add_column('field', style='bold')
    printed.add_column('value', overflow='fold')
    for key in keys or list(record):
        if key in record:
            printed.add_row(Text(strip_control_sequences(key)), _cell(key, record[key]))
    print_table(printed)


def print_described(
    title: str, records: Sequence[Mapping[str, Any]], columns: Sequence[str], *, summary: str = '', location: str | None = None
) -> None:
    """Print a titled table whose last column is prose that wraps, every other column kept whole on its line.

    `summary` and then `location` print between the title and the table. A location is never
    wrapped, so a path pastes whole.
    """
    stdout.print(Text(strip_control_sequences(title), style='bold'))
    if summary:
        stdout.print(Text(strip_control_sequences(summary)))
    if location:
        stdout.print(Text(strip_control_sequences(location), style='dim'), soft_wrap=True)
    printed = table()
    for column in columns[:-1]:
        printed.add_column(header(column), no_wrap=True)
    printed.add_column(header(columns[-1]))
    for record in records:
        printed.add_row(*(Text(shown(column, record.get(column))) for column in columns))
    print_table(printed)


def print_metric_changes(records: Sequence[Mapping[str, Any]], *, title: str) -> None:
    """Print the metrics that moved, a table for each part of the run under a line naming the part and how it was paired.

    Each record carries `part`, `matched_by`, and a metric's fields as `MetricDelta.to_json` gives
    them, the records of one part together. Each value prints in the record's own unit, and the
    change as a share of run A's. A part's line is never wrapped, so its pairing reads whole.
    """
    stdout.print(Text(title, style='bold'))
    for (part, matched_by), metrics in itertools.groupby(records, key=lambda record: (record['part'], record['matched_by'])):
        stdout.print(Text(strip_control_sequences(f'{part}, paired by {matched_by}')), soft_wrap=True)
        rows = [
            {
                'metric': strip_control_sequences(record['metric']),
                'a': shown_in(record['unit'], record['a']),
                'b': shown_in(record['unit'], record['b']),
                'change': '' if record['delta_share'] is None else f'{record["delta_share"] * 100:+.0f}%',
            }
            for record in metrics
        ]
        print_records(rows, ('metric', 'a', 'b', 'change'), numbers=('a', 'b', 'change'))


def print_table(printed: Table) -> None:
    """Print a table and a blank line after it, which sets it apart from the next section."""
    stdout.print(printed)
    stdout.print()


def print_list(title: str, items: Sequence[str]) -> None:
    """Print a titled bullet list and a blank line after it, nothing when it is empty.

    The marker has a column of its own, so an item that wraps hangs its later lines under its
    text rather than at the margin, where they would read as items of their own.
    """
    if items:
        stdout.print(Text(title, style='bold'))
        bullets = Table.grid()
        bullets.add_column(no_wrap=True)
        bullets.add_column()
        for item in items:
            bullets.add_row(Text('- '), Text(strip_control_sequences(item), overflow='fold'))
        stdout.print(bullets)
        stdout.print()


def print_links(links: Sequence[str]) -> None:
    """Print each URL on its own line, never wrapped, so a terminal that links URLs links them whole."""
    if links:
        stdout.print(Text('Read more', style='bold'))
        for link in links:
            stdout.print(Text(link, style=f'link {link}'), soft_wrap=True)
        stdout.print()


def note(message: str) -> None:
    """A line for the person at the terminal, never part of the data. It is never wrapped, so a command in it pastes whole."""
    stderr.print(Text(strip_control_sequences(message), style='dim'), soft_wrap=True)


def none_found(what: str) -> None:
    """Say on stderr that a list came back empty, so an empty table is never left to be read as a failure."""
    note(f'no {what}')


def empty(what: str, limit: int | None) -> None:
    """Say on stderr that a list came back empty, or that `-n 0` kept none of it, so neither reads as the run holding none."""
    if limit == 0:
        note('none listed, because -n 0 keeps no rows')
    else:
        none_found(what)


def report_error(error: SparkxrayError, *, as_json: bool = False) -> None:
    """The library's refusal, with its code, the values that would have worked, and its hint: on one JSON line where `as_json`."""
    if as_json:
        sys.stderr.write(json.dumps({'error': error.to_json()}, ensure_ascii=False) + '\n')
        return
    text = Text(strip_control_sequences(str(error)))
    text.stylize('bold red', 0, len(error.code))
    stderr.print(text, soft_wrap=True)


@contextlib.contextmanager
def status(message: str) -> Iterator[None]:
    """A spinner on stderr while something slow runs. It draws only on a terminal, and leaves nothing behind."""
    with stderr.status(Text(strip_control_sequences(message)), spinner='dots'):
        yield


def ingest_notes(manifest: IngestManifest) -> None:
    """Notes on stderr about what a log could not hold."""
    if manifest.in_progress:
        note(f'{manifest.app_id}: Spark was still writing this log, so it holds the run only as far as it had got')
    if manifest.truncated_tail:
        note(f"{manifest.app_id}: the log's last line was cut off partway, and is left out")
    if manifest.compacted:
        note(f'{manifest.app_id}: a History Server compacted this log, which dropped the events of finished tasks')
    if manifest.layout == 'rest_rebuild':
        note(
            f'{manifest.app_id}: the server serves no event log for it, so this one was rebuilt from its REST JSON. '
            "That holds no stage's parents, no task's accumulator updates or executor metrics, and no setting a SQL "
            'execution changed at runtime'
        )


def enrichment_notes(app_id: str, enrichment: Enrichment) -> None:
    """Notes on stderr about each table an enrichment joined, and each warning it carried on past."""
    for name, count in enrichment.row_counts.items():
        note(f'{app_id}: joined {name}, {count:,} row{"" if count == 1 else "s"}')
    for warning in enrichment.warnings:
        note(f'{app_id}: {warning}')


def tables_notes(app_id: str, manifest: TablesManifest) -> None:
    """Notes on stderr about what a log's tables hold only part of."""
    if 'evicted_records' in manifest.lacks:
        note(
            f'{app_id}: the server had dropped part of the run past its spark.ui.retained* limits, '
            'so the tables hold only the jobs, stages, SQL executions and tasks it kept'
        )
