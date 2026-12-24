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


def print_rows(
    rows: Rows, columns: Sequence[str] | None = None, *, title: str | None = None, hidden_when_narrow: Sequence[str] = ()
) -> None:
    """Print rows as a table of the named columns, or of all of them."""
    shown = [column for column in (columns or rows.columns) if column in rows.columns]
    print_records(rows.to_json(), shown, title=title, hidden_when_narrow=hidden_when_narrow)


def print_records(
    records: Sequence[Mapping[str, Any]],
    columns: Sequence[str],
    *,
    title: str | None = None,
    numbers: Sequence[str] = (),
    hidden_when_narrow: Sequence[str] = (),
) -> None:
    """Print mappings as a table of the named columns, numbers right-aligned, every row one line where the terminal is wide enough.

    A table wider than the terminal is laid out again. A number, a handle or a short one-word
    value then keeps its width, and only its header wraps, between words. The columns of longer
    text share the rest of the width, the widest giving up width first, and each of their cells
    wraps inside its own column, so every value prints whole.

    Where a text column would get under `_TEXT_ROOM` characters, the table hides the columns
    `hidden_when_narrow` names, the first named first, until each text column gets that room. A
    note on stderr names each column it hid. Once nothing is left to hide, a text column may go
    down to `_TEXT_FLOOR` characters. Under that, each record prints as its own block of field
    and value instead, as psql's expanded display does.

    `numbers` names columns whose values are numbers already shown as text, as when each row's
    unit differs. They print as numbers do.

    Every cell is a `Text`, so a bracket in a value, as in a plan's `Project [id#0L]`, prints
    as written rather than being read as a style.
    """
    cells = {column: [_cell(column, record.get(column)) for record in records] for column in columns}
    numeric = {column: column in numbers or any(_is_number(record.get(column)) for record in records) for column in columns}
    kept = {column: _kept_width(column, cells[column], is_number=numeric[column]) for column in columns}
    if not records or _whole_width(columns, cells) <= stdout.width:
        print_table(_records_table(columns, cells, numeric, title))
    elif (shown := _shown_columns(columns, cells, kept, hidden_when_narrow, stdout.width)) is not None:
        print_table(_records_table(shown, cells, numeric, title, kept))
        if hidden := [column for column in columns if column not in shown]:
            note(f'hidden to fit {stdout.width} columns: {", ".join(hidden)}; --json prints every column')
    else:
        if title:
            stdout.print(Text(title, style='bold'))
        stdout.print(_record_blocks(records, columns, cells), soft_wrap=True, end='')


# A one-word value up to this long keeps its width in a fitted table, as a status or a host does.
_KEPT_WORD_LENGTH = 20
# A list hides a column before it gives a text column fewer characters than this, so a long stage
# name wraps onto two lines rather than seven.
_TEXT_ROOM = 30
# The fewest characters of a text column a fitted table shows, enough for a stage name's action.
_TEXT_FLOOR = 12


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
    kept: Mapping[str, int | None] | None = None,
) -> Table:
    """The table with every cell on one line, or where `kept` gives each column's `_kept_width`, with the text columns wrapped to fit."""
    printed = table(title=title)
    for column in columns:
        justify: JustifyMethod = 'right' if numeric[column] else 'left'
        if kept is None:
            printed.add_column(header(column), justify=justify, no_wrap=True)
        else:
            heading = Text(header(column), no_wrap=False, overflow='fold')
            printed.add_column(heading, justify=justify, no_wrap=kept[column] is not None, max_width=kept[column])
    for row in zip(*(cells[column] for column in columns), strict=True):
        printed.add_row(*row)
    return printed


def _kept_width(column: str, values: Sequence[Text], *, is_number: bool) -> int | None:
    """The width a column of numbers, handles or short one-word values keeps in a fitted table, or None for a column of longer text."""
    if is_number or is_handle(column) or all(cell.cell_len <= _KEPT_WORD_LENGTH and ' ' not in cell.plain for cell in values):
        return max([len(word) for word in header(column).split()] + [cell.cell_len for cell in values])
    return None


def _whole_width(columns: Sequence[str], cells: Mapping[str, Sequence[Text]]) -> int:
    """How wide the records' table prints with every cell on one line."""
    return _table_width([_widest([stdout.render_str(header(column)), *cells[column]]) for column in columns])


def _shown_columns(
    columns: Sequence[str],
    cells: Mapping[str, Sequence[Text]],
    kept: Mapping[str, int | None],
    hidden_when_narrow: Sequence[str],
    width: int,
) -> list[str] | None:
    """The columns a fitted table `width` wide shows, or None where no table fits and each record prints as a block.

    Every column shows where each text column gets `_TEXT_ROOM` characters. Otherwise the columns
    `hidden_when_narrow` names hide, the first named first, until that holds. With all of them
    hidden, the text columns may go down to `_TEXT_FLOOR`.
    """
    widest = {column: _widest([Text(header(column)), *cells[column]]) for column in columns}
    shown = list(columns)
    for hidden in (None, *(column for column in hidden_when_narrow if column in columns)):
        if hidden is not None:
            shown.remove(hidden)
        if _narrowest_width(shown, widest, kept, text_limit=_TEXT_ROOM) <= width:
            return shown
    return shown if _narrowest_width(shown, widest, kept, text_limit=_TEXT_FLOOR) <= width else None


def _narrowest_width(columns: Sequence[str], widest: Mapping[str, int], kept: Mapping[str, int | None], *, text_limit: int) -> int:
    """How wide the records' table prints with each text column held to `text_limit` and every other at its kept width."""
    limits = [text_limit if width is None else width for width in (kept[column] for column in columns)]
    return _table_width([min(widest[column], limit) for column, limit in zip(columns, limits, strict=True)])


def _table_width(widths: Sequence[int]) -> int:
    """How wide `table()` prints columns of these widths: between each two, a space of padding and the box's own space."""
    return sum(widths) + 2 * (len(widths) - 1)


def _widest(cells: Sequence[Text]) -> int:
    """The widest line among these cells, as Rich measures them."""
    return max((cell_len(line) for cell in cells for line in cell.plain.splitlines()), default=0)


def _record_blocks(records: Sequence[Mapping[str, Any]], columns: Sequence[str], cells: Mapping[str, Sequence[Text]]) -> Text:
    """Each record as its own block of field and value lines, a blank line after each, laid out as `print_record` lays out one.

    The lines are written straight into one text, because a table per record takes Rich most of
    the time a long list prints in. A field name gives up width only where it is wider than half
    the terminal and the values need the room.
    """
    fields = {column: Text(strip_control_sequences(column), style='bold', overflow='fold') for column in columns}
    room = max(stdout.width - 2, 2)
    widest_value = max(_widest(cells[column]) for column in columns)
    field_width = min(_widest(list(fields.values())), max(room // 2, room - widest_value))
    printed = Text()
    for index, record in enumerate(records):
        for column in columns:
            if column not in record:
                continue
            values = _lines(cells[column][index], room - field_width)
            for field, value in itertools.zip_longest(_lines(fields[column], field_width), values, fillvalue=Text()):
                printed.append_text(field).append(' ' * (field_width + 2 - field.cell_len)).append_text(value).append('\n')
        printed.append('\n')
    return printed


def _lines(text: Text, width: int) -> list[Text]:
    """A cell's lines in a column this wide. One that fits is taken as it is, since wrapping it would only copy it."""
    if text.cell_len <= width and not any(mark in text.plain for mark in '\n\t'):
        return [text]
    return list(text.wrap(stdout, width))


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
            f'{manifest.app_id}: the server gave no event log for it, so this one was rebuilt from its REST JSON. '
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
