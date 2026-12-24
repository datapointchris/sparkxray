"""What the terminal receives: text an event log or a server wrote, and the columns a narrow list keeps."""

from sparkxray_cli.render import _cell
from sparkxray_cli.render import _is_number
from sparkxray_cli.render import _kept_width
from sparkxray_cli.render import _shown_columns
from sparkxray_cli.render import strip_control_sequences


def test_log_text_keeps_its_lines_and_loses_every_terminal_control() -> None:
    text = 'a\x1b]52;c;cHduZWQ=\x07b\x1b]0;title\x1b\\c\x1b[2J\x1b[31md\x9b1Ae\x1b(Bf\x07\r\x00\x85\tg\nh'

    assert strip_control_sequences(text) == 'abcdef\tg\nh'


def test_a_narrow_list_hides_its_named_columns_first_named_first_then_prints_blocks() -> None:
    columns = ('stage_id', 'name', 'wall_ms', 'shuffle_read_bytes', 'gc_time_ms')
    name = '$anonfun$withThreadLocalCaptured$1 at CompletableFuture.java:1768'
    records = [{'stage_id': 4, 'name': name, 'wall_ms': 26_000, 'shuffle_read_bytes': 939_900_000, 'gc_time_ms': 300}]
    cells = {column: [_cell(column, record[column]) for record in records] for column in columns}
    kept = {column: _kept_width(column, cells[column], is_number=_is_number(records[0][column])) for column in columns}
    hideable = ('gc_time_ms', 'shuffle_read_bytes')

    assert _shown_columns(columns, cells, kept, hideable, 70) == list(columns)
    assert _shown_columns(columns, cells, kept, hideable, 58) == ['stage_id', 'name', 'wall_ms', 'shuffle_read_bytes']
    assert _shown_columns(columns, cells, kept, hideable, 45) == ['stage_id', 'name', 'wall_ms']
    assert _shown_columns(columns, cells, kept, hideable, 20) is None
    assert _shown_columns(columns, cells, kept, (), 58) == list(columns)
