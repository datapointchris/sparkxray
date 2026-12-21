"""What the terminal receives from text an event log or a server wrote."""

from sparkxray_cli.render import strip_control_sequences


def test_log_text_keeps_its_lines_and_loses_every_terminal_control() -> None:
    text = 'a\x1b]52;c;cHduZWQ=\x07b\x1b]0;title\x1b\\c\x1b[2J\x1b[31md\x9b1Ae\x1b(Bf\x07\r\x00\x85\tg\nh'

    assert strip_control_sequences(text) == 'abcdef\tg\nh'
