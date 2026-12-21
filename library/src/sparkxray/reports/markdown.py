"""A report as GitHub-flavored Markdown: what to fix first, the evidence folded under each finding, then the run behind it.

It uses no color, emoji or HTML beyond `<details>` and `<summary>`, and writes each severity as a
word, so it reads the same in a plain-text viewer.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from collections.abc import Sequence
from typing import Any

from sparkxray.reports.report import Report
from sparkxray.reports.report import SqlSummary
from sparkxray.rules.analysis import Gate
from sparkxray.rules.findings import Finding
from sparkxray.spark_ui_format import shown_in
from sparkxray.summaries.annotated_plans import AnnotatedNode
from sparkxray.summaries.annotated_plans import AnnotatedPlan
from sparkxray.tables.registry import ENRICHMENT_TABLES
from sparkxray.tables.registry import column_unit

_CODE_SPAN = re.compile(r'(`[^`]*`)')
_WRITTEN_WITHOUT = {
    'stage_executor_metrics': 'stage executor metrics',
    'block_updates': 'block updates',
    'process_tree_metrics': 'process tree metrics',
}
_HELD_WITHOUT = {
    'stage_parents': "stages' parents",
    'task_executor_metrics': "tasks' executor metrics",
    'task_accumulators': "tasks' accumulator updates",
    'execution_configs': "SQL executions' changed settings",
    'evicted_records': 'the jobs, stages, SQL executions or tasks the server had dropped',
}
_JOINED = {table.name: table.joined_as or table.name for table in ENRICHMENT_TABLES}


def render_markdown(report: Report) -> str:
    """The report as Markdown, ending in one newline."""
    sections = [
        _header(report),
        _job_run_insights(report),
        _findings(report.findings, report.gate),
        _skipped(report),
        _stages(report),
        _sql(report),
        _throughput(report),
        _config(report),
    ]
    return '\n\n'.join(section for section in sections if section) + '\n'


def _header(report: Report) -> str:
    app, usage = report.app, report.usage
    facts = [f'`{app.app_id}`', f'Spark {app.spark_version or "unknown"}', app.platform, shown_in('ms', app.wall_time_ms)]
    if usage.core_hours is not None:
        idle = f', {shown_in("fraction", usage.idle_core_share)} idle' if usage.idle_core_share is not None else ''
        facts.append(f'{usage.core_hours:,.2f} core-hours{idle}')
    if usage.dpu_hours is not None:
        facts.append(f'{usage.dpu_hours:,.2f} DPU-hours')
    lines = [f'# sparkxray report: {_inline(app.app_name or app.app_id)}', '', ' · '.join(fact for fact in facts if fact)]
    caveats = []
    if report.log.truncated_tail:
        caveats.append('its last line was cut, so what followed is missing')
    if report.log.in_progress:
        caveats.append('Spark was still writing it')
    if report.log.compacted:
        caveats.append('a History Server compacted it, dropping finished tasks')
    if report.log.layout == 'rest_rebuild':
        caveats.append("sparkxray rebuilt it from a server's REST JSON")
    if written_without := [_WRITTEN_WITHOUT[lack] for lack in report.log.lacks if lack in _WRITTEN_WITHOUT]:
        caveats.append(f'Spark wrote it without {_listed(written_without)}')
    if held_without := [_HELD_WITHOUT.get(lack, lack) for lack in report.log.lacks if lack not in _WRITTEN_WITHOUT]:
        caveats.append(f'it holds no {_listed(held_without)}')
    if caveats:
        lines += ['', f'The log: {"; ".join(caveats)}.']
    joined = f', with {_listed([_JOINED[name] for name in report.log.enriched])} joined' if report.log.enriched else ''
    lines += ['', f'{report.generated_by}, from `{report.log.source}`{joined}.']
    return '\n'.join(lines)


def _job_run_insights(report: Report) -> str:
    if not report.job_run_insights:
        return ''
    columns = (
        ('Logged', 'logged_epoch_ms'),
        ('Event', 'event'),
        ('Failure', 'failure_reason'),
        ('Root cause', 'root_cause'),
        ('What Glue recommends', 'recommended_action'),
    )
    rows = [tuple(_shown(key, insight[key]) for _, key in columns) for insight in report.job_run_insights]
    return '\n'.join(
        [
            '## Glue job run insights',
            '',
            "Glue's own account of why the run failed, from its job run insights streams.",
            '',
            *_table(tuple(title for title, _ in columns), rows),
        ]
    )


def _findings(findings: Sequence[Finding], gate: Gate) -> str:
    if not findings:
        return '## Findings\n\nNo rule found a problem.'
    lines = ['## Findings', '']
    measured = [finding for finding in findings if finding.impact_seconds is not None]
    count = f'{len(findings)} finding{"s" if len(findings) > 1 else ""}.'
    if measured:
        largest = max(measured, key=lambda finding: finding.impact_seconds or 0)
        count += f' The largest single impact is {shown_in("s", largest.impact_seconds)}, from `{largest.finding_id}`.'
        count += ' Findings on one stage can count the same seconds, so the impacts do not add.'
    if gate.passed:
        judged = f'No finding is at or above `{gate.fail_on}`, the severity this report was judged at.'
    else:
        blocking = len(gate.blocking)
        judged = (
            f'{blocking} finding{"s are" if blocking > 1 else " is"} at or above `{gate.fail_on}`, the severity this report was judged at: '
            f'{", ".join(f"`{finding_id}`" for finding_id in gate.blocking)}.'
        )
    lines += [count, '', judged, '']
    lines += _table(
        ('Severity', 'Finding', 'Scope', 'Title', 'Impact'),
        [
            (finding.severity, f'`{finding.finding_id}`', finding.scope.describe(), finding.title, shown_in('s', finding.impact_seconds))
            for finding in findings
        ],
    )
    for finding in findings:
        lines += ['', *_finding_details(finding)]
    return '\n'.join(lines)


def _finding_details(finding: Finding) -> list[str]:
    lines = ['<details>', f'<summary>{finding.severity} · {_html(finding.title)}</summary>', '']
    confidence = finding.confidence + (f', because {finding.confidence_reason}' if finding.confidence_reason else '')
    lines += [f'`{finding.finding_id}` · {_inline(finding.scope.describe())} · confidence {_inline(confidence)}', '']
    if finding.evidence:
        lines += _table(('Evidence', 'Value'), [(f'`{key}`', shown_in(column_unit(key), value)) for key, value in finding.evidence.items()])
        lines.append('')
    if finding.thresholds:
        lines += _table(
            ('Threshold', 'Value', 'Set by', 'Default', 'Default from'),
            [
                (
                    f'`{name}`',
                    shown_in(applied.unit, applied.value),
                    applied.source,
                    shown_in(applied.unit, applied.default),
                    applied.default_source,
                )
                for name, applied in finding.thresholds.items()
            ],
        )
        lines.append('')
    if finding.remediation:
        lines += ['How to fix it:', '', *(f'{index}. {_inline(step)}' for index, step in enumerate(finding.remediation, start=1)), '']
    if finding.docs:
        lines += ['Read more:', '', *(f'- <{link}>' for link in finding.docs), '']
    lines += [f'How the rule decides: `{_rule_command(finding)}`', '', '</details>']
    return lines


def _rule_command(finding: Finding) -> str:
    """`rules show` for the finding's rule at the thresholds it was judged by, so the lesson states the values its table does."""
    overrides = ''.join(
        f' --threshold {finding.rule_id}.{name}={_raw(applied.value)}'
        for name, applied in finding.thresholds.items()
        if applied.source != 'default'
    )
    return f'sparkxray rules show {finding.rule_id}{overrides}'


def _raw(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else repr(float(value))


def _skipped(report: Report) -> str:
    if not report.skipped_rules:
        return ''
    rows = [(f'`{skipped.rule_id}`', ', '.join(skipped.missing_signals)) for skipped in report.skipped_rules]
    return '\n'.join(
        [
            '## Skipped rules',
            '',
            'These rules did not run, because the input lacked what they read.',
            '',
            *_table(('Rule', 'Missing'), rows),
        ]
    )


def _stages(report: Report) -> str:
    if not report.stages:
        return ''
    columns = (
        ('Stage', 'stage_id'),
        ('Name', 'name'),
        ('Tasks', 'task_count'),
        ('Wall', 'wall_ms'),
        ('Share', 'wall_share'),
        ('Median task', 'median_task_duration_ms'),
        ('Max task', 'max_task_duration_ms'),
        ('Shuffle read', 'shuffle_read_bytes'),
        ('Spilled to disk', 'disk_spilled_bytes'),
        ('GC', 'gc_share'),
    )
    rows = [tuple(_shown(key, stage[key]) for _, key in columns) for stage in report.stages]
    return '\n'.join(['## Longest stages', '', *_table(tuple(title for title, _ in columns), rows)])


def _sql(report: Report) -> str:
    if not report.sql:
        return ''
    columns = (
        ('SQL', 'execution_id'),
        ('Description', 'description'),
        ('Status', 'status'),
        ('Duration', 'duration_ms'),
        ('Share', 'wall_share'),
        ('Jobs', 'job_count'),
        ('Stages', 'stage_count'),
    )
    rows = [
        (
            *(_shown(key, execution.execution[key]) for _, key in columns),
            ', '.join(f'`{key}={value}`' for key, value in execution.modified_configs.items()),
            str(len(execution.finding_ids)),
        )
        for execution in report.sql
    ]
    lines = ['## SQL executions', '', *_table((*(title for title, _ in columns), 'Settings it set', 'Findings'), rows)]
    for execution in report.sql:
        if execution.finding_ids and execution.plan is not None:
            lines += ['', *_execution_details(execution, execution.plan)]
    if any(not execution.finding_ids for execution in report.sql):
        lines += ['', 'An execution no finding names shows no plan here. The JSON report carries every plan.']
    return '\n'.join(lines)


def _execution_details(execution: SqlSummary, plan: AnnotatedPlan) -> list[str]:
    description = execution.execution.get('description')
    title = f'SQL {plan.execution_id}' + (f' · {description}' if description else '')
    version = f'final plan, version {plan.version}' if plan.is_final else f'last plan, version {plan.version}, not final'
    lines = ['<details>', f'<summary>{_html(title)}: its {version}</summary>', '']
    lines += [f'    {line}' for line in plan_lines(plan)]
    if plan.truncated:
        lines += ['', 'Spark cut this plan short, so a node past the cut is not in it.']
    changes = execution.aqe_changes
    if changes is not None:
        lines += ['', f'AQE re-planned it {changes.update_count} time{"" if changes.update_count == 1 else "s"}.']
        for join in changes.joins:
            what = (
                f'split skewed partitions of {join.final_operator}'
                if join.skew_split
                else f'{join.initial_operator} became {join.final_operator}'
            )
            lines.append(f'- Node {join.final_node_id}: {what}.')
        for operator in changes.operators:
            lines.append(f'- {operator.operator}: {operator.initial_count} in the first plan, {operator.final_count} in the last.')
        for read in changes.shuffle_reads:
            kind = f' {read.kind}' if read.kind else ''
            counts = f', {read.partition_count} partitions from {read.exchange_partition_count}' if read.partition_count is not None else ''
            lines.append(f'- Node {read.node_id}: a{kind} shuffle read{counts}.')
    lines += ['', '</details>']
    return lines


def plan_lines(plan: AnnotatedPlan) -> list[str]:
    """The plan as a tree of plain text, each node drawn as `plans show` draws it: its line, then its stages and metrics."""
    lines: list[str] = []

    def draw(node: AnnotatedNode, prefix: str, under: str, named: str) -> None:
        line = plan.node_line(node)
        lines.append(f'{prefix}{named}{line.headline()}')
        if line.measured:
            lines.append(f'{under}{line.measured}')
        branches = [(plan.nodes[number], '') for number in node.children]
        branches += [
            (plan.nodes[subquery.root], f'subquery {subquery.subquery_id}  ' if subquery.subquery_id is not None else 'subquery  ')
            for subquery in node.subqueries
        ]
        for index, (child, label) in enumerate(branches):
            last = index == len(branches) - 1
            draw(child, under + ('└── ' if last else '├── '), under + ('    ' if last else '│   '), label)

    for node in plan.nodes:
        if node.parent is None:
            draw(node, '', '', '')
    return [line.rstrip() for line in lines]


def _throughput(report: Report) -> str:
    if not report.throughput:
        return ''
    columns = (
        ('Direction', 'direction'),
        ('Location', 'location'),
        ('Bytes', 'total_bytes'),
        ('Records', 'total_records'),
        ('Files', 'file_count'),
        ('Partitions', 'partition_count'),
    )
    rows = [tuple(_shown(key, row[key]) for _, key in columns) for row in report.throughput]
    return '\n'.join(
        [
            '## Reads and writes',
            '',
            "What each source read and each sink wrote, as Glue's throughput metrics report it. ALL is every source or every sink.",
            '',
            *_table(tuple(title for title, _ in columns), rows),
        ]
    )


def _config(report: Report) -> str:
    rows = [(f'`{entry.key}`', f'`{entry.value}`' if entry.value is not None else 'unset (default)') for entry in report.config]
    lines = [
        '## Configuration',
        '',
        'The settings the rules read, and each one a fix above names, as the run launched with them. An execution that '
        'set one itself shows it under "Settings it set" above, and the rules judge that execution by its own value.',
        '',
        *_table(('Key', 'Value'), rows),
    ]
    return '\n'.join(lines)


def _shown(key: str, value: Any) -> str:
    return shown_in(column_unit(key), value)


def _table(headers: Sequence[str], rows: Iterable[Sequence[str]]) -> list[str]:
    lines = [f'| {" | ".join(headers)} |', f'|{"|".join(" --- " for _ in headers)}|']
    lines += [f'| {" | ".join(_cell(value) for value in row)} |' for row in rows]
    return lines


def _cell(text: str) -> str:
    return _inline(text).replace('|', '\\|')


def _listed(items: Sequence[str]) -> str:
    return items[0] if len(items) == 1 else f'{", ".join(items[:-1])} and {items[-1]}'


def _inline(text: str) -> str:
    """Text on one line, `&`, `<` and `>` escaped outside its code spans, so a renderer shows `<lambda>` rather than drop it as a tag."""
    parts = _CODE_SPAN.split(_folded(text))
    return ''.join(part if index % 2 else _escaped(part) for index, part in enumerate(parts))


def _html(text: str) -> str:
    return _escaped(_folded(text))


def _folded(text: str) -> str:
    return ' '.join(str(text).split())


def _escaped(text: str) -> str:
    return text.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')
