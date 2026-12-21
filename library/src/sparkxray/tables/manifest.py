"""The record beside one log's tables: which build wrote them, from which files, and what the log could not say.

`schemas/tables-manifest.json` in the package is its JSON Schema. A removed field or table, or a
changed meaning, bumps `SCHEMA_VERSION`. An added field, table or column does not.
"""

from __future__ import annotations

import dataclasses as dc
from collections.abc import Mapping
from typing import Any
from typing import Literal
from typing import get_args

from sparkxray.ingest.events_from_rest import EVICTED_EVENT
from sparkxray.ingest.manifest import IngestManifest

SCHEMA_VERSION = 1

Lack = Literal[
    'stage_executor_metrics',
    'block_updates',
    'process_tree_metrics',
    'stage_parents',
    'task_executor_metrics',
    'task_accumulators',
    'execution_configs',
    'evicted_records',
]
# `setting`: Spark writes it only when a setting asks. `source`: a log rebuilt from a server's REST
# JSON goes without it, and an older Spark's log may too.
LackCause = Literal['setting', 'source']


@dc.dataclass(frozen=True, slots=True)
class LackDeclaration:
    """One thing a log can be written without.

    `missing` is true where the log lacks it. It is SQL over the build's `events` table and its
    working tables, read once all the tables are written. `meaning` says what the tables then
    leave out, and what writes it. `phrase` names it in a sentence of a report.
    """

    cause: LackCause
    missing: str
    meaning: str
    phrase: str


_EVICTED_KIND = EVICTED_EVENT.rpartition('.')[2]
_TASK_ENDS = "count(*) FILTER (WHERE kind = 'SparkListenerTaskEnd') > 0"
_EXECUTION_STARTS = "count(*) FILTER (WHERE kind = 'SparkListenerSQLExecutionStart') > 0"

# Every lack, in the order a manifest lists it.
LACKS: Mapping[Lack, LackDeclaration] = {
    'stage_executor_metrics': LackDeclaration(
        'setting',
        "count(*) FILTER (WHERE kind = 'SparkListenerStageExecutorMetrics') = 0",
        "each stage's executor peaks; spark.eventLog.logStageExecutorMetrics=true writes them",
        'stage executor metrics',
    ),
    'block_updates': LackDeclaration(
        'setting',
        "count(*) FILTER (WHERE kind = 'SparkListenerBlockUpdated') = 0",
        "every cached block's changes; spark.eventLog.logBlockUpdates.enabled=true writes them",
        'block updates',
    ),
    'process_tree_metrics': LackDeclaration(
        'setting',
        'NOT (SELECT measured FROM process_tree)',
        "the RSS of each executor's processes, Python workers included; spark.executor.processTreeMetrics.enabled=true writes it",
        'process tree metrics',
    ),
    'stage_parents': LackDeclaration(
        'source',
        "count(*) FILTER (WHERE kind IN ('SparkListenerStageSubmitted', 'SparkListenerStageCompleted') "
        'AND "Stage Info"."Parent IDs" IS NULL) > 0',
        'the stages each stage reads, which executors simulate then infers',
        "stages' parents",
    ),
    'task_executor_metrics': LackDeclaration(
        'source',
        f'{_TASK_ENDS} AND count(*) FILTER (WHERE kind = \'SparkListenerTaskEnd\' AND "Task Executor Metrics" IS NOT NULL) = 0',
        "each executor's peaks while a task ran",
        "tasks' executor metrics",
    ),
    'task_accumulators': LackDeclaration(
        'source',
        f'{_TASK_ENDS} AND count(*) FILTER (WHERE kind = \'SparkListenerTaskEnd\' AND len("Task Info"."Accumulables") > 0) = 0',
        "each task's accumulator updates, so no plan node's metrics add up from tasks and node_stages is empty",
        "tasks' accumulator updates",
    ),
    'execution_configs': LackDeclaration(
        'source',
        f"{_EXECUTION_STARTS} AND count(*) FILTER (WHERE kind = 'SparkListenerSQLExecutionStart' AND modifiedConfigs IS NOT NULL) = 0",
        "the settings a SQL execution changed from the application's, so a setting changed at runtime reads as the application's",
        "SQL executions' changed settings",
    ),
    'evicted_records': LackDeclaration(
        'source',
        f"count(*) FILTER (WHERE kind = '{_EVICTED_KIND}') > 0",
        'what the server had dropped past its spark.ui.retained* limits, so the tables hold only the part of the run it kept',
        'the jobs, stages, SQL executions or tasks the server had dropped',
    ),
}
if set(LACKS) != set(get_args(Lack)):
    raise TypeError(f'LACKS declares {sorted(LACKS)}, where Lack names {sorted(get_args(Lack))}')
LACK_MEANINGS: Mapping[Lack, str] = {lack: declaration.meaning for lack, declaration in LACKS.items()}


@dc.dataclass(frozen=True, slots=True)
class TablesManifest:
    """One log's tables.

    `key` is the SHA-256 that names their directory, over the log's files and the versions of the
    decoders and the build. `lacks` names what the log was written without, so a reader knows a
    missing value from a zero. Where the log lacks `stage_executor_metrics`, the per-task peaks in
    `tasks` are its only memory figures.
    """

    key: str
    ingest: IngestManifest
    row_counts: Mapping[str, int]
    lacks: tuple[Lack, ...]
    schema_version: int = SCHEMA_VERSION

    def to_json(self) -> dict[str, Any]:
        """The manifest as the JSON object its schema describes."""
        return {
            'schema_version': self.schema_version,
            'key': self.key,
            'row_counts': dict(self.row_counts),
            'lacks': list(self.lacks),
            'ingest': self.ingest.to_json(),
        }

    @classmethod
    def from_json(cls, obj: Mapping[str, Any]) -> TablesManifest:
        """The manifest `to_json` wrote."""
        return cls(
            key=obj['key'],
            ingest=IngestManifest.from_json(obj['ingest']),
            row_counts=dict(obj['row_counts']),
            lacks=tuple(obj['lacks']),
            schema_version=obj['schema_version'],
        )
