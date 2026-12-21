"""Each stage's tasks, time, shuffle, spill and GC, one stage's task quantiles, and one stage's task rows."""

from __future__ import annotations

import dataclasses as dc
from typing import Any

from sparkxray.errors import NotInRunError
from sparkxray.summaries.ordering import ordered_rows
from sparkxray.tables.registry import EXECUTOR_POOL_CTE
from sparkxray.tables.registry import EXECUTOR_TIME_CTES
from sparkxray.tables.registry import GC_SHARE
from sparkxray.tables.registry import SHUFFLE_READ_BYTES
from sparkxray.tables.registry import WALL_SHARES_SQL
from sparkxray.tables.relations import Tables
from sparkxray.tables.rows import Rows
from sparkxray.tables.rows import rows_of

# A stage's status is its highest attempt's. Metric totals and task durations come from
# `tasks_effective`, so a partition a retry ran again counts once. The task counts are every
# attempt's, so a retry shows as a failed task. A stage's core-hours follow Sparklens's
# (`analyzer/StageSkewAnalyzer.scala`) within a window from its first task's launch to its end: the
# run's cores times that window, against its tasks' run time times spark.task.cpus. Its waste is the
# core time in the window that no task of any stage held, where Sparklens charges a stage the time
# other stages held too. Its parallelism is its partitions over the run's task slots.
STAGE_SUMMARIES_SQL = f"""
WITH {EXECUTOR_TIME_CTES}, {EXECUTOR_POOL_CTE}, walls AS (
  SELECT id AS stage_id, wall_ms, share AS wall_share FROM ({WALL_SHARES_SQL}) WHERE level = 'stage'
), attempts AS (
  SELECT stage_id, max(name) AS name, count(*) AS attempt_count, min(submit_epoch_ms) AS submit_epoch_ms,
    arg_max(
      CASE WHEN failure_reason IS NOT NULL THEN 'failed' WHEN complete_epoch_ms IS NOT NULL THEN 'complete' ELSE 'active' END,
      attempt
    ) AS status
  FROM stages GROUP BY stage_id
), task_attempts AS (
  SELECT stage_id, count(*) AS task_count, count(*) FILTER (WHERE failed) AS failed_task_count FROM tasks GROUP BY stage_id
), effective AS (
  SELECT stage_id,
    list_sort(list(duration_ms) FILTER (WHERE duration_ms IS NOT NULL)) AS durations,
    sum(input_bytes)::BIGINT AS input_bytes,
    sum(output_bytes)::BIGINT AS output_bytes,
    sum({SHUFFLE_READ_BYTES})::BIGINT AS shuffle_read_bytes,
    sum(shuffle_write_bytes)::BIGINT AS shuffle_write_bytes,
    sum(memory_spilled_bytes)::BIGINT AS memory_spilled_bytes,
    sum(disk_spilled_bytes)::BIGINT AS disk_spilled_bytes,
    sum(jvm_gc_time_ms)::BIGINT AS gc_time_ms,
    round({GC_SHARE}, 4) AS gc_share,
    count(*) AS partition_count,
    coalesce(sum(executor_run_time_ms), 0) AS run_time_ms
  FROM tasks_effective GROUP BY stage_id
), run_cores AS (
  SELECT nullif(executor_count * executor_core_count, 0) AS core_count,
    nullif(executor_count * (executor_core_count // task_cpus.cpus), 0) AS slot_count, task_cpus.cpus AS task_cpus
  FROM pool, task_cpus
), windows AS (
  SELECT launches.stage_id, launches.opened_epoch_ms,
    coalesce(ends.completed_epoch_ms, launches.last_finish_epoch_ms, run.end_epoch_ms) AS closed_epoch_ms
  FROM (
    SELECT stage_id, min(launch_epoch_ms) AS opened_epoch_ms, max(finish_epoch_ms) AS last_finish_epoch_ms FROM tasks
    WHERE launch_epoch_ms IS NOT NULL GROUP BY stage_id
  ) AS launches
  LEFT JOIN (SELECT stage_id, max(complete_epoch_ms) AS completed_epoch_ms FROM stages GROUP BY stage_id) AS ends USING (stage_id)
  CROSS JOIN run
), held_spans AS (
  SELECT launch_epoch_ms AS held_from, coalesce(finish_epoch_ms, run.end_epoch_ms) AS held_until FROM tasks, run
  WHERE launch_epoch_ms IS NOT NULL
), held AS (
  SELECT windows.stage_id, windows.closed_epoch_ms - windows.opened_epoch_ms AS window_ms,
    coalesce(sum(least(held_spans.held_until, windows.closed_epoch_ms) - greatest(held_spans.held_from, windows.opened_epoch_ms)), 0)
      AS held_ms
  FROM windows LEFT JOIN held_spans
    ON held_spans.held_from < windows.closed_epoch_ms AND held_spans.held_until > windows.opened_epoch_ms
  GROUP BY windows.stage_id, windows.opened_epoch_ms, windows.closed_epoch_ms
)
SELECT attempts.stage_id, attempts.name, attempts.status, attempts.attempt_count,
  coalesce(task_attempts.task_count, 0) AS task_count, coalesce(task_attempts.failed_task_count, 0) AS failed_task_count,
  attempts.submit_epoch_ms, walls.wall_ms, walls.wall_share,
  effective.durations[len(effective.durations) // 2 + 1] AS median_task_duration_ms,
  list_max(effective.durations) AS max_task_duration_ms,
  effective.input_bytes, effective.output_bytes, effective.shuffle_read_bytes, effective.shuffle_write_bytes,
  effective.memory_spilled_bytes, effective.disk_spilled_bytes, effective.gc_time_ms, effective.gc_share,
  round(run_cores.core_count * held.window_ms / 3600000, 4) AS available_core_hours,
  round(coalesce(effective.run_time_ms, 0) * run_cores.task_cpus / 3600000, 4) AS used_core_hours,
  round(greatest(run_cores.core_count * held.window_ms - held.held_ms * run_cores.task_cpus, 0) / 3600000, 4) AS wasted_core_hours,
  round(coalesce(effective.partition_count, 0) / run_cores.slot_count, 2) AS parallelism_ratio
FROM attempts
CROSS JOIN run_cores
LEFT JOIN task_attempts USING (stage_id)
LEFT JOIN effective USING (stage_id)
LEFT JOIN walls USING (stage_id)
LEFT JOIN held USING (stage_id)
"""

# A quantile is over the tasks that reported a shuffle read, so a task with neither field reads as null here.
_SHUFFLE_READ = f'CASE WHEN shuffle_remote_read_bytes IS NULL AND shuffle_local_read_bytes IS NULL THEN NULL ELSE {SHUFFLE_READ_BYTES} END'

# Every task metric the Stages tab summarizes. Each is a column of `tasks` but shuffle_read_bytes.
_QUANTILE_METRICS = (
    'duration_ms',
    'scheduler_delay_ms',
    'executor_deserialize_time_ms',
    'executor_run_time_ms',
    'executor_cpu_time_ns',
    'jvm_gc_time_ms',
    'result_serialization_time_ms',
    'getting_result_ms',
    'peak_execution_memory_bytes',
    'input_bytes',
    'input_records',
    'output_bytes',
    'output_records',
    'shuffle_read_bytes',
    'shuffle_read_records',
    'shuffle_remote_read_bytes',
    'shuffle_fetch_wait_time_ms',
    'shuffle_write_bytes',
    'shuffle_write_records',
    'shuffle_write_time_ns',
    'memory_spilled_bytes',
    'disk_spilled_bytes',
    'peak_jvm_heap_bytes',
)
_COMPUTED = {'shuffle_read_bytes': _SHUFFLE_READ}
_SORTED_LISTS = ', '.join(
    f'list_sort(list({_COMPUTED.get(name, name)}) FILTER (WHERE {_COMPUTED.get(name, name)} IS NOT NULL)) AS "{name}"'
    for name in _QUANTILE_METRICS
)
# The value at quantile q is the one at sorted index min(floor(q * n), n - 1), as the Stages tab takes it.
_QUANTILE_VALUES = ', '.join(
    f'sorted."{name}"[least(floor(quantiles.fraction * len(sorted."{name}"))::BIGINT, len(sorted."{name}") - 1) + 1] AS "{name}"'
    for name in _QUANTILE_METRICS
)
_QUANTILES_SQL = f"""
WITH sorted AS (
  SELECT {_SORTED_LISTS} FROM tasks_effective WHERE stage_id = $stage_id
), quantiles(quantile, fraction, position) AS (
  VALUES ('min', 0.0, 1), ('p25', 0.25, 2), ('p50', 0.5, 3), ('p75', 0.75, 4), ('p95', 0.95, 5), ('max', 1.0, 6)
)
SELECT quantiles.quantile, {_QUANTILE_VALUES}
FROM quantiles, sorted
ORDER BY quantiles.position
"""

_STAGE_TASKS_SQL = f'SELECT *, {_SHUFFLE_READ} AS shuffle_read_bytes FROM tasks WHERE stage_id = $stage_id'


@dc.dataclass(frozen=True, slots=True)
class StageDetail:
    """One stage's summary, and the quantiles of its successful tasks' metrics: one row each for min, p25, p50, p75, p95 and max."""

    stage: dict[str, Any]
    task_quantiles: Rows

    def to_json(self) -> dict[str, Any]:
        return {'stage': self.stage, 'task_quantiles': self.task_quantiles.to_json()}


def stage_summaries(tables: Tables, *, sort: str | None = None, limit: int | None = None) -> Rows:
    """One row per stage, in stage id order unless sorted by a column, largest first."""
    return ordered_rows(tables, STAGE_SUMMARIES_SQL, order_by='stage_id', sort=sort, limit=limit)


def stage_detail(tables: Tables, stage_id: int) -> StageDetail:
    """One stage's summary and its task quantiles. A stage the run does not hold raises `NotInRunError`."""
    _require_stage(tables, stage_id)
    summary = rows_of(tables.query(f'SELECT * FROM ({STAGE_SUMMARIES_SQL}) WHERE stage_id = $stage_id', {'stage_id': stage_id}))
    quantiles = rows_of(tables.query(_QUANTILES_SQL, {'stage_id': stage_id}))
    return StageDetail(summary.to_json()[0], quantiles)


def stage_tasks(tables: Tables, stage_id: int, *, sort: str | None = None, limit: int | None = None) -> Rows:
    """Every task attempt of one stage, with every column of `tasks` and `shuffle_read_bytes`, local and remote together.

    The rows run by stage attempt, task index and task attempt unless sorted by a column. A stage
    the run does not hold raises `NotInRunError`.
    """
    _require_stage(tables, stage_id)
    return ordered_rows(
        tables,
        _STAGE_TASKS_SQL,
        order_by='stage_attempt, task_index, attempt',
        sort=sort,
        limit=limit,
        parameters={'stage_id': stage_id},
    )


def _require_stage(tables: Tables, stage_id: int) -> None:
    """Refuse a stage the run did not run. A stage a job listed and never submitted is one Spark skipped."""
    held = [row[0] for row in tables.query('SELECT DISTINCT stage_id FROM stages ORDER BY stage_id').fetchall()]
    if stage_id in held:
        return
    listed = tables.first_row(
        'SELECT job_id, result FROM jobs WHERE list_contains(stage_ids, $stage_id) ORDER BY job_id LIMIT 1', {'stage_id': stage_id}
    )
    if listed is None:
        message = f'the run has no stage {stage_id}'
    elif listed[1] == 'JobSucceeded':
        message = f'job {listed[0]} skipped stage {stage_id}, because an earlier stage had already written the shuffle output it would have'
    else:
        message = f'job {listed[0]} planned stage {stage_id}, and ended before running it'
    raise NotInRunError(
        message,
        field='stage_id',
        valid=[str(held_id) for held_id in held],
        hint=f'sparkxray stages list {tables.manifest.ingest.app_id}',
    )
