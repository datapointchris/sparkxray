"""`sparkxray executors`: each executor's lifetime, cores, memory, tasks and idle share, and the run at other executor counts."""

from __future__ import annotations

import shlex
from typing import Annotated

import typer
from sparkxray.simulation import DEFAULT_EXECUTOR_PERCENTS
from sparkxray.simulation import MODEL_LIMITS
from sparkxray.simulation import Simulation
from sparkxray.simulation import simulate
from sparkxray.summaries import executor_summaries

from sparkxray_cli import render
from sparkxray_cli.log_opening import open_log
from sparkxray_cli.log_opening import open_tables
from sparkxray_cli.shared_parameters import JsonOption
from sparkxray_cli.shared_parameters import LimitOption
from sparkxray_cli.shared_parameters import LogArgument

EXECUTORS_HELP = """See whether the run had more executors than work, which ones failed tasks, and how it would run on more or fewer.

Examples:

```text
# which executors sat idle or failed tasks
sparkxray executors list ./eventlog.zstd
# whether more or fewer executors would pay off
sparkxray executors simulate ./eventlog.zstd
# the run at each count from 2 to 8
sparkxray executors simulate ./eventlog.zstd --executors 2..8
```
"""

app = typer.Typer(no_args_is_help=True, help=EXECUTORS_HELP)

_REFERENCE_KEYS = ('wall_ms', 'driver_ms', 'executor_ms', 'critical_path_ms', 'perfect_parallel_ms', 'single_core_ms')
_CURVE_COLUMNS = ('executor_count', 'estimated_wall_ms', 'utilization_share', 'core_hours')
_MODEL_KEYS = (
    'executor_count',
    'executor_core_count',
    'model_estimate_ms',
    'wall_ms',
    'model_error_share',
    'job_group_count',
    'overlap_merge_count',
    'retry_run_ms',
)
_CORE_HOUR_KEYS = (
    'available_core_hours',
    'executor_lifetime_core_hours',
    'used_core_hours',
    'driver_wasted_core_hours',
    'executor_wasted_core_hours',
)


class ExecutorCounts(tuple[int, ...]):
    """The executor counts `--executors` names."""


def executor_counts(text: str) -> ExecutorCounts:
    """`2..64` as every count from 2 to 64, or `4,8,16` as those three."""
    try:
        if '..' in text:
            low, high = (int(bound) for bound in text.split('..', 1))
            counts = ExecutorCounts(range(low, high + 1))
        else:
            counts = ExecutorCounts(int(count) for count in text.split(','))
    except ValueError:
        raise typer.BadParameter(f'{text!r} is neither a range as 2..64 nor a list as 4,8,16') from None
    if not counts or min(counts) < 1:
        raise typer.BadParameter(
            f'{text!r} counts no executors: a range runs from a low count to a high one, and every count is at least 1'
        )
    return counts


_LIST_COLUMNS = (
    'executor_id',
    'host',
    'core_count',
    'executor_memory_bytes',
    'lifetime_ms',
    'task_count',
    'failed_task_count',
    'task_time_ms',
    'idle_share',
    'peak_jvm_heap_bytes',
    'peak_memory_source',
    'remove_reason',
)
# The first named hides first, so a narrow terminal keeps the columns that say which executors idled, failed or left.
_HIDDEN_ON_A_NARROW_TERMINAL = (
    'peak_memory_source',
    'executor_memory_bytes',
    'core_count',
    'lifetime_ms',
    'task_count',
    'peak_jvm_heap_bytes',
)


@app.command('list', no_args_is_help=True)
def list_executors(log: LogArgument, limit: LimitOption = None, as_json: JsonOption = False) -> None:
    """List the driver and every executor: lifetime, cores, memory, task time, idle share and peak heap.

    The idle share is the part of an executor's core time, lifetime times cores, that no task held,
    each task holding spark.task.cpus cores. The peak heap's source says whether it came from
    per-stage executor metrics or only from task-end polls.

    A terminal too narrow for every column hides the peak heap's source first, then memory,
    cores, lifetime, task count and peak heap. A note on stderr names each column it hid.

    Examples:

    ```text
    # which executors sat idle, failed tasks or were removed
    sparkxray executors list ./eventlog.zstd
    # every executor's numbers, for a program
    sparkxray executors list ./eventlog.zstd --json
    ```
    """
    rows = executor_summaries(open_tables(log), limit=limit)
    if as_json:
        render.emit_json(rows.to_json())
    elif not rows:
        render.empty('executors', limit)
    else:
        render.print_rows(rows, _LIST_COLUMNS, hidden_when_narrow=_HIDDEN_ON_A_NARROW_TERMINAL)
        render.note(f'the run at other executor counts: {shlex.join(["sparkxray", "executors", "simulate", log])}')


@app.command('simulate', no_args_is_help=True)
def simulate_executors(
    log: LogArgument,
    executors: Annotated[
        ExecutorCounts | None,
        typer.Option(
            '--executors',
            metavar='COUNTS',
            parser=executor_counts,
            help='The executor counts to estimate, a range as 2..64 or a list as 4,8,16. '
            f'By default {min(DEFAULT_EXECUTOR_PERCENTS)}% to {max(DEFAULT_EXECUTOR_PERCENTS)}% of the most the run had alive at once.',
            show_default=False,
        ),
    ] = None,
    cores: Annotated[
        int | None,
        typer.Option(
            '--cores',
            min=1,
            help="Each executor's cores. By default the log's, those of the resource profile most executors ran under.",
            show_default=False,
        ),
    ] = None,
    as_json: JsonOption = False,
) -> None:
    """Estimate the run's wall time at other executor counts, and split its time between the driver and the executors.

    Each group of jobs that ran together is replayed onto the executors' task slots, every task
    taking the run time it took, as Sparklens's model replays them. An executor has its cores over
    spark.task.cpus slots. The time no job ran stays the same at every count.

    The reference times frame the curve. critical_path_ms is the run on unlimited executors.
    perfect_parallel_ms is the run at today's size with no skew. single_core_ms is the run one
    task at a time.

    The model check sets model_estimate_ms, the estimate at the run's own size, beside its
    wall_ms, and model_error_share is the gap between them over wall_ms. job_group_count is how many groups of
    jobs it replayed. overlap_merge_count is how many SQL executions joined a group another one
    ran in, which happens only where a thread pool ran two queries at once. retry_run_ms is the
    run time of retried and speculative task attempts, which the model leaves out.

    Exits 0 when it ran and 2 on a usage error or when LOG holds no log. Exits 3 when the log
    could not be read, or its stages could not be replayed. Exits 4 when the server LOG names did
    not answer, so the same command may succeed later.

    Examples:

    ```text
    # whether more or fewer executors would pay off
    sparkxray executors simulate ./eventlog.zstd
    # the run at each count from 2 to 8
    sparkxray executors simulate ./eventlog.zstd --executors 2..8
    # the run on bigger executors
    sparkxray executors simulate ./eventlog.zstd --executors 4,8 --cores 4
    # the curve and reference times, for a program
    sparkxray executors simulate ./eventlog.zstd --json
    ```
    """
    simulation = simulate(open_log(log), executors=executors, cores=cores)
    if as_json:
        render.emit_json(simulation.to_json())
    else:
        _print_simulation(simulation)
    if simulation.resource_profile_count > 1:
        render.note(
            f'executors ran under {simulation.resource_profile_count} resource profiles, '
            f'and the cores are those of profile {simulation.resource_profile_id}, which most ran under'
        )
    if simulation.curve:
        return
    curve_cores = simulation.curve_executor_core_count
    if curve_cores is None or curve_cores >= simulation.task_cpu_count:
        render.note("no curve was estimated, because the log names no executor's cores; --executors and --cores set them")
    else:
        render.note(
            f'no curve was estimated, because {simulation.curve_executor_core_count} cores an executor are fewer than '
            f'the {simulation.task_cpu_count} spark.task.cpus each task holds; --cores sets them'
        )


def _print_simulation(simulation: Simulation) -> None:
    document = simulation.to_json()
    render.print_record(document, _REFERENCE_KEYS, title='Reference times')
    if document['curve']:
        columns = (*_CURVE_COLUMNS, 'dpu_hours') if simulation.platform == 'glue' else _CURVE_COLUMNS
        render.print_records(
            document['curve'], columns, title=f'Estimated wall time at {simulation.curve_executor_core_count} cores an executor'
        )
    render.print_record(document, _MODEL_KEYS, title='Model check')
    render.print_record(document, _CORE_HOUR_KEYS, title='Core-hours')
    render.print_list('What the model cannot see', MODEL_LIMITS)
