"""One log's Parquet tables, read through a DuckDB connection that has a view over each."""

from __future__ import annotations

import dataclasses as dc
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb

from sparkxray.errors import NotAnalyzedError
from sparkxray.errors import NotInRunError
from sparkxray.errors import QueryError
from sparkxray.plan.last_plans import plan_for_event
from sparkxray.plan.tree import Plan
from sparkxray.rules.findings import ANALYSIS_METADATA_KEY
from sparkxray.rules.findings import FINDINGS_TABLE_DESCRIPTION
from sparkxray.rules.findings import FINDINGS_TABLE_NAME
from sparkxray.rules.findings import findings_column_descriptions
from sparkxray.tables.manifest import TablesManifest
from sparkxray.tables.registry import ENRICHMENT_TABLES
from sparkxray.tables.registry import TABLES_AND_VIEWS
from sparkxray.tables.registry import Table
from sparkxray.tables.registry import View
from sparkxray.tables.registry import column_unit
from sparkxray.tables.rows import Rows
from sparkxray.tables.rows import rows_of

FINDINGS_FILE = f'{FINDINGS_TABLE_NAME}.parquet'
_NODE_METRIC_TOTALS_SQL = """
SELECT metrics.execution_id, metrics.node_id, metrics.metric_name, arg_min(metrics.total, coalesce(metrics.accumulator_id, -1)) AS total
FROM plan_node_metrics AS metrics JOIN sql_executions USING (execution_id)
WHERE metrics.total IS NOT NULL
  AND (CAST($execution_id AS BIGINT) IS NULL OR metrics.execution_id = $execution_id)
  AND metrics.plan_version = coalesce(CAST($version AS BIGINT), sql_executions.plan_version_count - 1)
GROUP BY ALL
"""


@dc.dataclass(frozen=True, slots=True)
class ListedColumn:
    """One column of a table: its name, its DuckDB type, the unit its name ends in, and what it holds.

    `description` is None only for a `findings.parquet` column another sparkxray version wrote that this one does not describe.
    """

    name: str
    type: str
    unit: str | None
    description: str | None

    def to_json(self) -> dict[str, Any]:
        return {'name': self.name, 'type': self.type, 'unit': self.unit, 'description': self.description}


@dc.dataclass(frozen=True, slots=True)
class ListedTable:
    """One table or view a query can read, how many rows it holds, and the Parquet file behind it."""

    name: str
    description: str
    row_count: int
    path: str
    columns: tuple[ListedColumn, ...]

    def to_json(self) -> dict[str, Any]:
        return {
            'name': self.name,
            'description': self.description,
            'row_count': self.row_count,
            'path': self.path,
            'columns': [column.to_json() for column in self.columns],
        }


class Tables:
    """The tables built from one log, each a lazy DuckDB relation.

    `path` is the directory holding `<table>.parquet` and `manifest.json`, which DuckDB or any
    Parquet reader can open without sparkxray. `tasks_effective` is `tasks` where `effective` is
    true, and every rule reads it rather than `tasks`. `findings` exists once the log has been
    analyzed, and holds the last analysis's findings. Each enrichment table, as `glue_metrics`,
    is a view over its file once `sparkxray.enrichment` wrote one, and an empty view of its
    columns until then, so SQL reading it runs either way.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.manifest = TablesManifest.from_json(json.loads((path / 'manifest.json').read_text()))
        self.connection = duckdb.connect()
        for relation in TABLES_AND_VIEWS:
            if isinstance(relation, View):
                select = f'SELECT * FROM {relation.table.name} WHERE {relation.where}'
            else:
                select = f'SELECT * FROM read_parquet({_literal(self._file(relation))})'
            self.connection.execute(f'CREATE VIEW {relation.name} AS {select}')
        self.register_enrichment()
        if (path / FINDINGS_FILE).is_file():
            self.register_findings()

    def register_findings(self) -> None:
        """Point the `findings` view at `findings.parquet`, which `analyze` calls after writing it."""
        self.connection.execute(
            f'CREATE OR REPLACE VIEW {FINDINGS_TABLE_NAME} AS SELECT * FROM read_parquet({_literal(self.path / FINDINGS_FILE)})'
        )

    def register_enrichment(self) -> None:
        """Point each enrichment table's view at its file, or at no rows where none was written."""
        for table in ENRICHMENT_TABLES:
            path = self._file(table)
            if path.is_file():
                select = f'SELECT * FROM read_parquet({_literal(path)})'
            else:
                select = (
                    'SELECT ' + ', '.join(f'CAST(NULL AS {column.type}) AS "{column.name}"' for column in table.columns) + ' WHERE false'
                )
            self.connection.execute(f'CREATE OR REPLACE VIEW {table.name} AS {select}')

    def enriched(self) -> tuple[Table, ...]:
        """The enrichment tables written beside this log's, in registry order."""
        return tuple(table for table in ENRICHMENT_TABLES if self._file(table).is_file())

    def _written(self) -> tuple[Table | View, ...]:
        """The build's tables and views, then the enrichment tables written beside this log's. `findings` is not among them."""
        return (*TABLES_AND_VIEWS, *self.enriched())

    def _file(self, relation: Table | View) -> Path:
        """The Parquet file behind a table, or behind the table a view reads."""
        table = relation.table if isinstance(relation, View) else relation
        return self.path / f'{table.name}.parquet'

    def query(self, sql: str, parameters: object = None) -> duckdb.DuckDBPyRelation:
        """A relation over any SQL that reads the tables, by their names, with `$name` or `?` parameters."""
        return self.connection.sql(sql, params=parameters)

    def first_row(self, sql: str, parameters: object = None) -> tuple[Any, ...] | None:
        """The first row of `query(sql, parameters)`, or None where it returns no rows.

        DuckDB 2.0 removed `fetchone` from a relation and names `limit(1).fetchall()` in its place,
        which DuckDB 1.5 runs too.
        """
        rows = self.query(sql, parameters).limit(1).fetchall()
        return rows[0] if rows else None

    def rows(self, sql: str, parameters: object = None) -> Rows:
        """The rows of a caller's SQL over the tables. SQL DuckDB refuses raises `QueryError` with DuckDB's message.

        Reading `findings` before any analysis wrote it raises `NotAnalyzedError` instead. Only a
        table DuckDB could not find lists the tables as the valid values.
        """
        try:
            return rows_of(self.connection.sql(sql, params=parameters))
        except duckdb.Error as error:
            analyzed = (self.path / FINDINGS_FILE).is_file()
            if isinstance(error, duckdb.CatalogException) and not analyzed and f'with name {FINDINGS_TABLE_NAME} ' in str(error):
                self._analyzed()
            names = [relation.name for relation in self._written()] + ([FINDINGS_TABLE_NAME] if analyzed else [])
            raise QueryError(
                str(error),
                field='sql',
                valid=names if isinstance(error, duckdb.CatalogException) else (),
                hint=f'sparkxray tables list {self.manifest.ingest.app_id}',
            ) from None

    def listing(self) -> tuple[ListedTable, ...]:
        """Every table and view a query can read, in the order the build writes them.

        The enrichment tables written beside the log follow, then `findings` once it exists.
        """
        listed = [
            self._listed(
                relation.name,
                relation.description,
                self._file(relation),
                [(column.name, column.type, column.description) for column in relation.columns],
            )
            for relation in self._written()
        ]
        if (self.path / FINDINGS_FILE).is_file():
            described = findings_column_descriptions()
            stored = self.connection.execute(f'DESCRIBE {FINDINGS_TABLE_NAME}').fetchall()
            columns = [(name, kind, described.get(name)) for name, kind, *_ in stored]
            listed.append(self._listed(FINDINGS_TABLE_NAME, FINDINGS_TABLE_DESCRIPTION, self.path / FINDINGS_FILE, columns))
        return tuple(listed)

    def _listed(self, name: str, description: str, path: Path, columns: Sequence[tuple[str, str, str | None]]) -> ListedTable:
        """A table or view with its rows counted. Each of `columns` is a name, a DuckDB type and a description."""
        count = self.connection.execute(f'SELECT count(*) FROM {name}').fetchone()
        listed = tuple(ListedColumn(column, kind, column_unit(column), held) for column, kind, held in columns)
        return ListedTable(name, description, int(count[0]) if count else 0, str(path), listed)

    def last_plans(self) -> dict[int, Plan]:
        """Each SQL execution's last plan, read from the event that logged it as `sparkxray.plan.last_plans` reads it."""
        return self._plans(
            'SELECT execution_id, plan_version_count - 1, final_plan_json, final_plan_text FROM sql_executions '
            'WHERE plan_version_count > 0 ORDER BY execution_id'
        )

    def replanned_first_plans(self) -> dict[int, Plan]:
        """Version 0 of the plan of each SQL execution AQE re-planned, by execution id."""
        return self._plans(
            'SELECT execution_id, plan_version, plan_json, plan_text FROM plan_versions JOIN sql_executions USING (execution_id) '
            'WHERE plan_version = 0 AND plan_version_count > 1 ORDER BY execution_id'
        )

    def _plans(self, sql: str) -> dict[int, Plan]:
        """The plan of each row that carries one, by execution id. A row is an execution id, a version, and the plan's JSON and text."""
        plans = {}
        for execution_id, version, info, text in self.connection.execute(sql).fetchall():
            event = {'sparkPlanInfo': json.loads(info) if info is not None else None, 'physicalPlanDescription': text}
            plan = plan_for_event(event, execution_id, version)
            if plan is not None:
                plans[execution_id] = plan
        return plans

    def plan(self, execution_id: int, version: int | None = None) -> Plan:
        """One version of an execution's plan, read from the event that logged it: the last version where `version` is None.

        An execution, or a version of it, that the run holds no plan for raises `NotInRunError`.
        """
        held = self.connection.execute(
            'SELECT plan_version, plan_json, plan_text FROM plan_versions WHERE execution_id = ? ORDER BY plan_version', [execution_id]
        ).fetchall()
        if not held:
            executions = self.connection.execute('SELECT DISTINCT execution_id FROM plan_versions ORDER BY execution_id').fetchall()
            raise NotInRunError(
                f'the run holds no plan for SQL execution {execution_id}',
                field='execution_id',
                valid=[str(row[0]) for row in executions],
                hint=f'sparkxray sql list {self.manifest.ingest.app_id}',
            )
        chosen = held[-1] if version is None else next((row for row in held if row[0] == version), None)
        plan = None
        if chosen is not None:
            plan_version, info, text = chosen
            event = {'sparkPlanInfo': json.loads(info) if info is not None else None, 'physicalPlanDescription': text}
            plan = plan_for_event(event, execution_id, plan_version)
        if plan is None:
            missing = held[-1][0] if version is None else version
            raise NotInRunError(
                f'SQL execution {execution_id} has no plan version {missing}',
                field='version',
                valid=[str(row[0]) for row in held],
                hint=f'sparkxray sql show {self.manifest.ingest.app_id} {execution_id}',
            )
        return plan

    def node_metric_totals(self, execution_id: int | None = None, version: int | None = None) -> dict[int, dict[int, dict[str, float]]]:
        """Each node's metric totals by name, keyed by execution id, then by the node's number in `Plan.numbered()`.

        It covers one execution, or every one where `execution_id` is None, in one plan version, or
        each execution's last where `version` is None. A name a node lists twice keeps its first
        accumulator, and a node nothing measured is absent.
        """
        rows = self.connection.execute(_NODE_METRIC_TOTALS_SQL, {'execution_id': execution_id, 'version': version}).fetchall()
        totals: dict[int, dict[int, dict[str, float]]] = {}
        for held_id, node_id, name, total in rows:
            totals.setdefault(held_id, {}).setdefault(node_id, {})[name] = total
        return totals

    @property
    def application(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('application')

    @property
    def environment(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('environment')

    @property
    def executors(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('executors')

    @property
    def jobs(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('jobs')

    @property
    def stages(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('stages')

    @property
    def tasks(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('tasks')

    @property
    def tasks_effective(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('tasks_effective')

    @property
    def sql_executions(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('sql_executions')

    @property
    def plan_nodes(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('plan_nodes')

    @property
    def plan_node_metrics(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('plan_node_metrics')

    @property
    def node_stages(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('node_stages')

    @property
    def glue_metrics(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('glue_metrics')

    @property
    def glue_insights(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('glue_insights')

    @property
    def driver_log(self) -> duckdb.DuckDBPyRelation:
        return self.connection.view('driver_log')

    @property
    def findings(self) -> duckdb.DuckDBPyRelation:
        """The last analysis's findings, one row each. `stored_analysis` says which rules ran to find them."""
        self._analyzed()
        return self.connection.view('findings')

    def stored_analysis(self) -> dict[str, Any]:
        """The last analysis's document without its findings: the signals it read, the rules it ran and skipped, and their thresholds."""
        path = self._analyzed()
        rows = self.connection.execute(
            'SELECT value FROM parquet_kv_metadata(?) WHERE decode(key) = ?', [str(path), ANALYSIS_METADATA_KEY]
        ).fetchall()
        document: dict[str, Any] = json.loads(rows[0][0])
        return document

    def _analyzed(self) -> Path:
        path = self.path / FINDINGS_FILE
        if not path.is_file():
            app_id = self.manifest.ingest.app_id
            raise NotAnalyzedError(
                f'the log {app_id} has not been analyzed, so it has no findings yet; findings list or EventLog.analyze() analyzes it',
                hint=f'sparkxray findings list {app_id}',
            )
        return path


def _literal(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"
