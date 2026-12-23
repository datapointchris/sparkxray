"""The plan model every parser returns: one tree of nodes per plan version."""

from __future__ import annotations

import collections
import dataclasses as dc
import hashlib
import types
from collections.abc import Iterator
from collections.abc import Mapping
from typing import Literal

from sparkxray.plan import labels
from sparkxray.plan.display_values import DisplayValue

PlanSource = Literal['plan_info_json', 'formatted_text', 'simple_text', 'rest_graph']


@dc.dataclass(frozen=True, slots=True)
class MetricRef:
    """One SQL metric a node declares.

    An event log's tree carries the accumulator id that task updates report against, and the
    metric's type: `sum`, `size`, `timing`, `nsTiming` or `average`. The History Server's graph
    carries the name, and the value it displays, which `display_value` holds as numbers.
    """

    name: str
    accumulator_id: int | None
    metric_type: str | None
    display_value: DisplayValue | None = None


@dc.dataclass(frozen=True, slots=True)
class RuntimeStats:
    """What AQE measured on a finished query stage, as formatted text prints it.

    `size_bytes` is None where Spark printed `8.0 EiB`, which is `Long.MaxValue` standing in for
    a size it does not know. The text rounds each value to one decimal, so a size is approximate.
    """

    size_bytes: int | None
    row_count: int | None


@dc.dataclass(frozen=True, slots=True)
class PlanNode:
    """One physical operator, with every id it printed held as a field.

    `operator` is the same for one node read from any source. `normalized_label` is `label` with
    each id rewritten by `normalize_label`, so two builds of one transform compare equal.
    `subtree_hash` covers the normalized label and details of this node and everything below it.
    """

    node_id: int
    parent_id: int | None
    operator: str
    label: str
    normalized_label: str
    formatted_number: int | None
    codegen_stage: int | None
    details: Mapping[str, str] = dc.field(hash=False)
    metrics: tuple[MetricRef, ...]
    runtime_stats: RuntimeStats | None
    subtree_hash: str
    children: tuple[int, ...]
    expression_ids: tuple[int, ...]
    plan_id: int | None
    query_stage_id: int | None
    subquery_ids: tuple[int, ...]


@dc.dataclass(frozen=True, slots=True)
class LogicalEstimate:
    """One node of the optimized logical plan `explain(mode='cost')` prints, with the optimizer's estimate of its output.

    The estimates are in pre-order, and `node_id` is the index. `size_bytes` is None where the
    optimizer knew no size: a relation it printed as `8.0 EiB`, which is `Long.MaxValue`, and
    every node whose estimate grew from one. `row_count` is None unless the table has statistics
    from `ANALYZE TABLE`. An event log carries no estimate.
    """

    node_id: int
    parent_id: int | None
    operator: str
    label: str
    size_bytes: int | None
    row_count: int | None
    children: tuple[int, ...]


@dc.dataclass(frozen=True, slots=True)
class Plan:
    """One version of one SQL execution's physical plan.

    `nodes` is in pre-order, and a node's `node_id` is its index. A subquery is its own `Plan`
    in `subqueries`, linked back by `hosting_node_id` and named by `subquery_id`. `version` is
    0 for the plan `SQLExecutionStart` carries and n for the nth AQE update, and None for a
    History Server graph, which serves only the latest. `estimates` holds the optimized logical
    plan's size estimates where the text was `explain(mode='cost')`, and is empty otherwise.
    """

    source: PlanSource
    execution_id: int | None
    version: int | None
    is_final: bool
    truncated: bool
    nodes: tuple[PlanNode, ...]
    subqueries: tuple[Plan, ...] = ()
    subquery_id: int | None = None
    hosting_node_id: int | None = None
    estimates: tuple[LogicalEstimate, ...] = ()
    _initial: Plan | None = dc.field(default=None, repr=False)

    def walk(self) -> Iterator[PlanNode]:
        """This plan's own nodes in pre-order. Subqueries are walked through `subqueries`."""
        return iter(self.nodes)

    def operator_counts(self) -> collections.Counter[str]:
        """How many nodes of each operator the query runs, its subqueries' included."""
        counts = collections.Counter(node.operator for node in self.nodes)
        for subquery in self.subqueries:
            counts.update(subquery.operator_counts())
        return counts

    def initial(self) -> Plan | None:
        """The plan AQE started from, where the text printed an `== Initial Plan ==` block."""
        return self._initial

    def numbered(self) -> tuple[NumberedNode, ...]:
        """Every node of this plan and of its subqueries, numbered in one sequence, at its number's position.

        This plan's own nodes keep their `node_id`. Each subquery's nodes follow, numbered on from
        the last node before them. The tables number `plan_nodes` this way.
        """
        numbered: list[NumberedNode] = []
        for part in self.parts():
            offset = part.first_number
            for node in part.plan.nodes:
                parent = part.host if node.parent_id is None else node.parent_id + offset
                numbered.append(NumberedNode(node.node_id + offset, parent, tuple(child + offset for child in node.children), node))
        return tuple(numbered)

    def parts(self) -> tuple[PlanPart, ...]:
        """This plan and then each subquery, depth first, with where its nodes start in `numbered`."""
        parts: list[PlanPart] = []
        count = 0
        pending: list[tuple[Plan, int | None]] = [(self, None)]
        while pending:
            plan, host = pending.pop()
            parts.append(PlanPart(plan, count, host))
            for subquery in reversed(plan.subqueries):
                pending.append((subquery, None if subquery.hosting_node_id is None else subquery.hosting_node_id + count))
            count += len(plan.nodes)
        return tuple(parts)


@dc.dataclass(frozen=True, slots=True)
class PlanPart:
    """A plan or one of its subqueries, by its place in the sequence `Plan.numbered` numbers.

    Its nodes take the numbers from `first_number` on, and a subquery with no nodes takes none.
    `host` is the number of the node hosting a subquery, and None for the main plan.
    """

    plan: Plan
    first_number: int
    host: int | None


@dc.dataclass(frozen=True, slots=True)
class NumberedNode:
    """A node of a plan or of one of its subqueries, with its number in `Plan.numbered`.

    `parent` and `children` are numbers in the same sequence. A subquery's root has the node
    hosting it as its parent, and that node does not list it among its children.
    """

    number: int
    parent: int | None
    children: tuple[int, ...]
    node: PlanNode


@dc.dataclass(eq=False)
class RawNode:
    """A node while a parser is still building the tree. `freeze` turns a tree of these into a `Plan`."""

    label: str
    operator: str
    details: dict[str, str] = dc.field(default_factory=dict)
    metrics: list[MetricRef] = dc.field(default_factory=list)
    formatted_number: int | None = None
    codegen_stage: int | None = None
    runtime_stats: RuntimeStats | None = None
    children: list[RawNode] = dc.field(default_factory=list)
    hosted: list[RawSubquery] = dc.field(default_factory=list)


@dc.dataclass(eq=False)
class RawSubquery:
    """A subquery hosted by a node. A reused subquery has no root, because Spark prints its plan once."""

    subquery_id: int | None
    root: RawNode | None
    is_final: bool


@dc.dataclass(eq=False)
class RawPlan:
    """A parsed tree before ids are assigned."""

    root: RawNode | None
    is_final: bool
    truncated: bool
    initial: RawPlan | None = None
    estimates: tuple[LogicalEstimate, ...] = ()


def raw_nodes(root: RawNode | None, *, subqueries: bool = True) -> Iterator[RawNode]:
    """Every node of a raw tree in pre-order, and of its subqueries' trees unless told otherwise."""
    stack = [] if root is None else [root]
    while stack:
        node = stack.pop()
        yield node
        if subqueries:
            stack.extend(hosted.root for hosted in reversed(node.hosted) if hosted.root is not None)
        stack.extend(reversed(node.children))


def freeze(
    raw: RawPlan,
    *,
    source: PlanSource,
    execution_id: int | None,
    version: int | None,
    subquery_id: int | None = None,
    hosting_node_id: int | None = None,
) -> Plan:
    """Assign pre-order ids, extract each node's ids, hash every subtree, and freeze the result."""
    order: list[RawNode] = []
    parent_index: dict[int, int | None] = {}

    def visit(node: RawNode, parent: int | None) -> None:
        index = len(order)
        order.append(node)
        parent_index[index] = parent
        for child in node.children:
            visit(child, index)

    if raw.root is not None:
        visit(raw.root, None)
    position = {id(node): index for index, node in enumerate(order)}
    hashes: dict[int, str] = {}
    for index in range(len(order) - 1, -1, -1):
        node = order[index]
        hashes[index] = _subtree_hash(node, [hashes[position[id(child)]] for child in node.children])

    nodes = []
    subqueries = []
    for index, node in enumerate(order):
        texts = [node.label, *node.details.values()]
        ids = labels.extract_ids(node.operator, node.label, node.details)
        hosted_ids = [hosted.subquery_id for hosted in node.hosted if hosted.subquery_id is not None]
        nodes.append(
            PlanNode(
                node_id=index,
                parent_id=parent_index[index],
                operator=node.operator,
                label=node.label,
                normalized_label=labels.normalize_label(node.label),
                formatted_number=node.formatted_number,
                codegen_stage=node.codegen_stage,
                details=types.MappingProxyType(dict(node.details)),
                metrics=tuple(node.metrics),
                runtime_stats=node.runtime_stats,
                subtree_hash=hashes[index],
                children=tuple(position[id(child)] for child in node.children),
                expression_ids=labels.expression_ids(texts),
                plan_id=ids.plan_id,
                query_stage_id=ids.query_stage_id,
                subquery_ids=_unique([*labels.subquery_ids(texts), *hosted_ids]),
            )
        )
        for hosted in node.hosted:
            if hosted.root is None:
                continue
            subqueries.append(
                freeze(
                    RawPlan(hosted.root, hosted.is_final, raw.truncated),
                    source=source,
                    execution_id=execution_id,
                    version=version,
                    subquery_id=hosted.subquery_id,
                    hosting_node_id=index,
                )
            )
    initial = None
    if raw.initial is not None:
        initial = freeze(raw.initial, source=source, execution_id=execution_id, version=version)
    return Plan(
        source=source,
        execution_id=execution_id,
        version=version,
        is_final=raw.is_final,
        truncated=raw.truncated,
        nodes=tuple(nodes),
        subqueries=tuple(subqueries),
        subquery_id=subquery_id,
        hosting_node_id=hosting_node_id,
        estimates=raw.estimates,
        _initial=initial,
    )


def _subtree_hash(node: RawNode, child_hashes: list[str]) -> str:
    digest = hashlib.blake2b(digest_size=8)
    digest.update(labels.normalize_label(node.label).encode())
    for key in sorted(node.details):
        digest.update(b'\0' + key.encode() + b'=' + labels.normalize_detail(node.operator, key, node.details[key]).encode())
    for child_hash in child_hashes:
        digest.update(b'\1' + child_hash.encode())
    return digest.hexdigest()


def _unique(values: list[int]) -> tuple[int, ...]:
    return tuple(dict.fromkeys(values))
