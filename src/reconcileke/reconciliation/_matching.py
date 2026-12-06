"""Sparse integer assignment and optimal-edge classification."""

from dataclasses import dataclass
from heapq import heappop, heappush


class ReconciliationLimitError(ValueError):
    """A configured processing budget was exceeded."""


@dataclass(frozen=True, slots=True)
class _Solution:
    selected: frozenset[tuple[int, int]]
    possible: frozenset[tuple[int, int]]
    forced: frozenset[tuple[int, int]]
    left_can_be_unmatched: frozenset[int]
    right_can_be_unmatched: frozenset[int]


@dataclass(slots=True)
class _Arc:
    start: int
    target: int
    cost: int
    capacity: int
    reverse_index: int


def _strong_components(graph: list[list[int]]) -> list[int]:
    """Iterative Kosaraju traversal, including isolated vertices."""
    reverse = [[] for _ in graph]
    for vertex, neighbors in enumerate(graph):
        for neighbor in neighbors:
            reverse[neighbor].append(vertex)

    visited = set()
    finish_order = []
    for root in range(len(graph)):
        if root in visited:
            continue
        visited.add(root)
        stack = [(root, iter(graph[root]))]
        while stack:
            vertex, children = stack[-1]
            child = next(children, None)
            if child is None:
                finish_order.append(vertex)
                stack.pop()
            elif child not in visited:
                visited.add(child)
                stack.append((child, iter(graph[child])))

    labels = [-1] * len(graph)
    for root in reversed(finish_order):
        if labels[root] != -1:
            continue
        labels[root] = root
        pending = [root]
        while pending:
            for child in reverse[pending.pop()]:
                if labels[child] == -1:
                    labels[child] = root
                    pending.append(child)
    return labels


def _solve_component(
    left: set[int], right: set[int], edges: list[tuple[int, int, int]]
) -> _Solution:
    left_nodes = {key: i for i, key in enumerate(sorted(left), 1)}
    right_nodes = {
        key: i for i, key in enumerate(sorted(right), len(left) + 1)
    }
    source, sink = 0, len(left) + len(right) + 1
    graph: list[list[_Arc]] = [[] for _ in range(sink + 1)]

    def add_arc(start: int, end: int, cost: int) -> _Arc:
        # Indices let the network be released without cyclic collection.
        forward = _Arc(start, end, cost, 1, len(graph[end]))
        reverse = _Arc(end, start, -cost, 0, len(graph[start]))
        graph[start].append(forward)
        graph[end].append(reverse)
        return forward

    left_arcs = {key: add_arc(source, node, 0) for key, node in left_nodes.items()}
    right_arcs = {key: add_arc(node, sink, 0) for key, node in right_nodes.items()}
    scale = min(len(left), len(right)) + 1
    # Initial shortest distances follow the source-left-right-sink DAG.
    potential = [0] * len(graph)
    candidates = {}
    for a, b, weight in sorted(edges):
        cost = -(weight * scale + 1)
        start, end = left_nodes[a], right_nodes[b]
        candidates[a, b] = add_arc(start, end, cost)
        potential[end] = min(potential[end], cost)
    potential[sink] = min(potential)

    for _ in range(scale - 1):
        distance: list[int | None] = [None] * len(graph)
        predecessor: list[_Arc | None] = [None] * len(graph)
        distance[source] = 0
        queue = [(0, source)]
        while queue:
            current, vertex = heappop(queue)
            if current != distance[vertex]:
                continue
            if vertex == sink:
                break
            for arc in graph[vertex]:
                if arc.capacity:
                    end = arc.target
                    proposed = current + arc.cost + potential[vertex] - potential[end]
                    if distance[end] is None or proposed < distance[end]:
                        distance[end] = proposed
                        predecessor[end] = arc
                        heappush(queue, (proposed, end))

        step = distance[sink]
        if step is None or step + potential[sink] - potential[source] >= 0:
            break
        # Capping updates at the sink distance preserves feasibility even
        # for unreachable vertices and vertices Dijkstra did not settle.
        for vertex, value in enumerate(distance):
            potential[vertex] += step if value is None else min(step, value)
        vertex = sink
        while vertex != source:
            arc = predecessor[vertex]
            assert arc is not None
            arc.capacity = 0
            graph[arc.target][arc.reverse_index].capacity = 1
            vertex = arc.start

    tight = [
        [arc.target for arc in arcs
         if arc.capacity and arc.cost + potential[start] == potential[arc.target]]
        for start, arcs in enumerate(graph)
    ]
    labels = _strong_components(tight)

    def can_toggle(arc: _Arc) -> bool:
        residual = arc if arc.capacity else graph[arc.target][arc.reverse_index]
        start, end = residual.start, residual.target
        return (
            labels[start] == labels[end]
            and residual.cost + potential[start] == potential[end]
        )

    selected = frozenset(key for key, arc in candidates.items() if not arc.capacity)
    toggleable = frozenset(key for key, arc in candidates.items() if can_toggle(arc))
    return _Solution(
        selected,
        selected | toggleable,
        selected - toggleable,
        frozenset(key for key, arc in left_arcs.items() if arc.capacity or can_toggle(arc)),
        frozenset(key for key, arc in right_arcs.items() if arc.capacity or can_toggle(arc)),
    )


def _solve(edges: list[tuple[int, int, int]], max_work: int) -> _Solution:
    """Solve simple candidate components. Isolated vertices are implicit."""
    adjacency: dict[tuple[int, int], list[tuple[int, int, int]]] = {}
    for edge in edges:
        a, b, _ = edge
        adjacency.setdefault((0, a), []).append(edge)
        adjacency.setdefault((1, b), []).append(edge)

    visited = set()
    selected, possible, forced, left_unmatched, right_unmatched = (
        set(), set(), set(), set(), set()
    )
    work = 0
    for root in adjacency:
        if root in visited:
            continue
        pending = [root]
        visited.add(root)
        left, right, component_edges = set(), set(), []
        while pending:
            side, key = pending.pop()
            (right if side else left).add(key)
            for edge in adjacency[side, key]:
                a, b, _ = edge
                if not side:
                    component_edges.append(edge)
                neighbor = (0, a) if side else (1, b)
                if neighbor not in visited:
                    visited.add(neighbor)
                    pending.append(neighbor)
        # Bound the cumulative size of residual-network sweeps.
        work += (min(len(left), len(right)) + 1) * (
            len(left) + len(right) + len(component_edges)
        )
        if work > max_work:
            raise ReconciliationLimitError("Matching work budget exceeded")
        solution = _solve_component(left, right, component_edges)
        selected.update(solution.selected)
        possible.update(solution.possible)
        forced.update(solution.forced)
        left_unmatched.update(solution.left_can_be_unmatched)
        right_unmatched.update(solution.right_can_be_unmatched)
    return _Solution(*(frozenset(values) for values in (
        selected, possible, forced, left_unmatched, right_unmatched
    )))
