"""Component-local exact set packing and optimal-path classification."""

from collections import defaultdict
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING

from ._matching import ReconciliationLimitError

if TYPE_CHECKING:
    from .split import SplitObjective

# A transition consumes the pivot, optionally by settling a group.
_Transition = tuple[int | None, int]
_Paths = tuple[tuple[int, Mapping[int, tuple[_Transition, ...]]], ...]


@dataclass(slots=True)
class _Packing:
    selected: set[int]
    possible: set[int]
    unmatched: set[int]
    paths: _Paths


def _components(candidates, limits):
    by_vertex = defaultdict(list)
    for index, candidate in enumerate(candidates):
        for vertex in candidate.members:
            by_vertex[vertex].append(index)

    visited = set()
    visited_groups = set()
    for root in by_vertex:
        if root in visited:
            continue
        vertices = [root]
        groups = []
        visited.add(root)
        for vertex in vertices:
            for index in by_vertex[vertex]:
                if index in visited_groups:
                    continue
                if len(groups) == limits.max_component_candidates:
                    raise ReconciliationLimitError(
                        "Split settlement limit exceeded: max_component_candidates")
                groups.append(index)
                visited_groups.add(index)
                for member in candidates[index].members:
                    if member in visited:
                        continue
                    if len(vertices) == limits.max_component_transactions:
                        raise ReconciliationLimitError(
                            "Split settlement limit exceeded: max_component_transactions")
                    vertices.append(member)
                    visited.add(member)
        yield sorted(vertices), sorted(groups)


@dataclass(slots=True)
class _Frame:
    state: int
    left_total: int
    right_total: int
    options: Iterator[_Transition]
    best: "SplitObjective"
    pending: _Transition | None = None


def _component(rows, candidates, vertices, groups, budget, zero):
    positions = {vertex: position for position, vertex in enumerate(vertices)}
    incident = [[] for _ in vertices]
    masks = {}
    for index in groups:
        mask = 0
        for vertex in candidates[index].members:
            position = positions[vertex]
            mask |= 1 << position
            incident[position].append(index)
        masks[index] = mask

    def options(state, work):
        pivot = state & -state
        for index in incident[pivot.bit_length() - 1]:
            budget.charge(work)
            mask = masks[index]
            if state & mask == mask:
                yield index, state ^ mask
        budget.charge(work)
        yield None, state ^ pivot

    start = (1 << len(vertices)) - 1
    left_total = sum(rows[v].units for v in vertices if rows[v].side == 0)
    right_total = sum(rows[v].units for v in vertices if rows[v].side == 1)
    best = {0: zero}
    stack = []

    def enter(state, left, right):
        budget.charge("max_search_states")
        stack.append(_Frame(state, left, right, options(state, "max_search_work"), zero))

    enter(start, left_total, right_total)
    while stack:
        frame = stack[-1]
        if frame.pending is not None:
            index, child = frame.pending
            weight = zero if index is None else candidates[index].objective
            frame.best = max(frame.best, weight + best[child])
            frame.pending = None

        move = next(frame.options, None)
        if move is None:
            best[frame.state] = frame.best
            stack.pop()
            continue
        index, child = move
        weight = zero if index is None else candidates[index].objective
        if child in best:
            frame.best = max(frame.best, weight + best[child])
            continue

        left, right = frame.left_total, frame.right_total
        if index is None:
            pivot = (frame.state & -frame.state).bit_length() - 1
            row = rows[vertices[pivot]]
            if row.side == 0:
                left -= row.units
            else:
                right -= row.units
        else:
            left -= weight.settled_minor_units
            right -= weight.settled_minor_units
        # Every completion must conserve value on both remaining sides.
        if weight.settled_minor_units + min(left, right) < frame.best.settled_minor_units:
            continue
        frame.pending = move
        enter(child, left, right)

    return _classify(start, best, vertices, candidates, options, zero)


def _classify(start, best, vertices, candidates, options, zero):
    paths = {}
    possible = set()
    unmatched = set()
    pending = [start]
    seen = {start}
    while pending:
        state = pending.pop()
        if not state:
            continue
        transitions = []
        for index, child in options(state, "max_ambiguity_work"):
            weight = zero if index is None else candidates[index].objective
            if child not in best or weight + best[child] != best[state]:
                continue
            transitions.append((index, child))
            if index is None:
                unmatched.add(vertices[(state & -state).bit_length() - 1])
            else:
                possible.add(index)
            if child not in seen:
                pending.append(child)
                seen.add(child)
        paths[state] = tuple(transitions)
    return (start, MappingProxyType(paths)), possible, unmatched


def _optimal_paths(paths: _Paths) -> Iterator[tuple[int, ...]]:
    """Iteratively walk the factored DAG with one mutable assignment prefix."""
    def moves(component, state):
        if state:
            return iter(paths[component][1][state])
        return iter(((None, paths[component + 1][0]),))

    if not paths:
        yield ()
        return

    chosen = []
    # The final field says whether reaching this frame added a group.
    stack = [(0, paths[0][0], moves(0, paths[0][0]), False)]
    while stack:
        component, state, options, added = stack[-1]
        move = next(options, None)
        if move is None:
            stack.pop()
            if added:
                chosen.pop()
            continue
        index, child = move
        if index is not None:
            chosen.append(index)
        next_component = component if state else component + 1
        if child == 0 and next_component == len(paths) - 1:
            yield tuple(chosen)
            if index is not None:
                chosen.pop()
        else:
            stack.append((next_component, child, moves(next_component, child), index is not None))


def _pack(rows, candidates, budget, zero):
    paths = []
    possible = set()
    unmatched = set()
    for vertices, groups in _components(candidates, budget.limits):
        path, component_possible, component_unmatched = _component(
            rows, candidates, vertices, groups, budget, zero,
        )
        paths.append(path)
        possible.update(component_possible)
        unmatched.update(component_unmatched)
    paths = tuple(paths)
    return _Packing(set(next(_optimal_paths(paths))), possible, unmatched, paths)
