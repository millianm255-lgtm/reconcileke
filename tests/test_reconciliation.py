from datetime import UTC, datetime, timedelta, timezone
from random import Random

import pytest

from reconcileke import Money, Transaction, TransactionDirection as Direction
from reconcileke import TransactionSource, TransactionStatus as Status
from reconcileke.reconciliation import (
    DirectionRelation,
    Objective,
    ReconciliationLimitError,
    ReconciliationLimits,
    ReconciliationPolicy,
    reconcile,
)
from reconcileke.reconciliation._matching import _solve


def exhaustive(left_size, edges):
    """Visit every feasible partial assignment, including the empty one."""
    by_left = [[] for _ in range(left_size)]
    for left, right, weight in edges:
        by_left[left].append((right, weight))
    best = (-1, -1)
    optima = set()

    def visit(left, occupied, pairs, weight):
        nonlocal best
        if left == left_size:
            objective = weight, len(pairs)
            if objective > best:
                best = objective
                optima.clear()
            if objective == best:
                optima.add(frozenset(pairs))
            return
        visit(left + 1, occupied, pairs, weight)
        for right, score in by_left[left]:
            if right not in occupied:
                visit(left + 1, occupied | {right}, pairs + [(left, right)], weight + score)

    visit(0, set(), [], 0)
    return best, optima


def verify(left_size, right_size, edges, random):
    objective, optima = exhaustive(left_size, edges)
    weights = {(a, b): weight for a, b, weight in edges}
    solution = _solve(edges, 10_000_000)
    pairs = solution.selected
    assert pairs <= weights.keys()
    assert len(pairs) == len({a for a, _ in pairs}) == len({b for _, b in pairs})
    assert (sum(weights[pair] for pair in pairs), len(pairs)) == objective
    assert pairs in optima
    assert solution.possible == frozenset.union(*optima)
    assert solution.forced == frozenset.intersection(*optima)
    assert bool(pairs - solution.forced) == (len(optima) > 1)
    for side, size, reported in (
        (0, left_size, solution.left_can_be_unmatched),
        (1, right_size, solution.right_can_be_unmatched),
    ):
        incident = {pair[side] for pair in weights}
        assert reported | (set(range(size)) - incident) == {
            vertex for vertex in range(size)
            if any(all(pair[side] != vertex for pair in optimum) for optimum in optima)
        }
    reversed_edges = edges[::-1]
    shuffled = edges.copy()
    random.shuffle(shuffled)
    assert solution == _solve(reversed_edges, 10_000_000)
    assert solution == _solve(shuffled, 10_000_000)
    return solution


def test_seeded_differential():
    random = Random(193)
    for _ in range(5_000):
        left_size, right_size = random.randrange(7), random.randrange(7)
        density = random.choice((0, .15, .35, .6, .9, 1))
        weights = random.choice(((0,), (1,), (0, 1, 2), (0, 1, 10, 100, 10**22)))
        edges = [
            (a, b, random.choice(weights))
            for a in range(left_size) for b in range(right_size)
            if random.random() < density
        ]
        verify(left_size, right_size, edges, random)


@pytest.mark.parametrize(("sizes", "edges", "objective"), [
    ((2, 2), [(0, 0, 99), (0, 1, 95), (1, 0, 98)], (193, 2)),
    ((2, 2), [(0, 0, 100), (0, 1, 1), (1, 0, 1)], (100, 1)),
    ((2, 2), [(0, 0, 2), (0, 1, 1), (1, 0, 1)], (2, 2)),
    ((3, 3), [(a, b, 7) for a in range(3) for b in (a, (a + 1) % 3)], (21, 3)),
    ((3, 3), [(a, b, 0) for a in range(3) for b in range(3)], (0, 3)),
    ((1, 400), [(0, b, b % 3) for b in range(400)], (2, 1)),
    ((400, 1), [(a, 0, a % 3) for a in range(400)], (2, 1)),
    ((5, 5), [(0, 0, 9), (1, 1, 0), (1, 2, 0), (3, 4, 1)], (10, 3)),
])
def test_adversarial(sizes, edges, objective):
    assert exhaustive(sizes[0], edges)[0] == objective
    verify(*sizes, edges, Random(0))


LEFT = TransactionSource("synthetic.left")
RIGHT = TransactionSource("synthetic.right")
ORIGIN = datetime(2026, 1, 1, tzinfo=UTC)
POLICY = ReconciliationPolicy(LEFT, RIGHT, DirectionRelation.OPPOSITE, timedelta(microseconds=10))


def row(source, reference, *, time=0, amount="10", currency="KES",
        direction=None, status=Status.POSTED):
    if direction is None:
        direction = Direction.INFLOW if source == LEFT else Direction.OUTFLOW
    return Transaction(
        source, reference, Money(amount, currency), ORIGIN + timedelta(microseconds=time),
        direction, status,
    )


def test_policy_and_evidence():
    left = row(LEFT, "a", amount="123456789012345678901234567890123456.78")
    valid = row(RIGHT, "valid", time=-10, amount=left.amount.amount)
    rows = [
        row(RIGHT, "wrong-currency", amount=left.amount.amount, currency="USD"),
        row(RIGHT, "wrong-amount", amount="123456789012345678901234567890123456.79"),
        row(RIGHT, "wrong-direction", amount=left.amount.amount, direction=Direction.INFLOW),
        row(RIGHT, "too-late", time=11, amount=left.amount.amount),
        row(RIGHT, "too-early", time=-11, amount=left.amount.amount),
        *(row(RIGHT, status.value, amount=left.amount.amount, status=status)
          for status in (Status.PENDING, Status.FAILED, Status.REVERSED)),
        row(TransactionSource("other"), "wrong-source", amount=left.amount.amount),
        valid,
    ]
    result = reconcile([left], rows, POLICY)
    assert result == reconcile([left], reversed(rows), POLICY)
    assert result.objective == Objective(0, 1)
    match, = result.candidates
    assert (match.left, match.right) == (left, valid)
    assert (match.tolerance_contribution, match.timestamp_penalty, match.score) == (10, -10, 0)
    assert match.forced_in_every_optimum
    assert not result.has_alternative_optima
    assert not result.left[0].can_be_unmatched
    reasons = {decision.transaction.reference: decision.reason for decision in result.right}
    assert reasons["wrong-source"] == "unexpected_source"
    assert all(reasons[status] == "not_posted" for status in ("failed", "pending", "reversed"))
    assert reasons["wrong-amount"] == "no_eligible_candidate"


def test_optional_matches_and_alternatives():
    left = [row(LEFT, "a"), row(LEFT, "b"), row(LEFT, "c", time=1), row(LEFT, "d", time=40)]
    right = [row(RIGHT, "a"), row(RIGHT, "d", time=40)]
    result = reconcile(left, right, POLICY)
    assert result == reconcile(reversed(left), reversed(right), POLICY)
    assert result.objective == Objective(20, 2)
    assert result.has_alternative_optima
    assert [decision.ambiguous for decision in result.left] == [True, True, False, False]
    assert [decision.can_be_unmatched for decision in result.left] == [True, True, True, False]
    assert result.left[2].reason == "excluded_in_every_optimum"
    assert result.right[0].ambiguous and not result.right[0].can_be_unmatched
    assert result.matches[-1].forced_in_every_optimum


def test_zero_tolerance_same_direction_and_empty_partition():
    zone = timezone(timedelta(hours=3))
    left = row(LEFT, "a")
    right = Transaction(
        RIGHT, "a", left.amount, ORIGIN.astimezone(zone), left.direction, Status.POSTED,
    )
    policy = ReconciliationPolicy(LEFT, RIGHT, DirectionRelation.SAME, timedelta(0))
    assert reconcile([left], [right], policy).objective == Objective(0, 1)
    assert reconcile([left], [], policy).left[0].can_be_unmatched


@pytest.mark.parametrize("limits", [
    ReconciliationLimits(max_transactions=3),
    ReconciliationLimits(max_candidates=3),
    ReconciliationLimits(max_work=23),
])
def test_budgets_fail_explicitly(limits):
    with pytest.raises(ReconciliationLimitError):
        reconcile(
            [row(LEFT, "a"), row(LEFT, "b")], [row(RIGHT, "a"), row(RIGHT, "b")],
            POLICY, limits=limits,
        )


def test_identity_and_policy_validation():
    original = row(LEFT, "same")
    with pytest.raises(ValueError, match="Duplicate"):
        reconcile([original, row(LEFT, "same", status=Status.FAILED)], [], POLICY)
    with pytest.raises(ValueError, match="Duplicate"):
        reconcile([original], [original], POLICY)
    with pytest.raises(ValueError, match="distinct"):
        ReconciliationPolicy(LEFT, LEFT, DirectionRelation.SAME, timedelta(0))
    with pytest.raises(ValueError, match="nonnegative"):
        ReconciliationPolicy(LEFT, RIGHT, DirectionRelation.SAME, timedelta(microseconds=-1))


def test_transaction_entry_point_beats_greedy():
    policy = ReconciliationPolicy(LEFT, RIGHT, DirectionRelation.OPPOSITE, timedelta(microseconds=7))
    result = reconcile(
        [row(LEFT, "a1"), row(LEFT, "a2", time=3)],
        [row(RIGHT, "b1", time=1), row(RIGHT, "b2", time=-5)],
        policy,
    )
    assert [candidate.score for candidate in result.candidates] == [6, 2, 5]
    assert result.objective == Objective(7, 2)
    assert [(match.left.reference, match.right.reference) for match in result.matches] == [
        ("a1", "b2"), ("a2", "b1"),
    ]


def test_order_is_stable_across_hash_seeds():
    import os
    import subprocess
    import sys

    program = """
from runpy import run_path
api = run_path(__import__('sys').argv[1])
left, right, row = api['LEFT'], api['RIGHT'], api['row']
references = {'a', 'z', 'c', 'Q', 'h', 'A'}
result = api['reconcile'](
    (row(left, ref) for ref in references),
    (row(right, ref) for ref in references),
    api['POLICY'],
)
print(repr(result))
"""
    outputs = [
        subprocess.check_output(
            [sys.executable, "-c", program, __file__],
            env={**os.environ, "PYTHONHASHSEED": seed},
        )
        for seed in ("1", "42", "999")
    ]
    assert outputs[0] == outputs[1] == outputs[2]


def test_residual_network_released_without_cyclic_collection():
    import gc
    import sys

    from reconcileke.reconciliation._matching import _Arc

    if sys.implementation.name != "cpython":
        pytest.skip("This check relies on CPython reference counting")
    gc.collect()
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        existing = sum(isinstance(obj, _Arc) for obj in gc.get_objects())
        _solve([(0, 0, 0)], 6)
        assert sum(isinstance(obj, _Arc) for obj in gc.get_objects()) == existing
    finally:
        if was_enabled:
            gc.enable()
        gc.collect()
