"""Differential and adversarial checks for exact split settlements."""

import itertools
import os
import random
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import localcontext

import pytest

from reconcileke.money import Currency, Money
from reconcileke.reconciliation import DirectionRelation, ReconciliationLimitError, ReconciliationPolicy
from reconcileke.reconciliation.split import SplitLimits, reconcile_splits
from reconcileke.transactions import (
    Transaction, TransactionDirection, TransactionSource, TransactionStatus,
)

LEFT, RIGHT, OTHER = map(TransactionSource, ("invoices", "payments", "other"))
NOW = datetime(2025, 1, 1, tzinfo=UTC)
POLICY = ReconciliationPolicy(LEFT, RIGHT, DirectionRelation.SAME, timedelta(microseconds=2))


def tx(side, index, units, *, currency=Currency.KES, time=0,
       direction=TransactionDirection.INFLOW, status=TransactionStatus.POSTED):
    return Transaction(
        side, str(index), Money(f"{units}e-{currency.minor_units}", currency),
        NOW + timedelta(microseconds=time), direction, status,
    )


def feeds(left, right):
    return ([tx(LEFT, i, value) for i, value in enumerate(left)],
            [tx(RIGHT, i, value) for i, value in enumerate(right)])


def units(row):
    numerator, denominator = row.amount.amount.as_integer_ratio()
    return numerator * 10 ** row.amount.currency.minor_units // denominator


def group_key(group):
    return group.left, group.right


def objective(value):
    return value.settled_minor_units, value.settled_left_transactions, value.evidence_score


def oracle(left, right, policy, size):
    """Enumerate combinations directly, then include/exclude each resulting group."""
    eligible = {}
    for a, b in itertools.product(range(1, size), repeat=2):
        if min(a, b) != 1 or a + b > size:
            continue
        for lhs, rhs in itertools.product(itertools.combinations(left, a),
                                          itertools.combinations(right, b)):
            if any(row.source != source or row.status != TransactionStatus.POSTED
                   for side, source in ((lhs, policy.left_source), (rhs, policy.right_source))
                   for row in side):
                continue
            currency = lhs[0].amount.currency
            if any(row.amount.currency != currency for row in lhs + rhs):
                continue
            gaps = [abs(x.occurred_at - y.occurred_at) for x, y in itertools.product(lhs, rhs)]
            if (max(gaps) > policy.timestamp_tolerance or any(
                (x.direction == y.direction) != (policy.direction == DirectionRelation.SAME)
                for x, y in itertools.product(lhs, rhs)
            )):
                continue
            amount = sum(map(units, lhs))
            if amount == sum(map(units, rhs)):
                score = (policy.timestamp_tolerance - max(gaps)) // timedelta(microseconds=1)
                key = tuple(sorted(lhs, key=lambda r: r.reference)), tuple(sorted(rhs, key=lambda r: r.reference))
                eligible[key] = amount, a, score

    best_by_currency = {}
    optima_by_currency = []
    for currency in sorted({row.amount.currency for row in (*left, *right)}):
        groups = [key for key in eligible if key[0][0].amount.currency == currency]
        best = (0, 0, 0)
        optima = set()

        def visit(i, used, assignment, score):
            nonlocal best
            if i == len(groups):
                if score > best:
                    best = score
                    optima.clear()
                if score == best:
                    optima.add(frozenset(assignment))
                return
            visit(i + 1, used, assignment, score)
            group = groups[i]
            members = set(group[0] + group[1])
            if members.isdisjoint(used):
                next_score = tuple(x + y for x, y in zip(score, eligible[group]))
                visit(i + 1, used | members, (*assignment, group), next_score)

        visit(0, set(), (), (0, 0, 0))
        best_by_currency[currency] = best
        optima_by_currency.append(optima)
    return eligible, best_by_currency, {
        frozenset().union(*parts) for parts in itertools.product(*optima_by_currency)
    }


def check_oracle(left, right, policy=POLICY, size=4):
    eligible, best, optima = oracle(left, right, policy, size)
    result = reconcile_splits(left, right, policy, max_group_size=size)
    assert {group_key(d.group): objective(d.group.objective) for d in result.candidates} == eligible
    assert {currency: objective(value) for currency, value in result.objectives} == best
    assignments = [frozenset(map(group_key, groups)) for groups in result.optimal_assignments()]
    assert set(assignments) == optima
    assert len(assignments) == len(optima)
    assert assignments[0] == frozenset(map(group_key, result.matches))
    assert result.has_alternative_optima == (len(optima) > 1)
    possible = frozenset().union(*optima)
    forced = frozenset.intersection(*optima)
    for decision in result.candidates:
        key = group_key(decision.group)
        assert decision.possible_in_optimum == (key in possible)
        assert decision.forced_in_every_optimum == (key in forced)
    for decision in result.left + result.right:
        memberships = {
            next((key for key in solution if decision.transaction in key[0] + key[1]), None)
            for solution in optima
        }
        assert decision.possible_group_count == len(memberships - {None})
        assert decision.can_be_unmatched == (None in memberships)
        assert decision.membership_ambiguous == (len(memberships) > 1)
        assert decision.participation_ambiguous == (None in memberships and len(memberships) > 1)
    for groups in assignments:
        all_members = [row for lhs, rhs in groups for row in lhs + rhs]
        assert len(all_members) == len(set(all_members))
        assert all(sum(map(units, lhs)) == sum(map(units, rhs)) for lhs, rhs in groups)
        assert all(len({row.amount.currency for row in lhs + rhs}) == 1 for lhs, rhs in groups)
    return result


def test_seeded_oracle_10000():
    rng = random.Random(73457)
    for case in range(10_000):
        dense = case % 2 == 0
        policy = POLICY if dense else replace(
            POLICY, direction=rng.choice(list(DirectionRelation)),
            timestamp_tolerance=timedelta(microseconds=rng.randrange(5)),
        )
        inputs = [
            [tx(
                source if dense or rng.randrange(10) else OTHER, f"{source.identifier}-{i}",
                rng.randrange(1, 7),
                currency=Currency.KES if dense else rng.choice((Currency.KES, Currency.UGX)),
                time=0 if dense else rng.randrange(-3, 4),
                direction=TransactionDirection.INFLOW if dense else rng.choice(list(TransactionDirection)),
                status=TransactionStatus.POSTED if dense or rng.randrange(5) else TransactionStatus.PENDING,
            ) for i in range(rng.randrange(5))]
            for source in (LEFT, RIGHT)
        ]
        for feed in inputs:
            rng.shuffle(feed)
        check_oracle(*inputs, policy=policy, size=rng.randrange(2, 6))


def test_exhaustive_1600_small_problems():
    sequences = [values for n in range(4) for values in itertools.product(range(1, 4), repeat=n)]
    for left, right in itertools.product(sequences, repeat=2):
        check_oracle(*feeds(left, right))


def test_greedy_counterexample():
    result = check_oracle(*feeds([10_000, 6_000], [6_000, 4_000, 7_000, 3_000]))
    assert objective(dict(result.objectives)[Currency.KES]) == (16_000, 2, 4)
    assert [[units(row) for row in group.right] for group in result.matches] == [[7000, 3000], [6000]]
    assert not result.has_alternative_optima


def test_left_orientation_changes_secondary_priority():
    result = check_oracle(*feeds([1, 1, 2], [2]))
    assert [len(group.left) for group in result.matches] == [2]
    result = check_oracle(*feeds([2], [1, 1, 2]))
    assert {len(groups[0].right) for groups in result.optimal_assignments()} == {1, 2}


def test_forced_participation_and_component_product():
    result = check_oracle(*feeds([2, 2, 11, 11], [2, 2, 11, 11]), size=2)
    assert len(list(result.optimal_assignments())) == 4
    assert all(d.membership_ambiguous and not d.can_be_unmatched for d in result.left + result.right)
    assert not any(d.forced_in_every_optimum for d in result.candidates)


def test_evidence_uses_weakest_link_and_window_is_inclusive():
    left = [tx(LEFT, "a", 10)]
    right = [tx(RIGHT, "a", 4, time=-2), tx(RIGHT, "b", 6, time=2),
             tx(RIGHT, "c", 6, time=3), tx(RIGHT, "d", 10, time=1)]
    result = check_oracle(left, right)
    assert len(result.candidates) == 2
    assert result.matches[0].right == (right[3],)


def test_extreme_precision_asymmetry_and_multiple_currencies():
    maximum = 10**38 - 1
    left, right = feeds([maximum, 1], [maximum - 1, 1, 1])
    left.append(tx(LEFT, "ugx", 4, currency=Currency.UGX))
    right.extend([tx(RIGHT, "ugx", 4, currency=Currency.UGX), tx(RIGHT, "impossible", 3)])
    with localcontext() as context:
        context.prec = 3
        result = check_oracle(left, right)
    assert {c: x.settled_minor_units for c, x in result.objectives} == {
        Currency.KES: maximum + 1, Currency.UGX: 4,
    }


def test_duplicate_identity_including_ineligible_rows():
    left, right = feeds([1], [1])
    with pytest.raises(ValueError, match="Duplicate reconciliation identity"):
        reconcile_splits(left, [*right, replace(left[0], status=TransactionStatus.FAILED)], POLICY)


@pytest.mark.parametrize("limit", [
    "max_transactions", "max_candidate_work", "max_candidates", "max_memberships",
    "max_component_transactions", "max_component_candidates", "max_search_states",
    "max_search_work", "max_ambiguity_work",
])
def test_each_budget_is_enforced(limit):
    with pytest.raises(ReconciliationLimitError, match=limit):
        reconcile_splits(*feeds([2, 2], [1, 1, 2]), POLICY,
                         limits=replace(SplitLimits(), **{limit: 1}))


def test_candidate_explosion_and_group_size_boundary():
    left, right = feeds([8], [1] * 30)
    assert not reconcile_splits(left, right, POLICY, max_group_size=8).candidates
    with pytest.raises(ReconciliationLimitError, match="max_candidates"):
        reconcile_splits(left, right, POLICY, max_group_size=9,
                         limits=replace(SplitLimits(), max_candidates=100))


def test_input_permutation_and_hash_seeds():
    left, right = feeds([2, 2, 3], [1, 1, 2, 3])
    assert reconcile_splits(left, right, POLICY) == reconcile_splits(
        reversed(left), reversed(right), POLICY,
    )
    script = """
import runpy
ns = runpy.run_path('tests/test_split_reconciliation.py')
result = ns['reconcile_splits'](*ns['feeds']([2, 2, 3], [1, 1, 2, 3]), ns['POLICY'])
print(result)
print(list(result.optimal_assignments()))
"""
    outputs = [
        subprocess.check_output([sys.executable, "-c", script], env={**os.environ, "PYTHONHASHSEED": seed})
        for seed in ("1", "317", "random")
    ]
    assert outputs[0] == outputs[1] == outputs[2]


def _independent_choices(count):
    left = [tx(LEFT, i, 2, time=i) for i in range(count)]
    right = [tx(RIGHT, f"{i}-{j}", 2, time=i)
             for i in range(count) for j in range(2)]
    return left, right


def test_alternative_product_is_lazy_repeatable_and_iterative():
    count = 1100
    policy = replace(POLICY, timestamp_tolerance=timedelta(0))
    result = reconcile_splits(*_independent_choices(count), policy, max_group_size=2)
    # There are two eligible choices in each independent component.
    assert len(result.candidates) == 2 * count
    assert all(d.possible_in_optimum and not d.forced_in_every_optimum for d in result.candidates)
    assert all(d.membership_ambiguous and not d.can_be_unmatched for d in result.left)
    assert all(d.participation_ambiguous for d in result.right)

    first = result.optimal_assignments()
    second = result.optimal_assignments()
    assert next(first) == next(second) == result.matches
    assert next(first) == next(second)
    first.close()
    prefix = list(itertools.islice(second, 8))
    second.close()
    assert len(set(prefix)) == len(prefix)
    assert prefix == list(itertools.islice(result.optimal_assignments(), 2, 10))
    for assignment in prefix:
        assert len(assignment) == count
        assert len({row.source_reference for group in assignment for row in group.left + group.right}) == 2 * count
        assert all(sum(map(units, group.left)) == sum(map(units, group.right))
                   for group in assignment)


def test_output_traversal_is_separate_from_proof_budgets():
    count = 7
    policy = replace(POLICY, timestamp_tolerance=timedelta(0))
    limits = replace(SplitLimits(), max_search_work=7 * count, max_ambiguity_work=7 * count)
    inputs = _independent_choices(count)
    result = reconcile_splits(*inputs, policy, max_group_size=2, limits=limits)
    assignments = list(result.optimal_assignments())
    assert len(set(assignments)) == len(assignments) == 2**count
    for field in ("max_search_work", "max_ambiguity_work"):
        with pytest.raises(ReconciliationLimitError, match=field):
            reconcile_splits(*inputs, policy, max_group_size=2,
                             limits=replace(limits, **{field: 7 * count - 1}))


def test_equal_value_branches_can_improve_count_then_evidence_or_tie():
    # The first pair attains the maximum value, but skipping its left row
    # allows a many-to-one group with a better settled-left count.
    count = check_oracle(*feeds([2, 1, 1], [2]))
    assert [len(group.left) for group in count.matches] == [2]
    left = [tx(LEFT, "a", 2)]
    right = [tx(RIGHT, "boundary", 2, time=-2), tx(RIGHT, "exact-a", 2),
             tx(RIGHT, "exact-b", 2)]
    evidence = check_oracle(left, right, size=2)
    assert [d.possible_in_optimum for d in evidence.candidates] == [False, True, True]
    assert len(list(evidence.optimal_assignments())) == 2


def test_mixed_currency_component_product_and_overlapping_orientations():
    left, right = feeds([2, 1, 1, 9, 13], [1, 1, 2, 9])
    left.extend(tx(LEFT, f"u{i}", 2, currency=Currency.UGX) for i in range(2))
    right.extend(tx(RIGHT, f"u{i}", 2, currency=Currency.UGX) for i in range(2))
    result = check_oracle(left, right, policy=replace(POLICY, timestamp_tolerance=timedelta(0)))
    assert any(len(d.group.left) > 1 for d in result.candidates)
    assert any(len(d.group.right) > 1 for d in result.candidates)
    assert len(list(result.optimal_assignments())) == 6
    assert len([d for d in result.candidates if d.forced_in_every_optimum]) == 1
    assert next(d for d in result.left if units(d.transaction) == 13).can_be_unmatched


def test_asymmetric_exact_sums_at_both_timestamp_boundaries():
    maximum = 10**38 - 1
    left = [tx(LEFT, "anchor", maximum), tx(LEFT, "part", 1, time=3)]
    right = [tx(RIGHT, "large", maximum - 1, time=-2),
             tx(RIGHT, "boundary-a", 1, time=-2), tx(RIGHT, "boundary-b", 1, time=2),
             tx(RIGHT, "outside", 1, time=4)]
    right.extend(tx(RIGHT, f"other-{i}", 2) for i in range(10))
    result = check_oracle(left, right, size=3)
    assert len([d for d in result.candidates if len(d.group.right) == 2]) == 2
    assert result.has_alternative_optima


def test_exhaustive_repeated_amount_distributions():
    distributions = [
        values for n in range(6)
        for values in itertools.combinations_with_replacement((1, 2), n)
    ]
    for left, right in itertools.product(distributions, repeat=2):
        check_oracle(*feeds(left, right))
