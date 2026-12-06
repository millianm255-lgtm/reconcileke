"""Independent reconciliation audit. Run from the repo root with the test extra."""

import argparse
from hashlib import sha256
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from itertools import product
from multiprocessing import Pool
import os
from random import Random
from resource import RUSAGE_SELF, getrusage
from runpy import run_path
import subprocess
import sys
from time import perf_counter

from reconcileke.reconciliation._matching import _solve

suite = run_path("tests/test_reconciliation.py")
exhaustive = suite["exhaustive"]
reconcile = suite["reconcile"]
row = suite["row"]
LEFT, RIGHT, POLICY = (suite[key] for key in ("LEFT", "RIGHT", "POLICY"))
Limits, LimitError = suite["ReconciliationLimits"], suite["ReconciliationLimitError"]
Status, Direction, Relation = suite["Status"], suite["Direction"], suite["DirectionRelation"]

PAIRS = tuple(product(range(3), repeat=2))


def exhaust_chunk(bounds):
    alternative_count = 0
    for configuration in range(*bounds):
        edges = [
            (a, b, digit - 1)
            for bit, (a, b) in enumerate(PAIRS)
            if (digit := (configuration >> (bit * 2)) & 3)
        ]
        best, optima = exhaustive(3, edges)
        result = _solve(edges, 10_000_000)
        weights = {(a, b): weight for a, b, weight in edges}
        assert result.selected in optima, (configuration, edges, result, optima)
        assert (sum(weights[pair] for pair in result.selected), len(result.selected)) == best
        assert result.possible == frozenset.union(*optima)
        assert result.forced == frozenset.intersection(*optima)
        alternative = len(optima) > 1
        assert bool(result.selected - result.forced) == alternative
        alternative_count += alternative
        for side, can_be_unmatched in enumerate(
            (result.left_can_be_unmatched, result.right_can_be_unmatched)
        ):
            isolated = set(range(3)) - {edge[side] for edge in edges}
            expected = set.union(*(set(range(3)) - {edge[side] for edge in m} for m in optima))
            assert can_be_unmatched | isolated == expected, (configuration, side)
    return bounds[1] - bounds[0], alternative_count


def full_exhaustion(workers):
    start = perf_counter()
    chunks = [(offset, offset + 4096) for offset in range(0, 4**9, 4096)]
    with Pool(workers) as pool:
        results = pool.map(exhaust_chunk, chunks)
    print("exhaustive cases =", sum(count for count, _ in results),
          "multiple optima =", sum(ties for _, ties in results),
          "discrepancies = 0", "workers =", workers, "seconds =", round(perf_counter() - start, 3))


def brute_candidates(left, right, policy):
    evidence = []
    for a, b in product(left, right):
        if a.source != policy.left_source or b.source != policy.right_source:
            continue
        if a.status != Status.POSTED or b.status != Status.POSTED:
            continue
        if a.amount.currency != b.amount.currency or a.amount.amount != b.amount.amount:
            continue
        if (a.direction == b.direction) != (policy.direction == Relation.SAME):
            continue
        gap = abs(a.occurred_at - b.occurred_at)
        if gap <= policy.timestamp_tolerance:
            tick = timedelta(microseconds=1)
            evidence.append((a, b, policy.timestamp_tolerance // tick, -(gap // tick)))
    return set(evidence)


def candidate_audit():
    start = perf_counter()
    rng = Random(314159)
    wrong = type(LEFT)("synthetic.other")
    extreme_amount = "999999999999999999999999999999999999.99"
    zones = [UTC, timezone(timedelta(hours=-11)), timezone(timedelta(hours=14))]

    def compare(left, right, policy):
        result = reconcile(left, right, policy)
        expected = brute_candidates(left, right, policy)
        assert {(c.left, c.right, c.tolerance_contribution, c.timestamp_penalty)
                for c in result.candidates} == expected
        assert len(result.candidates) == len(expected)
        rng.shuffle(left)
        rng.shuffle(right)
        assert reconcile(left, right, policy) == result

    for _ in range(5000):
        feeds = []
        for source in (LEFT, RIGHT):
            feed = []
            for i in range(rng.randrange(9)):
                currency = rng.choice(("KES", "KES", "USD", "UGX"))
                amount = rng.choice(("1", "1", "2", extreme_amount))
                if currency == "UGX" and amount == extreme_amount:
                    amount = "9" * 38
                transaction = row(
                    rng.choice((source, source, source, wrong)),
                    f"{source.identifier}-{i}",
                    time=rng.randrange(-12, 13),
                    currency=currency,
                    amount=amount,
                    status=rng.choice((Status.POSTED,) * 5 + tuple(Status)),
                    direction=rng.choice(tuple(Direction)),
                )
                feed.append(replace(transaction, occurred_at=transaction.occurred_at.astimezone(
                    rng.choice(zones))))
            feeds.append(feed)
        compare(*feeds, replace(POLICY, timestamp_tolerance=rng.choice((
            timedelta(0), timedelta(microseconds=1), timedelta(microseconds=10),
            timedelta(seconds=1), timedelta.max)), direction=rng.choice(tuple(Relation))))

    for tolerance in (0, 1, 10):
        left = [row(LEFT, "a", amount=extreme_amount)]
        right = [
            row(RIGHT, str(offset), time=offset, amount=extreme_amount)
            for offset in range(-tolerance - 1, tolerance + 2)
        ]
        compare(left, right, replace(POLICY, timestamp_tolerance=timedelta(microseconds=tolerance)))
    minimum, maximum = datetime.min.replace(tzinfo=UTC), datetime.max.replace(tzinfo=UTC)
    compare([replace(row(LEFT, "a"), occurred_at=minimum)],
            [replace(row(RIGHT, "a"), occurred_at=maximum)],
            replace(POLICY, timestamp_tolerance=timedelta.max))

    a = row(LEFT, "duplicate")
    for left, right in (([a, a], []), ([a], [a]), ([a, replace(a, status=Status.PENDING)], [])):
        try:
            reconcile(left, right, POLICY)
        except ValueError as exc:
            assert "Duplicate reconciliation identity" in str(exc)
        else:
            raise AssertionError("Duplicate was accepted")
    print("candidate comparisons = 5004; duplicate rejections = 3; discrepancies = 0;",
          "seconds =", round(perf_counter() - start, 3))


def representative(order):
    left = [row(LEFT, key, time=time) for key, time in {
        ("a", 0), ("b", 0), ("c", 1), ("forced", 100), ("isolated", 1000),
    }]
    right = [row(RIGHT, key, time=time) for key, time in {
        ("tie", 0), ("fixed", 103), ("too-far", 2000),
    }]
    if order == "reverse":
        left.reverse()
        right.reverse()
    result = reconcile(left, right, POLICY)
    assert result.has_alternative_optima
    assert any(edge.forced_in_every_optimum for edge in result.candidates)
    assert any(not edge.possible_in_optimum for edge in result.candidates)
    assert any(edge.timestamp_penalty < 0 for edge in result.candidates)
    print(sha256(repr(result).encode()).hexdigest())


def determinism_audit():
    outputs = [
        subprocess.check_output(
            [sys.executable, __file__, "representative", "--order", order],
            env={**os.environ, "PYTHONHASHSEED": seed},
            text=True,
        ).strip()
        for seed, order in product(("1", "42", "999"), ("forward", "reverse"))
    ]
    assert len(set(outputs)) == 1
    print("identical full-result digests across 6 runs:", outputs[0])


def stress(shape):
    start = perf_counter()
    if shape == "dense":
        left = (row(LEFT, str(i)) for i in range(50_000))
        right = (row(RIGHT, str(i)) for i in range(50_000))
        limits = Limits()
        expected = "Candidate limit exceeded"
    elif shape == "preflight":
        left = (row(LEFT, str(i)) for i in range(316))
        right = (row(RIGHT, str(i)) for i in range(316))
        limits = Limits(max_work=1)
        expected = "Matching work budget exceeded"
    elif shape == "ineligible":
        left = (row(LEFT, str(i), amount="1") for i in range(50_000))
        right = (
            row(RIGHT, str(i), amount="2" if i % 2 else "1", time=100)
            for i in range(50_000)
        )
        limits = Limits(max_work=1)
        expected = (0, 0)
    elif shape == "asymmetric":
        left = [row(LEFT, "single")]
        right = (row(RIGHT, str(i)) for i in range(49_999))
        limits = Limits()
        expected = (49_999, 1)
    elif shape == "disconnected":
        left = (row(LEFT, str(i), time=i * 100) for i in range(30_000))
        right = (row(RIGHT, str(i), time=i * 100) for i in range(30_000))
        limits = Limits()
        expected = (30_000, 30_000)
    elif shape == "work":
        left = (row(LEFT, str(i), time=i * 100) for i in range(30_000))
        right = (row(RIGHT, str(i), time=i * 100) for i in range(30_000))
        limits = Limits(max_work=179_999)
        expected = "Matching work budget exceeded"
    else:
        left = (row(LEFT, str(i)) for i in range(100_001))
        right = []
        limits = Limits()
        expected = "Transaction limit exceeded"

    try:
        result = reconcile(left, right, POLICY, limits=limits)
    except LimitError as exc:
        outcome = str(exc)
    else:
        outcome = len(result.candidates), result.objective.match_count
        assert result.has_alternative_optima == (shape == "asymmetric")
    assert outcome == expected
    print(shape, outcome, "seconds =", round(perf_counter() - start, 3),
          "peak MiB =", round(getrusage(RUSAGE_SELF).ru_maxrss / 1024, 2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("exhaustive", "candidates", "dense", "ineligible",
                                         "asymmetric", "disconnected", "work", "input", "preflight",
                                         "determinism", "representative"))
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--order", choices=("forward", "reverse"), default="forward")
    args = parser.parse_args()
    if args.mode == "exhaustive":
        full_exhaustion(args.workers)
    elif args.mode == "candidates":
        candidate_audit()
    elif args.mode == "determinism":
        determinism_audit()
    elif args.mode == "representative":
        representative(args.order)
    else:
        stress(args.mode)
