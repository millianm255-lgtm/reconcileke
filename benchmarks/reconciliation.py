"""Measure reconciliation of synthetic transaction graphs in separate processes."""

import argparse
from datetime import UTC, datetime, timedelta
import resource
from time import perf_counter

from reconcileke import Money, Transaction, TransactionDirection, TransactionSource, TransactionStatus
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy, reconcile


def measure(shape: str, size: int) -> None:
    left_source, right_source = TransactionSource("synthetic.left"), TransactionSource("synthetic.right")
    origin = datetime(2026, 1, 1, tzinfo=UTC)
    spacing = {"dense": 0, "sparse": 1, "disconnected": 3}[shape]
    amount = Money("1.00", "KES")

    def feed(source: TransactionSource) -> list[Transaction]:
        return [
            Transaction(
                source, str(index), amount, origin + timedelta(seconds=index * spacing),
                TransactionDirection.INFLOW, TransactionStatus.POSTED,
            )
            for index in range(size)
        ]

    left, right = feed(left_source), feed(right_source)
    policy = ReconciliationPolicy(
        left_source, right_source, DirectionRelation.SAME, timedelta(seconds=2)
    )
    start = perf_counter()
    result = reconcile(left, right, policy)
    elapsed = perf_counter() - start
    peak_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024  # Linux KiB
    assert result.objective.match_count == size
    assert result.objective.total_score == size * 2_000_000
    assert result.has_alternative_optima == (shape == "dense" and size > 1)
    print(f"{shape:12} {size:6} per side {len(result.candidates):7} edges "
          f"{elapsed:8.4f} s {peak_mib:7.2f} MiB peak RSS")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shape", choices=("sparse", "dense", "disconnected"))
    parser.add_argument("size", type=int, help="transactions per side")
    args = parser.parse_args()
    if args.size < 1:
        parser.error("size must be positive")
    measure(args.shape, args.size)
