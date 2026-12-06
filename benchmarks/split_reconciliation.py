"""Synthetic split-settlement benchmark. Run as a script from the checkout."""

import gc
import platform
import tracemalloc
from collections import defaultdict
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from statistics import median
from time import perf_counter
from unittest.mock import patch

from reconcileke.money import Money
from reconcileke.reconciliation import DirectionRelation, ReconciliationLimitError, ReconciliationPolicy
from reconcileke.reconciliation import _packing, split
from reconcileke.transactions import (
    Transaction, TransactionDirection, TransactionSource, TransactionStatus,
)

LEFT, RIGHT = map(TransactionSource, ("invoices", "payments"))
NOW = datetime(2025, 1, 1, tzinfo=UTC)
POLICY = ReconciliationPolicy(LEFT, RIGHT, DirectionRelation.SAME, timedelta(0))


def rows(source, entries):
    return [
        Transaction(source, str(i), Money(value, "KES"), NOW + timedelta(seconds=stamp),
                    TransactionDirection.INFLOW, TransactionStatus.POSTED)
        for i, (value, stamp) in enumerate(entries)
    ]


def disconnected(count, parts):
    return (rows(LEFT, [(parts, i) for i in range(count)]),
            rows(RIGHT, [(1, i) for i in range(count) for _ in range(parts)]))


def dense(count):
    return (rows(LEFT, [(2, 0)] * count),
            rows(RIGHT, [(1, 0)] * count + [(2, 0)] * count))


def measure(feeds, size, limits, trace=False):
    times = defaultdict(float)
    used = {}
    original_charge = split._Budget.charge

    def timed(name, fn):
        def invoke(*args, **kwargs):
            start = perf_counter()
            try:
                return fn(*args, **kwargs)
            finally:
                times[name] += perf_counter() - start
        return invoke

    def charge(budget, limit, units=1):
        nonlocal used
        used = budget.used
        original_charge(budget, limit, units)

    gc.collect()
    with (patch.object(split, "_generate", timed("candidate", split._generate)),
          patch.object(split, "_pack", timed("packing", split._pack)),
          patch.object(_packing, "_classify", timed("ambiguity", _packing._classify)),
          patch.object(split._Budget, "charge", charge)):
        if trace:
            tracemalloc.start()
        start = perf_counter()
        try:
            result = split.reconcile_splits(*feeds, POLICY, max_group_size=size, limits=limits)
            outcome = f"{len(result.candidates)} groups"
        except ReconciliationLimitError as error:
            outcome = str(error).rsplit(": ", 1)[-1]
        finally:
            times["total"] = perf_counter() - start
            peak = tracemalloc.get_traced_memory()[1] if trace else 0
            if trace:
                tracemalloc.stop()
    times["optimization"] = times["packing"] - times["ambiguity"]
    return times, used.get("max_search_states", 0), peak, outcome


def main():
    default = split.SplitLimits()
    workloads = [
        ("sparse pairs", disconnected(1000, 1), 2, default),
        ("sparse triples", disconnected(400, 2), 3, default),
        ("sparse six-parts", disconnected(150, 6), 7, default),
        ("asymmetric amounts",
         (rows(LEFT, [(10**35, 0)]),
          rows(RIGHT, [(1, 0)] * 998 + [(7, 0), (10**35 - 7, 0)])), 3, default),
        ("dense mixed 5", dense(5), 3, default),
        ("dense mixed 6", dense(6), 3, default),
        ("dense work limit", dense(8), 3, default),
        ("dense state limit", dense(12), 3, replace(default, max_search_states=10_000)),
        ("ambiguity limit", dense(6), 3, replace(default, max_ambiguity_work=100)),
        ("candidate explosion",
         (rows(LEFT, [(8, 0)]), rows(RIGHT, [(1, 0)] * 35)), 9,
         replace(default, max_candidates=2_000)),
    ]
    print(platform.python_version(), platform.platform())
    print("workload | rows | max group | generate ms | optimize ms | ambiguity ms | "
          "total ms | states | peak MiB | outcome")
    for label, feeds, size, limits in workloads:
        runs = [measure(feeds, size, limits) for _ in range(3)]
        _, states, peak, outcome = measure(feeds, size, limits, trace=True)
        times = [1000 * median(run[0][phase] for run in runs)
                 for phase in ("candidate", "optimization", "ambiguity", "total")]
        print(label, sum(map(len, feeds)), size, *(f"{value:.2f}" for value in times),
              states, f"{peak / 2**20:.3f}", outcome, sep=" | ")


if __name__ == "__main__":
    main()
