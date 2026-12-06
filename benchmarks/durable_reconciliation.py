"""Measure synthetic SQLite reconciliation phases with FULL synchronous WAL."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, timedelta
from io import BytesIO
from pathlib import Path
import sqlite3
from statistics import median
from tempfile import TemporaryDirectory
from threading import Barrier
from time import perf_counter_ns

from reconcileke import TransactionSource
from reconcileke.ingestion import CanonicalAdapter, Normalization
from reconcileke.persistence import Repository, StaleReconciliation
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy


POLICY = ReconciliationPolicy(TransactionSource("wallet"), TransactionSource("bank"),
                              DirectionRelation.SAME, timedelta(seconds=5))
ADAPTER = CanonicalAdapter(Normalization(UTC, "%Y-%m-%dT%H:%M:%S"))


def populate(path, pairs, dense):
    rows = ["source,reference,occurred_at,amount,currency,direction,status\n"]
    for i in range(pairs):
        amount = i // 10 + 1 if dense else i + 1
        second = i % 10 if dense else i % 55
        rows.append(f"wallet,W{i},2026-01-01T00:00:{second:02d},{amount},KES,inflow,posted\n")
        rows.append(f"bank,B{i},2026-01-01T00:00:{second + 1:02d},{amount},KES,inflow,posted\n")
    with Repository(path) as repo:
        result = repo.import_csv(BytesIO("".join(rows).encode()), ADAPTER, namespace="benchmark")
        assert result.accepted == 2 * pairs


def measure(path, barrier=None, operation="benchmark"):
    stages = {}
    with Repository(path) as repo:
        def note(stage):
            if stage in ("snapshot_acquired", "matching_started", "matching_finished",
                         "plan_computed", "snapshot_validated", "after_commit"):
                stages[stage] = perf_counter_ns()
                if stage == "plan_computed" and barrier is not None:
                    barrier.wait(timeout=30)
                    stages["begin_write"] = perf_counter_ns()

        start = perf_counter_ns()
        # Trace marks the start of validation SQL after the write lock is acquired.
        def trace(statement):
            if statement.lstrip().startswith("SELECT v.id, v.identity_id") and "plan_computed" in stages:
                stages["validation_start"] = perf_counter_ns()

        repo._db.set_trace_callback(trace)
        try:
            receipt = repo.reconcile(operation, POLICY, fault=note)
        except StaleReconciliation:
            return {"loser_lock_and_validation": (perf_counter_ns() - stages["begin_write"]) / 1e6,
                    "loser_lock_and_lookup": (stages["validation_start"] - stages["begin_write"]) / 1e6}
        finally:
            repo._db.set_trace_callback(None)
        assert receipt.objective_count > 0
        begin_replay = perf_counter_ns()
        assert repo.reconcile(operation, POLICY).replayed
        replay_ms = (perf_counter_ns() - begin_replay) / 1e6
    return {
        "snapshot": (stages["snapshot_acquired"] - start) / 1e6,
        "prepare": (stages["matching_started"] - stages["snapshot_acquired"]) / 1e6,
        "match": (stages["matching_finished"] - stages["matching_started"]) / 1e6,
        "stage_plan": (stages["plan_computed"] - stages["matching_finished"]) / 1e6,
        "lock_and_lookup": (stages["validation_start"] - stages.get("begin_write", stages["plan_computed"])) / 1e6,
        "validate": (stages["snapshot_validated"] - stages["validation_start"]) / 1e6,
        "persist": (stages["after_commit"] - stages["snapshot_validated"]) / 1e6,
        "replay": replay_ms,
    }


def summarize(samples):
    return "  ".join(f"{key}={median(s[key] for s in samples):.3f}" for key in samples[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    print(f"SQLite {sqlite3.sqlite_version}, medians in ms over {args.repeats} fresh databases")
    with TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as directory:
        for pairs, dense in ((1_000, False), (10_000, False), (1_000, True)):
            samples = []
            for i in range(args.repeats):
                path = Path(directory) / f"{pairs}-{dense}-{i}.sqlite"
                populate(path, pairs, dense)
                samples.append(measure(path))
            print(f"{pairs} pairs, {'clustered' if dense else 'sparse'}: {summarize(samples)}")
        winners, losers = [], []
        for i in range(args.repeats):
            path = Path(directory) / f"race-{i}.sqlite"
            populate(path, 1_000, False)
            barrier = Barrier(2)
            # Different operation IDs force the loser to validate instead of replaying.
            with ThreadPoolExecutor(2) as pool:
                submissions = [pool.submit(measure, path, barrier, f"race-{side}") for side in range(2)]
                outcomes = [future.result() for future in submissions]
            winners.extend(outcome for outcome in outcomes if "persist" in outcome)
            losers.extend(outcome for outcome in outcomes if "persist" not in outcome)
        assert len(winners) == len(losers) == args.repeats
        print(f"1,000 pairs, contended winner: {summarize(winners)}")
        print(f"1,000 pairs, contended stale worker: {summarize(losers)}")


if __name__ == "__main__":
    main()
