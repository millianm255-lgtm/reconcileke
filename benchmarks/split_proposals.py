"""Run three isolated timing trials and one separate allocation trace."""

import json
import resource
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import tracemalloc
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter

from reconcileke import TransactionSource
from reconcileke.ingestion import CanonicalAdapter, Normalization
from reconcileke.persistence import Repository
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy


def seed(repo):
    start = datetime(2026, 1, 1)
    with tempfile.TemporaryFile() as stream:
        stream.write(b"source,reference,occurred_at,amount,currency,direction,status\n")
        for i in range(1250):
            at = (start + timedelta(seconds=i)).isoformat()
            for j in range(8):
                source = "a" if j in (0, 7) else "b"
                currency = "USD" if j == 7 else "KES"
                amount = 3 if j == 0 else 1
                ref = f"{i:04}-{j}-" + "界" * 121
                stream.write(f"{source},{ref},{at},{amount},{currency},inflow,posted\n".encode())
        stream.seek(0)
        result = repo.import_csv(stream, CanonicalAdapter(Normalization(UTC, "%Y-%m-%dT%H:%M:%S")),
                                 namespace="synthetic")
        assert result.accepted == 10_000, result


def trial(path, trace):
    policy = ReconciliationPolicy(TransactionSource("a"), TransactionSource("b"), DirectionRelation.SAME,
                                  timedelta(0))
    marks, peaks = {}, {}

    def mark(stage):
        marks[stage] = perf_counter()
        if trace and stage in ("plan_computed", "after_commit"):
            peaks[stage] = tracemalloc.get_traced_memory()[1]
            tracemalloc.reset_peak()

    with Repository(path) as repo:
        seed(repo)
        db = repo._db
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
        before = path.stat().st_size
        if trace:
            tracemalloc.start()
        mark("begin")
        receipt = repo.propose_splits("bench", policy, fault=mark)
        if trace:
            tracemalloc.stop()
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        assert (receipt.snapshot_size, receipt.candidate_count, receipt.membership_count, receipt.selected_count,
                receipt.possible_count, receipt.forced_count) == (10000, 25000, 100000, 1250, 25000, 0)
        assert receipt.objectives[0][1].settled_minor_units == 375000
        wal = Path(str(path) + "-wal").stat().st_size
        pre = path.stat().st_size
        busy, frames, copied = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        assert not busy and frames == copied
        post = path.stat().st_size
        repo.verify_integrity()

    def ms(a, b):
        return round((marks[b] - marks[a]) * 1000, 3)

    return dict(snapshot_ms=ms("begin", "snapshot_acquired"), solve_ms=ms("snapshot_acquired", "solved"),
                prepare_ms=ms("solved", "plan_computed"), writer_wait_ms=ms("plan_computed", "writer_acquired"),
                validation_ms=ms("writer_acquired", "snapshot_validated"),
                publication_ms=ms("snapshot_validated", "before_commit"),
                commit_ms=ms("before_commit", "after_commit"), locked_ms=ms("writer_acquired", "after_commit"),
                bytes=receipt.evidence_bytes, db_growth=pre-before, checkpointed_growth=post-before,
                wal_bytes=wal, wal_frames=frames, maxrss=rss, **peaks)


if __name__ == "__main__":
    if len(sys.argv) > 1:
        with tempfile.TemporaryDirectory() as directory:
            print(json.dumps(trial(Path(directory) / "db", sys.argv[1] == "memory")))
    else:
        print(sys.version, sqlite3.sqlite_version, flush=True)
        results = []
        for mode in ("time", "time", "time", "memory"):
            run = json.loads(subprocess.check_output([sys.executable, __file__, mode]))
            print(mode, run, flush=True)
            if mode == "time":
                results.append(run)
        for key in results[0]:
            values = [r[key] for r in results]
            print(key, "median", statistics.median(values), "max", max(values))
