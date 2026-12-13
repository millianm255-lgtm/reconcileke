"""Time one full-input confirmation per process on a temporary WAL DB."""

import json
import resource
import sqlite3
import sys
import tempfile
import tracemalloc
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from time import perf_counter
from unittest.mock import patch

from reconcileke import TransactionSource
from reconcileke.ingestion import CanonicalAdapter, Normalization
from reconcileke.persistence import Repository, _reconciliation
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy


def seed(repo, ceiling):
    policy = ReconciliationPolicy(TransactionSource("a"), TransactionSource("b"), DirectionRelation.SAME,
                                  timedelta(0))
    if ceiling:
        from split_proposals import seed as seed_ceiling
        seed_ceiling(repo)
        proposal = repo.propose_splits("proposal", policy)
        assert (proposal.candidate_count, proposal.membership_count, proposal.forced_count) == (25000, 100000, 0)
        return proposal
    with tempfile.TemporaryFile() as stream:
        stream.write(b"source,reference,occurred_at,amount,currency,direction,status\n")
        for i in range(2500):
            at = (datetime(2026, 1, 1) + timedelta(seconds=i)).isoformat()
            for j, amount in enumerate((7, 1, 2, 4)):
                feed = "b" if j else "a"
                stream.write(f"{feed},{i}-{j},{at},{amount},KES,inflow,posted\n".encode())
        stream.seek(0)
        result = repo.import_csv(stream, CanonicalAdapter(Normalization(UTC, "%Y-%m-%dT%H:%M:%S")),
                                 namespace="synthetic")
        assert result.accepted == 10_000
    proposal = repo.propose_splits("proposal", policy)
    assert proposal.forced_count == proposal.candidate_count == 2500
    return proposal


def trial(path, mode):
    marks, peaks = {}, {}
    acquired = Event()
    ready = Event()

    def contender():
        with Repository(path) as other:
            ready.set()
            if not acquired.wait(120):
                raise TimeoutError
            start = perf_counter()
            other._db.execute("BEGIN IMMEDIATE")
            waited = perf_counter() - start
            other._db.rollback()
            return round(waited * 1000, 3)

    def mark(stage):
        if stage == "settlement_acquired":
            return
        marks[stage] = perf_counter()
        if stage == "writer_acquired":
            acquired.set()
        if mode == "trace" and stage in ("plan_computed", "after_commit"):
            peaks[stage] = tracemalloc.get_traced_memory()[1]
            tracemalloc.reset_peak()

    with Repository(path) as repo, ThreadPoolExecutor(1) as pool:
        p = seed(repo, mode == "ceiling")
        db = repo._db
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert not db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]
        future = pool.submit(contender) if mode == "contend" else None
        if future and not ready.wait(10):
            raise TimeoutError
        with patch.object(_reconciliation, "_checkpoint", mark):
            if mode == "trace":
                tracemalloc.start()
            mark("start")
            r = repo.confirm_split_proposal("confirm", "proposal", actor="bench", reason="synthetic")
            if mode == "trace":
                tracemalloc.stop()
        assert (r.settlement_count, r.membership_count) == ((0, 0) if mode == "ceiling" else (2500, 10000))
        assert db.execute("SELECT count(*) FROM reconciliation_active_reservations").fetchone()[0] == r.membership_count
        wait = future.result() if future else None
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        repo.verify_integrity()

    def ms(start, end):
        return round(1000 * (marks[end] - marks[start]), 3)

    print(json.dumps(dict(mode=mode, python=sys.version.split()[0], sqlite=sqlite3.sqlite_version,
                          inputs=p.snapshot_size, groups=p.candidate_count, settlements=r.settlement_count,
                          candidate_members=p.membership_count, members=r.membership_count,
                          evidence_bytes=p.evidence_bytes,
                          read_validate_ms=ms("start", "snapshot_acquired"),
                          reproduction_ms=ms("snapshot_acquired", "plan_computed"),
                          acquire_ms=ms("plan_computed", "writer_acquired"),
                          recheck_ms=ms("writer_acquired", "snapshot_validated"),
                          publish_ms=ms("snapshot_validated", "before_commit"),
                          commit_ms=ms("before_commit", "after_commit"),
                          writer_ms=ms("writer_acquired", "after_commit"),
                          contender_wait_ms=wait, rss_kib=rss, python_peak_bytes=peaks)))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        trial(Path(directory) / "db", sys.argv[1] if len(sys.argv) > 1 else "time")
