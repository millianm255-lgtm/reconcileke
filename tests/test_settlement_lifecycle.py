"""Independent lifecycle, storage, recovery and contention checks for migration 5."""

import multiprocessing
import pickle
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier, Event

import pytest

from reconcileke.persistence import (
    DatabaseBusy, OperationConflict, Repository, SchemaError, SettlementAlreadyReversed,
    SplitConfirmationNotFound, SplitEvidenceMismatch, SplitProposalLimitError, SplitProposalNotFound,
    SplitSettlementNotFound, StaleReconciliation, UnsupportedSplitSemantics,
    _proposals, _reconciliation, _settlements, schema,
)
from reconcileke.reconciliation import ReconciliationLimitError
from reconcileke.reconciliation.split import SplitLimits, _BudgetExceeded
from test_durable_reconciliation import add, policy
from test_split_confirmation import WHO, propose


def confirm(repo, op="confirm"):
    return repo.confirm_split_proposal(op, "p", **WHO)


def seed(repo):
    propose(repo, ("c", "third", 0, 1, "posted"))
    confirm(repo)
    return repo.split_confirmation_settlements("confirm")[0]["settlement_id"]


def active(db):
    return set(map(tuple, db.execute("SELECT transaction_id,assignment_id,settlement_id "
                                     "FROM reconciliation_active_reservations")))


def test_inspection_and_identity(tmp_path):
    with Repository(tmp_path / "db") as repo:
        sid = seed(repo)
        info = repo.split_confirmation_details("confirm")
        assert [a["event"] for a in info["audit"]] == ["started", "committed"]
        assert info["confirmation_id"] == confirm(repo).confirmation_id
        assert repo.split_confirmation_details("p") is repo.split_settlement_details(sid + 1) is None
        for method, key, missing, error in [
            (repo.split_confirmation_settlements, "confirm", "p", SplitConfirmationNotFound),
            (repo.split_settlement_members, sid, sid + 1, SplitSettlementNotFound),
        ]:
            with pytest.raises(error):
                method(missing)
            for kw in (dict(after=True), dict(after=-1), dict(after=2**63), dict(limit=0),
                       dict(limit=1001), dict(limit=True), dict(limit=1.0)):
                with pytest.raises(ValueError):
                    method(key, **kw)
            assert method(key, after=2**63 - 1, limit=1000) == []
        for bad in (True, 0, -1, 1.0, 2**63):
            with pytest.raises(ValueError):
                repo.split_settlement_details(bad)
            with pytest.raises(ValueError):
                repo.reverse_split_settlement("undo", bad, **WHO)
        with pytest.raises(SplitProposalNotFound):
            repo.confirm_split_proposal("undo", "absent", **WHO)
        with pytest.raises(SplitSettlementNotFound):
            repo.reverse_split_settlement("undo", sid + 1, **WHO)
        for who in (dict(WHO, actor=" "), dict(WHO, reason="x"*1025), dict(WHO, actor="x\0")):
            with pytest.raises(ValueError):
                repo.reverse_split_settlement("undo", sid, **who)
        members = repo.split_settlement_members(sid)
        members[0]["variant_id"] = -1
        assert repo.split_settlement_members(sid)[0]["variant_id"] == 1
        undo = repo.reverse_split_settlement("undo", sid, **WHO)
        assert repo.split_settlement_details(sid)["reversal"]["reversal_id"] == undo.reversal_id
        with pytest.raises(SettlementAlreadyReversed):
            repo.reverse_split_settlement("new", sid, **WHO)
        for target, who in [(sid + 1, WHO), (sid, dict(WHO, actor="other")), (sid, dict(WHO, reason="other"))]:
            with pytest.raises(OperationConflict):
                repo.reverse_split_settlement("undo", target, **who)
        with pytest.raises(OperationConflict):
            confirm(repo, "undo")
        with pytest.raises(OperationConflict):
            repo.reconcile("confirm", policy())
        assert not confirm(repo, "new").replayed


def test_inspection_snapshot_and_original_ordinals(tmp_path):
    path = tmp_path / "db"
    with Repository(path) as reader, Repository(path) as writer:
        propose(reader, ("a", "x2", 30, 9, "posted"), ("b", "y2", 30, 4, "posted"),
                ("b", "z2", 30, 5, "posted"))
        confirm(reader)
        first, = reader.split_confirmation_settlements("confirm", limit=1)
        second, = reader.split_confirmation_settlements("confirm", after=first["settlement_id"])
        sid = second["settlement_id"]
        assert [r["membership_id"] for r in reader.split_settlement_members(sid, after=4)] == [5, 6]
        # Commit between the lifecycle and provenance reads on another connection.
        triggered = []
        def interleave(sql):
            if "SELECT operation_id,proposal_operation_id" in sql and not triggered:
                triggered.append(writer.reverse_split_settlement("undo", sid, **WHO))
        reader._db.set_trace_callback(interleave)
        view = reader.split_settlement_details(sid)
        reader._db.set_trace_callback(None)
        assert triggered and view["status"] == "active" and view["reversal"] is None
        assert reader.split_settlement_details(sid)["status"] == "reversed"
        assert active(reader._db) == {(i, None, first["settlement_id"]) for i in (1, 2, 3)}


@pytest.mark.parametrize("other", ["pair", "split", "same"])
def test_writer_race(tmp_path, monkeypatch, other):
    path = tmp_path / "db"
    with Repository(path) as repo:
        propose(repo, ("c", "third", 0, 1, "posted"))
    barrier = Barrier(2, timeout=15)

    def checkpoint(stage):
        if stage == "plan_computed":
            barrier.wait()

    monkeypatch.setattr(_reconciliation, "_checkpoint", checkpoint)

    def attempt(kind):
        with Repository(path) as repo:
            try:
                if kind == "pair":
                    return repo.reconcile("pair", policy("b", "c"))
                return confirm(repo, "other" if kind == "split" else "confirm")
            except StaleReconciliation:
                return None

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(attempt, ["original", other]))
    if other == "same":
        assert sorted(r.replayed for r in results) == [False, True]
        assert len({r.confirmation_id for r in results}) == 1
    else:
        assert results.count(None) == 1
    with Repository(path) as repo:
        assert active(repo._db) in ({(2, 1, None), (4, 1, None)}, {(i, None, 1) for i in (1, 2, 3)})
        repo.verify_integrity()


def test_restoration_and_provenance_change(tmp_path, monkeypatch):
    path = tmp_path / "db"
    with Repository(path) as repo, Repository(path) as other:
        propose(repo, ("c", "third", 0, 1, "posted"), ("a", "unmatched", 40, 50, "posted"))
        def change(stage):
            if stage == "plan_computed":
                other._db.execute("UPDATE transaction_variants SET end_line=end_line+1 WHERE id=5")
        with monkeypatch.context() as patch:
            patch.setattr(_reconciliation, "_checkpoint", change)
            with pytest.raises(StaleReconciliation):
                confirm(repo)
        other._db.execute("UPDATE transaction_variants SET end_line=end_line-1 WHERE id=5")
        assert other.reconcile("pair", policy("b", "c")).confirmed_count == 1
        with pytest.raises(StaleReconciliation):
            confirm(repo)
        other.reverse_assignment("undo", 1, **WHO)
        assert confirm(repo).settlement_count == 1
        repo.verify_integrity()


def test_busy_fresh_retry(tmp_path):
    path = tmp_path / "db"
    with Repository(path) as locker, Repository(path, timeout=0) as repo:
        propose(repo)
        locker._db.execute("BEGIN IMMEDIATE")
        with pytest.raises(DatabaseBusy):
            confirm(repo)
        locker._db.rollback()
        assert not confirm(repo).replayed
        locker._db.execute("BEGIN IMMEDIATE")
        assert confirm(repo).replayed


def _child(path, reverse, stage, ready):
    def pause(at):
        if at == stage:
            ready.set()
            Event().wait(60)
    _reconciliation._checkpoint = pause
    with Repository(path) as repo:
        if reverse:
            repo.reverse_split_settlement("undo", 1, **WHO)
        else:
            confirm(repo)


@pytest.mark.parametrize("reverse,stage", [
    (False, "settlement_acquired"), (True, "reversal_recorded"),
    (False, "before_commit"), (True, "before_commit"),
    (False, "after_commit"), (True, "after_commit"),
])
def test_kill_and_reopen(tmp_path, reverse, stage):
    path = tmp_path / "db"
    with Repository(path) as repo:
        propose(repo, ("a", "x2", 30, 9, "posted"), ("b", "y2", 30, 4, "posted"),
                ("b", "z2", 30, 5, "posted"))
        if reverse:
            confirm(repo)
    ctx = multiprocessing.get_context("spawn")
    ready = ctx.Event()
    proc = ctx.Process(target=_child, args=(path, reverse, stage, ready))
    proc.start()
    try:
        assert ready.wait(20)
    finally:
        proc.kill()
        proc.join(10)
    assert proc.exitcode < 0
    committed = stage == "after_commit"
    with Repository(path) as repo:
        repo.verify_integrity()
        expected = (3 if committed else 6) if reverse else (6 if committed else 0)
        assert len(active(repo._db)) == expected
        result = repo.reverse_split_settlement("undo", 1, **WHO) if reverse else confirm(repo)
        assert result.replayed is committed
        assert len(active(repo._db)) == (3 if reverse else 6)
        repo.verify_integrity()


def test_reproducibility_boundary(tmp_path, monkeypatch):
    with Repository(tmp_path / "db") as repo:
        real = _proposals.reconcile_splits
        def incomplete(left, right, p, **kw):
            return real(left, right, p, max_group_size=2, limits=kw["limits"])
        with monkeypatch.context() as patch:
            patch.setattr(_proposals, "reconcile_splits", incomplete)
            assert propose(repo).candidate_count == 0
        repo.verify_integrity()
        with pytest.raises(SplitEvidenceMismatch) as error:
            confirm(repo)
        assert isinstance(error.value, SchemaError)
        assert not active(repo._db)
        assert not repo.propose_splits("confirm", policy()).replayed


@pytest.mark.parametrize("field,value,error", [
    ("configuration", """replace(configuration,'["config",1,1','["config",1,2')""", UnsupportedSplitSemantics),
    ("configuration", "'[]'", SchemaError),
    ("evidence_digest", "lower(hex(zeroblob(32)))", SchemaError),
])
def test_bad_evidence(tmp_path, field, value, error):
    with Repository(tmp_path / "db") as repo:
        propose(repo)
        repo._db.execute("DROP TRIGGER split_proposals_no_update")
        repo._db.execute(f"UPDATE split_proposals SET {field}={value}")
        with pytest.raises(error) as exc:
            confirm(repo)
        assert type(exc.value) is error
        assert repo.split_confirmation_details("confirm") is None


def test_frozen_limits_and_exception_round_trip(tmp_path, monkeypatch):
    for resource, ceiling in dict(inputs=10000, groups=25000, members=100000, evidence_bytes=67108864).items():
        _settlements._check(resource, ceiling)
        with pytest.raises(SplitProposalLimitError) as caught:
            _settlements._check(resource, ceiling + 1)
        copy = pickle.loads(pickle.dumps(caught.value))
        assert (copy.resource, copy.ceiling, copy.observed) == (resource, ceiling, ceiling + 1)
    with Repository(tmp_path / "db") as repo:
        propose(repo)
        limits = SplitLimits(max_candidates=30000, max_memberships=120000, max_search_work=431)
        repo.propose_splits("bounded", policy(), limits=limits)
        real = _proposals.reconcile_splits

        def fail(*args, **kw):
            assert kw["limits"] == replace(limits, max_candidates=25000, max_memberships=100000)
            assert not repo._db.in_transaction
            raise _BudgetExceeded("max_search_work", 432)

        monkeypatch.setattr(_proposals, "reconcile_splits", fail)
        with pytest.raises(ReconciliationLimitError) as caught:
            repo.confirm_split_proposal("op", "bounded", **WHO)
        assert pickle.loads(pickle.dumps(caught.value)).observed == 432
        monkeypatch.setattr(_proposals, "reconcile_splits", real)
        assert not repo.confirm_split_proposal("op", "bounded", **WHO).replayed


@pytest.mark.parametrize("same", [True, False])
def test_competing_reversals(tmp_path, same):
    path = tmp_path / "db"
    with Repository(path) as repo:
        sid = seed(repo)
    barrier = Barrier(2, timeout=10)

    def attempt(op):
        with Repository(path) as repo:
            def trace(sql):
                if sql == "BEGIN IMMEDIATE":
                    barrier.wait()
            repo._db.set_trace_callback(trace)
            try:
                return repo.reverse_split_settlement(op, sid, **WHO)
            except SettlementAlreadyReversed:
                return None

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(attempt, ["undo", "undo" if same else "another"]))
    assert not barrier.broken
    if same:
        assert sorted(r.replayed for r in results) == [False, True]
        assert results[0].reversal_id == results[1].reversal_id
    else:
        assert results.count(None) == 1
    with Repository(path) as repo:
        assert not active(repo._db)
        repo.verify_integrity()


def test_no_alternative_enumeration_and_deep_page(tmp_path, monkeypatch):
    from reconcileke.reconciliation import _packing, split

    with Repository(tmp_path / "db") as repo:
        # 2**25 optima followed by 25 forced groups, disjoint exact-time components.
        rows = []
        for i in range(50):
            rows.extend([("a", f"{i:02}", i, 3, "posted"), ("b", f"{i}y", i, 1, "posted"),
                         ("b", f"{i}z", i, 2, "posted")])
            if i < 25:
                rows.append(("b", f"{i}w", i, 2, "posted"))
        add(repo, *rows)
        p = repo.propose_splits("p", policy(tolerance=0))
        assert p.forced_count == 25
        original = _packing._optimal_paths

        def one(paths):
            yield next(original(paths))
            pytest.fail("attempted to enumerate alternatives")

        monkeypatch.setattr(_packing, "_optimal_paths", one)
        monkeypatch.setattr(split, "_optimal_paths", one)
        assert confirm(repo).membership_count == 75
        tail, = repo.split_confirmation_settlements("confirm", after=24, limit=1)
        sid = tail["settlement_id"]
        last = repo.split_settlement_members(sid, after=p.membership_count - 1, limit=1)
        assert [r["membership_id"] for r in last] == [p.membership_count]
