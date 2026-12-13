"""Session 10 acceptance cases. Import only published baseline symbols."""

import sqlite3
from dataclasses import replace

import pytest

from reconcileke.persistence import OperationConflict, Repository, StaleReconciliation, _proposals
from reconcileke.reconciliation import split
from test_durable_reconciliation import add, policy


WHO = dict(actor="reviewer", reason="checked ledger")


def propose(repo, *extra):
    add(repo, ("a", "x", 0, 3, "posted"), ("b", "y", 0, 1, "posted"),
        ("b", "z", 0, 2, "posted"), *extra)
    return repo.propose_splits("p", policy())


def evidence(repo):
    return (repo.split_proposal_details("p"), repo.split_proposal_inputs("p"),
            repo.split_proposal_groups("p"), repo.split_proposal_members("p"))


def test_exact_members_and_exclusive_ownership(tmp_path, monkeypatch):
    with Repository(tmp_path / "db") as repo:
        proposal = propose(repo, ("c", "other", 0, 1, "posted"))
        before = evidence(repo)
        assert proposal.forced_count == 1 and len(before[-1]) == 3
        with monkeypatch.context() as patch:
            # Today's publication policy cannot change v1 reproduction.
            for key in _proposals.CAPS:
                patch.setitem(_proposals.CAPS, key, 1)
            receipt = repo.confirm_split_proposal("confirm", "p", **WHO)
        assert (receipt.proposal_id, receipt.proposal_operation_id) == (proposal.proposal_id, "p")
        assert (receipt.settlement_count, receipt.membership_count) == (1, 3)
        settlement, = repo.split_confirmation_settlements("confirm")
        sid = settlement["settlement_id"]
        assert settlement["group_id"] == before[2][0]["group_id"]
        assert settlement["status"] == "active"
        assert "members" not in repo.split_settlement_details(sid)
        first = repo.split_settlement_members(sid, limit=2)
        assert len(first) == 2
        members = first + repo.split_settlement_members(sid, after=first[-1]["membership_id"])
        keys = ("membership_id", "input_id", "variant_id", "side", "position")
        assert [tuple(m[k] for k in keys) for m in members] == [
            tuple(m[k] for k in keys) for m in before[-1]
        ]
        assert repo.propose_splits("remaining", policy()).snapshot_size == 0
        assert repo.reconcile("blocked", policy("b", "c")).confirmed_count == 0
        assert evidence(repo) == before
        repo.verify_integrity()


def test_all_groups_or_none(tmp_path):
    with Repository(tmp_path / "db") as repo:
        p = propose(repo, ("a", "x2", 30, 9, "posted"), ("b", "y2", 30, 4, "posted"),
                    ("b", "z2", 30, 5, "posted"))
        assert p.forced_count == 2 and p.membership_count == 6
        # Fail after more than one group's worth of reservations, in either order.
        repo._db.execute("""
            CREATE TEMP TRIGGER interrupt_confirmation AFTER INSERT ON reconciliation_active_reservations
            WHEN (SELECT count(*) FROM reconciliation_active_reservations) = 4
            BEGIN SELECT RAISE(ABORT, 'fourth reservation'); END
        """)
        with pytest.raises(sqlite3.IntegrityError, match="fourth reservation"):
            repo.confirm_split_proposal("confirm", "p", **WHO)
        assert not repo._db.in_transaction
        assert repo.split_confirmation_details("confirm") is None
        assert not repo._db.execute("SELECT 1 FROM reconciliation_operations WHERE operation_id='confirm'").fetchall()
        assert repo.propose_splits("untouched", policy()).snapshot_size == 6
        repo.verify_integrity()
        repo._db.execute("DROP TRIGGER temp.interrupt_confirmation")
        receipt = repo.confirm_split_proposal("confirm", "p", **WHO)
        assert not receipt.replayed
        assert (receipt.settlement_count, receipt.membership_count) == (2, 6)
        rows = repo.split_confirmation_settlements("confirm")
        assert [r["group_id"] for r in rows] == [1, 2]
        assert repo.propose_splits("remaining", policy()).snapshot_size == 0
        repo.reverse_split_settlement("undo-second", rows[1]["settlement_id"], **WHO)
        assert repo.split_settlement_details(rows[0]["settlement_id"])["status"] == "active"
        assert repo.propose_splits("released", policy()).snapshot_size == 3
        assert {r["variant_id"] for r in repo.split_proposal_inputs("released")} == {
            m["variant_id"] for m in repo.split_proposal_members("p", group_id=2)
        }
        repo.verify_integrity()


def test_ambiguous_zero_is_durable(tmp_path):
    path = tmp_path / "db"
    with Repository(path) as repo:
        p = propose(repo, ("b", "w", 0, 2, "posted"))
        assert p.selected_count == 1 and p.forced_count == 0
        receipt = repo.confirm_split_proposal("empty", "p", **WHO)
        assert (receipt.settlement_count, receipt.membership_count, receipt.replayed) == (0, 0, False)
    with Repository(path) as repo:
        assert repo.confirm_split_proposal("empty", "p", **WHO) == replace(receipt, replayed=True)
        assert repo.split_confirmation_settlements("empty") == []
        assert repo.propose_splits("remaining", policy()).snapshot_size == 4
        repo.verify_integrity()


def test_identity_precedes_lookup_freshness_and_solver(tmp_path, monkeypatch):
    with Repository(tmp_path / "db") as repo:
        p = propose(repo)
        assert repo.propose_splits(" p ", policy()).evidence_digest == p.evidence_digest
        receipt = repo.confirm_split_proposal("confirm", "p", actor=" reviewer ", reason=" checked ledger ")
        assert (receipt.actor, receipt.reason, receipt.replayed) == ("reviewer", "checked ledger", False)
        assert repo.propose_splits("changed", policy()).snapshot_size == 0

        def forbidden(*args, **kwargs):
            pytest.fail("optimizer reached during identity resolution")

        monkeypatch.setattr(split, "_pack", forbidden)
        statements = []
        changes = repo._db.total_changes
        repo._db.set_trace_callback(statements.append)
        try:
            assert repo.confirm_split_proposal("confirm", "p", **WHO) == replace(receipt, replayed=True)
            for target, who in (("absent", WHO), (" p ", WHO), ("p", dict(WHO, actor="other")),
                                ("p", dict(WHO, reason="different"))):
                with pytest.raises(OperationConflict):
                    repo.confirm_split_proposal("confirm", target, **who)
        finally:
            repo._db.set_trace_callback(None)
        assert repo._db.total_changes == changes
        sql = " ".join(statements).lower()
        assert all(name not in sql for name in ("split_proposals", "split_proposal_inputs", "transaction_variants"))


@pytest.mark.parametrize("amount, forced", [(2, 0), (20, 1)], ids=["alternative", "unmatched"])
def test_new_input_makes_free_group_stale(tmp_path, amount, forced):
    with Repository(tmp_path / "db") as repo:
        p = propose(repo)
        add(repo, ("b", "w", 0, amount, "posted"))
        q = repo.propose_splits("q", policy())
        assert (p.forced_count, q.forced_count, q.snapshot_size) == (1, forced, 4)
        assert repo.propose_splits("p", policy()) == replace(p, replayed=True)
        with pytest.raises(StaleReconciliation):
            repo.confirm_split_proposal("confirm", "p", **WHO)
        assert repo.split_confirmation_details("confirm") is None
        assert repo.propose_splits("free", policy()).snapshot_size == 4
        retry = repo.confirm_split_proposal("confirm", "q", **WHO)
        assert not retry.replayed and retry.proposal_id == q.proposal_id
        repo.verify_integrity()


def test_reverse_then_pair_then_retry_old_reversal(tmp_path):
    with Repository(tmp_path / "db") as repo:
        assert propose(repo, ("c", "other", 0, 1, "posted")).forced_count == 1
        repo.confirm_split_proposal("confirm", "p", **WHO)
        sid = repo.split_confirmation_settlements("confirm")[0]["settlement_id"]
        original = repo.split_settlement_members(sid)
        undo = repo.reverse_split_settlement("undo", sid, actor=" reviewer ", reason=" correction ")
        assert (undo.settlement_id, undo.actor, undo.reason, undo.replayed) == (sid, "reviewer", "correction", False)
        assert repo.propose_splits("released", policy()).snapshot_size == 3
        assert repo.reconcile("later", policy("b", "c")).confirmed_count == 1
        changes = repo._db.total_changes
        assert repo.reverse_split_settlement("undo", sid, actor="reviewer", reason="correction") == replace(
            undo, replayed=True)
        assert repo._db.total_changes == changes
        assert repo.propose_splits("still-owned", policy("b", "c")).snapshot_size == 1
        assert repo.reconciliation_details("later")["assignment_lifecycle"][0]["status"] == "active"
        assert repo.split_settlement_details(sid)["status"] == "reversed"
        assert repo.split_settlement_members(sid) == original
        repo.verify_integrity()


def test_reconfirm_restored_group_and_retry_old_reversal(tmp_path):
    with Repository(tmp_path / "db") as repo:
        p = propose(repo)
        before = evidence(repo)
        first = repo.confirm_split_proposal("first", "p", **WHO)
        old, = repo.split_confirmation_settlements("first")
        undo = repo.reverse_split_settlement("undo", old["settlement_id"], **WHO)
        assert repo.propose_splits("restored", policy()).snapshot_digest == p.snapshot_digest
        second = repo.confirm_split_proposal("second", "p", **WHO)
        new, = repo.split_confirmation_settlements("second")
        assert first.confirmation_id != second.confirmation_id
        assert old["group_id"] == new["group_id"]
        assert old["settlement_id"] != new["settlement_id"]
        changes = repo._db.total_changes
        assert repo.confirm_split_proposal("first", "p", **WHO) == replace(first, replayed=True)
        assert repo.reverse_split_settlement("undo", old["settlement_id"], **WHO) == replace(undo, replayed=True)
        assert repo._db.total_changes == changes
        assert repo.split_settlement_details(old["settlement_id"])["status"] == "reversed"
        assert repo.split_settlement_details(new["settlement_id"])["status"] == "active"
        assert repo.propose_splits("remaining", policy()).snapshot_size == 0
        assert evidence(repo) == before
        repo.verify_integrity()
