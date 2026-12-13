import selectors
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from threading import Event

import pytest

from reconcileke.persistence import (
    AssignmentAlreadyReversed, AssignmentNotFound, OperationConflict, Repository,
    SchemaError, StaleReconciliation, schema,
)

from test_durable_reconciliation import add, gate, mixed, policy, worker


def seed(repo):
    add(repo, ("a", "left", 0, 1, "posted"), ("b", "right", 0, 1, "posted"),
        ("c", "third", 0, 1, "posted"))
    receipt = repo.reconcile("original", policy())
    assignment = repo.reconciliation_details("original")["assignments"][0]
    return receipt, assignment["id"]


def test_reverse_reassign_and_replay(tmp_path):
    with Repository(tmp_path / "ledger.sqlite") as repo:
        original, assignment = seed(repo)
        before = repo.reconciliation_details("original")
        financial = repo.transactions()
        result = repo.reverse_assignment("undo", assignment, actor=" operator ", reason=" correction ")
        assert (result.assignment_id, result.actor, result.reason, result.replayed) == (
            assignment, "operator", "correction", False,
        )
        assert datetime.fromisoformat(result.occurred_at).tzinfo == timezone.utc
        after = repo.reconciliation_details("original")
        lifecycle, = after.pop("assignment_lifecycle")
        assert before.pop("assignment_lifecycle") == [
            {"assignment_id": assignment, "status": "active", "reversal": None},
        ]
        assert after == before
        assert lifecycle == {
            "assignment_id": assignment, "status": "reversed",
            "reversal": {"id": result.reversal_id, "operation_id": "undo", "actor": "operator",
                         "reason": "correction", "occurred_at": result.occurred_at},
        }
        assert repo.reconcile("later", policy("b", "c")).confirmed_count == 1
        owner = repo.reconciliation_details("later")["assignments"][0]["id"]
        total_changes = repo._db.total_changes
        assert repo.reverse_assignment("undo", assignment, actor="operator", reason="correction") == replace(
            result, replayed=True,
        )
        assert repo.reconcile("original", policy()) == replace(original, replayed=True)
        assert repo._db.total_changes == total_changes
        assert active(repo) == {(2, owner), (3, owner)}
        assert repo.transactions() == financial
        repo.verify_integrity()


def test_shared_operation_identity(tmp_path):
    with Repository(tmp_path / "ledger.sqlite") as repo:
        _, assignment = seed(repo)
        with pytest.raises(OperationConflict):
            repo.reverse_assignment("original", assignment, actor="operator", reason="correction")
        repo.reverse_assignment("undo", assignment, actor="operator", reason="correction")
        with pytest.raises(OperationConflict):
            repo.reconcile("undo", policy())
        with pytest.raises(OperationConflict):
            repo.reverse_assignment("undo", assignment, actor="operator", reason="changed")
        with pytest.raises(OperationConflict):
            repo.reverse_assignment("undo", assignment, actor="changed", reason="correction")
        with pytest.raises(OperationConflict):
            repo.reverse_assignment("undo", assignment + 100, actor="operator", reason="correction")
        with pytest.raises(AssignmentAlreadyReversed):
            undo(repo, "new", assignment)
        with pytest.raises(AssignmentNotFound):
            undo(repo, "new", assignment + 100)
        assert repo.reconcile("new", policy()).confirmed_count == 1


def undo(repo, operation_id, assignment, **kwargs):
    return repo.reverse_assignment(operation_id, assignment, actor="operator", reason="correction", **kwargs)


def pairs(repo, table):
    return {tuple(row) for row in repo._db.execute(
        f"SELECT transaction_id, assignment_id FROM {table}"
    )}


def active(repo):
    return pairs(repo, "reconciliation_active_reservations")


@pytest.mark.parametrize(("field", "value"), [
    ("actor", None), ("actor", "　\t"), ("actor", "x" * 129), ("actor", "a\0b"),
    ("reason", 3), ("reason", ""), ("reason", "x" * 1025), ("reason", "\0"),
    ("assignment_id", True), ("assignment_id", 1.0), ("assignment_id", "1"),
    ("assignment_id", 2**63), ("assignment_id", -2**63 - 1),
    ("operation_id", "\t"), ("operation_id", "x" * 129), ("operation_id", "x\0y"),
])
def test_invalid_requests_leave_namespace_unbound(tmp_path, field, value):
    with Repository(tmp_path / "validation.sqlite") as repo:
        _, assignment = seed(repo)
        request = {"operation_id": "undo", "assignment_id": assignment,
                   "actor": "actor", "reason": "reason"}
        with pytest.raises(ValueError, match=field):
            repo.reverse_assignment(**(request | {field: value}))
        assert repo.reverse_assignment(**request).replayed is False


def test_operation_id_spacing_is_significant(tmp_path):
    with Repository(tmp_path / "spacing.sqlite") as repo:
        _, assignment = seed(repo)
        repo.reconcile(" undo ", policy())
        assert undo(repo, "undo", assignment).operation_id == "undo"
        assert repo.reconcile(" undo ", policy()).replayed


def test_reversal_releases_only_the_target_pair(tmp_path):
    with Repository(tmp_path / "multi-pair.sqlite") as repo:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "right", 0, 1, "posted"),
            ("a", "other-left", 0, 2, "posted"), ("b", "other-right", 0, 2, "posted"))
        assert repo.reconcile("first", policy()).confirmed_count == 2
        target, other = repo.reconciliation_details("first")["assignments"]
        repo.reverse_assignment("undo", target["id"], actor="　" + "a" * 128, reason="r" * 1024 + "\t")
        assert active(repo) == {(other[side], other["id"]) for side in ("left_id", "right_id")}
        assert repo.reconcile("second", policy()).confirmed_count == 1
        repo.verify_integrity()


@pytest.mark.parametrize("same_id", [True, False])
def test_concurrent_reversals(tmp_path, same_id):
    path = tmp_path / "concurrent.sqlite"
    with Repository(path) as reader:
        _, assignment = seed(reader)
        entered, release, competing = Event(), Event(), Event()

        def reverse(op, fault=None, competing_writer=False):
            with Repository(path, timeout=10) as repo:
                if competing_writer:
                    def trace(statement):
                        if statement == "BEGIN IMMEDIATE":
                            competing.set()
                    repo._db.set_trace_callback(trace)
                return undo(repo, op, assignment, fault=fault)

        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(reverse, "first", gate("reversal_recorded", entered, release))
            try:
                assert entered.wait(10)
                second = pool.submit(reverse, "first" if same_id else "second", None, True)
                assert competing.wait(10)
                assert active(reader) == {(1, assignment), (2, assignment)}
                assert reader.reconciliation_details("original")["assignment_lifecycle"][0]["reversal"] is None
            finally:
                release.set()
            result = first.result(timeout=10)
            if same_id:
                assert second.result(timeout=10) == replace(result, replayed=True)
            else:
                with pytest.raises(AssignmentAlreadyReversed):
                    second.result(timeout=10)
                assert reader.reconcile("second", policy()).confirmed_count == 1
        assert reader._db.execute("SELECT count(*) FROM reconciliation_reversals").fetchone()[0] == 1
        reader.verify_integrity()


@pytest.mark.parametrize("release_again", [False, True])
def test_overlapping_feed_plan_validates_current_input(tmp_path, release_again):
    path = tmp_path / "plan.sqlite"
    with Repository(path) as writer:
        add(writer, ("a", "left", 0, 1, "posted"), ("b", "middle", 0, 1, "posted"),
            ("c", "right", 0, 1, "posted"))
        planned, publish = Event(), Event()
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(worker, path, "plan", policy(), gate("plan_computed", planned, publish))
            try:
                assert planned.wait(10)
                assert writer.reconcile("competitor", policy("b", "c")).confirmed_count == 1
                owner = writer.reconciliation_details("competitor")["assignments"][0]["id"]
                if release_again:
                    undo(writer, "release", owner)
                    assert active(writer) == set()
            finally:
                publish.set()
            if release_again:
                assert pending.result(timeout=10).confirmed_count == 1
                owner = writer.reconciliation_details("plan")["assignments"][0]["id"]
                assert active(writer) == {(1, owner), (2, owner)}
            else:
                with pytest.raises(StaleReconciliation):
                    pending.result(timeout=10)
                assert writer.reconciliation_details("plan") is None
                assert active(writer) == {(2, owner), (3, owner)}
        writer.verify_integrity()


@pytest.mark.parametrize("boundary", ["before_commit", "after_commit"])
def test_reversal_callback_failure_and_retry(tmp_path, boundary):
    path = tmp_path / "fault.sqlite"

    def fault(stage):
        if stage == boundary:
            raise RuntimeError(stage)

    with Repository(path) as repo:
        _, assignment = seed(repo)
        with pytest.raises(RuntimeError, match=boundary):
            undo(repo, "undo", assignment, fault=fault)
    with Repository(path) as repo:
        committed = boundary == "after_commit"
        assert active(repo) == (set() if committed else {(1, assignment), (2, assignment)})
        repo.verify_integrity()
        assert undo(repo, "undo", assignment).replayed is committed
        repo.verify_integrity()


@pytest.mark.parametrize("boundary", ["before_commit", "after_commit"])
def test_killed_reversal_writer(tmp_path, boundary):
    path = tmp_path / "killed.sqlite"
    with Repository(path) as repo:
        _, assignment = seed(repo)
    script = """
import sys
from reconcileke.persistence import Repository
def checkpoint(stage):
    if stage == sys.argv[3]:
        print(stage, flush=True)
        sys.stdin.read()
with Repository(sys.argv[1]) as repo:
    repo.reverse_assignment("undo", int(sys.argv[2]), actor="operator", reason="correction", fault=checkpoint)
"""
    with subprocess.Popen([sys.executable, "-c", script, str(path), str(assignment), boundary],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as child:
        try:
            with selectors.DefaultSelector() as monitor:
                monitor.register(child.stdout, selectors.EVENT_READ)
                assert monitor.select(10)
                assert child.stdout.readline().strip() == boundary
        finally:
            if child.poll() is None:
                child.kill()
            assert child.wait(timeout=10) != 0
    with Repository(path) as repo:
        committed = boundary == "after_commit"
        assert active(repo) == (set() if committed else {(1, assignment), (2, assignment)})
        repo.verify_integrity()
        assert undo(repo, "undo", assignment).replayed is committed
        assert active(repo) == set()
        repo.verify_integrity()


@pytest.mark.parametrize("statement", [
    "DELETE FROM reconciliation_participation WHERE transaction_id = 1 AND assignment_id = 1",
    "UPDATE reconciliation_participation SET assignment_id = assignment_id",
    "INSERT OR REPLACE INTO reconciliation_participation VALUES (1, 1)",
    "DELETE FROM reconciliation_active_reservations WHERE transaction_id = 1",
    "UPDATE reconciliation_active_reservations SET assignment_id = assignment_id",
    "INSERT OR REPLACE INTO reconciliation_active_reservations(transaction_id,assignment_id) VALUES (1, 1)",
    "INSERT INTO reconciliation_operations(operation_id,kind,run_id,reversal_id) VALUES ('bad', 'reconciliation', NULL, 1)",
    "INSERT INTO reconciliation_operations(operation_id,kind,run_id,reversal_id) VALUES ('original', 'reversal', NULL, 99)",
    "INSERT OR REPLACE INTO reconciliation_operations(operation_id,kind,run_id,reversal_id) VALUES ('original', 'reconciliation', 1, NULL)",
])
def test_sql_rejects_history_and_projection_bypass(tmp_path, statement):
    with Repository(tmp_path / "sql.sqlite") as repo:
        seed(repo)
        with pytest.raises(sqlite3.IntegrityError):
            repo._db.execute(statement)
        assert active(repo) == {(1, 1), (2, 1)}
        repo.verify_integrity()


@pytest.mark.parametrize("statement", [
    "INSERT INTO reconciliation_active_reservations(transaction_id,assignment_id) VALUES (1, 1)",
    "INSERT OR IGNORE INTO reconciliation_active_reservations(transaction_id,assignment_id) VALUES (1, 1)",
    "UPDATE reconciliation_reversals SET reason = 'changed'",
    "DELETE FROM reconciliation_reversals",
    "INSERT OR REPLACE INTO reconciliation_reversals SELECT * FROM reconciliation_reversals",
    "INSERT INTO reconciliation_operations(operation_id,kind,run_id,reversal_id) VALUES ('wrong-kind', 'reversal', NULL, 1)",
    "INSERT INTO reconciliation_operations(operation_id,kind,run_id,reversal_id) VALUES ('mismatch', 'reconciliation', 1, NULL)",
    "INSERT INTO reconciliation_operations(operation_id,kind,run_id,reversal_id) VALUES ('orphan', 'reconciliation', 99, NULL)",
    "INSERT INTO reconciliation_operations(operation_id,kind,run_id,reversal_id) VALUES ('orphan', 'reversal', NULL, 99)",
    "UPDATE transaction_variants SET status = 'reversed' WHERE id = 1",
    "UPDATE import_batches SET status = 'failed' WHERE id = 1",
    """INSERT OR REPLACE INTO import_batches
       SELECT id, namespace, content_digest, configuration, 'failed', started_at, finished_at
       FROM import_batches WHERE id = 1""",
    """INSERT OR REPLACE INTO transaction_variants (
       id, identity_id, batch_id, record_number, start_line, end_line, accepted_id, amount_units,
       currency, occurred_at, direction, status, fingerprint_version, fingerprint_digest)
       SELECT id, identity_id, batch_id, record_number, start_line, end_line, accepted_id, amount_units,
              currency, occurred_at, direction, 'pending', fingerprint_version, fingerprint_digest
       FROM transaction_variants WHERE id = 1""",
])
def test_sql_rejects_reversed_owner_and_preserves_history(tmp_path, statement):
    with Repository(tmp_path / "sql.sqlite") as repo:
        _, assignment = seed(repo)
        receipt = undo(repo, "undo", assignment)
        with pytest.raises(sqlite3.IntegrityError):
            repo._db.execute(statement)
        assert active(repo) == set()
        assert undo(repo, "undo", assignment) == replace(receipt, replayed=True)
        repo.verify_integrity()


def test_sql_cannot_commit_assignment_with_missing_endpoint(tmp_path):
    with Repository(tmp_path / "missing-endpoint.sqlite") as repo:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "right", 0, 1, "posted"))
        db = repo._db
        db.execute("BEGIN")
        db.execute("""
            INSERT INTO reconciliation_runs (
                id, operation_id, configuration, snapshot_digest, snapshot_ids, snapshot_size,
                objective_score, objective_count, confirmed_count, ambiguous_count
            ) VALUES (1, 'raw', '{}', ?, '[1,2]', 2, '1', 1, 1, 0)
        """, ("0" * 64,))
        db.execute("INSERT INTO reconciliation_assignments VALUES (1, 1, 1, 2, '1')")
        db.execute("INSERT INTO reconciliation_participation VALUES (1, 1)")
        db.execute("INSERT INTO reconciliation_audit(run_id, event) VALUES (1, 'started'), (1, 'committed')")
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.commit()
        db.rollback()
        assert active(repo) == set()
        assert repo.reconciliation_details("raw") is None
        assert repo.reconcile("raw", policy()).confirmed_count == 1
        repo.verify_integrity()


def test_sql_reversal_cannot_claim_a_reconciliation_id(tmp_path):
    with Repository(tmp_path / "collision.sqlite") as repo:
        seed(repo)
        with pytest.raises(sqlite3.IntegrityError):
            repo._db.execute("""
                INSERT OR REPLACE INTO reconciliation_reversals
                (operation_id, assignment_id, actor, reason) VALUES ('original', 1, 'actor', 'reason')
            """)
        assert active(repo) == {(1, 1), (2, 1)}
        undo(repo, "undo", 1)
        with pytest.raises(sqlite3.IntegrityError):
            repo._db.execute("""
                INSERT OR IGNORE INTO reconciliation_runs
                (operation_id, configuration, snapshot_digest, snapshot_ids, snapshot_size,
                 objective_score, objective_count, confirmed_count, ambiguous_count)
                VALUES ('undo', '{}', ?, '[]', 0, '0', 0, 0, 0)
            """, ("0" * 64,))
        repo.verify_integrity()


@pytest.mark.parametrize(("table", "trigger", "predicate", "message"), [
    ("reconciliation_active_reservations", "reconciliation_active_release_guard",
     "transaction_id = 1", "missing active reservation"),
    ("reconciliation_operations", "reconciliation_operations_no_delete",
     "operation_id = 'original'", "missing operation"),
])
def test_integrity_detects_projection_or_registry_drift(tmp_path, table, trigger, predicate, message):
    with Repository(tmp_path / "integrity.sqlite") as repo:
        _, assignment = seed(repo)
        # Simulate file tampering after open, beyond the ordinary SQL guarantees.
        repo._db.execute(f"DROP TRIGGER {trigger}")
        repo._db.execute(f"DELETE FROM {table} WHERE {predicate}")
        with pytest.raises(SchemaError, match=message):
            repo.verify_integrity()
        if table == "reconciliation_active_reservations":
            with pytest.raises(SchemaError, match="Inconsistent reservations"):
                undo(repo, "undo", assignment)
            assert repo._db.execute("SELECT count(*) FROM reconciliation_reversals").fetchone()[0] == 0


def test_lifecycle_state_model(tmp_path):
    with Repository(tmp_path / "model.sqlite") as repo:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "middle", 0, 1, "posted"),
            ("c", "right", 0, 1, "posted"))
        assignments = {}
        reversals = {}
        receipts = {}

        def check():
            historical = {(endpoint, owner) for owner, endpoints in assignments.items()
                          for endpoint in endpoints}
            expected_active = {(endpoint, owner) for endpoint, owner in historical if owner not in reversals}
            assert len({endpoint for endpoint, _ in expected_active}) == len(expected_active)
            assert pairs(repo, "reconciliation_participation") == historical
            assert active(repo) == expected_active
            assert {tuple(row) for row in repo._db.execute(
                "SELECT assignment_id, operation_id FROM reconciliation_reversals"
            )} == set(reversals.items())
            assert {row[0]: row[1] for row in repo._db.execute(
                "SELECT operation_id, kind FROM reconciliation_operations"
            )} == {op: kind for op, (kind, _) in receipts.items()}
            repo.verify_integrity()

        for name, left, right, endpoints in (
            ("one", "a", "b", (1, 2)), ("two", "b", "c", (2, 3)), ("three", "a", "b", (1, 2)),
        ):
            run = repo.reconcile(name, policy(left, right))
            assert run.confirmed_count == 1 and not run.replayed
            owner = len(assignments) + 1
            assignments[owner] = endpoints
            receipts[name] = ("reconciliation", run)
            check()
            for old_owner, old_op in reversals.items():
                old_receipt = receipts[old_op][1]
                assert undo(repo, old_op, old_owner) == replace(old_receipt, replayed=True)
                check()
            reversal_op = f"undo-{name}"
            reversal = undo(repo, reversal_op, owner)
            assert reversal.assignment_id == owner and not reversal.replayed
            reversals[owner] = reversal_op
            receipts[reversal_op] = ("reversal", reversal)
            check()
            assert repo.reconcile(name, policy(left, right)) == replace(receipts[name][1], replayed=True)
            with pytest.raises(AssignmentAlreadyReversed):
                undo(repo, "unused", owner)
            check()


def persisted_evidence(db):
    return {
        table: [tuple(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY 1, 2")]
        for table in (
            "import_batches", "import_statistics", "source_identities", "transaction_variants",
            "rejected_records", "audit_events", "reconciliation_runs", "reconciliation_assignments",
            "reconciliation_participation", "reconciliation_ambiguity",
            "reconciliation_alternatives", "reconciliation_audit",
        )
    }


def make_v2(path, tmp_path, monkeypatch):
    # Generate matching evidence through the public API, then put it in the
    # published v2 schema, whose reconciliation writer predates the registry.
    source = tmp_path / "source.sqlite"
    with Repository(source) as repo:
        mixed(repo)
        original = repo.reconcile("legacy", policy())
        assert original.confirmed_count == 1 and original.ambiguous_count > 0
    with monkeypatch.context() as patch:
        patch.setattr(schema, "MIGRATIONS", schema.MIGRATIONS[:2])
        with Repository(path) as repo:
            mixed(repo)
            db = repo._db
            db.execute("ATTACH DATABASE ? AS evidence", (str(source),))
            db.execute("BEGIN")
            columns = ", ".join(row["name"] for row in db.execute(
                "PRAGMA table_info(reconciliation_runs)"
            ))
            db.execute(f"INSERT INTO reconciliation_runs ({columns}) SELECT {columns} FROM evidence.reconciliation_runs")
            for table in (
                "reconciliation_assignments", "reconciliation_participation", "reconciliation_ambiguity",
                "reconciliation_alternatives",
            ):
                db.execute(f"INSERT INTO {table} SELECT * FROM evidence.{table}")
            db.execute("INSERT INTO reconciliation_audit SELECT * FROM evidence.reconciliation_audit ORDER BY event DESC")
            db.commit()
            evidence = persisted_evidence(db)
            before_schema = schema._schema(db)
            assert db.execute("PRAGMA foreign_key_check").fetchall() == []
    return original, evidence, before_schema


@pytest.mark.parametrize("interrupt", [False, True])
def test_v2_migration_preserves_evidence_and_rolls_back(tmp_path, monkeypatch, interrupt):
    path = tmp_path / "upgrade.sqlite"
    original, evidence, before_schema = make_v2(path, tmp_path, monkeypatch)
    if interrupt:
        migrations = schema.MIGRATIONS
        # Interrupt after rewriting membership, backfilling and installing the guards.
        broken = replace(migrations[2], statements=(*migrations[2].statements, "CREATE TABLE !!!"))
        with monkeypatch.context() as patch:
            patch.setattr(schema, "MIGRATIONS", (*migrations[:2], broken))
            with pytest.raises(sqlite3.OperationalError):
                Repository(path)
        with sqlite3.connect(path) as db:
            assert schema._schema(db) == before_schema
            assert persisted_evidence(db) == evidence
            assert db.execute("SELECT version FROM schema_history ORDER BY version").fetchall() == [(1,), (2,)]
    with Repository(path) as repo:
        assert persisted_evidence(repo._db) == evidence
        assert active(repo) == set(evidence["reconciliation_participation"])
        assert repo.reconcile("legacy", policy()) == replace(original, replayed=True)
        repo.verify_integrity()
        original_assignment = evidence["reconciliation_assignments"][0][0]
        undo(repo, "undo-legacy", original_assignment)
        assert persisted_evidence(repo._db) == evidence
        repo.verify_integrity()
    with Repository(path) as repo:
        assert undo(repo, "undo-legacy", original_assignment).replayed
        repo.verify_integrity()


def test_exact_schema_on_fresh_init_and_reopen(tmp_path):
    path = tmp_path / "fresh.sqlite"
    with Repository(path) as repo:
        assert [row[0] for row in repo._db.execute(
            "SELECT version FROM schema_history ORDER BY version"
        )] == [1, 2, 3, 4, 5]
        repo.verify_integrity()
    with Repository(path) as repo:
        repo.verify_integrity()
        repo._db.execute(schema.V2_OBJECTS["reconciliation_reserve_eligible"])
    with pytest.raises(SchemaError, match="Retired schema objects"):
        Repository(path)
    with sqlite3.connect(path) as db:
        db.execute("DROP TRIGGER reconciliation_reserve_eligible")
        db.execute("DROP TRIGGER reconciliation_active_release_guard")
    with pytest.raises(SchemaError, match="missing or changed"):
        Repository(path)


@pytest.mark.parametrize("table", [
    "reconciliation_operations", "reconciliation_participation", "reconciliation_ambiguity",
    "reconciliation_alternatives", "reconciliation_audit",
])
def test_sql_cannot_replace_history_by_hidden_rowid(tmp_path, table):
    with Repository(tmp_path / "rowid.sqlite") as repo:
        mixed(repo)
        repo.reconcile("op", policy())
        with pytest.raises(sqlite3.OperationalError, match="rowid"):
            repo._db.execute(f"INSERT OR REPLACE INTO {table} SELECT rowid, * FROM {table}")
        repo.verify_integrity()
