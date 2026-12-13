"""Direct SQL, independent reconstruction and upgrade tests."""

import sqlite3
from dataclasses import replace

import pytest

from reconcileke.persistence import Repository, SchemaError, schema
from test_durable_reconciliation import policy
from test_settlement_lifecycle import active, confirm, seed
from test_split_confirmation import WHO, propose


def test_unsealed_incomplete_and_ignored_writes(tmp_path):
    with Repository(tmp_path / "db") as repo:
        propose(repo)
        db = repo._db
        db.execute("BEGIN")
        db.execute("""INSERT INTO split_confirmations(operation_id,proposal_id,proposal_operation_id,
                    actor,reason,settlement_count,membership_count) VALUES('raw',1,'p','r','why',1,3)""")
        db.execute("INSERT INTO split_confirmation_audit(confirmation_id,event) VALUES(1,'started')")
        db.execute("INSERT INTO split_settlements VALUES(1,1,1,1)")
        db.execute("INSERT INTO split_settlement_members VALUES(1,1,1),(1,2,2)")
        assert active(db) == {(1, None, 1), (2, None, 1)}
        for mode in ("", "OR IGNORE", "OR REPLACE", "OR FAIL"):
            for statement in (
                "split_confirmation_audit(confirmation_id,event) VALUES(1,'committed')",
                "split_settlement_members VALUES(1,3,1)",
                "split_settlement_members VALUES(1,42,3)",
                "split_settlement_reversals(operation_id,settlement_id,actor,reason) VALUES('u',1,'a','r')",
            ):
                with pytest.raises(sqlite3.IntegrityError):
                    db.execute(f"INSERT {mode} INTO {statement}")
        with pytest.raises(sqlite3.IntegrityError):
            db.commit()
        db.rollback()
        assert not active(db)
        assert repo.split_confirmation_details("raw") is None
        assert not confirm(repo, "raw").replayed
        repo.verify_integrity()


def test_skip_entire_group_and_nonforced(tmp_path):
    with Repository(tmp_path / "db") as repo:
        propose(repo, ("b", "other", 0, 2, "posted"), ("a", "l", 30, 5, "posted"),
                ("b", "r", 30, 5, "posted"))
        groups = repo.split_proposal_groups("p")
        optional = next(g["group_id"] for g in groups if not g["forced_in_every_optimum"])
        db = repo._db
        db.execute("BEGIN")
        db.execute("""INSERT INTO split_confirmations(operation_id,proposal_id,proposal_operation_id,
                    actor,reason,settlement_count,membership_count) VALUES('raw',1,'p','r','why',0,0)""")
        db.execute("INSERT INTO split_confirmation_audit(confirmation_id,event) VALUES(1,'started')")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO split_settlements VALUES(1,1,1,?)", (optional,))
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO split_confirmation_audit(confirmation_id,event) VALUES(1,'committed')")
        db.rollback()
        assert confirm(repo).membership_count == 2
        assert active(db) == {(5, None, 1), (6, None, 1)}
        repo.verify_integrity()


def test_sql_immutability_and_release(tmp_path):
    with Repository(tmp_path / "db") as repo:
        sid = seed(repo)
        db = repo._db
        original = active(db)
        for statement in (
            "DELETE FROM reconciliation_active_reservations WHERE transaction_id=1",
            "UPDATE reconciliation_active_reservations SET settlement_id=NULL,assignment_id=1",
            "INSERT INTO split_settlements VALUES(2,1,1,1)",
            "INSERT INTO split_settlement_members VALUES(1,4,4)",
            "INSERT INTO reconciliation_active_reservations VALUES(4,NULL,NULL)",
            "INSERT INTO reconciliation_active_reservations VALUES(4,1,1)",
            "INSERT OR REPLACE INTO reconciliation_active_reservations VALUES(1,1,NULL)",
            "INSERT OR IGNORE INTO reconciliation_active_reservations VALUES(1,1,NULL)",
            """INSERT OR IGNORE INTO split_settlement_reversals(operation_id,settlement_id,actor,reason)
               VALUES('confirm',1,'r','why')""",
            """INSERT OR REPLACE INTO split_settlement_reversals(operation_id,settlement_id,actor,reason)
               VALUES('p',1,'r','why')""",
        ):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(statement)
            assert active(db) == original
        repo.reverse_split_settlement("undo", sid, **WHO)
        for table in ("split_confirmations", "split_settlements", "split_settlement_members",
                      "split_settlement_reversals", "split_confirmation_audit"):
            columns = ",".join(r["name"] for r in db.execute(f"PRAGMA table_info({table})"))
            key = columns.split(",")[0]
            for statement in (f"DELETE FROM {table}", f"UPDATE {table} SET {key}={key}",
                              f"INSERT OR REPLACE INTO {table} SELECT {columns} FROM {table}"):
                with pytest.raises(sqlite3.IntegrityError):
                    db.execute(statement)
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT OR IGNORE INTO reconciliation_active_reservations VALUES(1,NULL,1)")
        assert not active(db)
        repo.verify_integrity()


@pytest.mark.parametrize("table,field,value", [
    ("import_batches", "status", "failed"),
    ("transaction_variants", "status", "pending"),
    ("transaction_variants", "accepted_id", 2),
])
def test_eligibility_after_release(tmp_path, table, field, value):
    with Repository(tmp_path / "db") as repo:
        sid = seed(repo)
        repo.reverse_split_settlement("undo", sid, **WHO)
        db = repo._db
        row = {r["name"]: None for r in db.execute(f"PRAGMA table_info({table})")}
        row.update(dict(db.execute(f"SELECT {','.join(row)} FROM {table} WHERE id=1").fetchone()))
        row[field] = value
        with pytest.raises(sqlite3.IntegrityError, match="participant"):
            db.execute(f"UPDATE {table} SET {field}=? WHERE id=1", (value,))
        with pytest.raises(sqlite3.IntegrityError, match="participant"):
            db.execute(f"INSERT OR REPLACE INTO {table} VALUES({','.join('?' for _ in row)})", tuple(row.values()))
        repo.verify_integrity()


@pytest.mark.parametrize("damage,reason", [
    ("partial", "missing active reservation"), ("both", "missing member"),
    ("wrong", "missing member"), ("extra", "extra active reservation"),
    ("duplicate", "multiple active owners"), ("registry", "missing operation"),
])
def test_reconstruct_from_evidence(tmp_path, damage, reason):
    # Restore guards after tampering. Each change leaves foreign keys satisfied.
    with Repository(tmp_path / "db") as repo:
        sid = seed(repo)
        db = repo._db
        definitions = schema._schema(db)
        removed = []
        def bypass(trigger):
            removed.append(definitions[trigger])
            db.execute(f"DROP TRIGGER {trigger}")

        if damage in ("partial", "both"):
            bypass("reconciliation_active_release_guard")
            db.execute("DELETE FROM reconciliation_active_reservations WHERE transaction_id=1")
            if damage == "both":
                bypass("split_settlement_members_no_delete")
                db.execute("DELETE FROM split_settlement_members WHERE transaction_id=1")
        elif damage == "wrong":
            bypass("split_settlement_members_no_update")
            db.execute("UPDATE split_settlement_members SET membership_id=99 WHERE transaction_id=1")
        elif damage == "registry":
            bypass("reconciliation_operations_no_delete")
            db.execute("DELETE FROM reconciliation_operations WHERE operation_id='confirm'")
        else:
            repo.reverse_split_settlement("undo", sid, **WHO)
            if damage == "extra":
                bypass("reconciliation_active_validate_insert")
                db.execute("INSERT INTO reconciliation_active_reservations VALUES(1,NULL,1)")
            else:
                confirm(repo, "second")
                bypass("reconciliation_operations_no_delete")
                db.execute("DELETE FROM reconciliation_operations WHERE operation_id='undo'")
                bypass("split_settlement_reversals_no_delete")
                db.execute("DELETE FROM split_settlement_reversals")
        for sql in removed:
            db.execute(sql)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        with pytest.raises(SchemaError, match=reason):
            repo.verify_integrity()


def snapshot(db):
    return {table: sorted(map(tuple, db.execute(f"SELECT * FROM {table}")), key=repr)
            for table, in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}


def test_v4_upgrade_and_rollback(tmp_path, monkeypatch):
    path = tmp_path / "db"
    migrations = schema.MIGRATIONS
    with monkeypatch.context() as patch:
        patch.setattr(schema, "MIGRATIONS", migrations[:4])
        with Repository(path) as repo:
            p = propose(repo, ("c", "third", 0, 1, "posted"))
            first = repo.reconcile("first", policy("b", "c"))
            undo = repo.reverse_assignment("undo", 1, **WHO)
            second = repo.reconcile("second", policy("c", "b"))
            before = snapshot(repo._db)
            definitions = schema._schema(repo._db)

    def interrupt(db):
        migrations[4].validate(db)
        raise RuntimeError("interrupt after validation")

    fifth = migrations[4]
    for broken, error in [
        (replace(fifth, statements=(*fifth.statements[:5], "CREATE TABLE !!!")), sqlite3.OperationalError),
        (replace(fifth, validate=interrupt), RuntimeError),
    ]:
        with monkeypatch.context() as patch:
            patch.setattr(schema, "MIGRATIONS", (*migrations[:4], broken))
            with pytest.raises(error):
                Repository(path)
        with sqlite3.connect(path) as db:
            assert schema._schema(db) == definitions
            assert snapshot(db) == before

    with Repository(path) as repo:
        after = snapshot(repo._db)
        for key, rows in before.items():
            if key == "schema_history":
                assert after[key][:-1] == rows
            elif key in ("reconciliation_operations", "reconciliation_active_reservations"):
                assert after[key] == [(*row, None) if key.endswith("reservations") else (*row, None, None)
                                      for row in rows]
            else:
                assert after[key] == rows
        assert active(repo._db) == {(2, 2, None), (4, 2, None)}
        assert repo.propose_splits("p", policy()) == replace(p, replayed=True)
        assert repo.reconcile("first", policy("b", "c")) == replace(first, replayed=True)
        assert repo.reverse_assignment("undo", 1, **WHO) == replace(undo, replayed=True)
        assert repo.reconcile("second", policy("c", "b")) == replace(second, replayed=True)
        repo.reverse_assignment("again", 2, **WHO)
        assert confirm(repo).membership_count == 3
        repo.verify_integrity()


def test_swapped_kind_with_valid_foreign_keys(tmp_path):
    with Repository(tmp_path / "db") as repo:
        propose(repo, ("c", "third", 0, 1, "posted"))
        repo.reconcile("pair", policy("b", "c"))
        repo.reverse_assignment("undo", 1, **WHO)
        confirm(repo)
        db = repo._db
        guard = schema._schema(db)["reconciliation_active_no_update"]
        db.execute("DROP TRIGGER reconciliation_active_no_update")
        db.execute("""UPDATE reconciliation_active_reservations
            SET assignment_id=1,settlement_id=NULL WHERE transaction_id=2""")
        db.execute(guard)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        with pytest.raises(SchemaError, match="missing active reservation"):
            repo.verify_integrity()
        with pytest.raises(SchemaError, match="ownership"):
            repo.reverse_split_settlement("wrong", 1, **WHO)
        assert len(active(db)) == 3
