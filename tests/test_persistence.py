from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, timedelta, timezone
from decimal import Decimal, localcontext
from io import BytesIO
import selectors
import sqlite3
import subprocess
import sys
from threading import Barrier, Event

import pytest

from reconcileke import TransactionSource
from reconcileke.ingestion import BankAdapter, CanonicalAdapter, Mode, MPesaAdapter, Normalization
from reconcileke.persistence import DatabaseBusy, Repository, SchemaError
from reconcileke.persistence import schema


HEADER = b"source,reference,occurred_at,amount,currency,direction,status\n"
NORMAL = Normalization(UTC, "%Y-%m-%d")


def row(ref="A", amount="1.23", status="posted", currency="KES"):
    return f"synthetic,{ref},2026-01-01,{amount},{currency},inflow,{status}\n".encode()


def submit(repo, *rows, namespace="test", adapter=None, **options):
    return repo.import_csv(BytesIO(HEADER + b"".join(rows)), adapter or CanonicalAdapter(NORMAL),
                           namespace=namespace, **options)


@pytest.fixture
def database(tmp_path):
    return tmp_path / "test.sqlite"


def test_exact_round_trip_and_pagination(database):
    maximum = "9" * 36 + ".99"
    with Repository(database) as first:
        result = submit(first, row("β", maximum), row("B", maximum),
                        row("C", "9" * 38, currency="UGX"), row("D", "0.01"))
        assert result.accepted == 4
    with Repository(database) as repo, localcontext() as context:
        context.prec = 2
        page = repo.transactions(limit=1)
        item = page[0]
        assert item.transaction.reference == "β"
        assert item.transaction.amount.amount.as_tuple() == Decimal(maximum).as_tuple()
        assert item.fingerprint == item.transaction.fingerprint
        assert item.location.record_number == 1
        assert item.batch_id == result.batch_id
        other = repo.transactions(after=item.id)
        assert [entry.transaction.reference for entry in other] == ["B", "C", "D"]
        assert repo.transactions(after=other[-1].id) == []
        assert repo.provenance(item.id) == item
        assert repo.provenance(999) is None
        assert repo.totals("KES") == {"inflow": Decimal("1" + "9" * 36 + ".99"),
                                      "outflow": Decimal("0.00")}
        assert repo.totals("UGX")["inflow"] == Decimal("9" * 38)
        for kwargs in ({"limit": 0}, {"limit": 1001}, {"after": -1}, {"after": 2**63}):
            with pytest.raises(ValueError):
                repo.transactions(**kwargs)
        repo.verify_integrity()
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT DISTINCT typeof(amount_units) FROM financial_transactions").fetchall() == [
            ("text",)
        ]


def test_persistent_duplicates_conflicts_and_audit(database):
    with Repository(database) as repo:
        first = submit(repo, row())
        replay = submit(repo, row())
        assert replay.replayed and replay.batch_id == first.batch_id and replay.accepted == 1
        other = submit(repo, row(), row(status="pending"), row(status="pending"),
                       row(amount="1.25"), namespace="different")
        assert (other.accepted, other.duplicates, other.conflicts) == (0, 2, 2)
    with Repository(database) as repo:
        latest = submit(repo, row(amount="1.25"), row(status="pending"))
        assert (latest.accepted, latest.duplicates, latest.conflicts) == (0, 2, 0)
        original = repo.transactions()[0]
        one, two = repo.conflicts(batch_id=other.batch_id)
        assert one.fingerprint == original.fingerprint
        assert two.fingerprint != original.fingerprint
        assert all(item.accepted_id == original.id for item in (one, two))
        assert [one.location.start_line, two.location.start_line] == [3, 5]
        assert repo.provenance(two.id) == two
        assert repo.conflicts(after=one.id, limit=1) == [two]
        assert [item["id"] for item in repo.imports(after=first.batch_id)] == [other.batch_id, latest.batch_id]
        events = repo.audit(batch_id=other.batch_id)
        assert [event["event"] for event in events] == ["started", "completed"]
        assert repo.audit(batch_id=other.batch_id, after=events[0]["id"], limit=1) == events[1:]
        repo.verify_integrity()


def test_fixed_sources_and_changed_interpretation(database):
    data = b"Reference,Date,Debit,Credit,Currency,Status\nA,2026-01-01,,12,KES,posted\n"
    with Repository(database) as repo:
        def run(source, normal=NORMAL, **options):
            return repo.import_csv(BytesIO(data), BankAdapter(normal, TransactionSource(source)),
                                   namespace="feed", **options)

        assert run("bank.one").accepted == 1
        assert run("bank.two").accepted == 1
        assert run("bank.one", mode=Mode.TOLERANT).duplicates == 1
        changed = Normalization(timezone(timedelta(hours=3)), "%Y-%m-%d")
        assert run("bank.one", changed).conflicts == 1
        assert run("bank.one", changed).replayed
        assert len(repo.transactions()) == 2
        repo.verify_integrity()


def test_column_mapping_and_stream_position_change_identity(database):
    payload = HEADER.replace(b"reference", b"ref") + row()
    with Repository(database) as repo:
        stream = BytesIO(b"skip" + payload)
        stream.seek(4)
        first = repo.import_csv(stream, CanonicalAdapter(NORMAL), namespace="feed",
                                column_mapping={"reference": "ref"})
        assert first.accepted == 1
        second = repo.import_csv(BytesIO(payload), CanonicalAdapter(NORMAL), namespace="feed")
        assert second.status == "failed"
        assert repo.rejects(batch_id=second.batch_id)[0]["code"] == "missing_column"


@pytest.mark.parametrize("mode", list(Mode))
def test_rejected_and_conflicting_records(mode, database):
    with Repository(database) as repo:
        original = submit(repo, row())
        failed_or_completed = submit(repo, row("B"), row(amount="2.00"), row("C", "bad"), row("D"), mode=mode)
        rejected = repo.rejects(batch_id=failed_or_completed.batch_id)[0]
        assert rejected["record_number"] == 3 and rejected["code"] == "invalid_amount"
        assert rejected["field"] == "amount"
        if mode is Mode.STRICT:
            assert failed_or_completed.status == "failed"
            assert failed_or_completed.total == failed_or_completed.rejected == 1
            assert [item.batch_id for item in repo.transactions()] == [original.batch_id]
            assert repo.conflicts() == []
        else:
            assert failed_or_completed.status == "completed"
            assert failed_or_completed.total == 4
            assert failed_or_completed.accepted == 2 and failed_or_completed.conflicts == 1
        assert submit(repo, row("B"), row(amount="2.00"), row("C", "bad"), row("D"), mode=mode).replayed
        repo.verify_integrity()


@pytest.mark.parametrize(("bad", "options", "code"), [
    (b'"broken', {}, "malformed_csv"),
    (b"\xff", {}, "invalid_encoding"),
    (b"trailing extra", {"max_input_bytes": len(HEADER + row())}, "input_too_large"),
])
@pytest.mark.parametrize("mode", list(Mode))
def test_fatal_failure_rolls_back_prefix(database, bad, options, code, mode):
    with Repository(database) as repo:
        result = submit(repo, row(), bad, mode=mode, **options)
        assert (result.status, result.total, result.fatal) == ("failed", 0, 1)
        assert repo.transactions() == []
        assert repo.rejects()[0]["code"] == code
        assert [event["event"] for event in repo.audit()] == ["started", "failed"]
        assert submit(repo, row()).accepted == 1
        repo.verify_integrity()


def test_read_error_has_no_durable_identity(database):
    class BrokenStream(BytesIO):
        def read(self, size):
            raise OSError("synthetic input failure")

    with Repository(database) as repo:
        with pytest.raises(OSError, match="synthetic input"):
            repo.import_csv(BrokenStream(), CanonicalAdapter(NORMAL), namespace="test")
        assert repo.imports() == []
        assert repo.audit() == []


@pytest.mark.parametrize("stage", [
    "batch_created", "audit_started", "transaction_inserted", "conflict_inserted",
    "batch_finalized", "audit_terminal", "before_commit",
])
def test_faults_rollback_and_allow_retry(database, stage):
    def fail_here(boundary):
        if boundary == stage:
            raise RuntimeError(stage)

    with Repository(database) as repo:
        first = submit(repo, row())
        with pytest.raises(RuntimeError, match=stage):
            submit(repo, row("B"), row(amount="2.00"), fault=fail_here)
    with Repository(database) as repo:
        repo.verify_integrity()
        assert [item["id"] for item in repo.imports()] == [first.batch_id]
        assert len(repo.transactions()) == 1
        assert len(repo.audit()) == 2
        assert repo.conflicts() == repo.rejects() == []
        retry = submit(repo, row("B"), row(amount="2.00"))
        assert (retry.accepted, retry.conflicts, retry.replayed) == (1, 1, False)
        assert submit(repo, row("B"), row(amount="2.00")).replayed
        repo.verify_integrity()


def test_real_interruption_before_commit(database):
    with Repository(database) as repo:
        submit(repo, row("OLD"))
    code = """
import sys
from datetime import UTC
from reconcileke.ingestion import CanonicalAdapter, Normalization
from reconcileke.persistence import Repository

def stop_at_commit(stage):
    if stage == "before_commit":
        print("before_commit", flush=True)
        sys.stdin.buffer.read(1)

with Repository(sys.argv[1]) as repo, open(sys.argv[2], "rb") as source:
    repo._db.execute("PRAGMA cache_size = 16")
    repo.import_csv(source, CanonicalAdapter(Normalization(UTC, "%Y-%m-%d")),
                    namespace="test", fault=stop_at_commit)
"""
    path = database.parent / "synthetic.csv"
    rows = tuple(row(f"CRASH-{i}") for i in range(2_000))
    path.write_bytes(HEADER + b"".join(rows))
    with subprocess.Popen([sys.executable, "-c", code, str(database), str(path)],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=15), "child did not reach pre-commit hook"
                assert child.stdout.readline() == b"before_commit\n"
            wal = database.with_name(database.name + "-wal")
            assert wal.stat().st_size > 32  # Uncommitted pages reached the WAL.
            child.kill()
            assert child.wait(timeout=15) < 0
        finally:
            if child.poll() is None:
                child.kill()
    with Repository(database) as repo:
        assert [item.transaction.reference for item in repo.transactions()] == ["OLD"]
        assert len(repo.audit()) == 2
        repo.verify_integrity()
        assert submit(repo, *rows).accepted == len(rows)
        assert submit(repo, *rows).replayed
        assert len(repo.transactions(limit=2)) == 2
        assert repo.imports()[-1]["accepted"] == len(rows)
        repo.verify_integrity()


@pytest.mark.parametrize("scenario", ["same_file", "same_transaction", "conflict", "overlap"])
def test_racing_independent_writers(database, scenario):
    with Repository(database):
        pass
    gate = Barrier(2, timeout=10)
    first, second = {
        "same_file": ((row(),), (row(),)),
        "same_transaction": ((row(),), (row(),)),
        "conflict": ((row(),), (row(amount="3.00"),)),
        "overlap": ((row(), row("B")), (row(), row("C"))),
    }[scenario]

    def write(rows, namespace):
        with Repository(database) as repo:
            gate.wait()
            return submit(repo, *rows, namespace=namespace)

    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(write, first, "first"),
                   pool.submit(write, second, "first" if scenario == "same_file" else "second")]
        results = [future.result(timeout=15) for future in futures]
    with Repository(database) as repo:
        assert len(repo.transactions()) == (3 if scenario == "overlap" else 1)
        assert len(repo.conflicts()) == (1 if scenario == "conflict" else 0)
        if scenario == "same_file":
            assert {item.replayed for item in results} == {False, True}
            assert results[0].batch_id == results[1].batch_id
        else:
            assert sum(item.duplicates for item in results) == (scenario != "conflict")
        if scenario == "conflict":
            assert repo.transactions()[0].batch_id == min(item.batch_id for item in results)
        repo.verify_integrity()


def test_reader_during_failed_writer_and_busy_timeout(database):
    paused, release = Event(), Event()

    def fault(stage):
        if stage == "before_commit":
            paused.set()
            assert release.wait(10)
            raise RuntimeError("simulated writer failure")

    def write():
        with Repository(database) as repo:
            return submit(repo, row(amount="2.00"), fault=fault)

    with Repository(database) as repo:
        submit(repo, row("existing"))
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(write)
        try:
            assert paused.wait(10)
            with Repository(database, timeout=0.05) as reader:
                assert [item.transaction.reference for item in reader.transactions()] == ["existing"]
                assert len(reader.imports()) == 1
                with pytest.raises(DatabaseBusy) as busy:
                    submit(reader, row())
                assert busy.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_BUSY
        finally:
            release.set()
        with pytest.raises(RuntimeError, match="simulated writer failure"):
            future.result(timeout=10)
    with Repository(database) as repo:
        assert submit(repo, row()).accepted == 1
        assert repo.conflicts() == []
        repo.verify_integrity()


def test_schema_future_and_missing_objects(database):
    with Repository(database):
        pass
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO schema_history(version) VALUES (99)")
    with pytest.raises(SchemaError, match="newer"):
        Repository(database)
    with sqlite3.connect(database) as db:
        db.execute("DELETE FROM schema_history WHERE version = 99")
        db.execute("DROP INDEX variant_fingerprints")
    with pytest.raises(SchemaError, match="missing or changed"):
        Repository(database)


def test_atomic_failed_migration_and_preservation(database, monkeypatch):
    with Repository(database) as repo:
        submit(repo, row())
    migrations = schema.MIGRATIONS
    addition = "CREATE TABLE new_feature (id INTEGER PRIMARY KEY)"
    broken = schema.Migration((addition, "CREATE TABLE !!!"), {"new_feature": addition})
    monkeypatch.setattr(schema, "MIGRATIONS", (*migrations, broken))
    with pytest.raises(sqlite3.OperationalError):
        Repository(database)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT version FROM schema_history ORDER BY version").fetchall() == [
            (version,) for version in range(1, len(migrations) + 1)
        ]
        assert not db.execute("SELECT name FROM sqlite_schema WHERE name = 'new_feature'").fetchall()
    applied = schema.Migration((addition,), {"new_feature": addition})
    monkeypatch.setattr(schema, "MIGRATIONS", (*migrations, applied))
    for _ in range(2):
        with Repository(database) as repo:
            assert repo.transactions()[0].transaction.reference == "A"
            repo.verify_integrity()
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT version FROM schema_history ORDER BY version").fetchall() == [
            (version,) for version in range(1, len(migrations) + 2)
        ]


def test_unversioned_database_is_refused(database):
    with sqlite3.connect(database) as db:
        db.execute("CREATE TABLE unrelated (value INTEGER)")
    with pytest.raises(SchemaError, match="Unversioned"):
        Repository(database)


def test_sql_constraints_and_fingerprint_tampering(database):
    with Repository(database) as repo:
        submit(repo, row())
    with sqlite3.connect(database) as db:
        db.execute("PRAGMA foreign_keys = ON")
        for statement in [
            "UPDATE transaction_variants SET amount_units = '01'",
            "UPDATE transaction_variants SET amount_units = '1.23'",
            "UPDATE transaction_variants SET batch_id = 999",
            "UPDATE transaction_variants SET accepted_id = id",
            "INSERT INTO source_identities(source, reference) VALUES ('synthetic', 'A')",
            "UPDATE import_statistics SET total = total + 1",
            "DELETE FROM audit_events",
            "UPDATE audit_events SET occurred_at = 'fake'",
            "INSERT OR REPLACE INTO audit_events(batch_id, event) VALUES (1, 'started')",
        ]:
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(statement)
        db.execute("UPDATE transaction_variants SET fingerprint_digest = ?", ("0" * 64,))
    with Repository(database) as repo:
        with pytest.raises(SchemaError, match="Fingerprint mismatch"):
            repo.verify_integrity()


def test_strict_conflict_is_evidence_when_rows_are_valid(database):
    with Repository(database) as repo:
        result = submit(repo, row(), row(status="failed"), row(status="failed"))
        assert (result.status, result.accepted, result.conflicts, result.duplicates) == ("completed", 1, 1, 1)
        repo.verify_integrity()


def test_failed_fatal_discards_earlier_tolerant_evidence(database):
    with Repository(database) as repo:
        original = submit(repo, row())
        result = submit(repo, row("B"), row(amount="3.00"), row("C", "bad"), b'"open',
                        mode=Mode.TOLERANT)
        assert result.status == "failed"
        assert repo.conflicts() == []
        assert [item.batch_id for item in repo.transactions()] == [original.batch_id]
        assert [item["code"] for item in repo.rejects()] == ["malformed_csv"]
        repo.verify_integrity()


def test_oversized_input_hashes_beyond_parse_limit(database):
    with Repository(database) as repo:
        options = {"max_input_bytes": len(HEADER + row())}
        first = submit(repo, row(), b"trailing-1", **options)
        second = submit(repo, row(), b"trailing-2", **options)
        assert first.fatal == second.fatal == 1
        assert first.batch_id != second.batch_id
        assert submit(repo, row(), b"trailing-1", **options).replayed
        repo.verify_integrity()


def test_inconsistent_terminal_accounting_detected(database):
    with Repository(database) as repo:
        submit(repo, row())
    with sqlite3.connect(database) as db:
        db.execute("UPDATE import_statistics SET accepted = 0, total = 0")
    with Repository(database) as repo:
        with pytest.raises(SchemaError, match="Inconsistent import batch"):
            repo.verify_integrity()


def test_import_uses_captured_normalization_for_replay(database):
    original = Normalization(UTC, "%Y-%m-%d", thousands_separator=",")
    changed = Normalization(UTC, "%Y-%m-%d", decimal_separator=",")
    adapter = CanonicalAdapter(original)
    data = HEADER + row(amount='"1,000"')

    class ChangingStream(BytesIO):
        def read(self, size):
            adapter.normalization = changed
            return super().read(size)

    with Repository(database) as repo:
        first = repo.import_csv(ChangingStream(data), adapter, namespace="feed")
        replay = repo.import_csv(BytesIO(data), CanonicalAdapter(original), namespace="feed")
        assert replay.replayed and replay.batch_id == first.batch_id
        assert repo.totals("KES")["inflow"] == Decimal("1000.00")
        reinterpreted = repo.import_csv(BytesIO(data), adapter, namespace="feed")
        assert not reinterpreted.replayed and reinterpreted.conflicts == 1
        assert repo.conflicts()[0].transaction.amount.amount == Decimal("1.00")
        repo.verify_integrity()


@pytest.mark.parametrize("adapter_class", [BankAdapter, MPesaAdapter])
def test_import_uses_captured_source_across_rows(database, adapter_class):
    source = TransactionSource("bank.one")
    adapter = adapter_class(NORMAL, source)
    header = ",".join(adapter.columns.values()).encode() + b"\n"
    data = header + b"A,2026-01-01,,12,KES,posted\n" * 2

    def change_source(stage):
        if stage == "transaction_inserted":
            adapter.default_source = TransactionSource("bank.two")

    def interrupt(stage):
        change_source(stage)
        if stage == "before_commit":
            raise RuntimeError("interrupt before commit")

    with Repository(database) as repo:
        with pytest.raises(RuntimeError, match="interrupt before commit"):
            repo.import_csv(BytesIO(data), adapter, namespace="feed", fault=interrupt)
        assert repo.imports() == repo.transactions() == repo.audit() == []

        adapter.default_source = source
        first = repo.import_csv(BytesIO(data), adapter, namespace="feed", fault=change_source)
        assert (first.accepted, first.duplicates) == (1, 1)
        assert repo.totals("KES")["inflow"] == Decimal("12.00")
        assert [item.transaction.source for item in repo.transactions()] == [source]

        replay = repo.import_csv(BytesIO(data), adapter_class(NORMAL, source), namespace="feed")
        assert replay.replayed and replay.batch_id == first.batch_id
        retry = repo.import_csv(BytesIO(data), adapter, namespace="feed")
        assert (retry.replayed, retry.accepted, retry.duplicates) == (False, 1, 1)
        assert repo.totals("KES")["inflow"] == Decimal("24.00")
        repo.verify_integrity()
