"""Durable streaming imports and bounded inspection using SQLite."""

import hashlib
import json
import math
import sqlite3
from collections import Counter
from collections.abc import Callable
from contextlib import contextmanager
from copy import copy
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryFile
from typing import BinaryIO
from zoneinfo import ZoneInfo

from ..ingestion import (
    Adapter, BankAdapter, CanonicalAdapter, Ingestion, Location, Mode, MPesaAdapter, Outcome, Record,
)
from ..money import Currency, Money
from ..transactions import (
    Transaction, TransactionDirection, TransactionFingerprint, TransactionSource, TransactionStatus,
)
from ..reconciliation import ReconciliationLimits, ReconciliationPolicy
from ..reconciliation.split import SplitLimits
from . import _proposals, _reconciliation, _reversal, schema
from ._proposals import SplitProposalLimitError, SplitProposalNotFound, SplitProposalReceipt
from ._reconciliation import OperationConflict, ReconciliationReceipt, StaleReconciliation
from ._reversal import AssignmentAlreadyReversed, AssignmentNotFound, ReversalReceipt
from .schema import SchemaError, migrate
from . import _settlements
from ._settlements import (
    SettlementAlreadyReversed, SplitConfirmationNotFound, SplitConfirmationReceipt, SplitEvidenceMismatch,
    SplitReversalReceipt, SplitSettlementNotFound, UnsupportedSplitSemantics,
)

__all__ = [
    "SettlementAlreadyReversed", "SplitConfirmationNotFound", "SplitConfirmationReceipt", "SplitEvidenceMismatch",
    "SplitReversalReceipt", "SplitSettlementNotFound", "UnsupportedSplitSemantics",
    "SplitProposalLimitError", "SplitProposalNotFound", "SplitProposalReceipt",
    "AssignmentAlreadyReversed", "AssignmentNotFound",
    "DatabaseBusy", "ImportResult", "OperationConflict", "ReconciliationReceipt",
    "Repository", "ReversalReceipt", "SchemaError", "StaleReconciliation", "StoredTransaction",
]

_BUILTIN_ADAPTERS = (CanonicalAdapter, BankAdapter, MPesaAdapter)


class DatabaseBusy(RuntimeError):
    """SQLite could not acquire a required lock within its waiting policy."""


@dataclass(frozen=True, slots=True)
class ImportResult:
    batch_id: int
    status: str
    replayed: bool
    total: int
    accepted: int
    duplicates: int
    conflicts: int
    rejected: int
    fatal: int


@dataclass(frozen=True, slots=True)
class StoredTransaction:
    id: int
    transaction: Transaction
    fingerprint: TransactionFingerprint
    batch_id: int
    location: Location
    accepted_id: int | None


@contextmanager
def _translate_locks():
    try:
        yield
    except sqlite3.OperationalError as exc:
        if (getattr(exc, "sqlite_errorcode", 0) & 0xff) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise DatabaseBusy("SQLite lock unavailable") from exc
        raise


def _configuration(adapter, revision, options):
    kind = type(adapter)
    config = {
        "format_version": 1,
        "adapter": f"{kind.__module__}.{kind.__qualname__}",
        "adapter_revision": revision,
        "columns": dict(adapter.columns),
        "default_source": adapter.default_source.identifier if adapter.default_source else None,
        **options,
    }
    if kind in _BUILTIN_ADAPTERS:
        normal = adapter.normalization
        zone = normal.timezone
        if isinstance(zone, timezone):
            zone_key = ["fixed", str(zone.utcoffset(None))]
        elif isinstance(zone, ZoneInfo):
            zone_key = ["iana", zone.key]
        else:
            zone_key = ["custom", type(zone).__module__, type(zone).__qualname__]
        if not isinstance(zone, timezone) and not revision:
            raise ValueError("configuration_revision is required for timezone rules outside fixed offsets")
        config.update(
            date_format=normal.date_format, timezone=zone_key,
            decimal_separator=normal.decimal_separator, thousands_separator=normal.thousands_separator,
        )
    elif not revision:
        raise ValueError("configuration_revision is required for custom adapters")
    return json.dumps(config, sort_keys=True, separators=(",", ":"))


def _units(transaction):
    return format(transaction.amount.amount, "f").replace(".", "").lstrip("0")


def _decimal(units, currency):
    return Decimal(f"{units}e-{currency.minor_units}")


def _verified_transaction(row):
    currency = Currency(row["currency"])
    transaction = Transaction(
        TransactionSource(row["source"]), row["reference"],
        Money(_decimal(row["amount_units"], currency), currency),
        datetime.fromisoformat(row["occurred_at"]),
        TransactionDirection(row["direction"]), TransactionStatus(row["status"]),
    )
    fingerprint = transaction.fingerprint
    if (fingerprint.version, fingerprint.digest) != (row["fingerprint_version"], row["fingerprint_digest"]):
        raise SchemaError(f"Fingerprint mismatch for variant {row['id']}")
    return transaction, fingerprint


def _stored(row):
    transaction, fingerprint = _verified_transaction(row)
    return StoredTransaction(
        row["id"], transaction, fingerprint, row["batch_id"],
        Location(row["record_number"], row["start_line"], row["end_line"]), row["accepted_id"],
    )


class Repository:
    """One file-backed SQLite connection. Use a separate instance per thread."""

    def __init__(self, path: str | Path, *, timeout: float = 5):
        if not math.isfinite(timeout) or not 0 <= timeout <= 2147483:
            raise ValueError("timeout must be a finite nonnegative SQLite timeout in seconds")
        if sqlite3.sqlite_version_info < (3, 37, 0):
            raise SchemaError("SQLite 3.37 or newer is required for STRICT tables")
        self.path = Path(path).absolute()
        self._db = sqlite3.connect(self.path, timeout=timeout, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        try:
            with _translate_locks():
                self._db.execute("PRAGMA foreign_keys = ON")
                self._db.execute("PRAGMA synchronous = FULL")
                mode = self._db.execute("PRAGMA journal_mode").fetchone()[0]
                if mode != "wal":
                    mode = self._db.execute("PRAGMA journal_mode = WAL").fetchone()[0]
                if mode != "wal":
                    raise SchemaError("SQLite WAL mode is unavailable")
                migrate(self._db)
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        self._db.close()

    def reconcile(
        self, operation_id: str, policy: ReconciliationPolicy, *,
        limits: ReconciliationLimits = ReconciliationLimits(),
        fault: Callable[[str], None] | None = None,
    ) -> ReconciliationReceipt:
        """Confirm forced matches and record ambiguity for the current eligible inputs."""
        with _translate_locks():
            return _reconciliation.execute(
                self._db, _verified_transaction, operation_id, policy, limits,
                fault if fault is not None else _reconciliation._checkpoint,
            )

    def propose_splits(
        self, operation_id: str, policy: ReconciliationPolicy, *, max_group_size: int = 4,
        limits: SplitLimits = SplitLimits(), fault: Callable[[str], None] | None = None,
    ) -> SplitProposalReceipt:
        """Publish immutable split evidence without claiming any transactions."""
        with _translate_locks():
            return _proposals.execute(self._db, _verified_transaction, operation_id, policy, max_group_size,
                                      limits, fault if fault is not None else _reconciliation._checkpoint, SchemaError)

    def confirm_split_proposal(self, operation_id: str, proposal_operation_id: str, *,
                               actor: str, reason: str) -> SplitConfirmationReceipt:
        """Reproduce a sealed proposal and acquire all its forced settlements atomically."""
        with _translate_locks():
            return _settlements.confirm(self._db, _verified_transaction, operation_id, proposal_operation_id,
                                        actor, reason)

    def reverse_split_settlement(self, operation_id: str, settlement_id: int, *,
                                 actor: str, reason: str) -> SplitReversalReceipt:
        """Release every member of one confirmed settlement."""
        with _translate_locks():
            return _settlements.reverse(self._db, operation_id, settlement_id, actor, reason)

    def split_confirmation_details(self, operation_id: str) -> dict | None:
        with _translate_locks(), _reconciliation._transaction(self._db, "BEGIN"):
            return _settlements.confirmation_details(self._db, operation_id)

    def split_confirmation_settlements(self, operation_id: str, *, after=0, limit=100) -> list[dict]:
        with _translate_locks(), _reconciliation._transaction(self._db, "BEGIN"):
            return _settlements.settlements(self._db, operation_id, after, limit)

    def split_settlement_details(self, settlement_id: int) -> dict | None:
        with _translate_locks(), _reconciliation._transaction(self._db, "BEGIN"):
            return _settlements.settlement_details(self._db, settlement_id)

    def split_settlement_members(self, settlement_id: int, *, after=0, limit=100) -> list[dict]:
        with _translate_locks(), _reconciliation._transaction(self._db, "BEGIN"):
            return _settlements.members(self._db, settlement_id, after, limit)

    def split_proposal_details(self, operation_id: str) -> dict | None:
        """Inspect the original receipt, configuration and audit, if any."""
        with _translate_locks():
            return _proposals.details(self._db, operation_id)

    def split_proposal_inputs(self, operation_id: str, *, after=0, limit=100) -> list[dict]:
        with _translate_locks():
            return _proposals.page(self._db, operation_id, "inputs", after, limit)

    def split_proposal_groups(self, operation_id: str, *, after=0, limit=100) -> list[dict]:
        with _translate_locks():
            return _proposals.page(self._db, operation_id, "groups", after, limit)

    def split_proposal_members(self, operation_id: str, *, group_id=None, after=0, limit=100) -> list[dict]:
        with _translate_locks():
            return _proposals.page(self._db, operation_id, "members", after, limit, group_id)

    def reconciliation_details(self, operation_id: str) -> dict | None:
        """Inspect one committed run, its evidence, and its assignment lifecycle."""
        db = self._db
        with _translate_locks(), _reconciliation._transaction(db, "BEGIN"):
            run = db.execute(
                """SELECT id, operation_id, configuration, snapshot_digest, snapshot_ids, snapshot_size,
                       objective_score, objective_count, confirmed_count, ambiguous_count, created_at
                FROM reconciliation_runs WHERE operation_id = ?""", (operation_id,),
            ).fetchone()
            if run is None:
                return None
            details = dict(run)
            for key, table, order in (
                ("assignments", "reconciliation_assignments", "id"),
                ("ambiguity", "reconciliation_ambiguity", "transaction_id"),
                ("alternatives", "reconciliation_alternatives", "left_id, right_id"),
                ("audit", "reconciliation_audit", "event DESC"),
            ):
                details[key] = [dict(row) for row in db.execute(
                    f"SELECT * FROM {table} WHERE run_id = ? ORDER BY {order}", (run["id"],),
                )]
            details["assignment_lifecycle"] = _reversal.details(db, run["id"])
            return details

    def reverse_assignment(
        self, operation_id: str, assignment_id: int, *, actor: str, reason: str,
        fault: Callable[[str], None] | None = None,
    ) -> ReversalReceipt:
        """Release both reservations of one assignment and record caller provenance."""
        with _translate_locks():
            return _reversal.execute(
                self._db, operation_id, assignment_id, actor, reason,
                fault if fault is not None else _reconciliation._checkpoint, SchemaError,
            )

    def import_csv(
        self, stream: BinaryIO, adapter: Adapter, *, namespace: str,
        mode: Mode = Mode.STRICT, delimiter: str = ",", column_mapping=None,
        allow_extra_columns: bool = False, max_input_bytes: int = 64 * 1024 * 1024,
        max_field_chars: int = 64 * 1024, max_record_bytes: int = 1024 * 1024,
        configuration_revision: str | None = None, fault: Callable[[str], None] | None = None,
    ) -> ImportResult:
        """Snapshot and import a binary stream. The caller owns the stream."""
        TransactionSource(namespace)
        if configuration_revision is not None and (
            not isinstance(configuration_revision, str) or not configuration_revision.strip()
        ):
            raise ValueError("configuration_revision must be a nonempty string")
        mode = Mode(mode)
        options = dict(
            mode=mode, delimiter=delimiter, column_mapping=dict(column_mapping or {}),
            allow_extra_columns=allow_extra_columns, max_input_bytes=max_input_bytes,
            max_field_chars=max_field_chars, max_record_bytes=max_record_bytes,
        )
        if type(adapter) in _BUILTIN_ADAPTERS:
            # Bind the key and parser to the same settings before reading the stream.
            adapter = copy(adapter)
            adapter.columns = dict(adapter.columns)
        configuration = _configuration(adapter, configuration_revision, options)
        if fault is None:
            def fault(stage):
                pass

        with TemporaryFile(dir=self.path.parent) as snapshot:
            ingestion = Ingestion(snapshot, adapter, **options)
            digest = hashlib.sha256()
            remaining = max_input_bytes + 1
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
                if remaining:
                    snapshot.write(chunk[:remaining])
                    remaining -= min(len(chunk), remaining)
            snapshot.seek(0)
            return self._import(ingestion, (namespace, digest.hexdigest(), configuration), fault)

    def _import(self, ingestion, key, fault):
        db = self._db
        with _translate_locks():
            db.execute("BEGIN IMMEDIATE")
            try:
                existing = db.execute("""
                    SELECT id FROM import_batches
                    WHERE namespace = ? AND content_digest = ? AND configuration = ?
                """, key).fetchone()
                if existing is not None:
                    result = self._result(existing[0], replayed=True)
                    db.rollback()
                    return result
                batch_id = db.execute("""
                    INSERT INTO import_batches(namespace, content_digest, configuration) VALUES (?, ?, ?)
                """, key).lastrowid
                ingestion._classifier = lambda loc, tx: self._classify(batch_id, loc, tx, fault)
                fault("batch_created")
                self._audit(batch_id, "started", fault)
                db.execute("SAVEPOINT import_rows")
                status = "completed"
                counts = Counter()
                for record in ingestion:
                    if record.outcome is Outcome.FATAL or (
                        record.outcome is Outcome.REJECTED and ingestion.mode is Mode.STRICT
                    ):
                        db.execute("ROLLBACK TO import_rows")
                        counts.clear()
                        status = "failed"
                    if record.error:
                        self._reject(batch_id, record)
                    counts[record.outcome] += 1
                    if status == "failed":
                        break
                db.execute("RELEASE import_rows")
                fatal = counts[Outcome.FATAL]
                db.execute("INSERT INTO import_statistics VALUES (?, ?, ?, ?, ?, ?, ?)", (
                    batch_id, sum(counts.values()) - fatal, counts[Outcome.NEW],
                    counts[Outcome.EXACT_DUPLICATE], counts[Outcome.CONFLICT],
                    counts[Outcome.REJECTED], fatal,
                ))
                db.execute("""
                    UPDATE import_batches SET status = ?, finished_at = CURRENT_TIMESTAMP WHERE id = ?
                """, (status, batch_id))
                fault("batch_finalized")
                self._audit(batch_id, status, fault)
                result = self._result(batch_id, replayed=False)
                fault("before_commit")
                db.commit()
                return result
            except BaseException:
                if db.in_transaction:
                    db.rollback()
                raise

    def _result(self, batch_id, replayed):
        row = self._db.execute("""
            SELECT b.status, s.total, s.accepted, s.duplicates, s.conflicts, s.rejected, s.fatal
            FROM import_batches b LEFT JOIN import_statistics s ON s.batch_id = b.id WHERE b.id = ?
        """, (batch_id,)).fetchone()
        if row["total"] is None or row["status"] == "running":
            raise SchemaError(f"Incomplete committed import {batch_id}")
        return ImportResult(batch_id, row[0], replayed, *tuple(row)[1:])

    def _audit(self, batch_id, event, fault):
        self._db.execute("INSERT INTO audit_events(batch_id, event) VALUES (?, ?)", (batch_id, event))
        fault("audit_started" if event == "started" else "audit_terminal")

    def _reject(self, batch_id, record):
        loc = record.location
        error = record.error
        self._db.execute("""
            INSERT INTO rejected_records(batch_id, record_number, start_line, end_line, fatal, code, field, message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (batch_id, loc.record_number, loc.start_line, loc.end_line, record.outcome is Outcome.FATAL,
              error.code, error.field, error.message))

    def _classify(self, batch_id, location, transaction, fault):
        db = self._db
        identity_key = (transaction.source.identifier, transaction.reference)
        fields = (
            _units(transaction), transaction.amount.currency,
            transaction.occurred_at.isoformat(timespec="microseconds"), transaction.direction, transaction.status,
        )
        # The full normalized key is independent of the fingerprint version and includes status.
        existing = db.execute("""
            SELECT i.id, a.id, v.id
            FROM source_identities i
            JOIN transaction_variants a ON a.identity_id = i.id AND a.accepted_id IS NULL
            LEFT JOIN transaction_variants v ON v.identity_id = i.id
                AND (v.amount_units, v.currency, v.occurred_at, v.direction, v.status) = (?, ?, ?, ?, ?)
            WHERE i.source = ? AND i.reference = ?
        """, (*fields, *identity_key)).fetchone()
        if existing is None:
            identity_id = db.execute(
                "INSERT INTO source_identities(source, reference) VALUES (?, ?)", identity_key,
            ).lastrowid
            accepted_id = None
        else:
            identity_id, accepted_id, variant_id = existing
            if variant_id is not None:
                return Record(location, Outcome.EXACT_DUPLICATE, transaction)
        fingerprint = transaction.fingerprint
        db.execute("""
            INSERT INTO transaction_variants(
                identity_id, batch_id, record_number, start_line, end_line, accepted_id,
                amount_units, currency, occurred_at, direction, status, fingerprint_version, fingerprint_digest
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (identity_id, batch_id, location.record_number, location.start_line, location.end_line,
              accepted_id, *fields, fingerprint.version, fingerprint.digest))
        if accepted_id is None:
            fault("transaction_inserted")
            return Record(location, Outcome.NEW, transaction)
        fault("conflict_inserted")
        return Record(location, Outcome.CONFLICT, transaction)

    def _page(self, query, args, after, limit):
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        if type(after) is not int or not 0 <= after <= 2**63 - 1:
            raise ValueError("after must be a nonnegative SQLite row ID")
        with _translate_locks():
            return self._db.execute(query, (*args, after, limit)).fetchall()

    def transactions(self, *, after=0, limit=100) -> list[StoredTransaction]:
        rows = self._page("""
            SELECT v.*, i.source, i.reference FROM financial_transactions v
            JOIN source_identities i ON i.id = v.identity_id
            WHERE v.id > ? ORDER BY v.id LIMIT ?
        """, (), after, limit)
        return [_stored(row) for row in rows]

    def conflicts(self, *, batch_id=None, after=0, limit=100) -> list[StoredTransaction]:
        rows = self._page("""
            SELECT v.*, i.source, i.reference FROM conflicting_variants v
            JOIN source_identities i ON i.id = v.identity_id
            WHERE v.batch_id = coalesce(?, v.batch_id) AND v.id > ? ORDER BY v.id LIMIT ?
        """, (batch_id,), after, limit)
        return [_stored(row) for row in rows]

    def provenance(self, variant_id: int) -> StoredTransaction | None:
        with _translate_locks():
            row = self._db.execute("""
                SELECT v.*, i.source, i.reference FROM transaction_variants v
                JOIN source_identities i ON i.id = v.identity_id WHERE v.id = ?
            """, (variant_id,)).fetchone()
        return _stored(row) if row is not None else None

    def imports(self, *, after=0, limit=100) -> list[dict]:
        rows = self._page("""
            SELECT b.*, s.total, s.accepted, s.duplicates, s.conflicts, s.rejected, s.fatal
            FROM import_batches b JOIN import_statistics s ON s.batch_id = b.id
            WHERE b.id > ? ORDER BY b.id LIMIT ?
        """, (), after, limit)
        return [dict(row) for row in rows]

    def rejects(self, *, batch_id=None, after=0, limit=100) -> list[dict]:
        rows = self._page("""
            SELECT * FROM rejected_records WHERE batch_id = coalesce(?, batch_id)
            AND id > ? ORDER BY id LIMIT ?
        """, (batch_id,), after, limit)
        return [dict(row) for row in rows]

    def audit(self, *, batch_id=None, after=0, limit=100) -> list[dict]:
        rows = self._page("""
            SELECT * FROM audit_events WHERE batch_id = coalesce(?, batch_id)
            AND id > ? ORDER BY id LIMIT ?
        """, (batch_id,), after, limit)
        return [dict(row) for row in rows]

    def totals(self, currency: Currency | str) -> dict[TransactionDirection, Decimal]:
        currency = Currency(currency)
        totals = Counter()
        with _translate_locks():
            for direction, units in self._db.execute("""
                SELECT direction, amount_units FROM financial_transactions WHERE currency = ?
            """, (currency,)):
                totals[TransactionDirection(direction)] += int(units)
        return {direction: _decimal(totals[direction], currency) for direction in TransactionDirection}

    def verify_integrity(self) -> None:
        """Check storage, foreign keys, fingerprints and batch accounting at one snapshot."""
        db = self._db
        with _translate_locks():
            db.execute("BEGIN")
            try:
                if (db.execute("PRAGMA integrity_check").fetchone()[0] != "ok"
                        or db.execute("PRAGMA foreign_key_check").fetchone() is not None):
                    raise SchemaError("SQLite integrity or foreign key check failed")
                invalid = db.execute("""
                    SELECT b.id FROM import_batches b
                    LEFT JOIN import_statistics s ON s.batch_id = b.id
                    WHERE s.batch_id IS NULL OR b.status = 'running'
                        OR (b.status = 'completed' AND s.fatal <> 0)
                        OR (b.status = 'failed' AND (
                            s.accepted + s.conflicts + s.duplicates <> 0 OR s.rejected + s.fatal <> 1
                        ))
                        OR s.accepted <> (SELECT count(*) FROM financial_transactions WHERE batch_id = b.id)
                        OR s.conflicts <> (SELECT count(*) FROM conflicting_variants WHERE batch_id = b.id)
                        OR s.rejected <> (SELECT count(*) FROM rejected_records WHERE batch_id = b.id AND fatal = 0)
                        OR s.fatal <> (SELECT count(*) FROM rejected_records WHERE batch_id = b.id AND fatal = 1)
                        OR NOT EXISTS (SELECT 1 FROM audit_events WHERE batch_id = b.id AND event = 'started')
                        OR NOT EXISTS (SELECT 1 FROM audit_events WHERE batch_id = b.id AND event = b.status)
                    LIMIT 1
                """).fetchone()
                if invalid is not None:
                    raise SchemaError(f"Inconsistent import batch {invalid[0]}")
                objects = schema._schema(db)
                if schema._version(db, objects) != len(schema.MIGRATIONS):
                    raise SchemaError("Unexpected schema version")
                try:
                    schema.verify_reconciliations_v5(db)
                except sqlite3.OperationalError as exc:
                    if (exc.sqlite_errorcode & 255) != sqlite3.SQLITE_ERROR:
                        raise
                    raise SchemaError("Missing or invalid reconciliation schema") from exc
                schema._verify(objects, len(schema.MIGRATIONS))
                orphan = db.execute("""
                    SELECT id FROM source_identities i WHERE NOT EXISTS (
                        SELECT 1 FROM financial_transactions WHERE identity_id = i.id
                    ) LIMIT 1
                """).fetchone()
                if orphan is not None:
                    raise SchemaError(f"Source identity {orphan[0]} has no accepted variant")
                for row in db.execute("""
                    SELECT v.*, i.source, i.reference FROM transaction_variants v
                    JOIN source_identities i ON i.id = v.identity_id ORDER BY v.id
                """):
                    _stored(row)
            finally:
                db.rollback()
