"""Read, solve and atomically publish a reconciliation."""

import hashlib
import json
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta

from ..reconciliation import (
    DirectionRelation, ReconciliationLimitError, ReconciliationLimits, ReconciliationPolicy, reconcile,
)
from ..transactions import TransactionSource


class StaleReconciliation(RuntimeError):
    """The eligible inputs changed before publication. Submit again to recompute."""


class OperationConflict(ValueError):
    """The operation ID already belongs to a different kind or request."""


@dataclass(frozen=True, slots=True)
class ReconciliationReceipt:
    run_id: int
    operation_id: str
    replayed: bool
    snapshot_digest: str
    snapshot_size: int
    objective_score: int
    objective_count: int
    confirmed_count: int
    ambiguous_count: int


@contextmanager
def _transaction(db, begin):
    db.execute(begin)
    try:
        yield
    finally:
        if db.in_transaction:
            db.rollback()


def _capture_configuration(policy, limits):
    tolerance = policy.timestamp_tolerance
    settings = {
        "version": 1,
        "left_source": policy.left_source.identifier,
        "right_source": policy.right_source.identifier,
        "direction": policy.direction,
        "tolerance_microseconds": (tolerance.days * 86400 + tolerance.seconds) * 1_000_000
        + tolerance.microseconds,
        "limits": {
            "max_transactions": limits.max_transactions,
            "max_candidates": limits.max_candidates,
            "max_work": limits.max_work,
        },
    }
    # Bind snapshot selection and solving to the same values used for the operation key.
    captured_policy = ReconciliationPolicy(
        TransactionSource(settings["left_source"]), TransactionSource(settings["right_source"]),
        DirectionRelation(settings["direction"]), timedelta(microseconds=settings["tolerance_microseconds"]),
    )
    captured_limits = ReconciliationLimits(**settings["limits"])
    return json.dumps(settings, sort_keys=True, separators=(",", ":")), captured_policy, captured_limits


def _snapshot(db, policy, limit):
    return db.execute("""
        SELECT v.id, v.identity_id, v.batch_id, v.record_number, v.start_line, v.end_line,
               v.accepted_id, v.amount_units, v.currency, v.occurred_at, v.direction, v.status,
               v.fingerprint_version, v.fingerprint_digest, i.source, i.reference
        FROM source_identities i
        JOIN transaction_variants v ON v.identity_id = i.id
        JOIN import_batches b ON b.id = v.batch_id
        WHERE i.source IN (?, ?) AND v.accepted_id IS NULL AND v.status = 'posted'
            AND b.status = 'completed' AND NOT EXISTS (
                SELECT 1 FROM reconciliation_active_reservations p WHERE p.transaction_id = v.id
            )
        ORDER BY v.id LIMIT ?
    """, (policy.left_source.identifier, policy.right_source.identifier, limit)).fetchall()


def _receipt(row, replayed):
    return ReconciliationReceipt(
        row["id"], row["operation_id"], replayed, row["snapshot_digest"], row["snapshot_size"],
        int(row["objective_score"]), row["objective_count"], row["confirmed_count"], row["ambiguous_count"],
    )


def _lookup(db, operation_id, configuration):
    operation = _operation(db, operation_id, "reconciliation")
    if operation is None:
        return None
    row = db.execute("""
        SELECT id, operation_id, configuration, snapshot_digest, snapshot_size,
               objective_score, objective_count, confirmed_count, ambiguous_count
        FROM reconciliation_runs WHERE id = ?
    """, (operation["run_id"],)).fetchone()
    if row["configuration"] != configuration:
        raise OperationConflict(f"Operation ID {operation_id!r} already has a different configuration")
    return _receipt(row, replayed=True)


def _checkpoint(stage):
    pass


def _validate_operation_id(operation_id):
    if (not isinstance(operation_id, str) or not operation_id.strip()
            or len(operation_id) > 128 or "\0" in operation_id):
        raise ValueError("operation_id must contain 1 to 128 characters and no NUL")


def _operation(db, operation_id, kind):
    row = db.execute("""
        SELECT kind, run_id, reversal_id FROM reconciliation_operations WHERE operation_id = ?
    """, (operation_id,)).fetchone()
    if row is not None and row["kind"] != kind:
        raise OperationConflict(f"Operation ID {operation_id!r} already belongs to {row['kind']}")
    return row


def execute(db, decode, operation_id, policy, limits, fault):
    _validate_operation_id(operation_id)
    if not isinstance(policy, ReconciliationPolicy) or not isinstance(limits, ReconciliationLimits):
        raise TypeError("Expected a ReconciliationPolicy and ReconciliationLimits")
    configuration, policy, limits = _capture_configuration(policy, limits)
    limit = min(limits.max_transactions + 1, 2**63 - 1)
    with _transaction(db, "BEGIN"):
        existing = _lookup(db, operation_id, configuration)
        if existing is not None:
            return existing
        rows = _snapshot(db, policy, limit)
    if len(rows) > limits.max_transactions:
        raise ReconciliationLimitError("Transaction limit exceeded")
    fault("snapshot_acquired")

    digest = hashlib.sha256()
    feeds = {policy.left_source: [], policy.right_source: []}
    identifiers = {}
    serialize = json.JSONEncoder(ensure_ascii=True, separators=(",", ":")).encode
    for row in rows:
        digest.update(serialize(tuple(row)).encode("ascii"))
        digest.update(b"\n")
        transaction, _ = decode(row)
        feeds[transaction.source].append(transaction)
        identifiers[transaction] = row["id"]

    fault("matching_started")
    solution = reconcile(feeds[policy.left_source], feeds[policy.right_source], policy, limits=limits)
    fault("matching_finished")
    assignments = []
    alternatives = []
    ambiguous = [
        (identifiers[decision.transaction], side, decision.can_be_unmatched)
        for side, decisions in (("left", solution.left), ("right", solution.right))
        for decision in decisions if decision.ambiguous
    ]
    for candidate in solution.candidates:
        if candidate.forced_in_every_optimum:
            assignments.append((identifiers[candidate.left], identifiers[candidate.right], str(candidate.score)))
        elif candidate.possible_in_optimum:
            alternatives.append((
                identifiers[candidate.left], identifiers[candidate.right], candidate.selected, str(candidate.score),
            ))
    snapshot_digest = digest.hexdigest()
    snapshot_ids = json.dumps([row["id"] for row in rows], separators=(",", ":"))
    fault("plan_computed")

    with _transaction(db, "BEGIN IMMEDIATE"):
        # Check operation identity first. A successful competing submission changed the snapshot itself.
        existing = _lookup(db, operation_id, configuration)
        if existing is not None:
            return existing
        if rows != _snapshot(db, policy, len(rows) + 1):
            raise StaleReconciliation("Eligible reconciliation inputs changed")
        fault("snapshot_validated")
        run_id = db.execute("""
            INSERT INTO reconciliation_runs (
                operation_id, configuration, snapshot_digest, snapshot_ids, snapshot_size, objective_score,
                objective_count, confirmed_count, ambiguous_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (operation_id, configuration, snapshot_digest, snapshot_ids, len(rows), str(solution.objective.total_score),
              solution.objective.match_count, len(assignments), len(ambiguous))).lastrowid
        fault("run_created")
        _audit(db, run_id, "started", fault)
        for left_id, right_id, score in assignments:
            assignment_id = db.execute("""
                INSERT INTO reconciliation_assignments(run_id, left_id, right_id, score) VALUES (?, ?, ?, ?)
            """, (run_id, left_id, right_id, score)).lastrowid
            fault("assignment_inserted")
            for identifier in (left_id, right_id):
                db.execute("INSERT INTO reconciliation_participation VALUES (?, ?)", (identifier, assignment_id))
                fault("participation_reserved")
        db.executemany("INSERT INTO reconciliation_ambiguity VALUES (?, ?, ?, ?)",
                       ((run_id, *entry) for entry in ambiguous))
        db.executemany("INSERT INTO reconciliation_alternatives VALUES (?, ?, ?, ?, ?)",
                       ((run_id, *entry) for entry in alternatives))
        if ambiguous:
            fault("ambiguity_persisted")
        _audit(db, run_id, "committed", fault)
        result = ReconciliationReceipt(
            run_id, operation_id, False, snapshot_digest, len(rows), solution.objective.total_score,
            solution.objective.match_count, len(assignments), len(ambiguous),
        )
        fault("before_commit")
        db.commit()
    fault("after_commit")
    return result


def _audit(db, run_id, event, fault):
    db.execute("INSERT INTO reconciliation_audit(run_id, event) VALUES (?, ?)", (run_id, event))
    fault(f"audit_{event}")


def verify(db, schema_error):
    invalid = db.execute("""
        SELECT r.id FROM reconciliation_runs r
        WHERE r.confirmed_count <> (
                SELECT count(*) FROM reconciliation_assignments WHERE run_id = r.id
            ) OR r.ambiguous_count <> (
                SELECT count(*) FROM reconciliation_ambiguity WHERE run_id = r.id
            ) OR r.objective_count <> r.confirmed_count + (
                SELECT count(*) FROM reconciliation_alternatives WHERE run_id = r.id AND selected
            ) OR 2 <> (SELECT count(*) FROM reconciliation_audit WHERE run_id = r.id)
        LIMIT 1
    """).fetchone()
    if invalid is not None:
        raise schema_error(f"Inconsistent reconciliation run {invalid[0]}")
    invalid = db.execute("""
        SELECT p.transaction_id FROM reconciliation_participation p
        JOIN reconciliation_assignments a ON a.id = p.assignment_id
        JOIN transaction_variants v ON v.id = p.transaction_id
        JOIN import_batches b ON b.id = v.batch_id
        WHERE v.accepted_id IS NOT NULL OR v.status <> 'posted' OR b.status <> 'completed'
            OR p.transaction_id NOT IN (a.left_id, a.right_id)
        LIMIT 1
    """).fetchone()
    if invalid is not None:
        raise schema_error(f"Ineligible reconciliation participant {invalid[0]}")
