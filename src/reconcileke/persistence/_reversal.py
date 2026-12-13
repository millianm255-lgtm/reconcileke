"""Publish assignment reversals and verify the reservation lifecycle."""

from dataclasses import dataclass

from ._reconciliation import OperationConflict, _operation, _transaction, _validate_operation_id


class AssignmentNotFound(LookupError):
    """The target is not an assignment of a committed reconciliation."""


class AssignmentAlreadyReversed(ValueError):
    """The target already has a committed reversal."""


@dataclass(frozen=True, slots=True)
class ReversalReceipt:
    reversal_id: int
    operation_id: str
    assignment_id: int
    actor: str
    reason: str
    occurred_at: str
    replayed: bool


def _provenance(value, field, limit):
    message = f"{field} must contain 1 to {limit} characters after trimming and no NUL"
    if not isinstance(value, str) or "\0" in value:
        raise ValueError(message)
    canonical = value.strip()
    if not 1 <= len(canonical) <= limit:
        raise ValueError(message)
    return canonical


def _receipt(row, replayed):
    return ReversalReceipt(row["id"], row["operation_id"], row["assignment_id"], row["actor"],
                           row["reason"], row["occurred_at"], replayed)


def _lookup(db, operation_id, assignment_id, actor, reason, schema_error):
    operation = _operation(db, operation_id, "reversal")
    if operation is None:
        return None
    row = db.execute("""
        SELECT * FROM reconciliation_reversals WHERE id = ? AND operation_id = ?
    """, (operation["reversal_id"], operation_id)).fetchone()
    if row is None:
        raise schema_error(f"Missing reversal receipt for operation {operation_id!r}")
    if (row["assignment_id"], row["actor"], row["reason"]) != (assignment_id, actor, reason):
        raise OperationConflict(f"Operation ID {operation_id!r} already has different reversal parameters")
    return _receipt(row, replayed=True)


def execute(db, operation_id, assignment_id, actor, reason, fault, schema_error):
    _validate_operation_id(operation_id)
    # Match the full SQLite INTEGER PRIMARY KEY range, including explicit legacy IDs.
    if (not isinstance(assignment_id, int) or isinstance(assignment_id, bool)
            or not -(2**63) <= assignment_id < 2**63):
        raise ValueError("assignment_id must be a signed 64-bit integer")
    actor = _provenance(actor, "actor", 128)
    reason = _provenance(reason, "reason", 1024)
    with _transaction(db, "BEGIN"):
        existing = _lookup(db, operation_id, assignment_id, actor, reason, schema_error)
        if existing is not None:
            return existing

    with _transaction(db, "BEGIN IMMEDIATE"):
        existing = _lookup(db, operation_id, assignment_id, actor, reason, schema_error)
        if existing is not None:
            return existing
        assignment = db.execute("""
            SELECT a.left_id, a.right_id FROM reconciliation_assignments a
            JOIN reconciliation_audit audit ON audit.run_id = a.run_id AND audit.event = 'committed'
            WHERE a.id = ?
        """, (assignment_id,)).fetchone()
        if assignment is None:
            raise AssignmentNotFound(f"No committed assignment {assignment_id}")
        if db.execute("SELECT 1 FROM reconciliation_reversals WHERE assignment_id = ?",
                      (assignment_id,)).fetchone() is not None:
            raise AssignmentAlreadyReversed(f"Assignment {assignment_id} has already been reversed")
        owned = db.execute("""
            SELECT transaction_id FROM reconciliation_active_reservations WHERE assignment_id = ?
        """, (assignment_id,)).fetchall()
        if {row[0] for row in owned} != set(assignment):
            raise schema_error(f"Inconsistent reservations for assignment {assignment_id}")
        row = db.execute("""
            INSERT INTO reconciliation_reversals (operation_id, assignment_id, actor, reason)
            VALUES (?, ?, ?, ?) RETURNING *
        """, (operation_id, assignment_id, actor, reason)).fetchall()[0]
        fault("reversal_recorded")
        result = _receipt(row, replayed=False)
        fault("before_commit")
        db.commit()
    fault("after_commit")
    return result


def details(db, run_id):
    rows = db.execute("""
        SELECT a.id AS assignment_id, r.id, r.operation_id, r.actor, r.reason, r.occurred_at
        FROM reconciliation_assignments a
        LEFT JOIN reconciliation_reversals r ON r.assignment_id = a.id
        WHERE a.run_id = ? ORDER BY a.id
    """, (run_id,))
    return [
        {"assignment_id": row["assignment_id"], "status": "active" if row["id"] is None else "reversed",
         "reversal": None if row["id"] is None else {
             key: row[key] for key in ("id", "operation_id", "actor", "reason", "occurred_at")
         }}
        for row in rows
    ]


def verify(db, schema_error, *, proposals=False, settlements=False):
    # Stage 3/4 have two-column ownership. Only stage 5 adds a typed split branch.
    split_owners = """
        UNION ALL
        SELECT i.variant_id,NULL,s.id FROM split_confirmations c
        JOIN split_proposal_groups g ON g.proposal_id=c.proposal_id AND g.forced_in_every_optimum
        JOIN split_settlements s ON s.confirmation_id=c.id AND s.group_id=g.group_id
        JOIN split_proposal_members m ON m.proposal_id=g.proposal_id AND m.group_id=g.group_id
        JOIN split_proposal_inputs i ON i.proposal_id=m.proposal_id AND i.input_id=m.input_id
        WHERE NOT EXISTS(SELECT 1 FROM split_settlement_reversals r WHERE r.settlement_id=s.id)
    """ if settlements else ""
    invalid = db.execute(f"""
        WITH endpoints(transaction_id, assignment_id) AS (
            SELECT left_id, id FROM reconciliation_assignments
            UNION ALL
            SELECT right_id, id FROM reconciliation_assignments
        ), expected_active AS (
            SELECT e.transaction_id, e.assignment_id {", NULL" if settlements else ""} FROM endpoints e
            WHERE NOT EXISTS (
                SELECT 1 FROM reconciliation_reversals r WHERE r.assignment_id = e.assignment_id
            )
            {split_owners}
        )
        SELECT 'missing historical membership' WHERE EXISTS (
            SELECT * FROM endpoints EXCEPT SELECT * FROM reconciliation_participation
        )
        UNION ALL
        SELECT 'extra historical membership' WHERE EXISTS (
            SELECT * FROM reconciliation_participation EXCEPT SELECT * FROM endpoints
        )
        UNION ALL
        SELECT 'multiple active owners' WHERE EXISTS (
            SELECT transaction_id FROM expected_active GROUP BY transaction_id HAVING count(*) > 1
        )
        UNION ALL
        SELECT 'missing active reservation' WHERE EXISTS (
            SELECT * FROM expected_active EXCEPT SELECT * FROM reconciliation_active_reservations
        )
        UNION ALL
        SELECT 'extra active reservation' WHERE EXISTS (
            SELECT * FROM reconciliation_active_reservations EXCEPT SELECT * FROM expected_active
        )
        UNION ALL
        SELECT 'invalid reversal target' WHERE EXISTS (
            SELECT 1 FROM reconciliation_reversals r
            WHERE NOT EXISTS (
                SELECT 1 FROM reconciliation_assignments a
                JOIN reconciliation_audit audit ON audit.run_id = a.run_id AND audit.event = 'committed'
                WHERE a.id = r.assignment_id
            )
        )
        UNION ALL
        SELECT 'multiple reversals of one assignment' WHERE EXISTS (
            SELECT assignment_id FROM reconciliation_reversals GROUP BY assignment_id HAVING count(*) > 1
        )
        LIMIT 1
    """).fetchone()
    if invalid is not None:
        raise schema_error(f"Inconsistent reconciliation lifecycle: {invalid[0]}")
    # Migration 3 still calls this with the original four-column registry.
    receipts = """
        SELECT operation_id, 'reconciliation', id, NULL FROM reconciliation_runs
        UNION ALL
        SELECT operation_id, 'reversal', NULL, id FROM reconciliation_reversals
    """
    if proposals:
        receipts = f"""
            SELECT *, NULL FROM ({receipts})
            UNION ALL
            SELECT operation_id, 'split_proposal', NULL, NULL, id FROM split_proposals
        """
    if settlements:
        receipts = f"""
            SELECT *,NULL,NULL FROM ({receipts})
            UNION ALL
            SELECT operation_id,'split_confirmation',NULL,NULL,NULL,id,NULL FROM split_confirmations
            UNION ALL
            SELECT operation_id,'split_reversal',NULL,NULL,NULL,NULL,id FROM split_settlement_reversals
        """
    invalid = db.execute(f"""
        WITH receipts AS ({receipts})
        SELECT 'missing operation' WHERE EXISTS (
            SELECT * FROM receipts EXCEPT SELECT * FROM reconciliation_operations
        )
        UNION ALL
        SELECT 'unexpected operation' WHERE EXISTS (
            SELECT * FROM reconciliation_operations EXCEPT SELECT * FROM receipts
        )
        LIMIT 1
    """).fetchone()
    if invalid is not None:
        raise schema_error(f"Inconsistent reconciliation operation registry: {invalid[0]}")
    # The table constraints are also scanned by SQLite integrity_check.
    for assignment_id, actor, reason in db.execute(
        "SELECT assignment_id, actor, reason FROM reconciliation_reversals"
    ):
        try:
            if (_provenance(actor, "actor", 128), _provenance(reason, "reason", 1024)) != (actor, reason):
                raise ValueError("Provenance is not canonical")
        except ValueError as exc:
            raise schema_error(f"Invalid provenance for reversal of assignment {assignment_id}") from exc
