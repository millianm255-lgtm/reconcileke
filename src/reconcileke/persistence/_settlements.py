"""Confirm sealed split evidence and reverse one complete settlement."""

import json
import sqlite3
from dataclasses import asdict, dataclass
from types import MappingProxyType

from . import _proposals, _reconciliation as pair
from ._reversal import _provenance
from ._split_evidence import Configuration, Evidence, Input, validate
from .schema import SchemaError


class SplitEvidenceMismatch(SchemaError):
    """The supported solver did not reproduce structurally valid evidence."""


class UnsupportedSplitSemantics(ValueError):
    """The proposal requires unsupported encoding or solver semantics."""


class SplitConfirmationNotFound(LookupError):
    """No confirmation for the supplied operation."""


class SplitSettlementNotFound(LookupError):
    """No committed split settlement for the supplied ID."""


class SettlementAlreadyReversed(ValueError):
    """A different operation has reversed the settlement."""


@dataclass(frozen=True, slots=True)
class SplitConfirmationReceipt:
    confirmation_id: int
    operation_id: str
    proposal_id: int
    proposal_operation_id: str
    actor: str
    reason: str
    settlement_count: int
    membership_count: int
    occurred_at: str
    replayed: bool


@dataclass(frozen=True, slots=True)
class SplitReversalReceipt:
    reversal_id: int
    operation_id: str
    settlement_id: int
    actor: str
    reason: str
    occurred_at: str
    replayed: bool


_V1 = MappingProxyType(dict(inputs=10_000, groups=25_000, members=100_000, evidence_bytes=67_108_864))


def _check(resource, observed):
    if observed > _V1[resource]:
        raise _proposals.SplitProposalLimitError(resource, _V1[resource], observed)


def _id(value):
    if type(value) is not int or not 1 <= value < 2**63:
        raise ValueError("Invalid settlement_id")


def _page(after, limit):
    if type(after) is not int or not 0 <= after < 2**63 or type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("Invalid cursor or page size")


def _confirmation(row, replayed=False):
    return SplitConfirmationReceipt(row["id"], row["operation_id"], row["proposal_id"],
                                    row["proposal_operation_id"], row["actor"], row["reason"],
                                    row["settlement_count"], row["membership_count"], row["occurred_at"], replayed)


def _reversal(row, replayed=False):
    return SplitReversalReceipt(row["id"], row["operation_id"], row["settlement_id"], row["actor"],
                                row["reason"], row["occurred_at"], replayed)


def _lookup(db, op, target, actor, reason, *, reversal=False):
    kind = "split_reversal" if reversal else "split_confirmation"
    if pair._operation(db, op, kind) is None:
        return None
    table, key, field = (("split_settlement_reversals", "split_reversal_id", "settlement_id") if reversal else
                         ("split_confirmations", "confirmation_id", "proposal_operation_id"))
    row = db.execute(f"""SELECT r.* FROM {table} r JOIN reconciliation_operations o
        ON o.{key}=r.id AND o.operation_id=r.operation_id WHERE o.operation_id=?""", (op,)).fetchone()
    if row is None:
        raise SchemaError(f"Missing {kind} receipt")
    if (row[field], row["actor"], row["reason"]) != (target, actor, reason):
        raise pair.OperationConflict(f"Different {kind} request for {op!r}")
    return _reversal(row, True) if reversal else _confirmation(row, True)


def _proposal(db, target):
    row = db.execute("SELECT * FROM split_proposals WHERE operation_id=?", (target,)).fetchone()
    if row is None:
        raise _proposals.SplitProposalNotFound(target)
    if not db.execute("""SELECT 1 FROM reconciliation_operations
            WHERE operation_id=? AND proposal_id=? AND kind='split_proposal'""", (target, row["id"])).fetchone():
        raise SchemaError("Missing proposal registration")
    events = db.execute("SELECT event FROM split_proposal_audit WHERE proposal_id=? ORDER BY event", (row["id"],))
    if [r[0] for r in events] != ["committed", "started"]:
        raise SchemaError("Unsealed proposal")
    return row


def _read(db, row, decode):
    try:
        _check("evidence_bytes", len(row["configuration"].encode()))
        raw = json.loads(row["configuration"])
        if not isinstance(raw, list) or len(raw) < 3 or raw[0] != "config" or any(
                type(v) is not int or v < 1 for v in raw[1:3]):
            raise ValueError("Malformed version")
        if row["encoding_version"] != 1 or raw[1:3] != [1, 1]:
            raise UnsupportedSplitSemantics("Unsupported split evidence version")
        config = Configuration.load(row["configuration"])
        data = Evidence.read(db, row["id"], _check)
        validate(data, config, decode)
        summary = data.summary(config, lambda size: _check("evidence_bytes", size))
        if any(row[key] != value for key, value in summary.items()):
            raise SchemaError("Inconsistent proposal summaries or digests")
        return config, data
    except UnsupportedSplitSemantics:
        raise
    except (ValueError, TypeError, LookupError, ArithmeticError, RecursionError) as exc:
        raise SchemaError("Invalid split proposal evidence") from exc


def _fresh(db, config, data):
    rows = pair._snapshot(db, config.policy, len(data.inputs) + 1)
    # Input ordinals and side were validated against order and source in validate().
    if len(rows) != len(data.inputs) or any(tuple(r) != i[1:-1] for r, i in zip(rows, data.inputs)):
        raise pair.StaleReconciliation("Eligible split inputs changed")


def _reproduce(config, data, decode):
    # Feed the exact v1 snapshot columns in their original positional order.
    columns = ("id", *Input._fields[2:-1])
    rows = [i[1:-1] for i in data.inputs]

    def historical_decode(row):
        return decode(dict(zip(columns, row, strict=True)))

    result = _proposals._prepare(rows, config, historical_decode, pair._checkpoint, _V1)
    result.summary(config, lambda size: _check("evidence_bytes", size))
    if result != data:
        raise SplitEvidenceMismatch("Optimizer did not reproduce historical split evidence")
    groups = {g.group_id: [] for g in data.groups if g.forced_in_every_optimum}
    for m in data.members:
        if m.group_id in groups:
            groups[m.group_id].append((m.membership_id, data.inputs[m.input_id - 1].variant_id))
    return groups


def confirm(db, decode, op, target, actor, reason):
    pair._validate_operation_id(op)
    pair._validate_operation_id(target)
    actor, reason = _provenance(actor, "actor", 128), _provenance(reason, "reason", 1024)
    with pair._transaction(db, "BEGIN"):
        previous = _lookup(db, op, target, actor, reason)
        if previous:
            return previous
        proposal = _proposal(db, target)
        config, data = _read(db, proposal, decode)
        _fresh(db, config, data)
    pair._checkpoint("snapshot_acquired")
    groups = _reproduce(config, data, decode)
    pair._checkpoint("plan_computed")
    with pair._transaction(db, "BEGIN IMMEDIATE"):
        pair._checkpoint("writer_acquired")
        previous = _lookup(db, op, target, actor, reason)
        if previous:
            return previous
        if proposal != _proposal(db, target):
            raise SchemaError("Sealed proposal changed")
        _fresh(db, config, data)
        pair._checkpoint("snapshot_validated")
        pid = proposal["id"]
        row = db.execute("""INSERT INTO split_confirmations
            (operation_id,proposal_id,proposal_operation_id,actor,reason,settlement_count,membership_count)
            VALUES(?,?,?,?,?,?,?) RETURNING *""",
            (op, pid, target, actor, reason, len(groups), sum(map(len, groups.values())))).fetchall()[0]
        receipt = _confirmation(row)
        cid = receipt.confirmation_id
        db.execute("INSERT INTO split_confirmation_audit(confirmation_id,event) VALUES(?,'started')", (cid,))
        for gid, members in groups.items():
            sid = db.execute("INSERT INTO split_settlements(confirmation_id,proposal_id,group_id) VALUES(?,?,?)",
                             (cid, pid, gid)).lastrowid
            db.executemany("INSERT INTO split_settlement_members VALUES(?,?,?)",
                           ((sid, mid, tx) for mid, tx in members))
            pair._checkpoint("settlement_acquired")
        db.execute("INSERT INTO split_confirmation_audit(confirmation_id,event) VALUES(?,'committed')", (cid,))
        pair._checkpoint("before_commit")
        db.commit()
    pair._checkpoint("after_commit")
    return receipt


def reverse(db, op, sid, actor, reason):
    pair._validate_operation_id(op)
    _id(sid)
    actor, reason = _provenance(actor, "actor", 128), _provenance(reason, "reason", 1024)
    with pair._transaction(db, "BEGIN"):
        previous = _lookup(db, op, sid, actor, reason, reversal=True)
        if previous:
            return previous
    with pair._transaction(db, "BEGIN IMMEDIATE"):
        previous = _lookup(db, op, sid, actor, reason, reversal=True)
        if previous:
            return previous
        if not db.execute("""SELECT 1 FROM split_settlements s JOIN split_confirmation_audit a
                ON s.confirmation_id=a.confirmation_id AND a.event='committed' WHERE s.id=?""", (sid,)).fetchone():
            raise SplitSettlementNotFound(sid)
        if db.execute("SELECT 1 FROM split_settlement_reversals WHERE settlement_id=?", (sid,)).fetchone():
            raise SettlementAlreadyReversed(sid)
        try:
            row = db.execute("""INSERT INTO split_settlement_reversals(operation_id,settlement_id,actor,reason)
                VALUES(?,?,?,?) RETURNING *""", (op, sid, actor, reason)).fetchall()[0]
        except sqlite3.IntegrityError as exc:
            raise SchemaError("Inconsistent settlement ownership") from exc
        pair._checkpoint("reversal_recorded")
        receipt = _reversal(row)
        pair._checkpoint("before_commit")
        db.commit()
    pair._checkpoint("after_commit")
    return receipt


def confirmation_details(db, op):
    pair._validate_operation_id(op)
    row = db.execute("SELECT * FROM split_confirmations WHERE operation_id=?", (op,)).fetchone()
    if row is None:
        return None
    audit = db.execute("""SELECT event,occurred_at FROM split_confirmation_audit
        WHERE confirmation_id=? ORDER BY event DESC""", (row["id"],))
    return {**asdict(_confirmation(row)), "audit": [dict(r) for r in audit]}


_SETTLEMENT = """SELECT s.id AS settlement_id,s.confirmation_id,s.proposal_id,s.group_id,
    (SELECT count(*) FROM split_settlement_members WHERE settlement_id=s.id) AS membership_count,
    CASE WHEN r.id IS NULL THEN 'active' ELSE 'reversed' END AS status
    FROM split_settlements s LEFT JOIN split_settlement_reversals r ON r.settlement_id=s.id"""


def settlements(db, op, after, limit):
    pair._validate_operation_id(op)
    _page(after, limit)
    row = db.execute("SELECT id FROM split_confirmations WHERE operation_id=?", (op,)).fetchone()
    if row is None:
        raise SplitConfirmationNotFound(op)
    return [dict(r) for r in db.execute(_SETTLEMENT + " WHERE s.confirmation_id=? AND s.id>? ORDER BY s.id LIMIT ?",
                                       (row[0], after, limit))]


def settlement_details(db, sid):
    _id(sid)
    row = db.execute(_SETTLEMENT + " WHERE s.id=?", (sid,)).fetchone()
    if row is None:
        return None
    parent = db.execute("SELECT operation_id,proposal_operation_id FROM split_confirmations WHERE id=?",
                        (row["confirmation_id"],)).fetchone()
    undo = db.execute("SELECT * FROM split_settlement_reversals WHERE settlement_id=?", (sid,)).fetchone()
    return {**dict(row), "confirmation_operation_id": parent[0], "proposal_operation_id": parent[1],
            "reversal": asdict(_reversal(undo)) if undo else None}


def members(db, sid, after, limit):
    _id(sid)
    _page(after, limit)
    row = db.execute("SELECT proposal_id FROM split_settlements WHERE id=?", (sid,)).fetchone()
    if row is None:
        raise SplitSettlementNotFound(sid)
    return [dict(r) for r in db.execute("""SELECT h.settlement_id,m.proposal_id,m.group_id,h.membership_id,
        m.input_id,h.transaction_id AS variant_id,m.side,m.position FROM split_settlement_members h
        JOIN split_proposal_members m ON m.proposal_id=? AND m.membership_id=h.membership_id
        WHERE h.settlement_id=? AND h.membership_id>? ORDER BY h.membership_id LIMIT ?""",
        (row[0], sid, after, limit))]


def verify(db):
    invalid = db.execute("""
        WITH expected_groups AS (
            SELECT c.id AS cid,c.proposal_id,g.group_id FROM split_confirmations c
            JOIN split_proposal_groups g ON g.proposal_id=c.proposal_id AND g.forced_in_every_optimum
        ), actual_groups AS (
            SELECT confirmation_id,proposal_id,group_id FROM split_settlements
        ), expected_members AS (
            SELECT s.id,m.membership_id,i.variant_id FROM expected_groups g
            JOIN split_settlements s ON s.confirmation_id=g.cid AND s.group_id=g.group_id
            JOIN split_proposal_members m ON m.proposal_id=g.proposal_id AND m.group_id=g.group_id
            JOIN split_proposal_inputs i ON i.proposal_id=m.proposal_id AND i.input_id=m.input_id
        )
        SELECT 'missing group' WHERE EXISTS(SELECT * FROM expected_groups EXCEPT SELECT * FROM actual_groups)
        UNION ALL SELECT 'extra group' WHERE EXISTS(SELECT * FROM actual_groups EXCEPT SELECT * FROM expected_groups)
        UNION ALL SELECT 'missing member' WHERE EXISTS(
            SELECT * FROM expected_members EXCEPT SELECT * FROM split_settlement_members)
        UNION ALL SELECT 'extra member' WHERE EXISTS(
            SELECT * FROM split_settlement_members EXCEPT SELECT * FROM expected_members)
        UNION ALL SELECT 'ineligible member' WHERE EXISTS(
            SELECT 1 FROM expected_members e JOIN transaction_variants v ON v.id=e.variant_id
            JOIN import_batches b ON b.id=v.batch_id
            WHERE v.accepted_id IS NOT NULL OR v.status<>'posted' OR b.status<>'completed')
        UNION ALL SELECT 'incomplete confirmation' WHERE EXISTS(
            SELECT 1 FROM split_confirmations c WHERE
                (SELECT count(*) FROM split_confirmation_audit WHERE confirmation_id=c.id)<>2
                OR c.settlement_count<>(SELECT count(*) FROM split_settlements WHERE confirmation_id=c.id)
                OR c.membership_count<>(SELECT count(*) FROM split_settlements s JOIN split_settlement_members h
                    ON h.settlement_id=s.id WHERE s.confirmation_id=c.id))
        LIMIT 1""").fetchone()
    if invalid:
        raise SchemaError(f"Inconsistent split history: {invalid[0]}")
    for operation, actor, reason in db.execute("""SELECT operation_id,actor,reason FROM split_confirmations
            UNION ALL SELECT operation_id,actor,reason FROM split_settlement_reversals"""):
        try:
            pair._validate_operation_id(operation)
            if (_provenance(actor, "actor", 128), _provenance(reason, "reason", 1024)) != (actor, reason):
                raise ValueError
        except ValueError as exc:
            raise SchemaError("Invalid split provenance") from exc
