"""Atomic publication, bounded inspection and verification of split proposals."""

from dataclasses import dataclass, replace

from ..money import Currency
from ..reconciliation import ReconciliationLimitError
from ..reconciliation.split import SplitObjective, _BudgetExceeded, reconcile_splits
from . import _reconciliation as pair
from ._split_evidence import Configuration, Evidence, RECORDS, Objective, encode, validate


class SplitProposalNotFound(LookupError):
    """The operation does not identify a split proposal."""


class SplitProposalLimitError(RuntimeError):
    def __init__(self, resource, ceiling, observed):
        self.resource, self.ceiling, self.observed = resource, ceiling, observed
        super().__init__(f"Split publication {resource} exceeds {ceiling}: {observed}")

    def __reduce__(self):
        return type(self), (self.resource, self.ceiling, self.observed), self.__dict__


@dataclass(frozen=True, slots=True)
class SplitProposalReceipt:
    proposal_id: int
    operation_id: str
    replayed: bool
    snapshot_digest: str
    evidence_digest: str
    evidence_bytes: int
    snapshot_size: int
    candidate_count: int
    membership_count: int
    selected_count: int
    possible_count: int
    forced_count: int
    membership_ambiguous_count: int
    participation_ambiguous_count: int
    objectives: tuple[tuple[Currency, SplitObjective], ...]


CAPS = {"inputs": 10_000, "groups": 25_000, "members": 100_000, "evidence_bytes": 64 * 1024**2}


def _check(resource, observed):
    if observed > CAPS[resource]:
        raise SplitProposalLimitError(resource, CAPS[resource], observed)


def _receipt(db, row, replayed):
    objectives = db.execute("""
        SELECT currency,settled_minor_units,settled_left_transactions,evidence_score
        FROM split_proposal_objectives WHERE proposal_id=? ORDER BY currency
    """, (row["id"],))
    return SplitProposalReceipt(row["id"], row["operation_id"], replayed, row["snapshot_digest"],
                                row["evidence_digest"], row["evidence_bytes"], row["snapshot_size"],
                                row["candidate_count"], row["membership_count"], row["selected_count"],
                                row["possible_count"], row["forced_count"], row["membership_ambiguous_count"],
                                row["participation_ambiguous_count"], tuple(Objective(*x).public() for x in objectives))


def _lookup(db, operation, configuration, schema_error):
    if pair._operation(db, operation, "split_proposal") is None:
        return None
    row = db.execute("""SELECT p.* FROM split_proposals p JOIN reconciliation_operations o
        ON p.id=o.proposal_id AND p.operation_id=o.operation_id WHERE o.operation_id=?""", (operation,)).fetchone()
    if row is None:
        raise schema_error("Missing split proposal receipt")
    if row["configuration"] != configuration:
        raise pair.OperationConflict(f"Different split configuration for {operation!r}")
    return _receipt(db, row, True)


def _prepare(rows, config, decode, fault, caps):
    p = config.policy
    transactions = [decode(row)[0] for row in rows]
    # Stop candidate construction at the first unavoidable publication excess.
    limits = config.limits
    effective = replace(limits, max_candidates=min(limits.max_candidates, caps["groups"]),
                        max_memberships=min(limits.max_memberships, caps["members"]))
    try:
        result = reconcile_splits((t for t in transactions if t.source == p.left_source),
                                  (t for t in transactions if t.source == p.right_source), p,
                                  max_group_size=config.max_group_size, limits=effective)
    except _BudgetExceeded as exc:
        for name, resource in (("max_candidates", "groups"), ("max_memberships", "members")):
            if getattr(limits, name) > caps[resource] and exc.resource == name:
                raise SplitProposalLimitError(resource, caps[resource], exc.observed) from exc
        raise
    fault("solved")
    return Evidence.project(rows, transactions, result)


def _publish(db, operation, configuration, summary, data, fault):
    columns = ",".join(summary)
    params = ",".join("?" for _ in summary)
    pid = db.execute(f"""INSERT INTO split_proposals(operation_id,configuration,encoding_version,{columns})
                         VALUES (?,?,1,{params})""", (operation, configuration, *summary.values())).lastrowid
    fault("proposal_created")
    db.execute("INSERT INTO split_proposal_audit(proposal_id,event) VALUES (?,'started')", (pid,))
    fault("audit_started")
    for name in ("inputs", "groups", "members", "decisions", "objectives"):
        fields = RECORDS[name]._fields
        db.executemany(f"INSERT INTO split_proposal_{name}(proposal_id,{','.join(fields)}) "
                       f"VALUES (?{',?' * len(fields)})", ((pid, *row) for row in getattr(data, name)))
        fault(name + "_persisted")
    db.execute("INSERT INTO split_proposal_audit(proposal_id,event) VALUES (?,'committed')", (pid,))
    fault("audit_committed")
    return SplitProposalReceipt(pid, operation, False, **summary, objectives=tuple(o.public() for o in data.objectives))


def execute(db, decode, operation, policy, size, limits, fault, schema_error):
    pair._validate_operation_id(operation)
    config = Configuration.capture(policy, size, limits)
    configuration = encode(config.record)
    with pair._transaction(db, "BEGIN"):
        previous = _lookup(db, operation, configuration, schema_error)
        if previous:
            return previous
        limit = min(config.limits.max_transactions, CAPS["inputs"])
        rows = pair._snapshot(db, config.policy, limit + 1)
    if len(rows) > config.limits.max_transactions:
        raise ReconciliationLimitError("Split settlement limit exceeded: max_transactions")
    _check("inputs", len(rows))
    fault("snapshot_acquired")
    data = _prepare(rows, config, decode, fault, CAPS)
    _check("groups", len(data.groups))
    _check("members", len(data.members))
    fault("evidence_prepared")
    validate(data, config, decode)
    summary = data.summary(config, lambda n: _check("evidence_bytes", n))
    fault("plan_computed")
    with pair._transaction(db, "BEGIN IMMEDIATE"):
        fault("writer_acquired")
        previous = _lookup(db, operation, configuration, schema_error)
        if previous:
            return previous
        if rows != pair._snapshot(db, config.policy, len(rows) + 1):
            raise pair.StaleReconciliation("Eligible split inputs changed")
        fault("snapshot_validated")
        receipt = _publish(db, operation, configuration, summary, data, fault)
        fault("before_commit")
        db.commit()
    fault("after_commit")
    return receipt


def details(db, operation):
    pair._validate_operation_id(operation)
    row = db.execute("SELECT * FROM split_proposals WHERE operation_id=?", (operation,)).fetchone()
    if row is None:
        return None
    receipt = _receipt(db, row, False)
    audit = db.execute("""SELECT event,occurred_at FROM split_proposal_audit
                          WHERE proposal_id=? ORDER BY event DESC""", (row["id"],))
    return {**{key: getattr(receipt, key) for key in receipt.__slots__},
            "configuration": Configuration.load(row["configuration"]).details(),
            "encoding_version": row["encoding_version"], "created_at": row["created_at"],
            "audit": [dict(event) for event in audit]}


def page(db, operation, name, after, limit, group_id=None):
    pair._validate_operation_id(operation)
    if type(after) is not int or not 0 <= after < 2**63 or type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("Invalid split proposal cursor or page size")
    if group_id is not None and (type(group_id) is not int or not 1 <= group_id < 2**63):
        raise ValueError("Invalid group_id")
    row = db.execute("SELECT id FROM split_proposals WHERE operation_id=?", (operation,)).fetchone()
    if row is None:
        raise SplitProposalNotFound(operation)
    args = [row[0], after]
    extra = join = predicate = ""
    if name == "inputs":
        extra = (",d.selected_group_id,d.possible_group_count,d.can_be_unmatched,"
                 "d.membership_ambiguous,d.participation_ambiguous")
        join = "JOIN split_proposal_decisions d USING (proposal_id,input_id)"
    if name == "members":
        extra = ",i.variant_id"
        join = "JOIN split_proposal_inputs i USING (proposal_id,input_id)"
        if group_id is not None:
            predicate = "AND t.group_id=?"
            args.append(group_id)
    key = RECORDS[name]._fields[0]
    rows = db.execute(f"""SELECT t.*{extra} FROM split_proposal_{name} t {join}
        WHERE t.proposal_id=? AND t.{key}>? {predicate} ORDER BY t.{key} LIMIT ?""", (*args, limit))
    result = []
    for row in rows:
        item = dict(row)
        for field in ("settled_minor_units", "evidence_score", "amount_units"):
            if field in item:
                item[field] = int(item[field])
        for field in ("selected", "possible_in_optimum", "forced_in_every_optimum", "can_be_unmatched",
                      "membership_ambiguous", "participation_ambiguous"):
            if field in item:
                item[field] = bool(item[field])
        result.append(item)
    return result


def verify(db, decode, schema_error):
    for row in db.execute("SELECT * FROM split_proposals"):
        pid = row["id"]
        try:
            config = Configuration.load(row["configuration"])
            data = Evidence.read(db, pid)
            validate(data, config, decode)
            audit = db.execute("SELECT event FROM split_proposal_audit WHERE proposal_id=? ORDER BY event", (pid,))
            if [x[0] for x in audit] != ["committed", "started"]:
                raise ValueError("Incomplete proposal audit")
            for key, value in data.summary(config).items():
                if row[key] != value:
                    raise ValueError(f"Inconsistent {key}")
        except (ValueError, TypeError, LookupError, ArithmeticError) as exc:
            raise schema_error(f"Invalid split proposal {pid}: {exc}") from exc
