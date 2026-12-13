"""Proposal v1 records, canonical byte stream and structural verification.

The named tuples specify both the tagged array field order and SQL bindings.
No proof graph or enumeration of alternative packings is needed.
"""

import hashlib
import json
from collections import Counter
from dataclasses import dataclass
from datetime import timedelta
from itertools import groupby
from typing import NamedTuple

from ..money import Currency
from ..reconciliation import DirectionRelation, ReconciliationPolicy
from ..reconciliation.split import SplitLimits, SplitObjective
from ..transactions import TransactionSource

LIMIT_NAMES = (
    "max_transactions", "max_candidate_work", "max_candidates", "max_memberships",
    "max_component_transactions", "max_component_candidates", "max_search_states",
    "max_search_work", "max_ambiguity_work",
)


def encode(record):
    return json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


@dataclass(frozen=True)
class Configuration:
    policy: ReconciliationPolicy
    max_group_size: int
    limits: SplitLimits

    @property
    def record(self):
        p = self.policy
        return ("config", 1, 1, p.left_source.identifier, p.right_source.identifier, p.direction.value,
                str(p.timestamp_tolerance // timedelta(microseconds=1)), str(self.max_group_size),
                [str(getattr(self.limits, k)) for k in LIMIT_NAMES])

    @classmethod
    def capture(cls, policy, size, limits):
        if not isinstance(policy, ReconciliationPolicy) or not isinstance(limits, SplitLimits):
            raise TypeError("Expected a ReconciliationPolicy and SplitLimits")
        if type(size) is not int or size < 2:
            raise ValueError("max_group_size must be an integer of at least two")
        captured = ReconciliationPolicy(
            TransactionSource(policy.left_source.identifier), TransactionSource(policy.right_source.identifier),
            DirectionRelation(policy.direction),
            timedelta(microseconds=policy.timestamp_tolerance // timedelta(microseconds=1)),
        )
        return cls(captured, size, SplitLimits(**{k: getattr(limits, k) for k in LIMIT_NAMES}))

    @classmethod
    def load(cls, text):
        _, _, _, left, right, direction, tolerance, size, limits = json.loads(text)
        policy = ReconciliationPolicy(TransactionSource(left), TransactionSource(right),
                                      DirectionRelation(direction), timedelta(microseconds=int(tolerance)))
        config = cls.capture(policy, int(size), SplitLimits(**dict(zip(LIMIT_NAMES, map(int, limits), strict=True))))
        if encode(config.record) != text:
            raise ValueError("Invalid or unsupported split configuration")
        return config

    def details(self):
        _, version, solver, left, right, direction, tolerance, size, limits = self.record
        return dict(configuration_version=version, solver_semantics_version=solver, left_source=left,
                    right_source=right, direction=direction, tolerance_microseconds=int(tolerance),
                    max_group_size=int(size), limits=dict(zip(LIMIT_NAMES, map(int, limits))))


class Input(NamedTuple):
    input_id: int
    variant_id: int
    identity_id: int
    batch_id: int
    record_number: int
    start_line: int
    end_line: int
    accepted_id: int | None
    amount_units: str
    currency: str
    occurred_at: str
    direction: str
    status: str
    fingerprint_version: int
    fingerprint_digest: str
    source: str
    reference: str
    side: str


class Decision(NamedTuple):
    input_id: int
    selected_group_id: int | None
    possible_group_count: int
    can_be_unmatched: bool
    membership_ambiguous: bool
    participation_ambiguous: bool


class Group(NamedTuple):
    group_id: int
    currency: str
    settled_minor_units: str
    settled_left_transactions: int
    evidence_score: str
    selected: bool
    possible_in_optimum: bool
    forced_in_every_optimum: bool


class Member(NamedTuple):
    membership_id: int
    group_id: int
    side: str
    position: int
    input_id: int


class Objective(NamedTuple):
    currency: str
    settled_minor_units: str
    settled_left_transactions: int
    evidence_score: str

    def public(self):
        return Currency(self.currency), SplitObjective(int(self.settled_minor_units),
                                                      self.settled_left_transactions, int(self.evidence_score))


# Canonical collection order. The first field is always the stable sort key.
RECORDS = {"inputs": Input, "decisions": Decision, "groups": Group, "members": Member, "objectives": Objective}


@dataclass
class Evidence:
    inputs: list[Input]
    decisions: list[Decision]
    groups: list[Group]
    members: list[Member]
    objectives: list[Objective]

    @classmethod
    def project(cls, rows, transactions, result):
        ids = {tx: i for i, tx in enumerate(transactions, 1)}
        groups, members, selected = [], [], {}
        for gid, d in enumerate(result.candidates, 1):
            g = d.group
            o = g.objective
            groups.append(Group(gid, g.currency.value, str(o.settled_minor_units), o.settled_left_transactions,
                                str(o.evidence_score), d.selected, d.possible_in_optimum, d.forced_in_every_optimum))
            for side, parts in (("left", g.left), ("right", g.right)):
                for pos, tx in enumerate(parts, 1):
                    members.append(Member(len(members) + 1, gid, side, pos, ids[tx]))
            if d.selected:
                selected[id(g)] = gid
        by_tx = {d.transaction: (side, d) for side, feed in (("left", result.left), ("right", result.right))
                 for d in feed}
        inputs, decisions = [], []
        for i, (row, tx) in enumerate(zip(rows, transactions, strict=True), 1):
            side, d = by_tx[tx]
            inputs.append(Input(i, *row, side))
            decisions.append(Decision(i, None if d.selected_group is None else selected[id(d.selected_group)],
                                      d.possible_group_count, d.can_be_unmatched, d.membership_ambiguous,
                                      d.participation_ambiguous))
        objectives = [Objective(c.value, str(o.settled_minor_units), o.settled_left_transactions,
                                str(o.evidence_score)) for c, o in result.objectives]
        return cls(inputs, decisions, groups, members, objectives)

    @classmethod
    def read(cls, db, pid, check=None):
        collections = {}
        size = 0
        for name, record in RECORDS.items():
            rows = db.execute(f"SELECT {','.join(record._fields)} FROM split_proposal_{name} "
                              f"WHERE proposal_id=? ORDER BY {record._fields[0]}", (pid,))
            items = collections[name] = []
            for row in rows:
                if record in (Decision, Group):
                    if check and any(bit not in (0, 1) for bit in row[-3:]):
                        raise ValueError("Invalid evidence flag")
                    item = record(*row[:-3], *map(bool, row[-3:]))
                else:
                    item = record(*row)
                if check:
                    check("inputs" if name in ("decisions", "objectives") else name, len(items) + 1)
                    size += len((encode((name[:-1], *item)) + "\n").encode())
                    check("evidence_bytes", size)
                items.append(item)
        return cls(**collections)

    def summary(self, config, check_size=None):
        snapshot, evidence = hashlib.sha256(), hashlib.sha256()
        size = 0

        def emit(record, in_snapshot=False):
            nonlocal size
            data = (encode(record) + "\n").encode("utf-8")
            size += len(data)
            if check_size:
                check_size(size)
            if in_snapshot:
                snapshot.update(data)
            evidence.update(data)

        emit(("evidence", 1))
        emit(config.record)
        emit(("snapshot", 1), True)
        for name in RECORDS:
            for row in getattr(self, name):
                emit((name[:-1], *row), name == "inputs")
        return dict(snapshot_digest=snapshot.hexdigest(), evidence_digest=evidence.hexdigest(),
                    evidence_bytes=size, snapshot_size=len(self.inputs), candidate_count=len(self.groups),
                    membership_count=len(self.members), selected_count=sum(g.selected for g in self.groups),
                    possible_count=sum(g.possible_in_optimum for g in self.groups),
                    forced_count=sum(g.forced_in_every_optimum for g in self.groups),
                    membership_ambiguous_count=sum(d.membership_ambiguous for d in self.decisions),
                    participation_ambiguous_count=sum(d.participation_ambiguous for d in self.decisions))


def _require(condition, field):
    if not condition:
        raise ValueError(f"Inconsistent split {field}")


def validate(data, config, decode):
    """Check the historical problem and its arithmetic without solving it."""
    policy = config.policy
    limits = config.limits
    _require(len(data.inputs) <= limits.max_transactions and len(data.groups) <= limits.max_candidates
             and len(data.members) <= limits.max_memberships, "limits")
    feeds = {"left": policy.left_source.identifier, "right": policy.right_source.identifier}
    inputs, times, units, totals = {}, {}, {}, {}
    identities = set()
    for i, row in enumerate(data.inputs, 1):
        _require(row.input_id == i and (i == 1 or row.variant_id > inputs[i-1].variant_id), "input order")
        _require(row.accepted_id is None and row.status == "posted" and feeds[row.side] == row.source
                 and (row.source, row.reference) not in identities, "eligibility")
        identities.add((row.source, row.reference))
        tx, _ = decode(dict(row._asdict(), id=row.variant_id))
        _require(tx.occurred_at.isoformat(timespec="microseconds") == row.occurred_at, "timestamp")
        inputs[i], times[i], units[i] = row, tx.occurred_at, int(row.amount_units)
        totals[row.currency] = [0, 0, 0]

    possible, selected = Counter(), {}
    blocks = groupby(data.members, key=lambda m: m.group_id)
    previous = None
    mid = 0
    for gid, (g, (key, members)) in enumerate(zip(data.groups, blocks, strict=True), 1):
        _require(g.group_id == gid == key and g.forced_in_every_optimum <= g.selected <= g.possible_in_optimum,
                 "group flags or order")
        left, right, seen = [], [], set()
        for m in members:
            mid += 1
            i = m.input_id
            row = inputs[i]
            side = left if m.side == "left" else right
            _require(m.membership_id == mid and m.position == len(side) + 1 and i not in seen
                     and m.side == row.side and row.currency == g.currency and not (side is left and right)
                     and (not side or inputs[side[-1]].reference < row.reference), "membership")
            side.append(i)
            seen.add(i)
            if g.possible_in_optimum:
                possible[i] += 1
            if g.selected:
                _require(i not in selected, "selected overlap")
                selected[i] = gid
        _require(min(len(left), len(right)) == 1 and len(seen) <= config.max_group_size, "shape")
        order = tuple(tuple(inputs[i].reference for i in side) for side in (left, right))
        _require(previous is None or previous < order, "candidate order")
        previous = order
        value = sum(units[i] for i in left)
        _require(value == sum(units[i] for i in right) and str(value) == g.settled_minor_units
                 and len(left) == g.settled_left_transactions, "conservation")
        gap = timedelta()
        for a in left:
            for b in right:
                _require((inputs[a].direction == inputs[b].direction) == (policy.direction == DirectionRelation.SAME),
                         "direction")
                gap = max(gap, abs(times[a] - times[b]))
        score = (policy.timestamp_tolerance - gap) // timedelta(microseconds=1)
        _require(score >= 0 and str(score) == g.evidence_score, "evidence")
        if g.selected:
            t = totals[g.currency]
            t[0] += value
            t[1] += len(left)
            t[2] += score

    _require(data.objectives == [Objective(c, str(v), n, str(s)) for c, (v, n, s) in sorted(totals.items())],
             "objectives")
    _require(len(data.decisions) == len(inputs), "decision count")
    for i, d in enumerate(data.decisions, 1):
        n, skip = possible[i], d.can_be_unmatched
        _require(d == Decision(i, selected.get(i), n, skip, n + skip > 1, n > 0 and skip)
                 and (skip or i in selected), "decision")
    for m in data.members:
        g = data.groups[m.group_id - 1]
        if g.possible_in_optimum:
            d = data.decisions[m.input_id - 1]
            _require(g.forced_in_every_optimum == (d.possible_group_count == 1 and not d.can_be_unmatched),
                     "forced membership")
