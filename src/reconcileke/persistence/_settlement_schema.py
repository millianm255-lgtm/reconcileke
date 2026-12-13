"""Migration 5. Separate immutable histories share one active transaction key."""

from . import _lifecycle_schema as v3
from . import _proposal_schema as v4

# Both commands use the same canonical provenance rules as pair reversals.
_RECEIPT = f"""
        id INTEGER PRIMARY KEY CHECK(id>0),
        operation_id TEXT NOT NULL UNIQUE CHECK(length(operation_id) BETWEEN 1 AND 128
            AND instr(operation_id,char(0))=0 AND length(trim(operation_id,{v3._WHITESPACE}))>0),
        actor TEXT NOT NULL CHECK(length(actor) BETWEEN 1 AND 128
            AND instr(actor,char(0))=0 AND actor=trim(actor,{v3._WHITESPACE})),
        reason TEXT NOT NULL CHECK(length(reason) BETWEEN 1 AND 1024
            AND instr(reason,char(0))=0 AND reason=trim(reason,{v3._WHITESPACE})),
        occurred_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
            CHECK(occurred_at IS strftime('%Y-%m-%dT%H:%M:%fZ',occurred_at))"""

_BRANCHES = {
    "reconciliation": ("run_id", "reconciliation_runs"),
    "reversal": ("reversal_id", "reconciliation_reversals"),
    "split_proposal": ("proposal_id", "split_proposals"),
    "split_confirmation": ("confirmation_id", "split_confirmations"),
    "split_reversal": ("split_reversal_id", "split_settlement_reversals"),
}


def _registry():
    columns = ["operation_id TEXT PRIMARY KEY", "kind TEXT NOT NULL"]
    checks, refs = [], []
    for kind, (key, table) in _BRANCHES.items():
        columns.append(f"{key} INTEGER")
        checks.append(f"(kind='{kind}' AND {key} IS NOT NULL)")
        refs.append(f"FOREIGN KEY({key},operation_id) REFERENCES {table}(id,operation_id) "
                    "DEFERRABLE INITIALLY DEFERRED")
    populated = "+".join(f"({key} IS NOT NULL)" for key, _ in _BRANCHES.values())
    columns.extend([f"CHECK({populated}=1)", "CHECK(" + " OR ".join(checks) + ")", *refs])
    return "CREATE TABLE reconciliation_operations (" + ",\n".join(columns) + ") STRICT, WITHOUT ROWID"


TABLES = {
    "reconciliation_operations": _registry(),
    "split_confirmations": f"""CREATE TABLE split_confirmations ({_RECEIPT},
        proposal_id INTEGER NOT NULL,
        proposal_operation_id TEXT NOT NULL,
        settlement_count INTEGER NOT NULL CHECK(settlement_count >= 0),
        membership_count INTEGER NOT NULL CHECK(membership_count >= 0),
        terminal TEXT GENERATED ALWAYS AS ('committed') VIRTUAL,
        UNIQUE(id,operation_id),
        UNIQUE(id,proposal_id),
        FOREIGN KEY(proposal_id,proposal_operation_id) REFERENCES split_proposals(id,operation_id),
        FOREIGN KEY(id,terminal) REFERENCES split_confirmation_audit(confirmation_id,event)
            DEFERRABLE INITIALLY DEFERRED
    ) STRICT""",
    "split_confirmation_audit": """CREATE TABLE split_confirmation_audit (
        confirmation_id INTEGER NOT NULL REFERENCES split_confirmations(id),
        event TEXT NOT NULL CHECK(event IN ('started','committed')),
        occurred_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(confirmation_id,event)
    ) STRICT, WITHOUT ROWID""",
    "split_settlements": """CREATE TABLE split_settlements (
        id INTEGER PRIMARY KEY CHECK(id>0),
        confirmation_id INTEGER NOT NULL,
        proposal_id INTEGER NOT NULL,
        group_id INTEGER NOT NULL,
        UNIQUE(confirmation_id,group_id),
        FOREIGN KEY(confirmation_id,proposal_id) REFERENCES split_confirmations(id,proposal_id),
        FOREIGN KEY(proposal_id,group_id) REFERENCES split_proposal_groups(proposal_id,group_id)
    ) STRICT""",
    "split_settlements_page": """CREATE INDEX split_settlements_page ON split_settlements(confirmation_id,id)""",
    "split_settlement_members": """CREATE TABLE split_settlement_members (
        settlement_id INTEGER NOT NULL REFERENCES split_settlements(id),
        membership_id INTEGER NOT NULL,
        transaction_id INTEGER NOT NULL REFERENCES transaction_variants(id),
        PRIMARY KEY(settlement_id,membership_id),
        UNIQUE(transaction_id,settlement_id)
    ) STRICT, WITHOUT ROWID""",
    "split_settlement_reversals": f"""CREATE TABLE split_settlement_reversals ({_RECEIPT},
        settlement_id INTEGER NOT NULL UNIQUE REFERENCES split_settlements(id),
        UNIQUE(id,operation_id)
    ) STRICT""",
    "reconciliation_active_reservations": """CREATE TABLE reconciliation_active_reservations (
        transaction_id INTEGER PRIMARY KEY,
        assignment_id INTEGER,
        settlement_id INTEGER,
        CHECK((assignment_id IS NULL) <> (settlement_id IS NULL)),
        FOREIGN KEY(transaction_id,assignment_id)
            REFERENCES reconciliation_participation(transaction_id,assignment_id),
        FOREIGN KEY(transaction_id,settlement_id)
            REFERENCES split_settlement_members(transaction_id,settlement_id)
    ) STRICT""",
    "reconciliation_active_by_assignment": v3.TABLES["reconciliation_active_by_assignment"],
    "reconciliation_active_by_settlement": """CREATE INDEX reconciliation_active_by_settlement
        ON reconciliation_active_reservations(settlement_id)""",
}

TRIGGERS = {
    **{name: sql for name, sql in v4.TRIGGERS.items() if name.startswith("reconciliation_operations_")},
    "reconciliation_active_no_update": v3.TRIGGERS["reconciliation_active_no_update"],
    "reconciliation_membership_reserve": """CREATE TRIGGER reconciliation_membership_reserve
        AFTER INSERT ON reconciliation_participation BEGIN
        INSERT INTO reconciliation_active_reservations(transaction_id,assignment_id)
            VALUES(NEW.transaction_id,NEW.assignment_id);
    END""",
    "reconciliation_active_validate_insert": """CREATE TRIGGER reconciliation_active_validate_insert
        BEFORE INSERT ON reconciliation_active_reservations
        WHEN EXISTS(SELECT 1 FROM reconciliation_active_reservations WHERE transaction_id=NEW.transaction_id)
          OR EXISTS(SELECT 1 FROM reconciliation_reversals WHERE assignment_id=NEW.assignment_id)
          OR EXISTS(SELECT 1 FROM split_settlement_reversals WHERE settlement_id=NEW.settlement_id)
        BEGIN SELECT RAISE(ABORT,'ineligible active reservation'); END""",
    "reconciliation_active_release_guard": """CREATE TRIGGER reconciliation_active_release_guard
        BEFORE DELETE ON reconciliation_active_reservations
        WHEN NOT EXISTS(SELECT 1 FROM reconciliation_reversals WHERE assignment_id=OLD.assignment_id)
         AND NOT EXISTS(SELECT 1 FROM split_settlement_reversals WHERE settlement_id=OLD.settlement_id)
        BEGIN SELECT RAISE(ABORT,'reservation release requires reversal'); END""",
    "split_confirmation_register": """CREATE TRIGGER split_confirmation_register AFTER INSERT ON split_confirmations
        BEGIN
        INSERT INTO reconciliation_operations(operation_id,kind,confirmation_id)
            VALUES(NEW.operation_id,'split_confirmation',NEW.id);
    END""",
    "split_settlement_eligible": """CREATE TRIGGER split_settlement_eligible BEFORE INSERT ON split_settlements
        WHEN NOT EXISTS(SELECT 1 FROM split_proposal_groups g
            JOIN split_confirmations c ON c.proposal_id=g.proposal_id
            JOIN split_proposal_audit a ON a.proposal_id=g.proposal_id AND a.event='committed'
            WHERE c.id=NEW.confirmation_id AND g.proposal_id=NEW.proposal_id AND g.group_id=NEW.group_id
                AND g.forced_in_every_optimum=1)
        OR EXISTS(SELECT 1 FROM split_confirmation_audit WHERE confirmation_id=NEW.confirmation_id
            AND event='committed')
        BEGIN SELECT RAISE(ABORT,'ineligible or sealed settlement'); END""",
    "split_member_eligible": """CREATE TRIGGER split_member_eligible BEFORE INSERT ON split_settlement_members
        WHEN NOT EXISTS(SELECT 1 FROM split_settlements s
            JOIN split_proposal_members m ON m.proposal_id=s.proposal_id AND m.group_id=s.group_id
            JOIN split_proposal_inputs i ON i.proposal_id=m.proposal_id AND i.input_id=m.input_id
            JOIN financial_transactions v ON v.id=i.variant_id AND v.status='posted'
            JOIN import_batches b ON b.id=v.batch_id AND b.status='completed'
            WHERE s.id=NEW.settlement_id AND m.membership_id=NEW.membership_id AND i.variant_id=NEW.transaction_id
              AND NOT EXISTS(SELECT 1 FROM split_confirmation_audit
                  WHERE confirmation_id=s.confirmation_id AND event='committed'))
        BEGIN SELECT RAISE(ABORT,'ineligible or sealed settlement member'); END""",
    "split_member_reserve": """CREATE TRIGGER split_member_reserve AFTER INSERT ON split_settlement_members BEGIN
        INSERT INTO reconciliation_active_reservations(transaction_id,settlement_id)
            VALUES(NEW.transaction_id,NEW.settlement_id);
    END""",
    "split_confirmation_terminal": """CREATE TRIGGER split_confirmation_terminal BEFORE INSERT ON split_confirmation_audit
        WHEN NEW.event='committed' AND NOT EXISTS(
            SELECT 1 FROM split_confirmations c
            JOIN split_proposal_audit a ON a.proposal_id=c.proposal_id AND a.event='committed'
            JOIN split_confirmation_audit start ON start.confirmation_id=c.id AND start.event='started'
            WHERE c.id=NEW.confirmation_id
              AND c.settlement_count=(SELECT count(*) FROM split_proposal_groups
                    WHERE proposal_id=c.proposal_id AND forced_in_every_optimum)
              AND c.settlement_count=(SELECT count(*) FROM split_settlements WHERE confirmation_id=c.id)
              AND c.membership_count=(SELECT count(*) FROM split_settlements s
                    JOIN split_settlement_members h ON h.settlement_id=s.id WHERE s.confirmation_id=c.id)
              AND NOT EXISTS(SELECT 1 FROM split_settlements s WHERE s.confirmation_id=c.id
                    AND (SELECT count(*) FROM split_settlement_members WHERE settlement_id=s.id)<2)
              AND NOT EXISTS(SELECT 1 FROM split_settlements s JOIN split_proposal_members m
                    ON m.proposal_id=s.proposal_id AND m.group_id=s.group_id
                    JOIN split_proposal_inputs i ON i.proposal_id=m.proposal_id AND i.input_id=m.input_id
                    WHERE s.confirmation_id=c.id AND NOT EXISTS(
                        SELECT 1 FROM reconciliation_active_reservations
                        WHERE settlement_id=s.id AND transaction_id=i.variant_id))
        ) BEGIN SELECT RAISE(ABORT,'incomplete split confirmation'); END""",
    "split_reversal_validate": """CREATE TRIGGER split_reversal_validate BEFORE INSERT ON split_settlement_reversals
        WHEN NOT EXISTS(SELECT 1 FROM split_settlements s JOIN split_confirmation_audit a
            ON a.confirmation_id=s.confirmation_id AND a.event='committed'
            WHERE s.id=NEW.settlement_id
              AND (SELECT count(*) FROM split_settlement_members WHERE settlement_id=s.id)
                = (SELECT count(*) FROM split_proposal_members WHERE proposal_id=s.proposal_id AND group_id=s.group_id)
              AND (SELECT count(*) FROM reconciliation_active_reservations WHERE settlement_id=s.id)
                = (SELECT count(*) FROM split_proposal_members WHERE proposal_id=s.proposal_id AND group_id=s.group_id)
              AND NOT EXISTS(SELECT 1 FROM split_proposal_members m JOIN split_proposal_inputs i
                ON i.proposal_id=m.proposal_id AND i.input_id=m.input_id
                WHERE m.proposal_id=s.proposal_id AND m.group_id=s.group_id AND NOT EXISTS(
                    SELECT 1 FROM reconciliation_active_reservations r JOIN split_settlement_members h
                    ON h.settlement_id=r.settlement_id AND h.transaction_id=r.transaction_id
                    WHERE r.settlement_id=s.id AND r.transaction_id=i.variant_id AND h.membership_id=m.membership_id)))
        BEGIN SELECT RAISE(ABORT,'incomplete settlement ownership'); END""",
    "split_reversal_publish": """CREATE TRIGGER split_reversal_publish AFTER INSERT ON split_settlement_reversals BEGIN
        INSERT INTO reconciliation_operations(operation_id,kind,split_reversal_id)
            VALUES(NEW.operation_id,'split_reversal',NEW.id);
        DELETE FROM reconciliation_active_reservations WHERE settlement_id=NEW.settlement_id;
    END""",
}

for table, keys in {
    "split_confirmations": ("id", "operation_id"),
    "split_confirmation_audit": ("confirmation_id event",),
    "split_settlements": ("id", "confirmation_id group_id"),
    "split_settlement_members": ("settlement_id membership_id", "transaction_id settlement_id"),
    "split_settlement_reversals": ("id", "operation_id", "settlement_id"),
}.items():
    for action in ("UPDATE", "DELETE"):
        name = f"{table}_no_{action.lower()}"
        TRIGGERS[name] = f"""CREATE TRIGGER {name} BEFORE {action} ON {table}
            BEGIN SELECT RAISE(ABORT,'immutable settlement history'); END"""
    name = f"{table}_no_replace"
    collision = " OR ".join(" AND ".join(f"{k}=NEW.{k}" for k in key.split()) for key in keys)
    TRIGGERS[name] = f"""CREATE TRIGGER {name} BEFORE INSERT ON {table}
        WHEN EXISTS(SELECT 1 FROM {table} WHERE {collision})
        BEGIN SELECT RAISE(ABORT,'immutable settlement history'); END"""

for action in ("insert", "update"):
    for target in ("variant", "batch"):
        old = f"reconciliation_eligible_{target}_{action}"
        name = f"split_eligible_{target}_{action}"
        TRIGGERS[name] = v3.V2_OBJECTS[old].replace(old, name).replace(
            "reconciliation_participation", "split_settlement_members")

OBJECTS = {**TABLES, **TRIGGERS}
STATEMENTS = (
    "CREATE TEMP TABLE v5_active AS SELECT transaction_id,assignment_id FROM reconciliation_active_reservations",
    "CREATE TEMP TABLE v5_operations AS SELECT * FROM reconciliation_operations",
    "DROP TRIGGER reconciliation_membership_reserve",
    "DROP TABLE reconciliation_active_reservations",
    "DROP TABLE reconciliation_operations",
    *TABLES.values(),
    "INSERT INTO reconciliation_active_reservations(transaction_id,assignment_id) SELECT * FROM temp.v5_active",
    """INSERT INTO reconciliation_operations(operation_id,kind,run_id,reversal_id,proposal_id)
       SELECT * FROM temp.v5_operations""",
    "DROP TABLE temp.v5_active",
    "DROP TABLE temp.v5_operations",
    *TRIGGERS.values(),
)
