"""Migration 4: immutable proposal evidence and three-kind receipt registry."""

from . import _lifecycle_schema as v3


def _decimal(name, positive=False):
    first = f"substr({name},1,1) BETWEEN '1' AND '9'"
    if not positive:
        first = f"({name} = '0' OR {first})"
    return f"""{name} TEXT NOT NULL CHECK ({first} AND instr({name},char(0)) = 0
        AND {name} NOT GLOB '*[^0-9]*')"""


TABLES = {
    "split_proposals": f"""CREATE TABLE split_proposals (
        id INTEGER PRIMARY KEY,
        operation_id TEXT NOT NULL UNIQUE CHECK (length(operation_id) BETWEEN 1 AND 128
            AND instr(operation_id,char(0)) = 0 AND length(trim(operation_id,{v3._WHITESPACE})) > 0),
        configuration TEXT NOT NULL,
        encoding_version INTEGER NOT NULL CHECK (encoding_version = 1),
        snapshot_digest TEXT NOT NULL CHECK (length(snapshot_digest) = 64),
        evidence_digest TEXT NOT NULL CHECK (length(evidence_digest) = 64),
        evidence_bytes INTEGER NOT NULL CHECK (evidence_bytes > 0),
        snapshot_size INTEGER NOT NULL CHECK (snapshot_size >= 0),
        candidate_count INTEGER NOT NULL CHECK (candidate_count >= 0),
        membership_count INTEGER NOT NULL CHECK (membership_count >= 0),
        selected_count INTEGER NOT NULL CHECK (selected_count BETWEEN 0 AND possible_count),
        possible_count INTEGER NOT NULL CHECK (possible_count BETWEEN 0 AND candidate_count),
        forced_count INTEGER NOT NULL CHECK (forced_count BETWEEN 0 AND selected_count),
        membership_ambiguous_count INTEGER NOT NULL CHECK (membership_ambiguous_count BETWEEN 0 AND snapshot_size),
        participation_ambiguous_count INTEGER NOT NULL CHECK (
            participation_ambiguous_count BETWEEN 0 AND membership_ambiguous_count),
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        terminal TEXT GENERATED ALWAYS AS ('committed') VIRTUAL,
        UNIQUE (id,operation_id),
        FOREIGN KEY (id,terminal) REFERENCES split_proposal_audit(proposal_id,event)
            DEFERRABLE INITIALLY DEFERRED
    ) STRICT""",
    "reconciliation_operations": """CREATE TABLE reconciliation_operations (
        operation_id TEXT PRIMARY KEY NOT NULL,
        kind TEXT NOT NULL,
        run_id INTEGER,
        reversal_id INTEGER,
        proposal_id INTEGER,
        CHECK ((kind = 'reconciliation' AND run_id IS NOT NULL AND reversal_id IS NULL AND proposal_id IS NULL)
            OR (kind = 'reversal' AND reversal_id IS NOT NULL AND run_id IS NULL AND proposal_id IS NULL)
            OR (kind = 'split_proposal' AND proposal_id IS NOT NULL AND reversal_id IS NULL AND run_id IS NULL)),
        FOREIGN KEY (run_id,operation_id) REFERENCES reconciliation_runs(id,operation_id)
            DEFERRABLE INITIALLY DEFERRED,
        FOREIGN KEY (reversal_id,operation_id) REFERENCES reconciliation_reversals(id,operation_id)
            DEFERRABLE INITIALLY DEFERRED,
        FOREIGN KEY (proposal_id,operation_id) REFERENCES split_proposals(id,operation_id)
            DEFERRABLE INITIALLY DEFERRED
    ) STRICT, WITHOUT ROWID""",
}

# Each list of keys includes every uniqueness constraint that REPLACE could hit.
_CHILDREN = {
    "inputs": (("input_id", "variant_id", "source reference"), f"""
        input_id INTEGER NOT NULL CHECK (input_id > 0),
        variant_id INTEGER NOT NULL REFERENCES transaction_variants(id),
        identity_id INTEGER NOT NULL, batch_id INTEGER NOT NULL,
        record_number INTEGER NOT NULL CHECK (record_number > 0),
        start_line INTEGER NOT NULL CHECK (start_line >= 0),
        end_line INTEGER NOT NULL CHECK (end_line >= start_line),
        accepted_id INTEGER CHECK (accepted_id IS NULL),
        {_decimal('amount_units', True)} CHECK (length(amount_units) <= 38),
        currency TEXT NOT NULL, occurred_at TEXT NOT NULL,
        direction TEXT NOT NULL CHECK (direction IN ('inflow','outflow')),
        status TEXT NOT NULL CHECK (status = 'posted'),
        fingerprint_version INTEGER NOT NULL, fingerprint_digest TEXT NOT NULL,
        source TEXT NOT NULL, reference TEXT NOT NULL,
        side TEXT NOT NULL CHECK (side IN ('left','right')),
        UNIQUE (proposal_id,input_id,side)"""),
    "groups": (("group_id",), f"""
        group_id INTEGER NOT NULL CHECK (group_id > 0), currency TEXT NOT NULL,
        {_decimal('settled_minor_units', True)},
        settled_left_transactions INTEGER NOT NULL CHECK (settled_left_transactions > 0),
        {_decimal('evidence_score')},
        selected INTEGER NOT NULL CHECK (selected IN (0,1)),
        possible_in_optimum INTEGER NOT NULL CHECK (possible_in_optimum IN (0,1)),
        forced_in_every_optimum INTEGER NOT NULL CHECK (forced_in_every_optimum IN (0,1)),
        CHECK (forced_in_every_optimum <= selected AND selected <= possible_in_optimum)"""),
    "decisions": (("input_id",), """
        input_id INTEGER NOT NULL, selected_group_id INTEGER,
        possible_group_count INTEGER NOT NULL CHECK (possible_group_count >= 0),
        can_be_unmatched INTEGER NOT NULL CHECK (can_be_unmatched IN (0,1)),
        membership_ambiguous INTEGER NOT NULL CHECK (membership_ambiguous = (possible_group_count + can_be_unmatched > 1)),
        participation_ambiguous INTEGER NOT NULL CHECK (participation_ambiguous = (possible_group_count > 0 AND can_be_unmatched)),
        FOREIGN KEY (proposal_id,input_id) REFERENCES split_proposal_inputs(proposal_id,input_id),
        FOREIGN KEY (proposal_id,selected_group_id,input_id)
            REFERENCES split_proposal_members(proposal_id,group_id,input_id)"""),
    "members": (("membership_id", "group_id input_id", "group_id side position"), """
        membership_id INTEGER NOT NULL CHECK (membership_id > 0),
        group_id INTEGER NOT NULL, side TEXT NOT NULL CHECK (side IN ('left','right')),
        position INTEGER NOT NULL CHECK (position > 0), input_id INTEGER NOT NULL,
        FOREIGN KEY (proposal_id,group_id) REFERENCES split_proposal_groups(proposal_id,group_id),
        FOREIGN KEY (proposal_id,input_id,side) REFERENCES split_proposal_inputs(proposal_id,input_id,side)"""),
    "objectives": (("currency",), f"""
        currency TEXT NOT NULL, {_decimal('settled_minor_units')},
        settled_left_transactions INTEGER NOT NULL CHECK (settled_left_transactions >= 0),
        {_decimal('evidence_score')}"""),
    "audit": (("event",), """
        event TEXT NOT NULL CHECK (event IN ('started','committed')),
        occurred_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP"""),
}

TRIGGERS = {
    name: sql for name, sql in v3.TRIGGERS.items() if name.startswith("reconciliation_operations_")
}
TRIGGERS.update({
    "split_register": """CREATE TRIGGER split_register AFTER INSERT ON split_proposals BEGIN
        INSERT INTO reconciliation_operations(operation_id,kind,proposal_id)
        VALUES (NEW.operation_id,'split_proposal',NEW.id);
    END""",
    "split_terminal": """CREATE TRIGGER split_terminal BEFORE INSERT ON split_proposal_audit
    WHEN NEW.event = 'committed' AND NOT EXISTS (
        SELECT 1 FROM split_proposals p WHERE p.id = NEW.proposal_id
        AND EXISTS (SELECT 1 FROM split_proposal_audit WHERE proposal_id=p.id AND event='started')
        AND snapshot_size = (SELECT count(*) FROM split_proposal_inputs WHERE proposal_id=p.id)
        AND membership_count = (SELECT count(*) FROM split_proposal_members WHERE proposal_id=p.id)
        AND (snapshot_size,membership_ambiguous_count,participation_ambiguous_count) =
            (SELECT count(*),total(membership_ambiguous),total(participation_ambiguous)
             FROM split_proposal_decisions WHERE proposal_id=p.id)
        AND (candidate_count,selected_count,possible_count,forced_count) =
            (SELECT count(*),total(selected),total(possible_in_optimum),total(forced_in_every_optimum)
             FROM split_proposal_groups WHERE proposal_id=p.id)
        AND NOT EXISTS (SELECT currency FROM split_proposal_inputs WHERE proposal_id=p.id
            EXCEPT SELECT currency FROM split_proposal_objectives WHERE proposal_id=p.id)
        AND NOT EXISTS (SELECT currency FROM split_proposal_objectives WHERE proposal_id=p.id
            EXCEPT SELECT currency FROM split_proposal_inputs WHERE proposal_id=p.id)
    ) BEGIN SELECT RAISE(ABORT,'incomplete split proposal'); END""",
})


def _protect(table, keys):
    for action in ("UPDATE", "DELETE"):
        name = f"{table}_no_{action.lower()}"
        TRIGGERS[name] = f"""CREATE TRIGGER {name} BEFORE {action} ON {table}
            BEGIN SELECT RAISE(ABORT,'immutable split evidence'); END"""
    collision = " OR ".join(" AND ".join(f"{k}=NEW.{k}" for k in key.split()) for key in keys)
    name = f"{table}_no_replace"
    TRIGGERS[name] = f"""CREATE TRIGGER {name} BEFORE INSERT ON {table}
        WHEN EXISTS (SELECT 1 FROM {table} WHERE {collision})
        BEGIN SELECT RAISE(ABORT,'immutable split evidence'); END"""


_protect("split_proposals", ("id", "operation_id"))
for suffix, (keys, columns) in _CHILDREN.items():
    table = f"split_proposal_{suffix}"
    scoped = ["proposal_id " + key for key in keys]
    constraints = ", ".join(("UNIQUE" if i else "PRIMARY KEY") + " (" + key.replace(" ", ",") + ")"
                            for i, key in enumerate(scoped))
    TABLES[table] = f"""CREATE TABLE {table} (
        proposal_id INTEGER NOT NULL REFERENCES split_proposals(id),{columns},
        {constraints}
    ) STRICT, WITHOUT ROWID"""
    _protect(table, scoped)
    name = f"{table}_sealed"
    TRIGGERS[name] = f"""CREATE TRIGGER {name} BEFORE INSERT ON {table}
        WHEN EXISTS (SELECT 1 FROM split_proposal_audit WHERE proposal_id=NEW.proposal_id AND event='committed')
        BEGIN SELECT RAISE(ABORT,'sealed split proposal'); END"""

OBJECTS = {**TABLES, **TRIGGERS}
STATEMENTS = (
    "CREATE TEMP TABLE v4_operations AS SELECT * FROM reconciliation_operations",
    "DROP TABLE reconciliation_operations",
    *TABLES.values(),
    """INSERT INTO reconciliation_operations(operation_id,kind,run_id,reversal_id)
       SELECT operation_id,kind,run_id,reversal_id FROM temp.v4_operations""",
    "DROP TABLE temp.v4_operations",
    *TRIGGERS.values(),
)
