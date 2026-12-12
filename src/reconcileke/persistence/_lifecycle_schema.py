"""Migration 3 schema for historical membership and active ownership."""

from ._reconciliation_schema import OBJECTS as V2_OBJECTS

# Match str.strip() for provenance supplied through direct SQL.
_WHITESPACE = (
    "char(9,10,11,12,13,28,29,30,31,32,133,160,5760,"
    "8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)"
)

# Composite-key tables use their declared keys as storage keys. Otherwise
# INSERT OR REPLACE can collide on a hidden rowid and bypass delete guards.
_EVIDENCE_TABLES = ("reconciliation_audit", "reconciliation_ambiguity", "reconciliation_alternatives")

TABLES = {
    **{name: V2_OBJECTS[name] + ", WITHOUT ROWID" for name in _EVIDENCE_TABLES},
    "reconciliation_participation": """CREATE TABLE reconciliation_participation (
        transaction_id INTEGER NOT NULL REFERENCES transaction_variants(id),
        assignment_id INTEGER NOT NULL REFERENCES reconciliation_assignments(id),
        PRIMARY KEY (transaction_id, assignment_id)
    ) STRICT, WITHOUT ROWID""",
    "reconciliation_active_reservations": """CREATE TABLE reconciliation_active_reservations (
        transaction_id INTEGER PRIMARY KEY,
        assignment_id INTEGER NOT NULL,
        FOREIGN KEY (transaction_id, assignment_id)
            REFERENCES reconciliation_participation(transaction_id, assignment_id)
    ) STRICT""",
    "reconciliation_active_by_assignment": """CREATE INDEX reconciliation_active_by_assignment
        ON reconciliation_active_reservations(assignment_id)""",
    "reconciliation_reversals": f"""CREATE TABLE reconciliation_reversals (
        id INTEGER PRIMARY KEY,
        operation_id TEXT NOT NULL UNIQUE CHECK (
            length(operation_id) BETWEEN 1 AND 128 AND instr(operation_id, char(0)) = 0
            AND length(trim(operation_id, {_WHITESPACE})) > 0
        ),
        assignment_id INTEGER NOT NULL UNIQUE REFERENCES reconciliation_assignments(id),
        actor TEXT NOT NULL CHECK (
            length(actor) BETWEEN 1 AND 128 AND instr(actor, char(0)) = 0 AND actor = trim(actor, {_WHITESPACE})
        ),
        reason TEXT NOT NULL CHECK (
            length(reason) BETWEEN 1 AND 1024 AND instr(reason, char(0)) = 0 AND reason = trim(reason, {_WHITESPACE})
        ),
        occurred_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
            CHECK (occurred_at IS strftime('%Y-%m-%dT%H:%M:%fZ', occurred_at)),
        UNIQUE (id, operation_id)
    ) STRICT""",
    "reconciliation_runs_receipt_key": """CREATE UNIQUE INDEX reconciliation_runs_receipt_key
        ON reconciliation_runs(id, operation_id)""",
    "reconciliation_operations": """CREATE TABLE reconciliation_operations (
        operation_id TEXT PRIMARY KEY NOT NULL,
        kind TEXT NOT NULL,
        run_id INTEGER,
        reversal_id INTEGER,
        CHECK ((kind = 'reconciliation' AND run_id IS NOT NULL AND reversal_id IS NULL)
            OR (kind = 'reversal' AND reversal_id IS NOT NULL AND run_id IS NULL)),
        FOREIGN KEY (run_id, operation_id) REFERENCES reconciliation_runs(id, operation_id)
            DEFERRABLE INITIALLY DEFERRED,
        FOREIGN KEY (reversal_id, operation_id) REFERENCES reconciliation_reversals(id, operation_id)
            DEFERRABLE INITIALLY DEFERRED
    ) STRICT, WITHOUT ROWID""",
}

TRIGGERS = {
    **{
        name: sql for name, sql in V2_OBJECTS.items()
        if name == "reconciliation_validate_terminal"
        or any(name.startswith(table + "_") for table in _EVIDENCE_TABLES)
    },
    "reconciliation_membership_eligible": """CREATE TRIGGER reconciliation_membership_eligible
        BEFORE INSERT ON reconciliation_participation
        WHEN NOT EXISTS (
            SELECT 1 FROM reconciliation_assignments a
            JOIN financial_transactions v ON v.id = NEW.transaction_id AND v.status = 'posted'
            JOIN import_batches b ON b.id = v.batch_id AND b.status = 'completed'
            WHERE a.id = NEW.assignment_id AND v.id IN (a.left_id, a.right_id)
                AND NOT EXISTS (
                    SELECT 1 FROM reconciliation_audit WHERE run_id = a.run_id AND event = 'committed'
                )
        )
        BEGIN SELECT RAISE(ABORT, 'ineligible reconciliation participant'); END""",
    "reconciliation_participation_no_update": V2_OBJECTS["reconciliation_participation_no_update"],
    "reconciliation_participation_no_delete": V2_OBJECTS["reconciliation_participation_no_delete"],
    "reconciliation_participation_no_replace": """CREATE TRIGGER reconciliation_participation_no_replace
        BEFORE INSERT ON reconciliation_participation WHEN EXISTS (
            SELECT 1 FROM reconciliation_participation
            WHERE transaction_id = NEW.transaction_id AND assignment_id = NEW.assignment_id
        )
        BEGIN SELECT RAISE(ABORT, 'reconciliation records are append-only'); END""",
    "reconciliation_membership_reserve": """CREATE TRIGGER reconciliation_membership_reserve
        AFTER INSERT ON reconciliation_participation
        BEGIN
            INSERT INTO reconciliation_active_reservations VALUES (NEW.transaction_id, NEW.assignment_id);
        END""",
    "reconciliation_active_validate_insert": """CREATE TRIGGER reconciliation_active_validate_insert
        BEFORE INSERT ON reconciliation_active_reservations
        WHEN EXISTS (
            SELECT 1 FROM reconciliation_active_reservations WHERE transaction_id = NEW.transaction_id
        ) OR EXISTS (
            SELECT 1 FROM reconciliation_reversals WHERE assignment_id = NEW.assignment_id
        )
        BEGIN SELECT RAISE(ABORT, 'ineligible active reservation'); END""",
    "reconciliation_active_no_update": """CREATE TRIGGER reconciliation_active_no_update
        BEFORE UPDATE ON reconciliation_active_reservations
        BEGIN SELECT RAISE(ABORT, 'active reservations cannot be updated'); END""",
    "reconciliation_active_release_guard": """CREATE TRIGGER reconciliation_active_release_guard
        BEFORE DELETE ON reconciliation_active_reservations
        WHEN NOT EXISTS (
            SELECT 1 FROM reconciliation_reversals WHERE assignment_id = OLD.assignment_id
        )
        BEGIN SELECT RAISE(ABORT, 'reservation release requires reversal'); END""",
    "reconciliation_reversal_validate": """CREATE TRIGGER reconciliation_reversal_validate
        BEFORE INSERT ON reconciliation_reversals
        WHEN NOT EXISTS (
            SELECT 1 FROM reconciliation_assignments a
            JOIN reconciliation_audit audit ON audit.run_id = a.run_id AND audit.event = 'committed'
            JOIN reconciliation_active_reservations l ON l.assignment_id = a.id AND l.transaction_id = a.left_id
            JOIN reconciliation_active_reservations r ON r.assignment_id = a.id AND r.transaction_id = a.right_id
            WHERE a.id = NEW.assignment_id
        )
        BEGIN SELECT RAISE(ABORT, 'reversal requires both owned endpoints of a committed assignment'); END""",
    "reconciliation_register_run": """CREATE TRIGGER reconciliation_register_run
        AFTER INSERT ON reconciliation_runs
        BEGIN
            INSERT INTO reconciliation_operations (operation_id, kind, run_id)
            SELECT NEW.operation_id, 'reconciliation', NEW.id WHERE NOT EXISTS (
                SELECT 1 FROM reconciliation_operations
                WHERE operation_id = NEW.operation_id AND kind = 'reconciliation' AND run_id = NEW.id
            );
        END""",
    "reconciliation_publish_reversal": """CREATE TRIGGER reconciliation_publish_reversal
        AFTER INSERT ON reconciliation_reversals
        BEGIN
            INSERT INTO reconciliation_operations (operation_id, kind, reversal_id)
            SELECT NEW.operation_id, 'reversal', NEW.id WHERE NOT EXISTS (
                SELECT 1 FROM reconciliation_operations
                WHERE operation_id = NEW.operation_id AND kind = 'reversal' AND reversal_id = NEW.id
            );
            DELETE FROM reconciliation_active_reservations WHERE assignment_id = NEW.assignment_id;
        END""",
}

for table, collision in {
    "reconciliation_operations": "operation_id = NEW.operation_id",
    "reconciliation_reversals": "id = NEW.id OR operation_id = NEW.operation_id OR assignment_id = NEW.assignment_id",
}.items():
    for action in ("UPDATE", "DELETE"):
        name = f"{table}_no_{action.lower()}"
        TRIGGERS[name] = f"""CREATE TRIGGER {name}
            BEFORE {action} ON {table}
            BEGIN SELECT RAISE(ABORT, 'reconciliation records are append-only'); END"""
    name = f"{table}_no_replace"
    TRIGGERS[name] = f"""CREATE TRIGGER {name}
        BEFORE INSERT ON {table} WHEN EXISTS (SELECT 1 FROM {table} WHERE {collision})
        BEGIN SELECT RAISE(ABORT, 'reconciliation records are append-only'); END"""

# Dropping membership and audit temporarily violates the assignment and run
# FKs. They are already deferred. Drop children first and restore parents first.
_COPIED_TABLES = ("reconciliation_participation", *_EVIDENCE_TABLES)
STATEMENTS = (
    *(f"CREATE TEMP TABLE v3_{table} AS SELECT * FROM {table}" for table in _COPIED_TABLES),
    *(f"DROP TABLE {table}" for table in reversed(_COPIED_TABLES)),
    *TABLES.values(),
    *(f"INSERT INTO {table} SELECT * FROM temp.v3_{table}" for table in _COPIED_TABLES),
    "INSERT INTO reconciliation_active_reservations SELECT * FROM reconciliation_participation",
    """INSERT INTO reconciliation_operations (operation_id, kind, run_id)
        SELECT operation_id, 'reconciliation', id FROM reconciliation_runs""",
    *TRIGGERS.values(),
    *(f"DROP TABLE temp.v3_{table}" for table in _COPIED_TABLES),
)

OBJECTS = {**TABLES, **TRIGGERS}
RETIRED = ("reconciliation_reserve_eligible",)
