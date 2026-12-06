"""Schema objects for durable reconciliation."""

OBJECTS = {
    "reconciliation_runs": """CREATE TABLE reconciliation_runs (
        id INTEGER PRIMARY KEY,
        operation_id TEXT NOT NULL UNIQUE CHECK (length(operation_id) BETWEEN 1 AND 128),
        configuration TEXT NOT NULL,
        snapshot_digest TEXT NOT NULL CHECK (length(snapshot_digest) = 64),
        snapshot_ids TEXT NOT NULL,
        snapshot_size INTEGER NOT NULL CHECK (snapshot_size >= 0),
        objective_score TEXT NOT NULL,
        objective_count INTEGER NOT NULL CHECK (objective_count >= 0),
        confirmed_count INTEGER NOT NULL CHECK (confirmed_count BETWEEN 0 AND objective_count),
        ambiguous_count INTEGER NOT NULL CHECK (ambiguous_count >= 0),
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        start_event TEXT GENERATED ALWAYS AS ('started') VIRTUAL,
        terminal_event TEXT GENERATED ALWAYS AS ('committed') VIRTUAL,
        FOREIGN KEY (id, start_event) REFERENCES reconciliation_audit(run_id, event)
            DEFERRABLE INITIALLY DEFERRED,
        FOREIGN KEY (id, terminal_event) REFERENCES reconciliation_audit(run_id, event)
            DEFERRABLE INITIALLY DEFERRED
    ) STRICT""",
    "reconciliation_assignments": """CREATE TABLE reconciliation_assignments (
        id INTEGER PRIMARY KEY,
        run_id INTEGER NOT NULL REFERENCES reconciliation_runs(id),
        left_id INTEGER NOT NULL REFERENCES transaction_variants(id),
        right_id INTEGER NOT NULL REFERENCES transaction_variants(id),
        score TEXT NOT NULL,
        CHECK (left_id <> right_id),
        FOREIGN KEY (left_id, id) REFERENCES reconciliation_participation(transaction_id, assignment_id)
            DEFERRABLE INITIALLY DEFERRED,
        FOREIGN KEY (right_id, id) REFERENCES reconciliation_participation(transaction_id, assignment_id)
            DEFERRABLE INITIALLY DEFERRED
    ) STRICT""",
    "reconciliation_participation": """CREATE TABLE reconciliation_participation (
        transaction_id INTEGER PRIMARY KEY REFERENCES transaction_variants(id),
        assignment_id INTEGER NOT NULL REFERENCES reconciliation_assignments(id),
        UNIQUE (transaction_id, assignment_id)
    ) STRICT""",
    "reconciliation_reserve_eligible": """CREATE TRIGGER reconciliation_reserve_eligible
        BEFORE INSERT ON reconciliation_participation
        WHEN NOT EXISTS (
            SELECT 1 FROM reconciliation_assignments a
            JOIN financial_transactions v ON v.id = NEW.transaction_id AND v.status = 'posted'
            JOIN import_batches b ON b.id = v.batch_id AND b.status = 'completed'
            WHERE a.id = NEW.assignment_id AND v.id IN (a.left_id, a.right_id)
        )
        BEGIN SELECT RAISE(ABORT, 'ineligible reconciliation participant'); END""",
    "reconciliation_ambiguity": """CREATE TABLE reconciliation_ambiguity (
        run_id INTEGER NOT NULL REFERENCES reconciliation_runs(id),
        transaction_id INTEGER NOT NULL REFERENCES transaction_variants(id),
        side TEXT NOT NULL CHECK (side IN ('left', 'right')),
        can_be_unmatched INTEGER NOT NULL CHECK (can_be_unmatched IN (0, 1)),
        PRIMARY KEY (run_id, transaction_id)
    ) STRICT""",
    "reconciliation_alternatives": """CREATE TABLE reconciliation_alternatives (
        run_id INTEGER NOT NULL,
        left_id INTEGER NOT NULL,
        right_id INTEGER NOT NULL,
        selected INTEGER NOT NULL CHECK (selected IN (0, 1)),
        score TEXT NOT NULL,
        PRIMARY KEY (run_id, left_id, right_id),
        FOREIGN KEY (run_id, left_id) REFERENCES reconciliation_ambiguity(run_id, transaction_id),
        FOREIGN KEY (run_id, right_id) REFERENCES reconciliation_ambiguity(run_id, transaction_id)
    ) STRICT""",
    "reconciliation_audit": """CREATE TABLE reconciliation_audit (
        run_id INTEGER NOT NULL REFERENCES reconciliation_runs(id),
        event TEXT NOT NULL CHECK (event IN ('started', 'committed')),
        occurred_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (run_id, event)
    ) STRICT""",
    "reconciliation_validate_terminal": """CREATE TRIGGER reconciliation_validate_terminal
        BEFORE INSERT ON reconciliation_audit
        WHEN NEW.event = 'committed' AND NOT EXISTS (
            SELECT 1 FROM reconciliation_runs r WHERE r.id = NEW.run_id
            AND EXISTS (
                SELECT 1 FROM reconciliation_audit WHERE run_id = r.id AND event = 'started'
            ) AND r.confirmed_count = (
                SELECT count(*) FROM reconciliation_assignments WHERE run_id = r.id
            ) AND r.ambiguous_count = (
                SELECT count(*) FROM reconciliation_ambiguity WHERE run_id = r.id
            ) AND r.objective_count = r.confirmed_count + (
                SELECT count(*) FROM reconciliation_alternatives WHERE run_id = r.id AND selected
            )
        )
        BEGIN SELECT RAISE(ABORT, 'inconsistent reconciliation run'); END""",
    "reconciliation_assignments_by_run": """CREATE INDEX reconciliation_assignments_by_run
        ON reconciliation_assignments(run_id, id)""",
    "reconciliation_posted_by_identity": """CREATE INDEX reconciliation_posted_by_identity
        ON transaction_variants(identity_id) WHERE accepted_id IS NULL AND status = 'posted'""",
}

# Guard primary and operation key collisions explicitly because REPLACE can skip
# delete triggers when recursive triggers are disabled.
for table, keys in {
    "reconciliation_runs": (("id",), ("operation_id",)),
    "reconciliation_assignments": (("id",),),
    "reconciliation_participation": (("transaction_id",),),
    "reconciliation_ambiguity": (("run_id", "transaction_id"),),
    "reconciliation_alternatives": (("run_id", "left_id", "right_id"),),
    "reconciliation_audit": (("run_id", "event"),),
}.items():
    for operation in ("UPDATE", "DELETE"):
        name = f"{table}_no_{operation.lower()}"
        OBJECTS[name] = f"""CREATE TRIGGER {name} BEFORE {operation} ON {table}
        BEGIN SELECT RAISE(ABORT, 'reconciliation records are append-only'); END"""
    collision = " OR ".join(
        "(" + " AND ".join(f"{column} = NEW.{column}" for column in key) + ")"
        for key in keys
    )
    name = f"{table}_no_replace"
    OBJECTS[name] = f"""CREATE TRIGGER {name} BEFORE INSERT ON {table}
        WHEN EXISTS (SELECT 1 FROM {table} WHERE {collision})
        BEGIN SELECT RAISE(ABORT, 'reconciliation records are append-only'); END"""

for table in ("reconciliation_assignments", "reconciliation_ambiguity", "reconciliation_alternatives"):
    name = f"{table}_sealed"
    OBJECTS[name] = f"""CREATE TRIGGER {name} BEFORE INSERT ON {table}
        WHEN EXISTS (SELECT 1 FROM reconciliation_audit WHERE run_id = NEW.run_id AND event = 'committed')
        BEGIN SELECT RAISE(ABORT, 'reconciliation run is sealed'); END"""

# Check INSERT as well as UPDATE since REPLACE can retain a referenced row ID.
for operation in ("INSERT", "UPDATE"):
    name = f"reconciliation_eligible_variant_{operation.lower()}"
    OBJECTS[name] = f"""CREATE TRIGGER {name} AFTER {operation} ON transaction_variants
        WHEN EXISTS (
            SELECT 1 FROM reconciliation_participation WHERE transaction_id = NEW.id
        ) AND (NEW.accepted_id IS NOT NULL OR NEW.status <> 'posted' OR NOT EXISTS (
            SELECT 1 FROM import_batches WHERE id = NEW.batch_id AND status = 'completed'
        ))
        BEGIN SELECT RAISE(ABORT, 'ineligible reconciliation participant'); END"""

    name = f"reconciliation_eligible_batch_{operation.lower()}"
    OBJECTS[name] = f"""CREATE TRIGGER {name} AFTER {operation} ON import_batches
        WHEN NEW.status <> 'completed' AND EXISTS (
            SELECT 1 FROM transaction_variants v
            JOIN reconciliation_participation p ON p.transaction_id = v.id
            WHERE v.batch_id = NEW.id
        )
        BEGIN SELECT RAISE(ABORT, 'import batch has a reconciliation participant'); END"""
