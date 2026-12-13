"""Explicit, transactional SQLite schema migrations."""

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass

from . import _lifecycle_schema, _proposal_schema, _reconciliation, _reversal, _settlement_schema
from ._reconciliation_schema import OBJECTS as V2_OBJECTS


class SchemaError(RuntimeError):
    """The database schema is unsupported or inconsistent."""


HISTORY = """CREATE TABLE schema_history (
    version INTEGER PRIMARY KEY CHECK (version > 0),
    applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
) STRICT"""

LOCATION = """
    record_number INTEGER NOT NULL CHECK (record_number >= 0),
    start_line INTEGER NOT NULL CHECK (start_line >= 0),
    end_line INTEGER NOT NULL CHECK (end_line >= start_line)
"""

@dataclass(frozen=True)
class Migration:
    statements: tuple[str, ...]
    required_objects: dict[str, str]
    retired_objects: tuple[str, ...] = ()
    validate: Callable[[sqlite3.Connection], None] | None = None


V1_OBJECTS = {
    "import_batches": """CREATE TABLE import_batches (
        id INTEGER PRIMARY KEY,
        namespace TEXT NOT NULL CHECK (length(namespace) BETWEEN 1 AND 64),
        content_digest TEXT NOT NULL CHECK (
            length(content_digest) = 64 AND content_digest NOT GLOB '*[^0-9a-f]*'
        ),
        configuration TEXT NOT NULL CHECK (length(configuration) > 0),
        status TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'completed', 'failed')),
        started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        finished_at TEXT,
        UNIQUE (namespace, content_digest, configuration),
        CHECK ((finished_at IS NULL) = (status = 'running'))
    ) STRICT""",
    "import_statistics": """CREATE TABLE import_statistics (
        batch_id INTEGER PRIMARY KEY REFERENCES import_batches(id),
        total INTEGER NOT NULL CHECK (total >= 0),
        accepted INTEGER NOT NULL CHECK (accepted >= 0),
        duplicates INTEGER NOT NULL CHECK (duplicates >= 0),
        conflicts INTEGER NOT NULL CHECK (conflicts >= 0),
        rejected INTEGER NOT NULL CHECK (rejected >= 0),
        fatal INTEGER NOT NULL CHECK (fatal IN (0, 1)),
        CHECK (total = accepted + duplicates + conflicts + rejected)
    ) STRICT""",
    "source_identities": """CREATE TABLE source_identities (
        id INTEGER PRIMARY KEY,
        source TEXT NOT NULL CHECK (
            length(source) BETWEEN 1 AND 64 AND source GLOB '[A-Za-z0-9]*'
            AND source NOT GLOB '*[^A-Za-z0-9._:-]*'
        ),
        reference TEXT NOT NULL CHECK (
            length(reference) BETWEEN 1 AND 128 AND reference = trim(reference)
        ),
        UNIQUE (source, reference)
    ) STRICT""",
    "transaction_variants": f"""CREATE TABLE transaction_variants (
        id INTEGER PRIMARY KEY,
        identity_id INTEGER NOT NULL REFERENCES source_identities(id),
        batch_id INTEGER NOT NULL REFERENCES import_batches(id),
        {LOCATION},
        accepted_id INTEGER,
        is_accepted INTEGER GENERATED ALWAYS AS (accepted_id IS NULL) STORED,
        parent_is_accepted INTEGER GENERATED ALWAYS AS (1) VIRTUAL,
        amount_units TEXT NOT NULL CHECK (
            length(amount_units) BETWEEN 1 AND 38
            AND amount_units GLOB '[1-9]*' AND amount_units NOT GLOB '*[^0-9]*'
            AND instr(amount_units, char(0)) = 0
        ),
        currency TEXT NOT NULL CHECK (currency IN ('KES', 'USD', 'EUR', 'GBP', 'UGX', 'TZS')),
        occurred_at TEXT NOT NULL CHECK (length(occurred_at) = 32 AND substr(occurred_at, -6) = '+00:00'),
        direction TEXT NOT NULL CHECK (direction IN ('inflow', 'outflow')),
        status TEXT NOT NULL CHECK (status IN ('pending', 'posted', 'failed', 'reversed')),
        fingerprint_version INTEGER NOT NULL CHECK (fingerprint_version > 0),
        fingerprint_digest TEXT NOT NULL CHECK (
            length(fingerprint_digest) = 64 AND fingerprint_digest NOT GLOB '*[^0-9a-f]*'
        ),
        CHECK (record_number > 0 AND start_line > 0),
        UNIQUE (identity_id, amount_units, currency, occurred_at, direction, status),
        UNIQUE (identity_id, id, is_accepted),
        UNIQUE (batch_id, record_number),
        FOREIGN KEY (identity_id, accepted_id, parent_is_accepted)
            REFERENCES transaction_variants(identity_id, id, is_accepted)
    ) STRICT""",
    "one_accepted_variant": """CREATE UNIQUE INDEX one_accepted_variant
        ON transaction_variants(identity_id) WHERE accepted_id IS NULL""",
    "variant_fingerprints": """CREATE INDEX variant_fingerprints
        ON transaction_variants(fingerprint_version, fingerprint_digest)""",
    "accepted_currency": """CREATE INDEX accepted_currency
        ON transaction_variants(currency, id) WHERE accepted_id IS NULL""",
    "financial_transactions": """CREATE VIEW financial_transactions AS
        SELECT * FROM transaction_variants WHERE accepted_id IS NULL""",
    "conflicting_variants": """CREATE VIEW conflicting_variants AS
        SELECT * FROM transaction_variants WHERE accepted_id IS NOT NULL""",
    "rejected_records": f"""CREATE TABLE rejected_records (
        id INTEGER PRIMARY KEY,
        batch_id INTEGER NOT NULL REFERENCES import_batches(id),
        {LOCATION},
        fatal INTEGER NOT NULL CHECK (fatal IN (0, 1)),
        code TEXT NOT NULL CHECK (length(code) > 0),
        field TEXT,
        message TEXT NOT NULL,
        CHECK (fatal = 1 OR (record_number > 0 AND start_line > 0)),
        UNIQUE (batch_id, record_number)
    ) STRICT""",
    "audit_events": """CREATE TABLE audit_events (
        id INTEGER PRIMARY KEY,
        batch_id INTEGER NOT NULL REFERENCES import_batches(id),
        event TEXT NOT NULL CHECK (event IN ('started', 'completed', 'failed')),
        occurred_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE (batch_id, event)
    ) STRICT""",
    "audit_one_terminal": """CREATE UNIQUE INDEX audit_one_terminal
        ON audit_events(batch_id) WHERE event <> 'started'""",
    "audit_no_update": """CREATE TRIGGER audit_no_update BEFORE UPDATE ON audit_events
        BEGIN SELECT RAISE(ABORT, 'audit events are append-only'); END""",
    "audit_no_delete": """CREATE TRIGGER audit_no_delete BEFORE DELETE ON audit_events
        BEGIN SELECT RAISE(ABORT, 'audit events are append-only'); END""",
    "audit_no_replace": """CREATE TRIGGER audit_no_replace BEFORE INSERT ON audit_events
        WHEN EXISTS (SELECT 1 FROM audit_events WHERE id = NEW.id OR (
            batch_id = NEW.batch_id AND (event = NEW.event OR
                (event <> 'started' AND NEW.event <> 'started'))
        ))
        BEGIN SELECT RAISE(ABORT, 'audit events are append-only'); END""",
}

def _verify_lifecycle_upgrade(db):
    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise SchemaError("Lifecycle migration failed the foreign key check")
    _reconciliation.verify(db, SchemaError)
    _reversal.verify(db, SchemaError)


def verify_reconciliations(db):
    from . import _proposals, _verified_transaction

    _reconciliation.verify(db, SchemaError)
    _reversal.verify(db, SchemaError, proposals=True)
    _proposals.verify(db, _verified_transaction, SchemaError)


def _verify_proposal_upgrade(db):
    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise SchemaError("Proposal migration failed the foreign key check")
    verify_reconciliations(db)


def verify_reconciliations_v5(db):
    from . import _proposals, _settlements, _verified_transaction

    _reconciliation.verify(db, SchemaError)
    _proposals.verify(db, _verified_transaction, SchemaError)
    _settlements.verify(db)
    _reversal.verify(db, SchemaError, proposals=True, settlements=True)


def _verify_settlement_upgrade(db):
    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise SchemaError("Settlement migration failed the foreign key check")
    verify_reconciliations_v5(db)


MIGRATIONS = (
    Migration(tuple(V1_OBJECTS.values()), V1_OBJECTS),
    Migration(tuple(V2_OBJECTS.values()), V2_OBJECTS),
    Migration(_lifecycle_schema.STATEMENTS, _lifecycle_schema.OBJECTS,
              _lifecycle_schema.RETIRED, _verify_lifecycle_upgrade),
    Migration(_proposal_schema.STATEMENTS, _proposal_schema.OBJECTS, validate=_verify_proposal_upgrade),
    Migration(_settlement_schema.STATEMENTS, _settlement_schema.OBJECTS, validate=_verify_settlement_upgrade),
)


def _schema(db):
    return dict(db.execute("SELECT name, sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'"))


def _version(db, schema):
    if "schema_history" not in schema:
        if schema:
            raise SchemaError("Unversioned database already contains schema objects")
        return 0
    if schema["schema_history"] != HISTORY:
        raise SchemaError("Invalid schema history table")
    versions = [row[0] for row in db.execute("SELECT version FROM schema_history ORDER BY version")]
    if versions and versions[-1] > len(MIGRATIONS):
        raise SchemaError("Database schema is newer than this application")
    if not versions or versions != list(range(1, versions[-1] + 1)):
        raise SchemaError("Incomplete schema version history")
    return versions[-1]


def _verify(schema, version):
    expected = {"schema_history": HISTORY}
    retired = set()
    for migration in MIGRATIONS[:version]:
        for name in migration.retired_objects:
            expected.pop(name, None)
            retired.add(name)
        expected.update(migration.required_objects)
        retired.difference_update(migration.required_objects)
    if any(schema.get(name) != sql for name, sql in expected.items()):
        raise SchemaError("Required schema objects are missing or changed")
    if retired.intersection(schema):
        raise SchemaError("Retired schema objects are still present")


def migrate(db: sqlite3.Connection) -> None:
    """Initialize or upgrade an idle, autocommit connection atomically."""
    db.execute("BEGIN")
    try:
        schema = _schema(db)
        version = _version(db, schema)
        if version == len(MIGRATIONS):
            _verify(schema, version)
            db.commit()
            return
        db.rollback()
        db.execute("BEGIN IMMEDIATE")
        schema = _schema(db)
        version = _version(db, schema)
        if version:
            _verify(schema, version)
        else:
            db.execute(HISTORY)
        for number, migration in enumerate(MIGRATIONS[version:], version + 1):
            for statement in migration.statements:
                db.execute(statement)
            if migration.validate is not None:
                migration.validate(db)
            db.execute("INSERT INTO schema_history(version) VALUES (?)", (number,))
        _verify(_schema(db), len(MIGRATIONS))
        db.commit()
    except BaseException:
        if db.in_transaction:
            db.rollback()
        raise
