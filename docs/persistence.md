# SQLite persistence

Phase 3 imports synthetic CSV through the Phase 2 adapters into a local,
file-backed SQLite database. Python's standard-library `sqlite3` is the only
database dependency. SQLite 3.37 or newer is required for STRICT tables.

From the repository root, after installing the package, run this example.

```python
from datetime import timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from reconcileke.ingestion import CanonicalAdapter, Mode, Normalization
from reconcileke.persistence import Repository

local_time = timezone(timedelta(hours=3))
adapter = CanonicalAdapter(Normalization(local_time, "%Y-%m-%d %H:%M:%S"))
with TemporaryDirectory(dir=".") as directory:
    with Repository(Path(directory) / "ledger.sqlite") as repo:
        with open("examples/canonical.csv", "rb") as stream:
            result = repo.import_csv(stream, adapter, namespace="synthetic.feed",
                                     mode=Mode.TOLERANT)
        with open("examples/canonical.csv", "rb") as stream:
            replay = repo.import_csv(stream, adapter, namespace="synthetic.feed",
                                     mode=Mode.TOLERANT)
        assert result.accepted == 2 and replay.replayed
        assert replay.batch_id == result.batch_id
        for entry in repo.transactions(limit=10):
            print(entry.transaction, entry.batch_id, entry.location)
        print(repo.totals("KES"))
        print(repo.audit(batch_id=result.batch_id))
        repo.verify_integrity()
```

## Schema and exact money

| Object | Purpose and constraints |
| --- | --- |
| `schema_history` | Applied migration versions and UTC application times |
| `import_batches` | Unique import key, lifecycle state and UTC start and finish times |
| `import_statistics` | One summary per batch with nonnegative counts and a checked total equation |
| `source_identities` | Unique, case-sensitive transaction source and reference pairs |
| `transaction_variants` | Normalized fields, versioned Phase 1 fingerprint, first batch and CSV location |
| `financial_transactions` | View of the single accepted variant per identity, enforced with a partial unique index |
| `conflicting_variants` | View of alternatives, with a composite foreign key to the accepted variant for the same identity |
| `rejected_records` | First row error or fatal diagnostic at a batch location |
| `audit_events` | One start and one terminal event per batch, protected by append-only triggers |

Each amount is stored as canonical positive minor-unit digits in a TEXT
column. The currency determines the scale. The string `'12345'`
represents KES 123.45 or UGX 12345. A CHECK requires one to 38 ASCII
digits with a nonzero first digit. SQLite's signed 64-bit INTEGER would
truncate the supported range. REAL cannot preserve all amounts exactly.
The repository streams amounts into Python integers for totals and
constructs fixed-scale Decimal values without depending on the caller's
Decimal context. Totals can exceed the per-transaction limit. Timestamps
are normalized UTC ISO 8601 strings with six fractional digits.

## Import identity and transaction classification

`import_csv` reads the caller's binary stream from its current position to EOF
and leaves it open. It hashes the exact bytes using SHA-256 and keeps at most
`max_input_bytes + 1` bytes in a private temporary file beside the database.
This binds parsing to the hashed input, including for streams that cannot
seek. Oversized input still requires a full read for an exact digest. Its
disk snapshot and parser memory remain bounded. The caller should supply a
finite stream. A stream I/O error during hashing propagates and creates no
batch because there is no complete content identity.

File identity uses the caller-supplied import namespace, content digest, and
canonical JSON configuration. The configuration includes an interpretation
version, adapter type, default transaction source, adapter columns, column
mapping, separator settings, date format, time zone, mode, and parser
limits. For the three built-in adapter classes, the repository copies the
adapter and its column mapping before reading the stream. After capture,
the replay key and parser use that private copy, so edits to the caller's
column mappings or replacements of its normalization and default source
cannot affect the import. Capture itself is unsynchronized. Concurrent
reconfiguration during setup, including in-place edits to either column
mapping, is unsupported. Use a separate adapter per import or synchronize
setup and configuration updates in the caller. Settings can be changed
between completed imports.

Adapter subclasses, other custom adapters, and non-fixed time zones require
an explicit `configuration_revision`. For custom adapters, including
subclasses of built-ins, the revision must distinguish all changes to
normalization and other behavior that affect interpretation. For non-fixed
time zones, it must also distinguish changes to effective time zone rules.
Keep custom behavior and shared state stable from import setup through
completion, including state reached through objects the repository copies.
The repository trusts the revision supplied by the caller. Built-in
interpretation changes that affect file identity require a format-version
bump in the repository.
The same key returns the previous completed or failed result with
`replayed=True`. Its counts describe the original batch.

File identity and financial identity are independent. Canonical CSV embeds
the transaction source in each row. Bank and synthetic M-Pesa adapters
supply it at construction. Changing only the import namespace creates a
different batch. Changing a fixed-source adapter's transaction namespace
allows a separate accepted transaction for the same upstream reference.

For each financial source and reference, the first valid normalized variant
in a committed import wins. Full normalized field equality identifies
repeats of either the accepted row or a previously recorded conflict.
The equality key includes status and uses normalized fields directly, so
hash collisions cannot collapse different variants. A status change can
produce a conflict with the same Phase 1 fingerprint. The first occurrence
of a distinct conflict records its own batch and location and points at the
accepted variant. Repeats increment the duplicate count. They retain no
additional row-level observation. The persistence classifier replaces the
standalone iterator's in-memory index and per-source statistics during
durable imports.

### Read-only verification of a historical batch

1. Open the historical database via `sqlite3.connect(path.resolve().as_uri()
   + "?mode=ro", uri=True)`, where `path` is a `pathlib.Path`. Use one
   read transaction (`BEGIN`) to collect the batch metadata and evidence.
   Query `import_batches` by batch ID for its namespace, content digest,
   and configuration JSON. Join `transaction_variants` to
   `source_identities` on `identity_id = source_identities.id` and filter
   by the batch ID to collect its recorded variants and CSV locations.
2. Retrieve the original input bytes for that batch, starting at the
   original stream position. Open them in binary mode and compute
   `hashlib.file_digest(stream, "sha256").hexdigest()`. Continue only if
   the digest matches. Recreate the adapter, time zone rules, revision,
   and import options from the recorded configuration and the original
   implementation of any custom behavior.
3. Re-import those bytes into a separate temporary database, using the
   recorded namespace and settings. Compare by CSV location and source
   reference, including exact amount and currency, UTC timestamp,
   direction, and status. Compare normalized values and locations across
   databases using those keys because row IDs are local to each database.
4. To reproduce accepted, duplicate, and conflict outcomes, start the
   temporary database from a pre-batch backup or reconstruct the preceding
   imports in commit order. An empty database can reveal normalization
   differences in recorded variants. Duplicate occurrences have no
   row-level evidence in the historical database.

An ordinary retry against the historical ledger returns its stored result
for the same key. Use the separate database for re-imports throughout
this procedure.

## Transaction boundaries and counting

A writer starts with `BEGIN IMMEDIATE` before checking the key. Start
metadata and its audit event are written before a savepoint. Classification
and row evidence use the savepoint. The outer commit publishes lifecycle,
statistics, evidence and financial effects together.

| Outcome | Durable effects |
| --- | --- |
| Completed strict import | Accepted rows, unique conflicts and batch totals. Conflicts are valid rows, as in Phase 2. |
| Completed tolerant import | Accepted rows, unique conflicts, rejected row diagnostics and batch totals. |
| Rejected row in strict mode | Roll back all row effects and retain only the failed batch, terminal rejection, statistics and audit events. |
| Fatal CSV error in either mode | Roll back all row effects, including earlier tolerant rejections, and retain only the failed batch, fatal diagnostic, statistics and audit events. |
| Unexpected exception or process interruption before commit | SQLite rolls back the outer transaction, including the batch and audit events. Retry with the same bytes and configuration. |
| Retry after commit | The unique file identity returns the existing terminal batch and leaves financial and audit data intact. |

`running` is an in-transaction lifecycle state. Readers see only terminal
batches. For every batch,
`total = accepted + duplicates + conflicts + rejected`.
For a completed batch the counts describe the full parsed file, with
`fatal = 0`. For a failure they describe committed evidence. A strict
rejection has `total = rejected = 1`. A fatal error has `fatal = 1`
and `total = 0`. Conflicts and refusals never contribute to financial
totals.

## Concurrency and recovery

Each thread or process opens its own repository connection. Connections
enable foreign keys, WAL, and `synchronous=FULL`. A WAL commit includes
a sync that protects committed transactions against system interruption when
the filesystem and storage honor SQLite's sync requests. Readers can see
the previous committed snapshot while an import holds the single writer.
A long reader can delay checkpoints. Large writes can temporarily grow the
WAL significantly. Use a local filesystem on one host and preserve the WAL
with the main database while it is active. Use SQLite's backup facilities
for live snapshots. [SQLite WAL documentation](https://sqlite.org/wal.html),
[SQLite synchronous settings](https://sqlite.org/pragma.html#pragma_synchronous).

SQLite waits up to the configured repository timeout per eligible lock
operation, five seconds by default. The repository translates SQLite BUSY
and LOCKED errors to `DatabaseBusy`; SQLite can return some lock errors
immediately. Retry by resubmitting the input from the beginning. A
competing writer cannot interleave classification and insertion within an
import. If both writers finish, identical file keys resolve to one batch,
and identical normalized rows resolve to one accepted transaction.
Competing unequal rows for a new source identity are classified according
to successful writer order. A rollback leaves the next writer free to
accept its own first variant. Different pages in an inspection call
sequence may observe commits made between calls.

SQLite documents a rare WAL-reset corruption bug in older builds, potentially
including the upstream SQLite version used for the benchmark. Production
deployments should use SQLite 3.51.3 or later or a vendor build with the
fix backported. The repository's minimum SQLite version is the schema
compatibility floor. [SQLite WAL-reset bug](https://sqlite.org/wal.html#the_wal_reset_bug).

The optional `fault(stage)` callback runs within the write transaction.
Stages are `batch_created`, `audit_started`, `transaction_inserted`,
`conflict_inserted`, `batch_finalized`, `audit_terminal`, and
`before_commit`. Exceptions from all seven stages are covered by rollback
and retry tests. The subprocess test pauses through a pipe after
uncommitted pages reach the WAL, kills the writer, reopens the database,
checks integrity, and successfully retries the 2,000-row batch once.

## Migrations and inspection

Migrations are ordered SQL definitions. The runner verifies version history
and the required schema definitions under a consistent transaction, rejects
unversioned databases containing existing schema objects and future
versions, and obtains the writer lock only when applying migrations. Pending
migration DDL and history inserts share one transaction. A migration failure
rolls them back together. Schema v1 initializes an empty database. The
migration test exercises a simulated additive v2 on a populated database.
Use explicit migrations for changes to stored schema definitions.

| Repository method | Result |
| --- | --- |
| `transactions(after=0, limit=100)` | Accepted rows decoded into immutable `StoredTransaction` records |
| `conflicts(batch_id=None, after=0, limit=100)` | Conflict variants with `accepted_id` referencing the original |
| `provenance(variant_id)` | A stored variant with its batch and first logical and physical CSV location, or `None` |
| `imports(after=0, limit=100)` | Batch dictionaries with status, identity, timestamps and statistics |
| `rejects(batch_id=None, after=0, limit=100)` | Row and fatal diagnostics as dictionaries, without raw CSV payloads |
| `audit(batch_id=None, after=0, limit=100)` | Batch lifecycle event dictionaries |
| `totals(currency)` | Gross accepted inflow and outflow Decimal totals, including zero directions and all statuses |
| `verify_integrity()` | Checks SQLite storage and foreign keys, reconciles batch evidence and audit state, and verifies stored fingerprints |

Pages are ordered by ascending ID. Pass the last ID as the next exclusive
`after` cursor. The maximum page size is 1,000. `totals` scans accepted
amounts for the selected currency. `verify_integrity` uses one read
snapshot and scans the database. Duplicate counts are recorded at import
time. Without per-occurrence storage, they cannot be independently
reconstructed from SQLite. Audit triggers protect records during ordinary
SQL use. Someone with permission to change the schema or database file
can bypass them.

## Performance and scope

Run `python benchmarks/persistence.py` from the repository root. The
benchmark generates a 100,000-row synthetic CSV and uses one SQLite
connection for the first import, replay and a second namespace that forces
persistent duplicate detection. Timing includes snapshotting and the
database transaction, and excludes generation and schema initialization.
Peak RSS measures the whole process. Replay throughput is an equivalent
input rate, since replay hashes bytes without parsing rows.

Measured on x86-64 WSL2 Linux 6.6.114.1 with ext4, an Intel Core
i5-8365U, Python 3.12.3 and SQLite 3.45.1. The input was 6,288,952 bytes.

| 100,000-row run | Wall time | Input rows/s |
| --- | ---: | ---: |
| First durable import | 13.5976 s | 7,354 |
| Identical file replay | 0.0457 s | 2,189,407 |
| Persistent duplicate scan | 4.4758 s | 22,343 |

The database occupied 45,592,576 bytes after close and 91,518,248 bytes
with the WAL before close. Peak process RSS was 26.59 MiB.
A profiled 10,000-row run identified SQLite statement execution, row
normalization and fingerprint serialization as major costs. The
indexed equality lookup checks both accepted and conflicting variants in
one query. Duplicate rows skip fingerprint serialization and variant
insertion. Durable ingestion also skips the standalone iterator's
statistics work and keeps only the batch counters. The benchmark uses
the same durability settings as ordinary imports.

The persistence layer records first provenance for each distinct variant.
It has batch-level statistics, no per-source materialized balances, and
no workflow for resolving or superseding conflicts. Cross-source matching,
settlement reconciliation and status-transition policies remain outside
Phase 3.
