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
migration DDL, data changes, and history inserts share one transaction.
A migration failure rolls them back together. Fresh databases apply
migrations 1 through 5. Migration 3 retains the original ledger, run and
assignment IDs, and all reconciliation evidence. It rebuilds historical
membership with the same endpoint pairs, backfills both active reservations
per assignment, and registers all existing reconciliation operation IDs.
It copies audit, ambiguity, and alternatives to tables that use their declared
composite keys directly, closing the hidden-rowid replacement path. The
affected foreign keys stay enabled and deferred during the copy.
Before commit, the migration checks foreign keys, historical membership,
active ownership, and operation receipts. The runner compares required
schema SQL exactly and rejects objects explicitly retired by a migration.
Migration 4 adds [immutable split proposals](split-proposals.md) and rebuilds
the operation registry with a third receipt target. The published migrations
1 through 4 retain their original definitions. Migration 3 validates the
two-kind registry before migration 4 runs. Migration 4 validates the
three-kind registry and proposal evidence before migration 5 runs.

Migration 5 adds [split confirmation and reversal](split-confirmation.md).
It copies only existing active reservations into the pair branch of the
shared projection. All prior receipt mappings survive in the five-kind
registry. Prior assignment, reversal, proposal and evidence rows retain
their IDs and values. Current integrity checks reconstruct ownership across
both histories.

| Repository method | Result |
| --- | --- |
| `transactions(after=0, limit=100)` | Accepted rows decoded into immutable `StoredTransaction` records |
| `conflicts(batch_id=None, after=0, limit=100)` | Conflict variants with `accepted_id` referencing the original |
| `provenance(variant_id)` | A stored variant with its batch and first logical and physical CSV location, or `None` |
| `imports(after=0, limit=100)` | Batch dictionaries with status, identity, timestamps and statistics |
| `rejects(batch_id=None, after=0, limit=100)` | Row and fatal diagnostics as dictionaries, without raw CSV payloads |
| `audit(batch_id=None, after=0, limit=100)` | Batch lifecycle event dictionaries |
| `totals(currency)` | Gross accepted inflow and outflow Decimal totals, including zero directions and all statuses |
| `verify_integrity()` | Checks SQLite storage and foreign keys, batch and run evidence, fingerprints, and reconciliation ownership and receipt consistency |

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

## Durable one-to-one reconciliation

Use `Repository.reconcile(operation_id, policy, limits=...)` with the same
`ReconciliationPolicy` used by the read-only matcher. Choose a unique operation
ID for each intended run and keep it across retries. The receipt contains the run
ID, whether it was replayed, the input digest and size, the mathematical
objective, and the confirmed and ambiguous counts. Use
`Repository.reconciliation_details(operation_id)` to inspect the stored
configuration, snapshot, assignments, ambiguity, audit, and assignment
lifecycle. It returns `None`
when the operation has no committed run. Score fields in SQLite and details are
decimal integer strings to preserve values beyond SQLite's signed integer range.
Receipt scores are Python integers.

### Assignment and evidence

The input consists of **all accepted, posted variants from completed imports**
for the policy's two ordered sources, minus variants currently reserved by a
pair assignment or split settlement. Configuration includes the matcher version, direction rule,
timestamp tolerance in integer microseconds, and computation limits. The
repository captures the settings at entry and uses those values for both
the computation and canonical JSON operation identity. Financial identity is the existing
(source, reference) identity, represented in assignments by the ID of its
accepted variant. The operation ID belongs to the database and is independent
of the financial identities.

The matcher still maximizes (total score, match count) lexicographically over
the full input. A run's intended financial assignment is the intersection of
all mathematical optima. It atomically confirms every pair in that
intersection. It retains every possible non-forced pair, its score, its
membership in the engine's representative optimum, and whether each ambiguous
transaction can be left unmatched in an optimum. This preserves forced pairs
even when the same run also contains a tie. The representative's non-forced
pairs are evidence only. Ambiguous and unmatched transactions remain available
for future runs. Reconciliation writes no financial or import provenance rows.

Removing the forced pairs alone preserves every residual optimum. Each
original optimum contains those same pairs, and any residual matching can
be extended by adding them back with the same objective contribution.
Running the same policy with a fresh ID on that residual input cannot turn
a tie into a confirmation. Another feed pair can consume one of the
alternatives, new inputs can change the optimum, and a different policy can
change both eligibility and ranking. Confirmations in those cases apply to
the new eligible graph and policy. Historical ambiguity remains visible on
the earlier run. This is a pairwise, order-dependent ledger workflow when
feed pairs overlap. It does not solve one joint optimization across feeds
or treat an old ambiguity record as a permanent hold.

A run with no confirmations, including one with no inputs, still records a
successful operation, its objective and input provenance, any ambiguity, and
both audit events. Such a run reserves no transactions. Use a new operation ID
to evaluate a later ledger state after a successful empty or ambiguous run.

### Consistency boundary

1. An SQLite read transaction looks up the operation and reads its eligible
   input in accepted-variant ID order. It releases the read snapshot before
   decoding or solving. The run stores that ordered ID list and a version-1
   SHA-256 digest over the serialized input rows, including import provenance.
2. The existing engine computes the full optimum and classifies edges outside
   any database transaction. Evidence and assignment rows are prepared here.
3. `BEGIN IMMEDIATE` acquires the writer slot. A second operation lookup
   handles competing submissions before checking staleness. The repository
   then re-reads the eligible input and compares the ordered rows exactly,
   including their financial fields. The stored digest is for provenance.
4. The run, start event, assignments, both reservations per assignment,
   ambiguity evidence and terminal event are written in the same transaction.
   SQLite WAL with `synchronous=FULL` publishes all of them together. Readers
   can continue inspecting the preceding committed snapshot during the write.

Exact input equality detects candidate additions, disappearance through
cross-feed reservations, reappearance after release, and changes to any
eligible variant. If another run reserves and releases variants before validation
and restores the exact ordered input rows, validation succeeds. A new posted
row in either scoped feed can require recomputation even if it turns out to
have no candidate edge. Imports outside the two sources and additions that
leave the eligible input unchanged can commit during computation. A plan
that is still individually feasible but has lost its global optimality, or
whose once-forced assignments have become ambiguous, fails validation.

A global revision would allow constant-time validation but invalidate a
plan on unrelated changes. Feed revisions could avoid much of that
contention, at the cost of keeping revision triggers or counters correct for
every eligibility and participation change, including changes from other
feed pairs. Versioning only selected transactions misses phantom candidates.
A fingerprint of actual candidate edges could be more selective but requires
rebuilding that graph under the writer lock, or maintaining an additional
change-tracking protocol. The exact eligible-input comparison follows a
single query definition for acquisition and validation. The writer lock
covers the input re-read, ordering and comparison, then the atomic write.

### Database constraints and retries

Since schema v3, immutable participation uses a composite key on transaction and
assignment IDs. Deferred foreign keys require both historical endpoints of each
assignment. Inserting each endpoint also reserves it in the active projection,
whose primary key on transaction ID enforces exclusivity across both sides
and, since schema v5, across pair and split ownership.
Reversal removes both active rows owned by the target assignment in the same
statement that records the reversal. Triggers reject standalone release,
reservations for reversed assignments, and changes to immutable evidence.

Run records still require the original two audit events through deferred
foreign keys. The terminal event checks the start event and the stored
assignment, ambiguity, and representative-optimum counts before sealing the
run. A shared operation registry binds each operation ID to one kind and its
matching receipt. Deferred foreign keys reject orphan or mismatched registry
records, and receipt triggers register each successful operation.

Eligibility guards use historical membership, so even after release they block
SQL updates and replacements that would make a variant non-posted, conflicting,
or linked to a non-completed batch. These guards protect eligibility and
referential integrity. The repository transaction checks policy eligibility,
scores, mathematical optimality, snapshot provenance, and completeness of
solver output at publication. `verify_integrity()` independently derives
membership and expected active ownership from pair endpoints, forced
proposal groups referenced by confirmations, and both reversal histories,
compares those sets to storage, and checks operation correspondence, target
validity, provenance, financial fingerprints, and audit and accounting
consistency. It does not re-run the matcher or reconstruct the original input
rows. The constraints apply to ordinary SQL with the verified schema and
foreign keys enabled, as on repository connections. A writer that can change
the schema or connection protections can bypass them.

| Situation | Outcome |
| --- | --- |
| Successful operation retried with identical parameters | Replay the original receipt without calculating a new plan or reserving more transactions. |
| Interrupted operation before commit | No run, audit or reservations survive. The same ID takes a fresh snapshot on retry. |
| Committed ID reused with different policy or limits | Raise `OperationConflict`, with no writes. |
| Inputs change before validation | Raise `StaleReconciliation`. The discarded plan leaves no run or audit. Submit the operation again to compute from a fresh snapshot. |
| Two concurrent submissions use the same ID | The committed operation wins. The other submission replays it for identical parameters or reports `OperationConflict` for different parameters. |
| Commit succeeds before acknowledgement | Retry the same ID to recover the original receipt. |
| The database writer slot is unavailable within its wait policy | Raise `DatabaseBusy`. The same ID is safe to retry. |

An operation ID is bound only on successful commit. Stale plans and failures
before commit leave the ID unbound. The run audit records successful runs,
including empty runs.

### Reverse an assignment

Call `Repository.reverse_assignment(operation_id, assignment_id, actor=..., reason=...)`
with a confirmed assignment ID from the run details. The operation atomically
records a reversal and releases both endpoints. A later reconciliation with a
fresh ID can assign either eligible variant again. The original pair,
confirmed count, audit and matching evidence remain available, and the
underlying payment and import records are untouched.

The actor and reason are caller-asserted provenance. Each must be a string
with no NUL and must be nonempty after trimming surrounding whitespace.
The canonical actor is limited to 128 characters and the reason to 1,024.
The assignment ID must be a signed 64-bit integer, excluding booleans.
The immutable `ReversalReceipt` contains the reversal ID, operation ID,
assignment ID, canonical actor and reason, database-generated UTC
`occurred_at`, and replay status. Details expose a separate
`assignment_lifecycle` list with `active` or `reversed` status and reversal
evidence for each assignment.

| Situation | Outcome |
| --- | --- |
| Same reversal ID, target and canonical provenance | Return the original receipt with `replayed=True`, including the original timestamp. Replay performs no writes, even if the variants have since been reassigned. |
| Same ID with changed target or provenance, or reuse across reconciliation and reversal | Raise `OperationConflict`. Operation IDs retain their original characters, including surrounding whitespace. |
| Fresh ID targeting an already reversed assignment | Raise `AssignmentAlreadyReversed` and leave the ID unbound. |
| Assignment has no committed match | Raise `AssignmentNotFound` and leave the ID unbound. |
| Target ownership is inconsistent | Raise `SchemaError` and leave the ID unbound. |
| Failure before reversal commit | Keep both reservations and leave the ID unbound. Retry the same request. |
| Reversal commits before acknowledgement | Retry the same ID to recover the committed receipt. The generated timestamp is excluded from retry identity. |
| Original reconciliation retried after reversal | Replay the original receipt and its counts. Consult run details for current lifecycle status. |

### Durable reconciliation benchmark

Run `python benchmarks/durable_reconciliation.py` from an environment with
the package installed. It creates fresh file-backed databases using synthetic
CSV and reports median phase times. The figures below are milliseconds from
five runs per case on an Intel Core i5-8365U with Python 3.12.3 and SQLite
3.45.1. Import and connection setup are excluded. Sparse feeds produce one
candidate per pair. The clustered feeds have 100 groups of 10 pairs with
7,900 candidate edges in total. The persistence phase includes the durable
commit.

| Feed shape | Snapshot | Decode and hash | Match | Prepare output | Lock and lookup | Validate | Persist | Replay |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 sparse pairs | 10.886 | 116.574 | 42.831 | 2.146 | 0.105 | 14.312 | 43.661 | 0.154 |
| 10,000 sparse pairs | 127.787 | 1,278.313 | 548.002 | 25.597 | 0.134 | 167.587 | 392.297 | 0.175 |
| 1,000 clustered pairs | 10.958 | 118.005 | 93.703 | 2.121 | 0.096 | 13.497 | 41.284 | 0.179 |
| 1,000 sparse pairs, contended winner | 235.371 | 123.346 | 45.610 | 2.404 | 0.214 | 16.631 | 48.350 | 0.176 |

The contended case releases two independent connections from a barrier
after both have computed the same assignment under different operation
IDs. The losing worker took 79.503 ms median to acquire the lock and check
the operation ID, and 81.744 ms in total to return a stale result. These
times include SQLite busy waiting and local scheduling. The winner's
snapshot time also reflects two Python threads doing work concurrently.

Row reconstruction and fingerprint verification are part of preparation
outside the writer lock. In one separately profiled 10,000-pair run, the
20,000 row reconstructions took 1.343 seconds cumulatively, including
0.520 seconds for recomputing transaction fingerprints. Profiling adds
overhead and those figures are separate from the medians above. The other main costs were
matching and writing one assignment plus two reservations per pair.
An experimental index on the reservation's assignment ID took 419.838 ms
median for persistence on that workload versus 392.297 ms in the measured
configuration. The final schema omits that secondary index. Validation
still reads the full scoped input, so a busy pair with many eligible rows
can hold the writer slot for a measurable period even before its inserts.

A later paired preparation benchmark reused the same 20,000 synthetic
transaction rows and alternated the old and new decoding paths for nine
trials each. Median preparation fell from 1,334.04 ms to 1,189.36 ms
(10.8%). Reconciliation now compares the recomputed fingerprint directly
with the stored version and digest and skips constructing the provenance
wrapper used by inspection. The benchmark verified identical decoded
transactions, identities and snapshot digest. Fingerprints are still
recomputed for every input, and reconciliation aborts on a mismatch.
