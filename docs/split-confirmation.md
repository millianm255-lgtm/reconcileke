# Split confirmation and reversal

Migration 5 implements the Session 10 confirmation contract. The published
[proposal contract](split-proposals.md) and [pair lifecycle](persistence.md)
continue to apply. All names below are public in `reconcileke.persistence`.
Methods belong to `Repository`.

## Example

Given a repository and a sealed proposal with operation ID `review-001`,
use a new operation ID for the confirmation. Keep it across retries.

```python
receipt = repo.confirm_split_proposal(
    "approve-001", "review-001", actor="reviewer", reason="checked ledger"
)
cursor = 0
while page := repo.split_confirmation_settlements(receipt.operation_id, after=cursor):
    for group in page:
        sid = group["settlement_id"]
        member_cursor = 0
        while members := repo.split_settlement_members(sid, after=member_cursor):
            print(sid, group["status"], [m["variant_id"] for m in members])
            member_cursor = members[-1]["membership_id"]
    cursor = page[-1]["settlement_id"]
```

To undo one settlement, pass the chosen settlement ID to
`repo.reverse_split_settlement("undo-001", settlement_id, actor="reviewer", reason="correction")`.
Keep the same undo ID for a lost reply. A fresh confirmation after a reversal
still requires the whole original snapshot. If a sibling retains reservations
from that snapshot, the old proposal is stale. Publishing a new proposal and
reviewing it is a separate operation.

## Commands and receipts

```python
confirm_split_proposal(operation_id, proposal_operation_id, *, actor, reason)
reverse_split_settlement(operation_id, settlement_id, *, actor, reason)
```

Confirmation publishes every historically forced group of exactly one sealed
proposal in one transaction. Each group gets a fresh durable settlement ID,
including 1:1 groups. Zero forced groups commit a receipt, audit and registry
entry with zero counts. No subset, replacement proposal, policy override or
fresh selection is permitted. A proposal remains immutable and non-owning.

Reversal releases all and only the members of one committed settlement.
Other settlements in its confirmation remain active. Membership and receipts
survive reversal. With complete input restored, a new operation can confirm
the same proposal again. Uniqueness of a proposal group within a confirmation
does not extend across confirmations. Proposal-local group IDs, settlement
IDs and pair assignment IDs have distinct meanings even if numbers coincide.

Return frozen value receipts with these fields in order.

```text
SplitConfirmationReceipt
    confirmation_id, operation_id, proposal_id, proposal_operation_id,
    actor, reason, settlement_count, membership_count, occurred_at, replayed

SplitReversalReceipt
    reversal_id, operation_id, settlement_id, actor, reason, occurred_at, replayed
```

Numeric IDs and counts are integers. Operation IDs and canonical provenance
are strings. `occurred_at` is the original database-generated UTC timestamp
string in the pair reversal format. `replayed` is a boolean, false on first
publication. The original receipt never changes with subsequent ownership.

### Validation and identity

* Both operation ID arguments are strings of 1–128 characters, nonblank
  with no NUL. Preserve surrounding spaces and exact Unicode.
* Actor and reason are strings trimmed with Python `str.strip()`, nonempty
  after trimming, without NUL, at most 128 and 1,024 characters respectively
  after trimming. Preserve internal spaces and case.
* New settlement IDs are positive signed 64-bit integers. All public numeric
  arguments require plain Python integers, excluding booleans. Existing pair
  assignment validation retains its full signed range.
* Validate syntax and canonicalize provenance first. Resolve the shared
  operation ID in a consistent read transaction before looking up any target,
  checking current eligibility, validating proposal evidence or solving.
  Match kind, exact proposal operation ID or settlement ID, actor and reason
  against the stored receipt. Persist both the proposal operation ID and
  resolved proposal ID. Replay needs no proposal join.
* An exact retry returns the original receipt with only `replayed=True`
  changed and performs zero writes. This holds after reversal, reassignment,
  ledger changes or lost acknowledgement. A different well-formed target,
  even an absent one or a proposal with identical evidence, conflicts.
* Repeat identity resolution first under `BEGIN IMMEDIATE` for both commands.
  A winning concurrent submission takes precedence over stale input or an
  already reversed target. Any fresh precommit failure rolls back the entire
  operation and leaves its ID unbound. A lost reply after commit is recoverable
  with the same ID.

## Confirmation reproducibility and freshness

1. After the read-side identity check, load the target and its complete
   evidence in a consistent snapshot. Require a sealed started/committed audit,
   matching registry and receipt, supported encoding, configuration and solver
   semantics (all v1), canonical configuration, fingerprints, structural and
   arithmetic validity, summaries, byte count and both digests. Bound reads
   and canonicalization even if stored summaries are wrong. Capture eligible
   current input under the original policy. An exact stale comparison can
   short-circuit unnecessary work.
2. Outside the writer transaction reconstruct transactions from historical
   inputs. Use the supported [split optimizer](split-reconciliation.md) with
   the original feed order, direction, tolerance, group size and **all nine
   requested solver limits** recorded in migration 4. Apply the following
   independent inclusive v1 publication ceilings.

   | Resource | v1 maximum |
   |---|---:|
   | Inputs | 10,000 |
   | Candidate groups | 25,000 |
   | Candidate memberships | 100,000 |
   | Canonical evidence bytes | 67,108,864 (64 MiB) |

   These are frozen version constants independent of mutable current
   publication caps. Enforce the tighter bound where solver and publication
   limits overlap. Preserve the requested values in canonical evidence.
   Do not change migration-4 configuration, relax budgets or retry with larger
   limits. Preserve v1 limit precedence, including solver errors on equal
   limits. Bound candidate construction and incremental encoding.
3. Reproduce and compare every public canonical record in order using
   [v1 encoding](split-proposals.md#canonical-encoding-v1). Include configuration,
   complete inputs, decisions, all candidates with objectives and flags,
   ordered memberships and currency objectives. Check counts, bytes and
   digests too. Exclude generated metadata and internal solver proof state.
   Matching hashes or forced subsets alone are insufficient. Use the factored
   optimizer classifications and one representative optimum. Never enumerate
   the complete set of optimal assignments. This is reproducibility checking
   with the supported optimizer. Independent small-problem oracles supply
   separate mathematical evidence.
4. Acquire the writer and resolve identity first. Ensure the validated sealed
   target still applies. Compare the complete current ordered eligible input
   with the historical input, detecting additions and removals. Use original
   variant ID order and every v1 input field, including ordinals, identity,
   batch, record and source-line provenance, accepted ID, amounts, currency,
   timestamp, direction, status, fingerprint version and digest, source,
   reference and derived side. Include unmatched rows. Exclude every active
   pair or split reservation across both sides. Unrelated imports and a
   reserve–release cycle restoring identical rows are acceptable. A digest,
   ledger generation or member-only comparison cannot replace row equality.
5. Publish the original forced groups, membership, reservations, receipt,
   audit and registration atomically. No optimizer work occurs under the
   writer lock. A changed problem never authorizes replacement decisions.

## Inspection

```python
split_confirmation_details(operation_id)
split_confirmation_settlements(operation_id, *, after=0, limit=100)
split_settlement_details(settlement_id)
split_settlement_members(settlement_id, *, after=0, limit=100)
```

Each call reads one consistent database snapshot, including lifecycle and
reversal joins. Return detached dictionaries or lists of them. Separate calls
may observe different commits. Details return `None` for valid missing targets
or wrong-kind operation IDs. Collections raise the corresponding lookup
error for a missing parent. A known parent with no further rows returns `[]`.

* Confirmation details expose the original receipt fields with replayed false
  and `audit` entries containing event and occurred_at in started, committed order.
* Settlement pages return `settlement_id`, `confirmation_id`, `proposal_id`,
  `group_id`, `membership_count` and `status` (active or reversed), ascending
  by settlement ID. Allocate settlement IDs in ascending historical group
  order within a confirmation.
* Settlement details include the page fields, `confirmation_operation_id`,
  `proposal_operation_id` and `reversal` (None or the original split reversal
  receipt fields as a dictionary with replayed false). No embedded membership
  collection or unbounded evidence.
* Member pages return `settlement_id`, `proposal_id`, `group_id`,
  `membership_id`, `input_id`, `variant_id`, `side` and `position`. Preserve
  proposal-wide membership ordinals in ascending order, left before right,
  with original one-based side positions. Reversed members remain inspectable.
* Both cursors are exclusive. Supply the last settlement ID or membership ID
  respectively as `after`, from 0 through 2^63−1. Page size is 1–1,000
  inclusive. Validate arguments before lookup. Bound the database read
  itself, including deep pages.

## Errors

| Error | Meaning |
|---|---|
| `ValueError` | Invalid public argument, ID, provenance, cursor or page size |
| `OperationConflict` | Bound operation differs in kind, target or canonical provenance |
| `SplitProposalNotFound` | Fresh confirmation target absent or wrong kind |
| `SplitConfirmationNotFound` (LookupError) | Unknown or wrong-kind confirmation collection parent |
| `SplitSettlementNotFound` (LookupError) | No committed target for reversal or member collection |
| `SettlementAlreadyReversed` (ValueError) | Fresh reversal of an already reversed settlement |
| `UnsupportedSplitSemantics` (ValueError) | Recognizable but unsupported encoding, configuration or solver version |
| `SchemaError` | Malformed or corrupt evidence, seal, fingerprint, digest, receipt, registry or ownership |
| `SplitEvidenceMismatch` (SchemaError) | Structurally valid supported evidence disagrees with completed optimizer reproduction |
| `StaleReconciliation` | Complete eligible input changed |
| `ReconciliationLimitError` | Captured solver budget exhausted |
| `SplitProposalLimitError` | Frozen publication ceiling exceeded, with resource, ceiling and observed |
| `DatabaseBusy` | Repository lock timeout |

## Storage and verification

Design B preserves pair and split history separately. One shared active
reservation primary key on transaction ID excludes both kinds across all
feeds and sides. Exactly one owner branch is populated with a composite
foreign key to its historical membership. Terminal guards and deferred
references require complete publication. Reversal requires exact historical
ownership and releases by kind and target ID. SQL guards cover direct
mutation and replacement. The repository handles reproducibility and live
freshness. Routine integrity checking reconstructs history and ownership
without rerunning optimization.

Preserve published migration statements and schema definitions 1–4, every
historical value and all existing APIs. Pin these verification paths by
stage. Never infer callback stage from missing objects or schema_history.
The migration runner records the stage only after its callback succeeds.

```text
3  _verify_lifecycle_upgrade
   -> foreign_key_check
   -> _reconciliation.verify
   -> _reversal.verify(proposals=False)  [pair projection, 4-column registry]

4  _verify_proposal_upgrade
   -> foreign_key_check
   -> verify_reconciliations (pinned v4 behavior)
      -> _reconciliation.verify
      -> _reversal.verify(proposals=True)  [pair projection, 5-column registry]
      -> _proposals.verify

5  _verify_settlement_upgrade
   -> foreign_key_check
   -> verify_reconciliations_v5
      -> pair evidence, history, reversals and provenance
      -> v4 proposal verification
      -> confirmation, settlement, member and reversal verification
      -> combined expected active ownership
      -> five-kind registry correspondence

Repository.verify_integrity at v5
   -> existing storage, schema, financial and FK checks
   -> verify_reconciliations_v5 in the same snapshot
```

Reconstruct expected pair membership from endpoints and expected split
membership from the confirmation's complete forced proposal groups and
original variants. Compare each history in both directions. Subtract each
kind's reversals and combine with UNION ALL. Detect duplicate owners before
comparing both directions against active rows, including kind and target ID.
Backfill only previously active pair reservations during upgrade.

## Enforcement boundaries

The active projection uses the original transaction variant ID as its sole
primary key. Exactly one of `assignment_id` and `settlement_id` is present.
Each branch references its own immutable membership. Split history keeps the
proposal membership ordinal and variant ID. Side, input and position come
from the sealed proposal, including after reversal or reassignment.

Only eligible forced groups can be inserted once per confirmation. Member
inserts require a matching historical group, ordinal and variant and acquire
the shared reservation. The terminal trigger checks forced-group coverage,
counts and every expected reservation. A deferred foreign key requires that
terminal event at commit. A reversal validates complete ownership before
deleting the target's rows in the same statement. SQL guards reject mutation,
replacement and late additions. These guarantees assume the verified schema
and foreign keys enabled, as on repository connections.

Historical participation protects accepted, posted status and completed
import eligibility, including updates and replacements after release. It
does **not** freeze every financial field. Confirmation checks current input
equality and reproducibility through the repository. Direct SQL cannot prove
optimizer output or establish the full live input comparison. Routine
`verify_integrity()` checks structural evidence, histories, projected
ownership, fingerprints and receipts. It does not re-solve old proposals
or require the present ledger to match an old snapshot.

The optimistic read and solver phases can consume substantial time and
memory. Publication holds SQLite's single writer through input revalidation,
all forced groups and commit. No partial-success mode exists. The repository
default busy timeout remains five seconds. A busy caller can retry the same
request. A stale proposal requires exact input restoration or separate review
of a newly published proposal.

## Benchmark

Run `python benchmarks/split_confirmation.py time` in a fresh process per
trial. The synthetic all-forced fixture uses 2,500 isolated KES settlements
of 7 = 1 + 2 + 4 with zero timestamp tolerance. It fills the 10,000-input
ceiling, has 2,500 candidates, publishes 10,000 active reservations and
reproduces 2,900,837 canonical bytes. Modes `contend`, `trace` and `ceiling`
run separate contention, allocation and high-candidate-count trials.

Linux, Python 3.12.3, SQLite 3.45.1, temporary WAL files, synchronous FULL,
default five-second timeout. The regression suite ran concurrently on the
host. Each timing excludes import and proposal publication. The initial
phase includes loading, structural validation, hashing and the first live
comparison. Reproduction includes decoding, solving, projection, canonical
byte checking, exact comparison and preparing the forced memberships.

| Elapsed milliseconds | All forced, median of 3 | All forced, maximum | Count ceilings, one trial |
|---|---:|---:|---:|
| Initial read and validation | 1,104.031 | 1,131.282 | 3,549.460 |
| Reproduction outside writer | 1,000.993 | 1,016.538 | 3,205.255 |
| Writer acquisition | 0.045 | 0.073 | 0.044 |
| Identity and input recheck | 62.157 | 62.591 | 104.109 |
| Publication and seal | 187.059 | 196.705 | 3.575 |
| Commit | 11.283 | 11.617 | 8.195 |
| Total writer occupancy | 261.267 | 270.146 | 115.879 |

Occupancy is measured from successful writer acquisition through commit.
Medians are taken independently. With a second connection attempting
`BEGIN IMMEDIATE` when the confirmation acquired the writer, the confirmation
held it for 277.055 ms and the other writer acquired it after 330.274 ms.
SQLite lock retry delays can extend the observed wait. Larger workloads or
slower storage can still produce `DatabaseBusy`.

In the separate all-forced trace, Python tracemalloc started after setup
and peaked at 27,474,451 bytes through plan preparation and 21,954,130 bytes
through commit after a peak reset. The second peak includes retained objects.
Traced timings are excluded. Linux process RSS high-water marks include
setup and native allocations. The largest untraced all-forced timing run
reached 61,220 KiB and the separate count-ceiling run reached 127,452 KiB.

The count-ceiling fixture uses the proposal benchmark's 10,000 inputs,
25,000 candidates and 100,000 memberships. Its 11,037,522 canonical bytes
produce zero forced groups. It exercises heavy reproduction and a durable
empty confirmation. Neither workload reaches 64 MiB or establishes a
worst-case latency or memory bound. No ceiling or default timeout changed.
