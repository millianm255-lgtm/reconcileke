# Durable split proposals

`Repository.propose_splits` captures the current eligible ledger inputs and
publishes the complete [split optimizer](split-reconciliation.md) result
atomically. A proposal records what the optimizer found at publication time.
Even a forced group creates no reservation. Later proposals may overlap it,
and ordinary pair reconciliation can still reserve those transactions.
[Confirming the proposal](split-confirmation.md) is a separate operation
that requires complete current input equality and reproduces the historical
result before reserving all forced groups.

```python
from datetime import timedelta

from reconcileke import TransactionSource
from reconcileke.persistence import Repository
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy

policy = ReconciliationPolicy(TransactionSource("invoices"), TransactionSource("payments"),
                              DirectionRelation.SAME, timedelta(minutes=5))
with Repository("ledger.sqlite") as repo:
    receipt = repo.propose_splits("review-001", policy, max_group_size=4)
    print(receipt.objectives, receipt.forced_count)
    cursor = 0
    while groups := repo.split_proposal_groups(receipt.operation_id, after=cursor):
        for group in groups:
            print(group["group_id"], group["selected"], group["possible_in_optimum"])
        cursor = groups[-1]["group_id"]
    repo.verify_integrity()
```

## Inspection and retries

The frozen `SplitProposalReceipt` exposes `proposal_id`, `operation_id`,
`replayed`, `snapshot_digest`, `evidence_digest`, `evidence_bytes`,
`snapshot_size`, `candidate_count`, `membership_count`, `selected_count`,
`possible_count`, `forced_count`, `membership_ambiguous_count`,
`participation_ambiguous_count` and an immutable `objectives` tuple of
`(Currency, SplitObjective)` pairs. Integer quantities are Python integers.

| Method on Repository | Evidence | Exclusive cursor |
| --- | --- | --- |
| `split_proposal_details(operation_id)` | Original receipt fields, configuration, encoding version, creation time and audit events | None |
| `split_proposal_inputs(operation_id, *, after=0, limit=100)` | Original variant IDs, copied normalized values and transaction decisions | `input_id` |
| `split_proposal_groups(operation_id, *, after=0, limit=100)` | Every candidate, including impossible ones | `group_id` |
| `split_proposal_members(operation_id, *, group_id=None, after=0, limit=100)` | Group, side, position, input ID and original variant ID | `membership_id` |

Inspection returns detached dictionaries. Unknown and non-proposal operations
give `None` for details and raise `SplitProposalNotFound` for collections.
An empty page, including a missing positive group filter, gives `[]`.
Use the last returned ordinal as `after`. Filtering preserves proposal-wide
membership ordinals. Pages accept 1–1,000 records, nonnegative signed
64-bit cursors and positive signed 64-bit group IDs. Booleans are invalid.

An operation ID must be nonblank, at most 128 characters, with no NUL.
Surrounding spaces are significant. The namespace is shared with pair runs,
split confirmations and both kinds of reversal. The same ID and captured configuration recover the original
receipt with `replayed=True`, even after a ledger change or a lost
acknowledgement. Reuse across kinds or with different settings raises
`OperationConflict`. Use a new ID to calculate a fresh proposal.

The read transaction checks identity before reading posted, accepted rows
from completed batches in the two feeds, excluding active pair and split reservations.
Decoding, optimization, projection into bounded collections, validation and
incremental hashing occur outside the writer transaction. After
`BEGIN IMMEDIATE`, the repository checks identity again, then compares every
ordered input field exactly. Unrelated imports or a reservation followed
by release that restores identical input are harmless. Changed inputs raise
`StaleReconciliation`. Retry the same request to recompute. Precommit failures
leave no receipt or operation registration. A busy writer can raise
`DatabaseBusy` under the repository's timeout policy.

The independent inclusive publication ceilings are 10,000 inputs, 25,000
groups, 100,000 memberships and 67,108,864 canonical bytes. Raising
`SplitLimits` keeps these ceilings in force. The solver can stop at the first
unavoidable excess. `SplitProposalLimitError` reports `resource`, `ceiling`
and `observed`. A solver budget exhausted first raises
`ReconciliationLimitError`. Neither failure publishes partial evidence.

## Canonical encoding v1

Hash compact JSON arrays in UTF-8 without BOM, using
`json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False)`
and one LF after **every** array. Preserve Unicode without normalization.
Use JSON null and booleans, integer IDs, positions, versions and counts.
Use unsigned decimal strings without leading zeros except "0" for amount
units, settled totals, evidence, tolerance, maximum group size and each limit.
UTC timestamps have six fractional digits and the explicit +00:00 offset.

These positional field names specify the arrays. Only the quoted tags,
versions and field values are emitted.

```text
["evidence",1]
["config",1,1,left_source,right_source,direction,tolerance_microseconds,max_group_size,limits]
["snapshot",1]
["input",input_id,variant_id,identity_id,batch_id,record_number,start_line,end_line,accepted_id,amount_units,currency,occurred_at,direction,status,fingerprint_version,fingerprint_digest,source,reference,side]
["decision",input_id,selected_group_id,possible_group_count,can_be_unmatched,membership_ambiguous,participation_ambiguous]
["group",group_id,currency,settled_minor_units,settled_left_transactions,evidence_score,selected,possible_in_optimum,forced_in_every_optimum]
["member",membership_id,group_id,side,position,input_id]
["objective",currency,settled_minor_units,settled_left_transactions,evidence_score]
```

The two configuration versions specify format and solver semantics.
The limits array records effective values in order of `max_transactions`,
`max_candidate_work`, `max_candidates`, `max_memberships`,
`max_component_transactions`, `max_component_candidates`, `max_search_states`,
`max_search_work`, `max_ambiguity_work`.

Emit one record per item in each collection, with no placeholders for empty
collections. Inputs follow variant ID order. Decisions follow input ID order.
Groups sort lexicographically by their left and then right tuples of sorted
source/reference identities. Members follow group ID, left before right,
then identity order. Positions restart on each side. All local ordinals start
at one. Objectives follow currency code order and include zero settlements.

`snapshot_digest` is lowercase SHA-256 over the snapshot header and input
records. `evidence_digest` covers the whole stream above including the snapshot
once. `evidence_bytes` counts those same bytes. Exclude both computed digests,
receipt summaries, generated metadata, operation ID, audit, replay flag,
internal proof graph and storage overhead. Original transaction fingerprints
remain part of each copied input and retain their own fingerprint encoding.

## Verification and ownership

Migration 4 retains original variant foreign keys. A referenced variant cannot
be deleted. Reconstructing a proposal uses only the historical copy. Its values
can differ from today's independently validated ledger. SQL guards prevent
replacement, mutation and late insertion after sealing. The registry links
each operation kind to its matching receipt.

`verify_integrity()` checks schema, registry correspondence, historical
fingerprints, canonical digests, order, membership, policy eligibility, exact
balance and evidence, selected disjointness, classifications and currency
totals. It does not rerun optimization. A coherent omission can escape these
checks. Tests independently enumerate small problems to verify mathematical
completeness and optimality. Possibility flags alone cannot establish joint
compatibility. No complete alternative assignment enumeration is stored.

Run `python benchmarks/split_proposals.py` on Linux to measure three timing
trials and a separate allocation trace on temporary WAL databases. Each trial
uses 1,250 isolated components with six equal parts and one three-part target,
plus 1,250 unmatched rows. This reaches all three count ceilings. Main-file
growth before and after checkpoint and WAL high-water size are separate
measurements and can cover the same pages. The allocation trace starts after
seeding. The process RSS high-water mark includes setup.

### Initial count-ceiling measurements

Python 3.12.3 and SQLite 3.45.1, WAL with synchronous FULL, independent
temporary databases, concurrent regression load on the same host. Each
timing is elapsed milliseconds across three runs. The traced run is excluded.

| Phase | Median | Maximum |
| --- | ---: | ---: |
| Initial lookup and snapshot | 411.028 | 438.245 |
| Decode and optimize | 4,522.139 | 4,986.856 |
| Project, validate and hash | 6,155.682 | 6,393.787 |
| Acquire writer | 0.091 | 0.094 |
| Recheck identity and input under lock | 281.522 | 440.096 |
| Publish and seal under lock | 7,742.727 | 8,180.371 |
| Commit | 197.857 | 614.607 |
| Total writer hold | 8,380.679 | 9,076.500 |

Each run produced 11,037,522 canonical bytes. The main database grew by
17,846,272 bytes both before and after the explicit checkpoint. The WAL
occupied 18,016,792 bytes with 4,373 frames. Peak Python allocations were
53,833,345 bytes through preparation and 43,675,817 bytes through commit
after resetting the peak, including retained objects. Peak process RSS
was 86,560 KiB across untraced trials and 164,904 KiB with tracing.

Keep the 64 MiB ceiling provisionally. This workload uses about 16.4% of it,
so byte capacity was ample even with long Unicode references. Count limits
and lock duration matter independently. A competing writer with a five-second
timeout can fail during a large publication. Retrying the same operation ID
is safe. These timings describe one host and workload, with no direct writer
contention on the benchmark databases.
