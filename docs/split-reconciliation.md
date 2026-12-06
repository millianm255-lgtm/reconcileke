# Exact split-payment reconciliation

Use `reconcileke.reconciliation.split.reconcile_splits` for a read-only
settlement plan over two configured feeds. It uses the existing immutable
`Transaction` and `Money` types and the same `ReconciliationPolicy` as
one-to-one reconciliation. The existing matcher uses sparse min-cost flow
with a score-first objective. The durable SQLite path snapshots eligible rows,
computes a pair-based plan, validates the snapshot again and atomically
reserves transactions for forced pairs. The split optimizer operates entirely
on caller-provided iterables and makes no database calls.

```python
from datetime import UTC, datetime, timedelta

from reconcileke import (
    Money, Transaction, TransactionDirection, TransactionSource, TransactionStatus,
)
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy
from reconcileke.reconciliation.split import reconcile_splits

invoices = TransactionSource("synthetic.invoices")
payments = TransactionSource("synthetic.payments")
when = datetime(2026, 1, 2, tzinfo=UTC)

def posted(source, reference, amount):
    return Transaction(source, reference, Money(amount, "KES"), when,
                       TransactionDirection.INFLOW, TransactionStatus.POSTED)

left = [posted(invoices, "I-100", 100), posted(invoices, "I-60", 60)]
right = [posted(payments, f"P-{value}", value) for value in (60, 40, 70, 30)]
policy = ReconciliationPolicy(invoices, payments, DirectionRelation.SAME, timedelta(0))
result = reconcile_splits(left, right, policy, max_group_size=3)

assert result.objectives[0][1].settled_minor_units == 16_000
assert [{r.reference for r in group.right} for group in result.matches] == [
    {"P-30", "P-70"}, {"P-60"},
]
```

## Eligible groups

Each group contains one or more whole transactions from each feed, with
exactly one transaction on at least one side. `max_group_size` counts both sides
and defaults to four. A size limit of two restricts the candidate set to pairs.
Every transaction must be posted and belong to the source configured for its
feed. Each pair across the group must obey the configured direction relation
and have an absolute UTC timestamp gap no greater than the tolerance. The
inclusive window is measured from the singleton to each part. Two parts can
therefore be separated by up to twice the tolerance. All members share one
currency and both sides sum to exactly the same integer minor units.

Identity is the source and upstream reference. Repeated identities anywhere
in the input raise `ValueError`, including ineligible rows and status variants.
Different identities with equal amounts are separate transactions. The engine
uses the exact fixed-scale coefficient of each amount and Python integers for
sums, including aggregate values wider than a single 38-digit Money value.
A split settlement is complete. A partly paid invoice with an outstanding
balance does not form a settlement unless whole eligible rows cover the entire
amount. The model excludes many-to-many groups, FX, fees and partial consumption.

## Optimization objective

For each currency independently, let `G` be its eligible groups and let
`x[g]` be binary. For every transaction `t`, require
`sum(x[g] for g containing t) <= 1`. Let `v[g]` be the common minor-unit
total on either side, `l[g]` the number of left-feed rows in the group, and
`s[g] = T - max(d)`, where `T` is the timestamp tolerance and `max(d)` is
the largest cross-feed gap in that group, both in microseconds. Maximize

```text
lexicographically (sum(v[g] x[g]), sum(l[g] x[g]), sum(s[g] x[g]))
```

Value counts once per group. The first priority maximizes the amount fully
settled. The second favors settling more left-feed transactions at equal
value, so put invoices on the left when the intent is to prioritize the
number of fully settled invoices. With many-to-one groups, each fully settled
left row counts. The third uses the weakest timestamp link as the evidence
for the whole group. Each group contributes one evidence score regardless of
its size, so adding parts cannot raise that group's score through additional
timestamp contributions. Multiple groups can contribute multiple scores.
Input references determine stable ordering and contribute no evidence.
`result.objectives` reports a separate objective for every input currency,
including zero objectives for currencies with no eligible group.

## Search and proof

1. Index posted rows by feed, currency, direction and timestamp. A separate
   exact-amount timestamp index generates pairs once, from the left. To find
   splits in either orientation, bisect the singleton's timestamp window, keep
   opposite-side amounts smaller than the target, and sort those rows by amount
   and then identity. Explore increasing-index prefixes and look up the final
   required amount by binary search. Read all rows in the equal-amount range.
2. A prefix can extend by an amount only if at least that much will remain
   for the final member. This follows from the nondecreasing traversal order.
   A prefix can also be discarded if the sum of the largest available values
   that fit the remaining slots is below the residual. Every valid subset has
   one increasing-index order and its final member is found by lookup after
   its unique prefix. The positive-amount domain justifies filtering out
   values at least as large as the target for splits.
3. Find connected components by group membership using incidence lists.
   Intersecting groups are in the same component. Every component has a
   single currency, and choices in distinct components have disjoint
   transactions. Lexicographic addition preserves strict order within a
   currency. Thus every global optimum is the union of one optimum from each
   component.
4. In a component, memoize the best objective for a mask of available
   transactions. Pivot on the first available row in canonical feed and
   identity order. Each feasible solution either leaves it unmatched or
   chooses exactly one feasible incident group. Each move removes its
   consumed rows, so states shrink and no recursion is needed. Explore groups
   in canonical order, then the unmatched move. Add the group's value to the
   lesser of the two remaining side totals to upper-bound total value for
   that branch. Every completion conserves value on both sides and cannot
   reuse a row. Prune only when this bound is strictly below the best value
   already found for that state. Equal-value branches remain eligible to win
   on secondary objectives or to tie.
5. Walk the reachable optimal transitions, retaining only those for which
   the move score plus the exact best child score equals the state's full
   objective. A child omitted by strict pruning cannot tie from that move.
   The resulting acyclic graph compactly represents all optimal assignments.
   Its first path yields the deterministic representative. The representative
   ordering does not change the mathematical objective.

The algorithm is exponential in the worst case. With at most `k` parts
and `w` opposite-side rows in a time window, subset search can visit up to
`sum(comb(w, j) for j in range(k))` prefixes per anchor, including the empty
prefix. Each uses logarithmic indexed lookups and output-proportional work.
Index and per-window sorting also incur comparison costs. A component of
`n` participating rows can reach up to `2**n` states. Each state scans
the pivot's incident groups, with integer bit operations on masks of up to
`n` bits. Ambiguity walks the reachable optimal subgraph, scanning incident
groups again and storing its optimal transitions.

Greedy matching can spend KES 60 and 40 on the KES 100 invoice, leaving the
KES 60 invoice open in the example. A balance-indexed subset-sum table would
scale with monetary magnitude and cannot provide a compact table for
38-digit amounts. Meet-in-the-middle reduces search depth for some larger
subset problems, at the cost of storing partial sums and joining every
identity-distinct collision. The size-bounded prefix traversal with indexed
final lookup uses one window and one depth-first path at a time. A pairwise
conflict graph would materialize edges between all groups sharing a row.
Incidence lists recover the same components directly. Ordinary matching flow
models pair conflicts. The split solver needs simultaneous consumption of
all members of a group. Integer programming could express those constraints,
but would add a solver dependency and still require complete ambiguity
analysis.

## Reading ambiguity

- `possible_in_optimum` means a group labels at least one reachable optimal
  transition. `forced_in_every_optimum` means a member can never be unmatched
  and has that group as its only possible group. If a group occurs in every
  optimum, every member meets that test.
- A transaction's `can_be_unmatched` is true if an optimal path skips it or
  no optimal group contains it. `membership_ambiguous` means it can switch
  groups or switch between settled and unmatched. `participation_ambiguous`
  refers to the latter case. A row can be settled in every optimum and still
  have ambiguous group membership.
- `result.optimal_assignments()` streams complete assignments with the
  representative first. The Cartesian product is traversed lazily, with a
  path stack bounded by consumed transactions and component boundaries.
  Each returned assignment is materialized individually. Iteration uses one
  stack and one current prefix per open iterator. It neither consumes the
  search and ambiguity budgets again nor adds entries to the proof graph.
  An open iterator retains its result, and closing it releases traversal
  state. Callers control how many assignments to request and retain.
  `itertools.islice` can cap the number requested. Exhausting the iterator
  can take exponential time even after proof and classification succeed.

Mathematical uniqueness concerns the supplied data, policy and objective.
Financial confirmation still requires independent evidence.

## Processing limits

Every limit is a positive integer. Counters are cumulative across the call
unless marked per-component. Exceeding any limit raises
`ReconciliationLimitError` naming the exhausted field, before a result is
returned. There is no heuristic fallback.

| Field | Default | Enforced bound |
| --- | ---: | --- |
| `max_transactions` | 10,000 | Input rows retained across both feeds, including ineligible rows. The iterator may yield one additional row to detect overflow. Also bounds row indexes and a single temporary window, subset path and window sum array. |
| `max_candidate_work` | 500,000 | Posted anchor visits, rows inspected in split timestamp windows, subset-prefix visits and exact final-member or indexed pair hits. Charged before processing each item. Sorting and binary-search comparisons are bounded by the sizes of these indexed collections. |
| `max_candidates` | 25,000 | Candidate groups retained, checked before each insertion. |
| `max_memberships` | 100,000 | Sum of all candidate group sizes, checked before insertion. Bounds the size of incidence lists and member-reference copies. |
| `max_component_transactions` | 128 | Vertices per component, checked during discovery. Bounds mask widths and search-stack depth. |
| `max_component_candidates` | 10,000 | Candidate groups per component, checked during discovery. |
| `max_search_states` | 100,000 | Nonempty states opened across all components, checked on entry. Bounds all memo entries except one empty-state constant per active component. |
| `max_search_work` | 1,000,000 | Incident-group checks and unmatched moves considered by optimization, checked before each operation. |
| `max_ambiguity_work` | 1,000,000 | Incident-group checks and unmatched moves considered during optimal graph discovery. Also bounds the retained optimal transitions. Result assembly is bounded by rows, groups and memberships. |

These limits bound logical work and intermediate collections. Wall-clock
time and allocation sizes depend on the machine and Python runtime. The
caller controls input iteration and consumption of alternative assignments.
Candidate indexes are built before the first candidate-work charge and are
linear in the retained rows. The incidence index is built before component
checks and is bounded by the total memberships. Component limits then bound
individual masks. Memory for memo keys depends on both the number of states
and the component mask width. Charging for a new state precedes insertion
of its frame and memo entry. A single yielded subset tuple can exist before
the candidate and membership checks; its size is bounded by the group size
and input caps. Large connected
components, even dense pair-only graphs, can exceed the exact solver's
budgets. The existing one-to-one API remains available with its own
score-first objective and limits.

## Verification

The independent oracle in `tests/test_split_reconciliation.py` tries the
Cartesian product of left and right subsets for eligibility. It then
enumerates candidate inclusion and exclusion with direct transaction sets.
It shares neither production enumeration, component decomposition,
pruning, nor optimization logic. It compares complete candidate sets and
evidence, each currency's objective, all optimal assignments, the
representative, possible and forced groups, possible memberships, unmatched
possibilities, disjointness and exact conservation.

The focused run completed 10,000 cases from seed 73457 in 3.12 s and all
1,600 pairs of amount sequences of length zero through three over amounts
1 through 3 in 0.98 s, with zero discrepancies. The tests also exercise
the KES 100/KES 60 greedy counterexample, secondary orientation, evidence and
time boundaries, forced participation with changing groups, repeated
values and overlapping pairs and splits, multiple currencies, the full
38-digit amount, every resource limit, and alternative assignments under
permutation and hash seed changes. The pre-change regression suite passed
766 tests in 142.99 s. The final full suite passed 785 tests in 175.14 s.

```sh
python -m pytest -q --durations=5
python benchmarks/split_reconciliation.py
```

## Synthetic benchmarks

Python 3.12.3 on WSL2, Intel Core i5-8365U. Times are medians of three
instrumented executions in milliseconds. Optimization includes component
discovery and representative selection. Ambiguity covers optimal graph
discovery. The difference between the phase totals and end-to-end time
includes input normalization and result assembly. Peak MiB is Python
allocation peak from a separate `tracemalloc` run, with input rows constructed
before tracing. Measurements include the cost of budget checks and
benchmark instrumentation. The concurrent regression run added machine
load, so these timings describe this run.

| Workload | Rows | Max group | Generate ms | Optimize ms | Ambiguity ms | Total ms | States | Peak MiB | Outcome |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Sparse pairs | 2,000 | 2 | 8.61 | 18.86 | 6.67 | 48.46 | 1,000 | 1.658 | 1,000 groups |
| Sparse triples | 1,200 | 3 | 8.22 | 6.10 | 1.78 | 22.52 | 400 | 0.801 | 400 groups |
| Sparse groups with six parts | 1,050 | 7 | 7.65 | 2.65 | 0.70 | 17.36 | 150 | 0.532 | 150 groups |
| Asymmetric amounts | 1,001 | 3 | 3.55 | 0.05 | 0.01 | 7.25 | 1 | 0.332 | 1 group |
| Dense mixed, five left rows | 15 | 3 | 0.43 | 7.27 | 6.72 | 15.25 | 536 | 0.385 | 75 groups |
| Dense mixed, six left rows | 18 | 3 | 0.64 | 38.19 | 37.65 | 77.11 | 2,133 | 1.758 | 126 groups |
| Dense mixed, eight left rows | 24 | 3 | 1.52 | 928.50 | 0.00 | 932.42 | 27,672 | 3.892 | `max_search_work` |
| Dense state limit | 36 | 3 | 4.70 | 357.16 | 0.00 | 363.62 | 10,000 | 1.209 | `max_search_states` |
| Ambiguity limit | 18 | 3 | 0.90 | 57.72 | 0.38 | 59.47 | 2,133 | 0.343 | `max_ambiguity_work` |
| Candidate explosion | 36 | 9 | 14.34 | 0.00 | 0.00 | 15.13 | 0 | 0.538 | `max_candidates` |

A separate `cProfile` run of the eight-left-row workload found the dominant
costs in search, including incident-group iteration and budget checks, followed
by objective addition and comparison. Candidate generation accounted for
about 8 ms of 3.33 s of profiled end-to-end time. The six-left-row workload
also spent about as much time classifying alternate optimal moves as solving
for the objective. Dense repeated values create many feasible assignments
and many equal-value branches that both proof and classification must
account for. The largest-remaining-sum bound addresses a separate candidate
generation bottleneck. For an 8-unit target with thirty 1-unit payments and
only seven allowed parts, it rejects at the root. The initial prefix search
without this bound exhausted its work limit on that same impossible workload.

## Adversarial review

The review added a full comparison against the oracle for all 441 ordered
pairs of multisets of length zero through five over minor-unit amounts
`{1, 2}`. The oracle found 10,403 optimal assignments across those problems,
including 370 problems with alternatives and as many as 300 optima in one
problem. All 441 matched, including the complete candidate sets, assignments,
ambiguity and conservation. Together with the 10,000 seeded and 1,600
original exhaustive cases, this covers 12,041 oracle comparisons.

The strict pruning test is reproducible with these minor-unit inputs and
a two-microsecond timestamp tolerance.

| Case | Input | Production | In-memory equality-pruning mutation |
| --- | --- | --- | --- |
| Secondary count | Left `[2, 1, 1]`, right `[2]`, identical timestamps | Value 2, two left rows | Value 2, one left row |
| Evidence | Left `[2]`, right `[2, 2]` with gaps 2 and 0, respectively | Evidence 2 | Evidence 0 |
| Equal optimum | Left `[2]`, right `[2, 2]`, identical timestamps | Two assignments | One assignment |

The mutation enabled equality pruning once a positive monetary incumbent
existed. It was applied in memory only. The production bound compares
monetary value alone. Equality leaves both the remaining objective fields
and the existence of ties undecided, so retaining equality branches is
necessary. The full objective is compared for each reachable transition
during classification. Every complete packing has one sequence of pivot
decisions, and each cross-component assignment has one decomposition into
its local packings. Those two properties give duplicate-free enumeration.

The iterator tests use independent timestamp-isolated components with one
left row and two equally eligible right rows. Seven components use exactly
49 optimization checks and 49 ambiguity checks, and stream all 128 optima.
Lowering either cap to 48 fails during proof. The 1,100-component case has
`2**1100` optima and produces a repeatable prefix with no recursion. The
tests close streams early and interleave independent streams.

On Python 3.12, a separate `tracemalloc` run of that larger case measured
3,043,636 bytes of peak proof allocation and 0.3602 s, excluding prebuilt
inputs. Tracing restarted after proof. Requesting one assignment peaked at
604,800 bytes, and requesting 1,000 peaked at 613,640 bytes in two runs.
Those two runs took about 0.095 s each. Current traced bytes after deleting
the sampled assignment, closing the iterator and collecting garbage were
386–588 across the three runs. This measures Python allocations for the
iterator and sample, with the pre-existing result excluded from iteration
tracing. Tests and documentation are the only review changes.

Two budget probes illustrate the cost of preprocessing. With 5,000
one-unit left rows and 5,000 two-unit right rows, the pair-only solver
reached the candidate-work cap of one after indexing, at 3,465,016 bytes of
peak Python allocations. With 100 equal rows per feed and a component
transaction cap of one, it built the 10,000 eligible pairs and their
incidence index before component discovery rejected the input. That probe
peaked at 2,813,712 bytes. Both traces exclude prebuilt input rows and
ended with the named limit error. These are consequences of which phase
each limit covers.

The complete review suite passed 791 tests in 142.13 s. The three oracle
campaigns took 2.57 s, 0.87 s and 1.73 s for the seeded, original exhaustive,
and repeated-amount distributions respectively. Dependency and whitespace
checks passed.
