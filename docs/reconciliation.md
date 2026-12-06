# One-to-one reconciliation

`reconcileke.reconciliation.reconcile` accepts two finite iterables of
immutable domain transactions and returns a reconciliation result in memory.
A caller using SQLite can supply the `transaction` field from accepted
`Repository.transactions()` records. The caller chooses which records and
time range to pass. The engine rejects repeated source-and-reference identities
across the entire input, including status variants of one identity.

```python
from datetime import UTC, datetime, timedelta

from reconcileke import (
    Money, Transaction, TransactionDirection, TransactionSource, TransactionStatus,
)
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy, reconcile

wallet = TransactionSource("synthetic.wallet")
bank = TransactionSource("synthetic.bank")
when = datetime(2026, 1, 2, tzinfo=UTC)
amount = Money("125.00", "KES")
payment = Transaction(wallet, "W-01", amount, when, TransactionDirection.OUTFLOW,
                      TransactionStatus.POSTED)
deposit = Transaction(bank, "B-01", amount, when + timedelta(seconds=2),
                      TransactionDirection.INFLOW, TransactionStatus.POSTED)
policy = ReconciliationPolicy(wallet, bank, DirectionRelation.OPPOSITE, timedelta(seconds=5))
result = reconcile([payment], [deposit], policy)
assert result.objective.total_score == 3_000_000
assert result.matches[0].forced_in_every_optimum
```

## Eligibility and objective

The policy requires two distinct source namespaces in designated left and right
roles, an explicit same- or opposite-direction relation, and a nonnegative
timestamp tolerance. An eligible pair consists of posted rows in their
configured source roles with exactly equal currency and monetary amount, the
specified direction relation, and absolute UTC timestamp separation within the
inclusive tolerance. Upstream references identify rows. Reference equality
contributes no matching evidence.

For tolerance `T` and absolute time separation `d`, both in integer
microseconds, an eligible edge has score `T - d`. Choose a feasible matching
that lexicographically maximizes `(sum of edge scores, number of edges)`.
Each endpoint may be unmatched and each unmatched endpoint contributes zero.
The secondary objective maximizes cardinality **among maximum-score
assignments**. A higher total score can win with fewer matches. A zero-weight
edge can be selected when it helps the secondary objective, including when
tolerance is zero and timestamps coincide.

Candidate evidence includes both original rows, the tolerance contribution,
the negative time-gap contribution, and edge selection and ambiguity flags.
The result retains the policy and both objective values. Each row reports
its selected partner, whether it can be unmatched in any optimum, and whether
its assignment differs across optima. The unmatched reason distinguishes an
unexpected source, non-posted status, absence of eligible candidates, exclusion
from every optimum, and being unmatched in the selected optimum.

An edge is **possible** if it occurs in at least one optimum and **forced** if
it occurs in every optimum. A selected non-forced edge reflects deterministic
tie-breaking. A forced edge is unique under this policy, input, and objective.
Financial confirmation requires evidence beyond this model.

## Algorithm and complexity

- Greedy selection fails when a high-scoring edge consumes both endpoints
  needed for a stronger pair of matches. Unweighted augmenting paths maximize
  cardinality alone.
- Dense assignment methods such as the Hungarian algorithm can solve a
  transformed objective with dummy assignments for optional matches. A dense
  representation uses quadratic space even for sparse inputs and can be
  especially wasteful with asymmetric partitions.
- Successive shortest augmenting paths on a sparse min-cost flow network use
  unit-capacity source and sink arcs and one arc per eligible pair. This gives
  exact integer optimization with a heap and adjacency lists, and the same
  residual network supports ambiguity detection. A more elaborate flow
  algorithm would add implementation complexity. The measured sizes fit the
  configured work budget.

The candidate index groups comparable right rows by exact money and direction.
Binary searches on integer UTC timestamps enumerate eligible neighbors.
Connected components are solved independently because feasible choices and
objective contributions are independent across components. Isolated rows
require no flow work.

In a component with at most `K = min(left_count, right_count)` matches, an
edge with weight `w` has cost `-((K + 1) * w + 1)`. Thus one point of total
weight dominates any cardinality difference. Each shortest augmentation
produces minimum cost for its flow size. Marginal minimum costs are
nondecreasing, so flow stops when no augmenting path reduces cost or the
cardinality bound is reached. Initial potentials come from the acyclic
network. Subsequent capped shortest-distance updates keep all residual
reduced costs nonnegative.

All optima have the same cardinality. The difference between any two
equal-cardinality flows is a residual circulation, which decomposes into
cycles. For an equal-cost alternative, each cycle has zero reduced cost.
A residual arc can therefore toggle exactly when its reduced cost is zero
and its endpoints belong to the same strongly connected component of the
zero-reduced-cost graph. The relevant arc is forward for an unused edge and
reverse for a selected edge. The source and sink arcs are included so the
same analysis covers which rows can become unmatched. Canonical ordering by
source and reference, sorted network adjacency construction, and fixed heap
tie handling make the selected optimum reproducible.

For `N` rows and `E` eligible edges, indexing and enumeration take
`O(N log N + E)` expected time with hash indexing. Edge ordering adds
`O(E log E)`. For each component with `V_c` vertices, `E_c` edges,
and cardinality bound `K_c`, solving takes
`O((K_c + 1)(V_c + E_c) log(V_c + E_c + 2))` time with a binary heap.
Residual strongly connected components take linear time per component.
Working memory including the candidate index, heap, and output is
`O(N + E)`.

## Limits

Defaults are 100,000 input transactions combined, 100,000 eligible edges,
and 10,000,000 work units. Work is charged cumulatively as
`sum((K_c + 1) * (V_c + E_c))`, counting transaction vertices in
`V_c`. This structural estimate bounds residual-network sweep sizes and
is not a wall-clock timeout. It may refuse a graph that would have stopped
early. `ReconciliationLimits` can override the defaults. Exceeding a limit
raises `ReconciliationLimitError` without returning partial assignments.

One policy covers one pair of feeds. Scope is exact-money one-to-one matching
with temporal proximity. FX, fees, split or aggregate settlement, status
history, and reference correlation require separate models or policy work.
The engine sees only the provided snapshot and performs no database writes.

## Verification and performance

The independent oracle enumerates every feasible partial assignment for
5,000 seeded random graphs up to six vertices per side and retains all
optima. It checks objective values, feasibility, possible and forced edges,
unmatched possibilities, multiple optima, and stable selection under reversed
and shuffled edge orders. Adversarial tests add the 99/95/98 greedy example,
cardinality conflicts, a six-edge alternating cycle, zero scores, disconnected
components, and 400-to-1 partitions in both orientations. An end-to-end test
compares identical serialized results across three Python hash seeds.

Run `python benchmarks/reconciliation.py SHAPE SIZE` after package
installation. Input generation happens before the timer. Timing covers
candidate indexing, solving, ambiguity analysis, and result construction.
Peak RSS describes the entire process, including Python and input rows.
Each measurement is a separate process on x86-64 Linux, Intel Core i5-8365U,
Python 3.12.3. The connected sparse graphs have up to five neighbors per
row, the dense graphs are complete and tied, and the disconnected graph
consists of isolated pairs.

| Shape | Rows per side | Edges | Wall time | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| Connected sparse | 250 | 1,244 | 0.0938 s | 19.38 MiB |
| Connected sparse | 500 | 2,494 | 0.3641 s | 20.75 MiB |
| Connected sparse | 1,000 | 4,994 | 1.6490 s | 23.25 MiB |
| Dense | 40 | 1,600 | 0.0187 s | 19.38 MiB |
| Dense | 80 | 6,400 | 0.1046 s | 22.57 MiB |
| Dense | 160 | 25,600 | 0.8803 s | 34.19 MiB |
| Disconnected | 10,000 | 10,000 | 0.3612 s | 38.19 MiB |

Doubling a connected sparse partition increased runtime by about 3.9–4.5×.
Dense doubling quadrupled edge counts and increased runtime by about 5.6–8.4×.
The disconnected workload solved many small components and had the largest
resident input and output.
