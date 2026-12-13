# ReconcileKE

ReconcileKE is an open-source financial transaction reconciliation engine for
Kenyan businesses. Phase 1 provides the domain layer for transactions from
mobile money, bank statements, and business records. Phase 2 adds streaming
CSV ingestion, exact normalization, duplicate and conflict handling, and
per-source reporting. Phase 3 adds durable SQLite imports, persistent
duplicate and conflict detection, and crash-safe retries. Phase 4 adds
read-only, globally optimal one-to-one matching across two configured feeds.

## Installation

Use Python 3.11 or newer. From the repository root, run the following in a
POSIX shell.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e .
```

Install the test extra and run the local suite with synthetic financial records.

```sh
python -m pip install -e '.[test]'
python -m pytest
```

## CSV ingestion

Use the canonical, generic bank, or synthetic M-Pesa-style adapter with an
explicit date format and timezone. The [ingestion guide](docs/ingestion.md)
documents the exact schemas, configuration, reporting, and error behavior.
All [example statements](examples) are synthetic.

Run the reproducible 100,000-row benchmark after installation.

```sh
python benchmarks/ingestion.py
```

## Durable SQLite imports

Use `reconcileke.persistence.Repository` to import CSV into a local SQLite
database with atomic batches and exact monetary storage. Replaying an
identical import returns the existing batch. Use the
[persistence guide](docs/persistence.md) for a runnable synthetic example,
transaction semantics, inspection queries, recovery and benchmark results.

```sh
python benchmarks/persistence.py
```

## One-to-one reconciliation

Use `reconcileke.reconciliation.reconcile` to match posted transactions
across two explicitly configured sources. The engine returns an exact
integer objective, candidate evidence, and ambiguity information for the
selected optimum. The [reconciliation guide](docs/reconciliation.md) covers
policy, limits, algorithm, and reproducible benchmarks.

Use `Repository.reconcile(operation_id, policy)` to confirm forced matches
against the SQLite ledger and record ambiguity for review. The
[persistence guide](docs/persistence.md#durable-one-to-one-reconciliation)
covers snapshot validation, concurrent workers, retries and run inspection.

## Split-payment reconciliation

Use `reconcileke.reconciliation.split.reconcile_splits` to find exact
one-to-many, many-to-one and one-to-one settlements in the same read-only
plan. It maximizes settled value per currency and reports ambiguity across all
optimal assignments. See the [split-settlement guide](docs/split-reconciliation.md)
for usage, processing limits and verification.

Use `Repository.propose_splits(operation_id, policy)` to save the exact result
and its input snapshot for [paginated inspection](docs/split-proposals.md).
Even a forced group remains a proposal. Publishing one leaves all transactions
available to their existing reconciliation lifecycle.

Use [split confirmation and reversal](docs/split-confirmation.md) to confirm
all forced groups of an exact stored proposal atomically. Pair assignments
and split settlements share one reservation per transaction. Each settlement
can later be reversed as a whole.

## Financial rules

| Currency | Fractional places |
| --- | ---: |
| KES, USD, EUR, GBP, TZS | 2 |
| UGX | 0 |

The supported scales follow the
[ISO 4217 currency reference maintained by SIX](https://www.six-group.com/en/products-services/financial-information/data-standards.html).

- Pass a `Decimal`, an integer in major units, or a string in Python's
  `Decimal` syntax. For example, `Money(125, "KES")` represents KES 125.00.
  Floats, booleans, malformed numbers, NaN, and infinity raise
  `InvalidMonetaryValueError`.
- Amounts use a fixed currency scale. Extra trailing zeroes are accepted,
  signed zero is canonicalized, and any fractional precision that would
  require rounding is rejected. The magnitude is limited to `10**38 - 1`
  minor units, including results of addition or subtraction. The fixed scale
  and bounded precision make arithmetic and serialization predictable across
  caller decimal contexts.
- Currency codes are case-sensitive. Unsupported codes raise
  `UnsupportedCurrencyError`. Addition and subtraction across currencies
  raise `CurrencyMismatchError`.
- Money may be signed for arithmetic. A transaction requires a strictly
  positive Money amount and an explicit inflow or outflow direction relative
  to the account represented by the source.
- Transaction timestamps must have a UTC offset and are stored in UTC at
  Python's microsecond resolution. Invalid transaction fields raise
  `InvalidTransactionError`.
- A source identifier must be 1–64 ASCII characters. It starts with a letter
  or digit and may subsequently contain letters, digits, dots, underscores,
  colons, and hyphens. Choose a stable namespace for the account or feed within
  which the upstream reference is unique.
- A reference must contain 1–128 printable characters and have no leading or
  trailing whitespace. Identifiers and references preserve case and spelling,
  including the original Unicode representation of references.

## Identity and duplicate classification

Fingerprint version 1 hashes compact JSON with SHA-256. The keys are
`amount`, `currency`, `direction`, `occurred_at`, `reference`, `source`,
and `version`. JSON keys are sorted, non-ASCII text is escaped, and the
result is encoded as UTF-8. Amounts are fixed-scale decimal strings and UTC
timestamps use ISO 8601 with six fractional digits and the `+00:00` offset.
The display form is `v1:<lowercase hex digest>`. Persist the version
alongside the digest so future format revisions can coexist.

Status is excluded from the fingerprint so a status update preserves
identity. Duplicate classification compares full records so status changes
still surface for review.

| Pair of records | Classification |
| --- | --- |
| Same source and reference, all fields equal after normalization | `EXACT_DUPLICATE` |
| Same source and reference, any field differs | `CONFLICT` |
| Different source or reference | `DISTINCT` |

The classifier returns a result without mutating or discarding records.
Callers can preserve both sides of a conflict for review and use
`ConflictingIdentityError` when their workflow needs to stop on a conflict.

## Example

```python
from dataclasses import replace
from datetime import datetime

from reconcileke import (
    DuplicateClassification,
    Money,
    Transaction,
    TransactionDirection,
    TransactionSource,
    TransactionStatus,
    classify_duplicate,
)

payment = Transaction(
    source=TransactionSource("synthetic.wallet-1"),
    reference="SYN-001",
    amount=Money("125.00", "KES"),
    occurred_at=datetime.fromisoformat("2026-01-02T12:00:00+03:00"),
    direction=TransactionDirection.INFLOW,
    status=TransactionStatus.POSTED,
)

different_amount = replace(payment, amount=Money("126.00", "KES"))
assert classify_duplicate(payment, different_amount) is DuplicateClassification.CONFLICT
print(payment.fingerprint)
```

## Architectural boundaries and limitations

The package in `src/reconcileke` uses only the Python standard library at
runtime. Money handles currency validation and arithmetic. Transaction models
validate and normalize identity inputs. Duplicate classification compares a
pair of immutable records without I/O.

Standalone CSV ingestion uses an in-memory index for one input stream.
Durable imports use SQLite to track source identities and variants across
batches. Callers supply the source namespaces and upstream reference
uniqueness. Reconciliation operates on a caller-provided snapshot in memory. Exchange
rates and status transition policies are outside the current scope.
The package is distributed under the [MIT License](LICENSE).
