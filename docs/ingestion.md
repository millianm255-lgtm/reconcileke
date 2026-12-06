# CSV ingestion

ReconcileKE Phase 2 consumes synthetic M-Pesa-style, generic bank, and
canonical CSV files. The supplied layouts are project-defined schemas. The
M-Pesa-style layout uses familiar labels from statement terminology and has
no verified compatibility with official exports.

## Schemas

Headers are case-sensitive and may appear in any order. The following table
shows the exact default names. Every listed column is required for that
adapter. Blank cells in the table mean the adapter does not use that field.

| Logical field | Canonical | Generic bank | Synthetic M-Pesa-style |
| --- | --- | --- | --- |
| `source` | `source` | | |
| `reference` | `reference` | `Reference` | `Receipt No` |
| `occurred_at` | `occurred_at` | `Date` | `Completion Time` |
| `amount` | `amount` | | |
| `direction` | `direction` | | |
| `debit` | | `Debit` | `Withdrawn` |
| `credit` | | `Credit` | `Paid In` |
| `currency` | `currency` | `Currency` | `Currency` |
| `status` | `status` | `Status` | `Transaction Status` |

- Canonical rows supply a source namespace, a positive amount, and
  `inflow` or `outflow`. The bank and M-Pesa-style adapters use the
  `TransactionSource` passed at construction.
- Exactly one debit or credit must be positive. The opposite cell must be
  empty or zero, and both populated cells are validated. Debit maps to
  `outflow` and credit to `inflow`, relative to the source account.
- Status is one of `pending`, `posted`, `failed`, or `reversed`.
  Currency is a case-sensitive Phase 1 code. Source, reference, and all
  other values preserve their original spelling and whitespace. Phase 1
  reference validation rejects control characters and surrounding whitespace.
- The [synthetic examples](../examples) use the date pattern
  `%Y-%m-%d %H:%M:%S` and a UTC+03:00 local timezone.

## Configuration and usage

```python
from datetime import timedelta, timezone

from reconcileke import TransactionSource
from reconcileke.ingestion import BankAdapter, Ingestion, Mode, Normalization, Outcome

normalization = Normalization(
    timezone(timedelta(hours=3)),
    "%Y-%m-%d %H:%M:%S",
    decimal_separator=".",
)
adapter = BankAdapter(normalization, TransactionSource("synthetic.bank-1"))

with open("examples/bank.csv", "rb") as stream:
    ingestion = Ingestion(stream, adapter, mode=Mode.TOLERANT)
    for record in ingestion:
        if record.outcome is Outcome.NEW:
            print(record.transaction.reference, record.transaction.amount)
        elif record.outcome is Outcome.CONFLICT:
            print(record.previous_location, record.location, record.previous_transaction, record.transaction)
        elif record.error:
            print(record.error.code, record.error.location, record.error.message)

print(ingestion.report.accepted_totals)
```

`Ingestion` owns iteration and the caller owns the binary stream. It reads
from the stream's current position. The report updates before each event is
yielded and reflects only the consumed portion until iteration finishes.
Process accepted transactions or store events as they arrive. To replay the
same input, use a fresh iterator and stream.

For a semicolon-delimited file using comma decimals and dot grouping, set
`decimal_separator=","` and `thousands_separator="."` in `Normalization`.
Pass `delimiter=";"` and, for example,
`column_mapping={"occurred_at": "Booking Date", "reference": "Payment ID"}`
to `Ingestion`. Mapping keys are logical fields and values are replacement
header names. Duplicate mapped names and unknown logical keys are invalid
configuration. Additional header columns require `allow_extra_columns=True`.
Their field content still follows CSV syntax and length limits, and row
width must match the full header.

### Amount and timestamp grammar

Amounts use unsigned ASCII digits with an optional decimal fraction. The
decimal separator is dot or comma. The optional grouping separator is dot,
comma, ASCII space, nonbreaking space, or narrow nonbreaking space and must
differ from the decimal separator. Grouped integer parts start with one to
three digits followed by groups of exactly three. Ungrouped values are
also valid. The configured separator determines how a value is read.
Signs, exponent notation, surrounding whitespace, and other separators are
rejected. Phase 1 validates currency precision and magnitude using exact
Decimal values. Redundant trailing zeroes are permitted.

The timestamp uses one explicitly configured numeric format containing
`%Y` (four digits), `%m` and `%d` (two digits). Optional time directives are
`%H`, `%M`, `%S` (two digits each, in dependency order of hour, minute,
second), and `%f` (one to six digits, requiring seconds). Each directive may
appear once. Other text is matched literally, except that percent signs are
reserved for directives. Omitted time components are zero. Input offsets
and timezone names are unsupported. Supply a fixed-offset `datetime.timezone`
or a `zoneinfo.ZoneInfo` with the intended local timezone. Invalid calendar
times, nonexistent local times, and ambiguous daylight-saving folds are
rejected. Transactions store the resolved instant in UTC. ZoneInfo uses the
host timezone database, so use equivalent timezone data for reproducible
results across machines.

### CSV syntax and limits

CSV supports UTF-8 with an optional initial BOM, comma or semicolon as an
explicit delimiter, and LF or CRLF line endings. Quoted fields support
embedded delimiters and physical newlines, with doubled quotes for literal
quotes. Embedded newline sequences are preserved. The last record may omit
its ending. Bare CR, quotes inside unquoted fields, unclosed quotes, and
characters after a closing quote before a delimiter or record ending are
syntax errors. A quoted multiline field still must satisfy the rules of
the financial column where it appears.

The defaults are `max_input_bytes=67108864`, `max_record_bytes=1048576`,
and `max_field_chars=65536`. Byte limits include delimiters, quoting,
line endings and any BOM. All records, including the header, count toward
the input limit. The record limit also includes all physical lines of a
quoted record. The character limit applies to decoded field content after
CSV unescaping. Input reads are bounded by the remaining byte budgets, with
one lookahead byte to detect an overrun.

## Events and errors

Locations use logical record 0 for the header and 1 onward for data.
Physical lines are 1-based with inclusive start and end. An absent header
has start and end line 0. Errors supply a stable code, a message, and the
physical column name when identified. Cross-field debit/credit validation
uses the logical marker `debit/credit`. File-level failures can have no field.

Strict mode yields the first rejected record and then stops. Tolerant mode
yields rejected records and continues when record boundaries are known.
Each rejection reports the first validation failure detected for that
record. Both modes stop on invalid headers, input failures, syntax errors,
or size-limit violations. In those cases the final event is `FATAL` and
previous events remain valid. There is no recovery by scanning for a
newline because a newline can belong to a quoted field. A blank data line
or a row whose cells are all empty is a rejected empty record. A header-only
file is valid and has zero data records.

| Code | Scope | Meaning |
| --- | --- | --- |
| `missing_header` | Fatal | No header record |
| `invalid_header` | Fatal | Blank or whitespace-only header name |
| `duplicate_column` | Fatal | Repeated header name, including extra columns |
| `missing_column` | Fatal | Required header missing |
| `extra_column` | Fatal | Additional header disallowed by configuration |
| `invalid_encoding` | Fatal | Invalid UTF-8 |
| `malformed_csv` | Fatal | Invalid quoting or line ending |
| `input_read_error` | Fatal | Stream raised an I/O error |
| `input_too_large` | Fatal | Total input byte limit exceeded |
| `record_too_large` | Fatal | Logical record byte limit exceeded |
| `field_too_long` | Fatal | Decoded field exceeds the character limit |
| `empty_record` | Row | Blank line or all cells empty |
| `wrong_column_count` | Row | Row width differs from the header |
| `invalid_source` | Row | Invalid canonical source namespace |
| `invalid_reference` | Row | Reference violates Phase 1 constraints |
| `invalid_status` | Row | Unknown status |
| `invalid_direction` | Row | Unknown direction |
| `unsupported_currency` | Row | Currency outside the Phase 1 set |
| `invalid_amount` | Row | Invalid numeric syntax or nonpositive canonical amount |
| `invalid_monetary_value` | Row | Amount violates currency precision or magnitude limits |
| `invalid_debit_credit` | Row | Both or neither side is positive |
| `invalid_timestamp` | Row | Invalid syntax, calendar time, UTC range, or local time in a gap |
| `ambiguous_timestamp` | Row | Local time resolves to two UTC instants |

## Duplicates, conflicts, and reporting

The first valid record for a source-and-reference pair is `NEW`. A later
record equal to any previously seen variant is `EXACT_DUPLICATE` and points
to that variant's first location. The first appearance of each different
variant is `CONFLICT` and includes the first accepted transaction and its
location alongside the incoming transaction. Phase 1 fingerprints identify
candidates and Phase 1's classifier checks full equality. A status change
can be a conflict even when the fingerprint matches. Duplicate tracking
spans this iterator only. Conflicts are valid normalized records and are
available for review in both modes. Only the first valid transaction for
each identity contributes to accepted totals. Reversing file order can
change which variant is accepted when there is a conflict.

The report and each source's statistics use these invariants.

- `total_records = valid_records + rejected_records`.
- `valid_records = new_records + exact_duplicates + conflicts`.
- Source statistics sum to the global data record counts. The `None` key
  covers records without a validated source, such as canonical rows with
  invalid sources or wrong widths. Fixed-source adapters can attribute
  structural row rejections to their configured source.
- Each rejected record contributes one error category. A fatal event
  contributes one additional global error and sets `fatal_error`. Its
  incomplete record or invalid header is excluded from all data counts
  and per-source statistics.
- `accepted_totals` sums gross amounts of `NEW` records by currency and
  direction, regardless of status. Totals use exact integer minor units
  internally, so they can exceed the Phase 1 per-transaction magnitude
  bound. An absent currency or direction has no accepted transactions.
  Totals across sources add up to the global totals.

## Adapter interface

Implement `reconcileke.ingestion.Adapter` with `columns`, a mapping from
logical fields to default headers, and `default_source`, either a
`TransactionSource` or `None`. Implement `source_for(row)` and
`normalize(row, source)`. The engine passes decoded strings keyed by
logical field names. Return a validated immutable `Transaction` and raise
`RowError(code, logical_field, message)` for expected data errors. The
engine owns CSV validation, location tracking, duplicate handling and
aggregation. An unexpected exception raised by a custom adapter propagates
to the caller.

## Performance and limitations

CSV parsing buffers a bounded physical line and the current logical record.
It does not retain all input rows. Duplicate tracking is separate and
requires memory proportional to the number of distinct normalized
transactions, including conflicting variants. Exact repeats require no new
index entry. The iterator releases the index when it finishes. Retaining
events in a caller-owned list adds memory proportional to the number of
events retained.

Run `python benchmarks/ingestion.py` after installing the package. The
benchmark writes 100,000 synthetic unique rows to a temporary file inside
the repository, then times ingestion only. It reports peak process RSS
using the platform's resource API, including the Python interpreter,
generation, and ingestion. The benchmark supports Linux and macOS. Use
`--records` to increase the count. The test suite uses no timing thresholds.

The adapters support the stated schemas and do not infer delimiter, numeric
locale, date format, timezone, status, or source identity. Use the
[SQLite repository](persistence.md) for duplicate detection across imports.
Cross-source matching, balance reconciliation, status-transition policies,
and exchange-rate conversion are outside the ingestion engine.
