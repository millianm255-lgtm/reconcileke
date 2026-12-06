"""Streaming CSV ingestion for immutable ReconcileKE transactions."""

from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from enum import StrEnum
from typing import BinaryIO

from ..duplicates import DuplicateClassification, classify_duplicate
from ..money import Currency
from ..transactions import Transaction, TransactionDirection
from .adapters import Adapter, BankAdapter, CanonicalAdapter, MPesaAdapter, Normalization, RowError
from .csv_input import CSVInput, InputError, Location

__all__ = [
    "Adapter", "BankAdapter", "CanonicalAdapter", "Ingestion", "IngestionError",
    "IngestionReport", "Location", "Mode", "MPesaAdapter", "Normalization",
    "Outcome", "Record", "RowError", "Statistics",
]


class Mode(StrEnum):
    STRICT = "strict"
    TOLERANT = "tolerant"


class Outcome(StrEnum):
    NEW = "new"
    EXACT_DUPLICATE = "exact_duplicate"
    CONFLICT = "conflict"
    REJECTED = "rejected"
    FATAL = "fatal"


@dataclass(frozen=True, slots=True)
class IngestionError:
    location: Location
    field: str | None
    code: str
    message: str


@dataclass(frozen=True, slots=True)
class Record:
    location: Location
    outcome: Outcome
    transaction: Transaction | None = None
    previous_location: Location | None = None
    previous_transaction: Transaction | None = None
    error: IngestionError | None = None


@dataclass(slots=True)
class Statistics:
    total_records: int = 0
    valid_records: int = 0
    rejected_records: int = 0
    new_records: int = 0
    exact_duplicates: int = 0
    conflicts: int = 0
    error_counts: Counter[str] = field(default_factory=Counter)
    _minor_units: dict[Currency, Counter[TransactionDirection]] = field(default_factory=dict)

    @property
    def accepted_totals(self) -> dict[Currency, dict[TransactionDirection, Decimal]]:
        """Gross accepted amounts by currency and direction, with exact scale."""
        return {
            currency: {
                direction: Decimal(f"{units}e-{currency.minor_units}")
                for direction, units in amounts.items()
            }
            for currency, amounts in self._minor_units.items()
        }

    def _count(self, record: Record) -> None:
        self.total_records += 1
        if record.outcome is Outcome.REJECTED:
            self.rejected_records += 1
            self.error_counts[record.error.code] += 1
            return
        self.valid_records += 1
        if record.outcome is Outcome.EXACT_DUPLICATE:
            self.exact_duplicates += 1
        elif record.outcome is Outcome.CONFLICT:
            self.conflicts += 1
        else:
            self.new_records += 1
            money = record.transaction.amount
            if money.currency not in self._minor_units:
                self._minor_units[money.currency] = Counter()
            units = int(format(money.amount, "f").replace(".", ""))
            self._minor_units[money.currency][record.transaction.direction] += units


@dataclass(slots=True)
class IngestionReport(Statistics):
    by_source: dict[str | None, Statistics] = field(default_factory=dict)
    fatal_error: IngestionError | None = None


class Ingestion(Iterator[Record]):
    """Single-pass iterator. The caller owns the binary stream."""

    def __init__(
        self, stream: BinaryIO, adapter: Adapter, *, mode: Mode = Mode.STRICT,
        delimiter: str = ",", column_mapping: Mapping[str, str] | None = None,
        allow_extra_columns: bool = False, max_input_bytes: int = 64 * 1024 * 1024,
        max_field_chars: int = 64 * 1024, max_record_bytes: int = 1024 * 1024,
    ):
        self.mode = Mode(mode)
        if delimiter not in (",", ";"):
            raise ValueError("Delimiter must be comma or semicolon")
        for limit in (max_input_bytes, max_field_chars, max_record_bytes):
            if type(limit) is not int or limit < 1:
                raise ValueError("CSV limits must be positive integers")
        self.adapter = adapter
        self._classifier = None  # The persistence layer owns classification and statistics when set.
        self.columns = dict(adapter.columns)
        if column_mapping:
            if column_mapping.keys() - self.columns.keys():
                raise ValueError("Column mapping contains an unknown logical field")
            self.columns.update(column_mapping)
        names = list(self.columns.values())
        if (not names or any(not isinstance(name, str) or not name.strip() for name in names)
                or len(set(names)) != len(names)):
            raise ValueError("Column names must be nonempty and unique")
        self.report = IngestionReport()
        self._header: list[str] = []
        csv_input = CSVInput(stream, delimiter, max_input_bytes, max_field_chars, max_record_bytes)
        self._records = self._read(iter(csv_input), allow_extra_columns)

    def __next__(self) -> Record:
        return next(self._records)

    def _fatal(self, location, code, message, field_name=None):
        error = IngestionError(location, field_name, code, message)
        self.report.fatal_error = error
        self.report.error_counts[code] += 1
        return Record(location, Outcome.FATAL, error=error)

    def _read(self, records, allow_extra_columns):
        try:
            yield from self._read_rows(records, allow_extra_columns)
        except InputError as exc:
            column = exc.column
            name = self._header[column] if column is not None and column < len(self._header) else None
            yield self._fatal(exc.location, exc.code, str(exc), name)

    def _read_rows(self, records, allow_extra_columns):
        location, header = next(records, (Location(0, 0, 0), None))
        if header is None:
            yield self._fatal(location, "missing_header", "Input has no header")
            return
        seen = set()
        for name in header:
            if not name.strip():
                yield self._fatal(location, "invalid_header", "Header contains a blank column")
                return
            if name in seen:
                yield self._fatal(location, "duplicate_column", "Header repeats a column", name)
                return
            seen.add(name)
        for name in self.columns.values():
            if name not in seen:
                yield self._fatal(location, "missing_column", "Required column is absent", name)
                return
        if not allow_extra_columns:
            expected = set(self.columns.values())
            for name in header:
                if name not in expected:
                    yield self._fatal(location, "extra_column", "Unexpected column", name)
                    return
        self._header = header
        positions = {name: index for index, name in enumerate(header)}
        indices = {key: positions[name] for key, name in self.columns.items()}
        identities = {}
        conflicts = {}
        for location, values in records:
            source = self.adapter.default_source
            try:
                if not values or all(value == "" for value in values):
                    raise RowError("empty_record", None, "Record contains no values")
                if len(values) != len(header):
                    raise RowError("wrong_column_count", None, "Record width differs from header width")
                row = {key: values[index] for key, index in indices.items()}
                source = self.adapter.source_for(row)
                transaction = self.adapter.normalize(row, source)
            except RowError as exc:
                field_name = self.columns.get(exc.field, exc.field)
                error = IngestionError(location, field_name, exc.code, str(exc))
                record = Record(location, Outcome.REJECTED, error=error)
            else:
                if self._classifier is None:
                    record = self._classify(identities, conflicts, location, transaction)
                else:
                    record = self._classifier(location, transaction)
            if self._classifier is None:
                source_key = source.identifier if source is not None else None
                if source_key not in self.report.by_source:
                    self.report.by_source[source_key] = Statistics()
                self.report.by_source[source_key]._count(record)
                self.report._count(record)
            yield record
            if record.outcome is Outcome.REJECTED and self.mode is Mode.STRICT:
                return

    @staticmethod
    def _classify(identities, conflicts, location, transaction):
        identity = transaction.source_reference
        fingerprint = transaction.fingerprint
        entry = identities.get(identity)
        if entry is None:
            identities[identity] = (fingerprint, transaction, location)
            return Record(location, Outcome.NEW, transaction)
        first_fingerprint, first, first_location = entry
        if (fingerprint == first_fingerprint
                and classify_duplicate(first, transaction) is DuplicateClassification.EXACT_DUPLICATE):
            return Record(location, Outcome.EXACT_DUPLICATE, transaction, first_location, first)
        # Only identities with conflicts need an index of alternative variants.
        # Status is deliberately absent from the fingerprint.
        key = (identity, fingerprint, transaction.status)
        bucket = conflicts.setdefault(key, [])
        for previous, previous_location in bucket:
            if classify_duplicate(previous, transaction) is DuplicateClassification.EXACT_DUPLICATE:
                return Record(location, Outcome.EXACT_DUPLICATE, transaction, previous_location, previous)
        bucket.append((transaction, location))
        return Record(location, Outcome.CONFLICT, transaction, first_location, first)
