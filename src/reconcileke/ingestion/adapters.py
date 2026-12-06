"""CSV layouts and exact normalization into Phase 1 transactions."""

import re
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timezone as fixed_timezone, tzinfo
from decimal import Decimal
from typing import Protocol

from ..exceptions import (
    InvalidMonetaryValueError,
    InvalidTransactionError,
    UnsupportedCurrencyError,
)
from ..money import Currency, Money
from ..transactions import (
    Transaction,
    TransactionDirection,
    TransactionSource,
    TransactionStatus,
)


class RowError(ValueError):
    """Validation failure raised by an adapter for a single record."""

    def __init__(self, code: str, field: str | None, message: str):
        super().__init__(message)
        self.code = code
        self.field = field


@dataclass(frozen=True, slots=True)
class Normalization:
    timezone: tzinfo
    date_format: str
    decimal_separator: str = "."
    thousands_separator: str | None = None
    _number: re.Pattern = field(init=False, repr=False, compare=False)
    _timestamp: re.Pattern = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        if not isinstance(self.timezone, tzinfo):
            raise ValueError("An explicit timezone is required")
        directives = {
            "Y": "[0-9]{4}", "m": "[0-9]{2}", "d": "[0-9]{2}",
            "H": "[0-9]{2}", "M": "[0-9]{2}", "S": "[0-9]{2}",
            "f": "[0-9]{1,6}",
        }
        parts = re.findall(r"%[\s\S]|[^%]+|%", self.date_format)
        counts = Counter(part[1:] for part in parts if part.startswith("%"))
        if (counts.keys() - directives.keys() or any(n != 1 for n in counts.values())
                or not {"Y", "m", "d"} <= counts.keys()
                or any(required not in counts for part, required in
                       (("M", "H"), ("S", "M"), ("f", "S")) if part in counts)):
            raise ValueError("Use unique numeric date directives with a complete year, month and day")
        pattern = "".join(
            f"(?P<{part[1:]}>{directives[part[1:]]})"
            if part.startswith("%") else re.escape(part)
            for part in parts
        )
        object.__setattr__(self, "_timestamp", re.compile(pattern))
        if (self.decimal_separator not in (".", ",")
                or self.thousands_separator not in (None, ".", ",", " ", "\u00a0", "\u202f")
                or self.decimal_separator == self.thousands_separator):
            raise ValueError("Invalid or overlapping monetary separators")
        whole = "[0-9]+"
        if self.thousands_separator is not None:
            separator = re.escape(self.thousands_separator)
            whole = rf"(?:[0-9]+|[0-9]{{1,3}}(?:{separator}[0-9]{{3}})+)"
        decimal = re.escape(self.decimal_separator)
        object.__setattr__(self, "_number", re.compile(rf"{whole}(?:{decimal}[0-9]+)?"))

    def timestamp(self, value: str) -> datetime:
        match = self._timestamp.fullmatch(value)
        if match is None:
            raise RowError("invalid_timestamp", "occurred_at", "Timestamp does not match the configured format")
        parts = {name: int(digits) for name, digits in match.groupdict().items()}
        if "f" in parts:
            parts["f"] = int(match["f"].ljust(6, "0"))
        try:
            local = datetime(parts["Y"], parts["m"], parts["d"], parts.get("H", 0),
                             parts.get("M", 0), parts.get("S", 0), parts.get("f", 0))
            if isinstance(self.timezone, fixed_timezone):
                return local.replace(tzinfo=self.timezone).astimezone(UTC)
            instants = set()
            for fold in (0, 1):
                aware = local.replace(tzinfo=self.timezone, fold=fold)
                if aware.utcoffset() is None:
                    continue
                utc = aware.astimezone(UTC)
                if utc.astimezone(self.timezone).replace(tzinfo=None) == local:
                    instants.add(utc)
        except (ValueError, OverflowError) as exc:
            raise RowError("invalid_timestamp", "occurred_at", "Timestamp is outside the valid range") from exc
        if not instants:
            raise RowError("invalid_timestamp", "occurred_at", "Local timestamp does not exist")
        if len(instants) > 1:
            raise RowError("ambiguous_timestamp", "occurred_at", "Local timestamp has two possible UTC instants")
        return instants.pop()

    def money(self, value: str, currency: Currency, field_name: str) -> Money:
        if not self._number.fullmatch(value):
            raise RowError("invalid_amount", field_name, "Expected an unsigned amount with configured separators")
        if self.thousands_separator is not None:
            value = value.replace(self.thousands_separator, "")
        value = value.replace(self.decimal_separator, ".")
        try:
            return Money(Decimal(value), currency)
        except InvalidMonetaryValueError as exc:
            raise RowError("invalid_monetary_value", field_name, str(exc)) from exc


class Adapter(Protocol):
    """Define required logical fields, source attribution and row normalization."""

    @property
    def columns(self) -> Mapping[str, str]: ...

    @property
    def default_source(self) -> TransactionSource | None: ...

    def source_for(self, row: Mapping[str, str]) -> TransactionSource: ...

    def normalize(self, row: Mapping[str, str], source: TransactionSource) -> Transaction: ...


class _CSVAdapter:
    def __init__(self, normalization: Normalization, columns: Mapping[str, str]):
        self.normalization = normalization
        self.columns = columns

    def _transaction(self, row, source, amount, direction):
        try:
            status = TransactionStatus(row["status"])
        except ValueError as exc:
            raise RowError("invalid_status", "status", "Unknown transaction status") from exc
        timestamp = self.normalization.timestamp(row["occurred_at"])
        try:
            return Transaction(source, row["reference"], amount, timestamp, direction, status)
        except InvalidTransactionError as exc:
            raise RowError("invalid_reference", "reference", str(exc)) from exc

    @staticmethod
    def _currency(row):
        try:
            return Currency(row["currency"])
        except UnsupportedCurrencyError as exc:
            raise RowError("unsupported_currency", "currency", str(exc)) from exc


class CanonicalAdapter(_CSVAdapter):
    """Each row specifies its source and explicit direction."""

    default_source = None

    def __init__(self, normalization: Normalization):
        super().__init__(normalization, {name: name for name in (
            "source", "reference", "occurred_at", "amount", "currency", "direction", "status"
        )})

    def source_for(self, row):
        try:
            return TransactionSource(row["source"])
        except InvalidTransactionError as exc:
            raise RowError("invalid_source", "source", str(exc)) from exc

    def normalize(self, row, source):
        try:
            direction = TransactionDirection(row["direction"])
        except ValueError as exc:
            raise RowError("invalid_direction", "direction", "Expected inflow or outflow") from exc
        amount = self.normalization.money(row["amount"], self._currency(row), "amount")
        if amount.amount <= 0:
            raise RowError("invalid_amount", "amount", "Amount must be positive")
        return self._transaction(row, source, amount, direction)


class BankAdapter(_CSVAdapter):
    """Generic debit/credit statement with a caller-supplied source namespace."""

    def __init__(self, normalization: Normalization, source: TransactionSource):
        if not isinstance(source, TransactionSource):
            raise TypeError("source must be a TransactionSource")
        super().__init__(normalization, {
            "reference": "Reference", "occurred_at": "Date", "debit": "Debit",
            "credit": "Credit", "currency": "Currency", "status": "Status",
        })
        self.default_source = source

    def source_for(self, row):
        return self.default_source

    def normalize(self, row, source):
        currency = self._currency(row)
        debit = self.normalization.money(row["debit"], currency, "debit") if row["debit"] else None
        credit = self.normalization.money(row["credit"], currency, "credit") if row["credit"] else None
        has_debit = debit is not None and debit.amount > 0
        has_credit = credit is not None and credit.amount > 0
        if has_debit == has_credit:
            raise RowError("invalid_debit_credit", "debit/credit", "Exactly one side must be positive")
        amount, direction = (debit, TransactionDirection.OUTFLOW) if has_debit else (
            credit, TransactionDirection.INFLOW
        )
        return self._transaction(row, source, amount, direction)


class MPesaAdapter(BankAdapter):
    """Synthetic M-Pesa-style layout using paid-in and withdrawn columns."""

    def __init__(self, normalization: Normalization, source: TransactionSource):
        super().__init__(normalization, source)
        self.columns = {
            "reference": "Receipt No", "occurred_at": "Completion Time", "debit": "Withdrawn",
            "credit": "Paid In", "currency": "Currency", "status": "Transaction Status",
        }
