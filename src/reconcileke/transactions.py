"""Validated transactions and versioned persistent identities."""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from hashlib import sha256
from json import dumps
from typing import ClassVar

from .exceptions import InvalidTransactionError
from .money import Money


class TransactionDirection(StrEnum):
    INFLOW = "inflow"
    OUTFLOW = "outflow"


class TransactionStatus(StrEnum):
    PENDING = "pending"
    POSTED = "posted"
    FAILED = "failed"
    REVERSED = "reversed"


@dataclass(frozen=True, slots=True)
class TransactionSource:
    """A namespace in which the upstream system assigns unique references."""

    identifier: str

    def __post_init__(self) -> None:
        if not isinstance(self.identifier, str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._:-]{0,63}", self.identifier
        ):
            raise InvalidTransactionError("Invalid transaction source identifier")


@dataclass(frozen=True, slots=True)
class TransactionFingerprint:
    """A validated SHA-256 digest paired with its serialization version."""

    CURRENT_VERSION: ClassVar[int] = 1

    version: int
    digest: str

    def __post_init__(self) -> None:
        if type(self.version) is not int or self.version < 1:
            raise InvalidTransactionError("Fingerprint version must be a positive integer")
        if not isinstance(self.digest, str) or not re.fullmatch(r"[0-9a-f]{64}", self.digest):
            raise InvalidTransactionError("Fingerprint must be a lowercase SHA-256 hex digest")

    def __str__(self) -> str:
        return f"v{self.version}:{self.digest}"


@dataclass(frozen=True, slots=True)
class Transaction:
    source: TransactionSource
    reference: str
    amount: Money
    occurred_at: datetime
    direction: TransactionDirection
    status: TransactionStatus

    def __post_init__(self) -> None:
        if not isinstance(self.source, TransactionSource):
            raise InvalidTransactionError("Transaction source must be a TransactionSource")
        if (
            not isinstance(self.reference, str)
            or not 1 <= len(self.reference) <= 128
            or not self.reference.isprintable()
            or self.reference != self.reference.strip()
        ):
            raise InvalidTransactionError("Invalid transaction reference")
        if not isinstance(self.amount, Money) or self.amount.amount <= 0:
            raise InvalidTransactionError("Transaction amount must be positive Money")
        if not isinstance(self.direction, TransactionDirection):
            raise InvalidTransactionError("Transaction direction must be a TransactionDirection")
        if not isinstance(self.status, TransactionStatus):
            raise InvalidTransactionError("Transaction status must be a TransactionStatus")
        if not isinstance(self.occurred_at, datetime):
            raise InvalidTransactionError("Transaction timestamp must be a datetime")
        try:
            utc_timestamp = (
                self.occurred_at.astimezone(UTC)
                if self.occurred_at.utcoffset() is not None
                else None
            )
        except (ValueError, OverflowError, TypeError) as exc:
            raise InvalidTransactionError("Transaction timestamp cannot be converted to UTC") from exc
        if utc_timestamp is None:
            raise InvalidTransactionError("Transaction timestamp must be timezone-aware")
        object.__setattr__(self, "occurred_at", utc_timestamp)

    @property
    def source_reference(self) -> tuple[TransactionSource, str]:
        return self.source, self.reference

    @property
    def fingerprint(self) -> TransactionFingerprint:
        """Compute the v1 identity from stable transaction fields."""
        version = TransactionFingerprint.CURRENT_VERSION
        fields = {
            "amount": format(self.amount.amount, "f"),
            "currency": self.amount.currency.value,
            "direction": self.direction.value,
            "occurred_at": self.occurred_at.isoformat(timespec="microseconds"),
            "reference": self.reference,
            "source": self.source.identifier,
            "version": version,
        }
        canonical = dumps(fields, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        return TransactionFingerprint(version, sha256(canonical.encode("utf-8")).hexdigest())
