"""Public API for the ReconcileKE financial transaction domain."""

from .duplicates import DuplicateClassification, classify_duplicate
from .exceptions import (
    ConflictingIdentityError,
    CurrencyMismatchError,
    DomainError,
    InvalidMonetaryValueError,
    InvalidTransactionError,
    UnsupportedCurrencyError,
)
from .money import Currency, Money
from .transactions import (
    Transaction,
    TransactionDirection,
    TransactionFingerprint,
    TransactionSource,
    TransactionStatus,
)

__all__ = [
    "ConflictingIdentityError",
    "Currency",
    "CurrencyMismatchError",
    "DomainError",
    "DuplicateClassification",
    "InvalidMonetaryValueError",
    "InvalidTransactionError",
    "Money",
    "Transaction",
    "TransactionDirection",
    "TransactionFingerprint",
    "TransactionSource",
    "TransactionStatus",
    "UnsupportedCurrencyError",
    "classify_duplicate",
]
