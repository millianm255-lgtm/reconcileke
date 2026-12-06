"""Errors raised for invalid financial domain operations."""


class DomainError(ValueError):
    """Base class for financial domain errors."""


class InvalidMonetaryValueError(DomainError):
    """A monetary value cannot be represented exactly within domain limits."""


class UnsupportedCurrencyError(DomainError):
    """The currency is outside the supported set."""


class CurrencyMismatchError(DomainError):
    """An arithmetic operation combines different currencies."""


class InvalidTransactionError(DomainError):
    """A transaction field or fingerprint is invalid."""


class ConflictingIdentityError(DomainError):
    """Records sharing a source reference disagree."""
