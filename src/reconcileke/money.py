"""Exact monetary values and their supported minor units."""

from dataclasses import dataclass
from decimal import Context, Decimal, Inexact, InvalidOperation, ROUND_HALF_EVEN
from enum import StrEnum

from .exceptions import (
    CurrencyMismatchError,
    InvalidMonetaryValueError,
    UnsupportedCurrencyError,
)

MAX_MINOR_UNIT_DIGITS = 38


def _amount_context(precision: int) -> Context:
    return Context(
        prec=precision,
        rounding=ROUND_HALF_EVEN,
        Emin=-MAX_MINOR_UNIT_DIGITS,
        Emax=MAX_MINOR_UNIT_DIGITS,
        clamp=0,
        traps=[InvalidOperation, Inexact],
    )


class Currency(StrEnum):
    KES = "KES"
    USD = "USD"
    EUR = "EUR"
    GBP = "GBP"
    UGX = "UGX"
    TZS = "TZS"

    @property
    def minor_units(self) -> int:
        return 0 if self is Currency.UGX else 2

    @classmethod
    def _missing_(cls, value: object) -> None:
        raise UnsupportedCurrencyError(f"Unsupported currency: {value!r}")


@dataclass(frozen=True, slots=True, init=False)
class Money:
    """A signed amount stored at its currency's fixed scale."""

    amount: Decimal
    currency: Currency

    def __init__(self, amount: Decimal | int | str, currency: Currency | str):
        if not isinstance(amount, (Decimal, int, str)) or isinstance(amount, bool):
            raise InvalidMonetaryValueError("Amount must be a Decimal, integer, or decimal string")
        currency = Currency(currency)
        quantum = Decimal((0, (1,), -currency.minor_units))
        context = _amount_context(MAX_MINOR_UNIT_DIGITS)
        try:
            value = Decimal(amount, context=context)
            if not value.is_finite():
                raise InvalidMonetaryValueError("Amount must be finite")
            value = value.quantize(quantum, context=context)
        except (InvalidOperation, Inexact) as exc:
            raise InvalidMonetaryValueError(
                f"Amount must fit {MAX_MINOR_UNIT_DIGITS} minor-unit digits "
                f"with at most {currency.minor_units} fractional places"
            ) from exc
        object.__setattr__(self, "amount", value.copy_abs() if value.is_zero() else value)
        object.__setattr__(self, "currency", currency)

    def _check_currency(self, other: "Money") -> None:
        if self.currency is not other.currency:
            raise CurrencyMismatchError(f"Cannot combine {self.currency} and {other.currency}")

    def __add__(self, other: "Money") -> "Money":
        if not isinstance(other, Money):
            return NotImplemented
        self._check_currency(other)
        # Keep the carry digit until Money validates the exact result.
        context = _amount_context(MAX_MINOR_UNIT_DIGITS + 1)
        return Money(context.add(self.amount, other.amount), self.currency)

    def __sub__(self, other: "Money") -> "Money":
        if not isinstance(other, Money):
            return NotImplemented
        self._check_currency(other)
        context = _amount_context(MAX_MINOR_UNIT_DIGITS + 1)
        return Money(context.subtract(self.amount, other.amount), self.currency)
