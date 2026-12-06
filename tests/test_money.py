from dataclasses import FrozenInstanceError
from decimal import Decimal, Inexact, Rounded, localcontext

import pytest

from reconcileke import (
    Currency,
    CurrencyMismatchError,
    InvalidMonetaryValueError,
    Money,
    UnsupportedCurrencyError,
)


@pytest.mark.parametrize(
    ("code", "scale"),
    [("KES", 2), ("USD", 2), ("EUR", 2), ("GBP", 2), ("UGX", 0), ("TZS", 2)],
)
def test_currency_scale(code, scale):
    money = Money("12.000", code)
    assert money.currency is Currency(code)
    assert money.currency.minor_units == scale
    assert money.amount.as_tuple().exponent == -scale
    with pytest.raises(InvalidMonetaryValueError):
        Money(Decimal((0, (1,), -scale - 1)), code)


@pytest.mark.parametrize("value", ["12.30", "123e-1", Decimal("12.3000")])
def test_equivalent_inputs(value):
    assert Money(value, "KES") == Money("12.30", Currency.KES)


@pytest.mark.parametrize("value", ["-0.000", Decimal("0E+9999999"), 0])
def test_zero_is_canonical(value):
    assert Money(value, "KES").amount.as_tuple() == Decimal("0.00").as_tuple()


@pytest.mark.parametrize(
    "value",
    [
        True, 1.0, float("nan"), float("inf"), complex(1), None, [],
        "", "money", "NaN", "sNaN", "-Infinity", Decimal("Infinity"),
        "1e9999999", "1e-9999999", "1.0001",
    ],
)
def test_invalid_amount(value):
    with pytest.raises(InvalidMonetaryValueError):
        Money(value, "KES")


@pytest.mark.parametrize("code", ["ZAR", "kes", " KES", "", None, []])
def test_unsupported_currency(code):
    with pytest.raises(UnsupportedCurrencyError):
        Money(12, code)
    with pytest.raises(UnsupportedCurrencyError):
        Currency(code)


def test_exact_arithmetic_and_signed_money():
    first = Money("0.10", "KES")
    second = Money("0.20", "KES")
    assert first + second == Money("0.30", "KES")
    assert first - second == Money("-0.10", "KES")
    assert first - first == Money(0, "KES")


def test_arithmetic_rejects_currency_mismatch():
    first = Money(12, "KES")
    second = Money(12, "TZS")
    with pytest.raises(CurrencyMismatchError):
        first + second
    with pytest.raises(CurrencyMismatchError):
        first - second
    with pytest.raises(TypeError):
        first + 12


def test_range_and_arithmetic_ignore_callers_decimal_context():
    maximum = "9" * 36 + ".99"
    with localcontext() as context:
        context.prec = 1
        context.Emax = 1
        context.traps[Inexact] = True
        context.traps[Rounded] = True
        almost = Money("9" * 36 + ".9800", "KES")
        cent = Money("0.01", "KES")
        assert (almost + cent).amount == Decimal(maximum)
        assert Money(maximum, "KES") - cent == almost
        with pytest.raises(InvalidMonetaryValueError):
            Money(maximum, "KES") + cent
        with pytest.raises(InvalidMonetaryValueError):
            Money("-" + maximum, "KES") - cent
        with pytest.raises(InvalidMonetaryValueError):
            Money("1e36", "KES")


def test_money_is_immutable():
    money = Money(12, "KES")
    with pytest.raises(FrozenInstanceError):
        money.amount = Decimal(13)
