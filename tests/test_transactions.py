from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime, timedelta, timezone, tzinfo

import pytest

from reconcileke import (
    ConflictingIdentityError,
    DomainError,
    DuplicateClassification,
    InvalidTransactionError,
    Money,
    TransactionDirection,
    TransactionFingerprint,
    TransactionSource,
    TransactionStatus,
    classify_duplicate,
)


class NoOffset(tzinfo):
    def utcoffset(self, dt):
        return None


@pytest.mark.parametrize("identifier", [None, 5, "", "-bad", "bad id", "é", "test\n", "x" * 65])
def test_invalid_source_identifier(identifier):
    with pytest.raises(InvalidTransactionError):
        TransactionSource(identifier)


@pytest.mark.parametrize(
    "reference", [None, 12, "", " ", " SYN", "SYN ", "SYN\t001", "\ud800", "x" * 129]
)
def test_invalid_reference(transaction, reference):
    with pytest.raises(InvalidTransactionError):
        replace(transaction, reference=reference)


def test_identifier_boundaries_and_case(transaction):
    source = TransactionSource("A" * 64)
    reference = "É " + "0" * 126
    record = replace(transaction, source=source, reference=reference)
    assert record.source_reference == (source, reference)
    assert record.fingerprint != replace(record, reference=reference.lower()).fingerprint


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source", "synthetic.wallet-1"),
        ("amount", "125"),
        ("amount", Money(0, "KES")),
        ("amount", Money(-125, "KES")),
        ("direction", "inflow"),
        ("status", "posted"),
        ("occurred_at", "2026-01-02T09:00:00Z"),
        ("occurred_at", datetime(2026, 1, 2)),
        ("occurred_at", datetime(2026, 1, 2, tzinfo=NoOffset())),
        ("occurred_at", datetime.min.replace(tzinfo=timezone(timedelta(hours=1)))),
        ("occurred_at", datetime.max.replace(tzinfo=timezone(timedelta(hours=-1)))),
    ],
)
def test_invalid_transaction_fields(transaction, field, value):
    with pytest.raises(InvalidTransactionError):
        replace(transaction, **{field: value})


def test_domain_records_are_immutable(transaction):
    for instance, field in (
        (transaction, "reference"),
        (transaction.source, "identifier"),
        (transaction.fingerprint, "digest"),
    ):
        with pytest.raises(FrozenInstanceError):
            setattr(instance, field, "changed")


def test_fingerprint_v1_golden_vector(transaction):
    assert str(transaction.fingerprint) == (
        "v1:b56a36b65286cff1a2ab6daccfb4aeee1e3ca369fe2585e68ba2e4cfdff1bf9e"
    )


def test_equivalent_amount_and_offset_produce_same_identity(transaction):
    offset = timezone(timedelta(hours=3))
    equivalent = replace(
        transaction,
        occurred_at=datetime(2026, 1, 2, 12, tzinfo=offset),
        amount=Money("125.000", "KES"),
    )
    assert equivalent.occurred_at.tzinfo is UTC
    assert equivalent == transaction
    assert equivalent.fingerprint == transaction.fingerprint
    assert classify_duplicate(transaction, equivalent) is DuplicateClassification.EXACT_DUPLICATE


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("reference", "SYN-002"),
        ("source", TransactionSource("synthetic.wallet-2")),
        ("amount", Money("125.01", "KES")),
        ("amount", Money("125.00", "USD")),
        ("direction", TransactionDirection.OUTFLOW),
        ("occurred_at", datetime(2026, 1, 2, 9, 0, 0, 1, tzinfo=UTC)),
    ],
)
def test_fingerprint_changes_with_each_identity_field(transaction, field, value):
    assert replace(transaction, **{field: value}).fingerprint != transaction.fingerprint


@pytest.mark.parametrize(
    ("version", "digest"),
    [(0, "a" * 64), (True, "a" * 64), (1, "a" * 63), (1, "A" * 64), (1, "g" * 64), (1, None)],
)
def test_fingerprint_validation(version, digest):
    with pytest.raises(InvalidTransactionError):
        TransactionFingerprint(version, digest)


@pytest.mark.parametrize(
    "change",
    [
        {"amount": Money("125.01", "KES")},
        {"amount": Money("125", "USD")},
        {"direction": TransactionDirection.OUTFLOW},
        {"status": TransactionStatus.REVERSED},
        {"occurred_at": datetime(2026, 1, 3, 9, tzinfo=UTC)},
    ],
)
def test_shared_source_reference_with_disagreement_is_a_conflict(transaction, change):
    conflicting = replace(transaction, **change)
    assert classify_duplicate(transaction, conflicting) is DuplicateClassification.CONFLICT
    assert classify_duplicate(conflicting, transaction) is DuplicateClassification.CONFLICT


def test_status_change_preserves_fingerprint_but_is_a_conflict(transaction):
    changed = replace(transaction, status=TransactionStatus.PENDING)
    assert changed.fingerprint == transaction.fingerprint
    assert classify_duplicate(transaction, changed) is DuplicateClassification.CONFLICT
    assert issubclass(ConflictingIdentityError, DomainError)


@pytest.mark.parametrize(
    "change", [{"reference": "SYN-002"}, {"source": TransactionSource("synthetic.wallet-2")}]
)
def test_distinct_references_or_sources(transaction, change):
    distinct = replace(transaction, **change)
    assert classify_duplicate(transaction, distinct) is DuplicateClassification.DISTINCT
    assert classify_duplicate(distinct, transaction) is DuplicateClassification.DISTINCT


def test_classifier_rejects_invalid_arguments(transaction):
    with pytest.raises(InvalidTransactionError):
        classify_duplicate(transaction, None)
