"""Pairwise classification of records without modifying either input."""

from enum import StrEnum

from .exceptions import InvalidTransactionError
from .transactions import Transaction


class DuplicateClassification(StrEnum):
    EXACT_DUPLICATE = "exact_duplicate"
    CONFLICT = "conflict"
    DISTINCT = "distinct"


def classify_duplicate(first: Transaction, second: Transaction) -> DuplicateClassification:
    """Compare records in either order. A shared source reference requires agreement."""
    if not isinstance(first, Transaction) or not isinstance(second, Transaction):
        raise InvalidTransactionError("Duplicate classification requires two transactions")
    if first.source_reference != second.source_reference:
        return DuplicateClassification.DISTINCT
    if first == second:
        return DuplicateClassification.EXACT_DUPLICATE
    return DuplicateClassification.CONFLICT
