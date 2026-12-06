"""Read-only reconciliation of two explicitly configured transaction feeds."""

from bisect import bisect_left, bisect_right
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from ..transactions import Transaction, TransactionDirection, TransactionSource, TransactionStatus
from ._matching import ReconciliationLimitError, _solve

__all__ = [
    "CandidateDecision",
    "DirectionRelation",
    "Objective",
    "ReconciliationLimitError",
    "ReconciliationLimits",
    "ReconciliationPolicy",
    "ReconciliationResult",
    "TransactionDecision",
    "reconcile",
]

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _microseconds(delta: timedelta) -> int:
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


class DirectionRelation(StrEnum):
    SAME = "same"
    OPPOSITE = "opposite"


@dataclass(frozen=True, slots=True)
class ReconciliationPolicy:
    left_source: TransactionSource
    right_source: TransactionSource
    direction: DirectionRelation
    timestamp_tolerance: timedelta

    def __post_init__(self) -> None:
        if not all(isinstance(source, TransactionSource)
                   for source in (self.left_source, self.right_source)):
            raise ValueError("Both configured sources must be TransactionSource values")
        if self.left_source == self.right_source:
            raise ValueError("Reconciliation requires two distinct sources")
        if not isinstance(self.direction, DirectionRelation):
            raise ValueError("An explicit DirectionRelation is required")
        if (not isinstance(self.timestamp_tolerance, timedelta)
                or self.timestamp_tolerance < timedelta(0)):
            raise ValueError("Timestamp tolerance must be a nonnegative timedelta")


@dataclass(frozen=True, slots=True)
class ReconciliationLimits:
    max_transactions: int = 100_000
    max_candidates: int = 100_000
    max_work: int = 10_000_000

    def __post_init__(self) -> None:
        for value in (self.max_transactions, self.max_candidates, self.max_work):
            if type(value) is not int or value < 1:
                raise ValueError("Reconciliation limits must be positive integers")


@dataclass(frozen=True, slots=True)
class Objective:
    total_score: int
    match_count: int


@dataclass(frozen=True, slots=True)
class CandidateDecision:
    left: Transaction
    right: Transaction
    tolerance_contribution: int
    timestamp_penalty: int
    selected: bool
    possible_in_optimum: bool
    forced_in_every_optimum: bool

    @property
    def score(self) -> int:
        return self.tolerance_contribution + self.timestamp_penalty


@dataclass(frozen=True, slots=True)
class TransactionDecision:
    transaction: Transaction
    partner: Transaction | None
    can_be_unmatched: bool
    ambiguous: bool
    reason: str


@dataclass(frozen=True, slots=True)
class ReconciliationResult:
    policy: ReconciliationPolicy
    objective: Objective
    candidates: tuple[CandidateDecision, ...]
    left: tuple[TransactionDecision, ...]
    right: tuple[TransactionDecision, ...]

    @property
    def matches(self) -> tuple[CandidateDecision, ...]:
        return tuple(candidate for candidate in self.candidates if candidate.selected)

    @property
    def has_alternative_optima(self) -> bool:
        return any(candidate.selected and not candidate.forced_in_every_optimum
                   for candidate in self.candidates)


def _identity(transaction: Transaction) -> tuple[str, str]:
    return transaction.source.identifier, transaction.reference


def _eligibility(transaction: Transaction, source: TransactionSource) -> str | None:
    if transaction.source != source:
        return "unexpected_source"
    if transaction.status is not TransactionStatus.POSTED:
        return "not_posted"
    return None


def _decisions(
    transactions: list[Transaction],
    counterparts: list[Transaction],
    source: TransactionSource,
    pairs: dict[int, int],
    candidates: set[int],
    possible: set[int],
    forced: set[int],
    can_be_unmatched: frozenset[int],
) -> tuple[TransactionDecision, ...]:
    decisions = []
    for index, transaction in enumerate(transactions):
        partner_index = pairs.get(index)
        partner = None if partner_index is None else counterparts[partner_index]
        reason = _eligibility(transaction, source)
        if reason is None:
            if partner is not None:
                reason = "selected"
            elif index in possible:
                reason = "unmatched_in_selected_optimum"
            elif index in candidates:
                reason = "excluded_in_every_optimum"
            else:
                reason = "no_eligible_candidate"
        decisions.append(TransactionDecision(
            transaction, partner, partner is None or index in can_be_unmatched,
            index in possible and index not in forced, reason,
        ))
    return tuple(decisions)


def reconcile(
    left: Iterable[Transaction],
    right: Iterable[Transaction],
    policy: ReconciliationPolicy,
    *,
    limits: ReconciliationLimits = ReconciliationLimits(),
) -> ReconciliationResult:
    """Maximize (total integer score, match count) in lexicographic order.

    A candidate scores tolerance minus the absolute UTC timestamp gap, in
    microseconds. Unmatched transactions contribute nothing. Candidate
    evidence contains the original immutable transactions.
    """
    identities = set()

    def collect(feed: Iterable[Transaction]) -> list[Transaction]:
        transactions = []
        for transaction in feed:
            if len(identities) >= limits.max_transactions:
                raise ReconciliationLimitError("Transaction limit exceeded")
            if not isinstance(transaction, Transaction):
                raise TypeError("Reconciliation inputs must be Transaction values")
            identity = _identity(transaction)
            if identity in identities:
                raise ValueError(f"Duplicate reconciliation identity: {identity!r}")
            identities.add(identity)
            transactions.append(transaction)
        return sorted(transactions, key=_identity)

    left_rows, right_rows = collect(left), collect(right)
    tolerance = _microseconds(policy.timestamp_tolerance)

    # Index only comparable posted rows. Bisect enumerates just the eligible
    # time range without materializing the Cartesian product.
    buckets = {}
    for index, row in enumerate(right_rows):
        if _eligibility(row, policy.right_source) is None:
            key = (row.amount, row.direction)
            timestamp = _microseconds(row.occurred_at - _EPOCH)
            buckets.setdefault(key, []).append((timestamp, index))
    for bucket in buckets.values():
        bucket.sort()

    edges: list[tuple[int, int, int]] = []
    for index, row in enumerate(left_rows):
        if _eligibility(row, policy.left_source) is not None:
            continue
        direction = row.direction
        if policy.direction is DirectionRelation.OPPOSITE:
            direction = (TransactionDirection.OUTFLOW if direction is TransactionDirection.INFLOW
                         else TransactionDirection.INFLOW)
        bucket = buckets.get((row.amount, direction))
        if bucket is None:
            continue
        timestamp = _microseconds(row.occurred_at - _EPOCH)
        start = bisect_left(bucket, (timestamp - tolerance, -1))
        stop = bisect_right(bucket, (timestamp + tolerance, len(right_rows)))
        if len(edges) + stop - start > limits.max_candidates:
            raise ReconciliationLimitError("Candidate limit exceeded")
        for position in range(start, stop):
            other_timestamp, other_index = bucket[position]
            edges.append((index, other_index, tolerance - abs(timestamp - other_timestamp)))

    solution = _solve(edges, limits.max_work)
    candidates = tuple(
        CandidateDecision(
            left_rows[a], right_rows[b], tolerance, score - tolerance,
            (a, b) in solution.selected, (a, b) in solution.possible,
            (a, b) in solution.forced,
        )
        for a, b, score in sorted(edges)
    )
    left_pairs = dict(solution.selected)
    right_pairs = {b: a for a, b in solution.selected}
    return ReconciliationResult(
        policy,
        Objective(sum(candidate.score for candidate in candidates if candidate.selected),
                  len(solution.selected)),
        candidates,
        _decisions(
            left_rows, right_rows, policy.left_source, left_pairs,
            {a for a, _, _ in edges}, {a for a, _ in solution.possible},
            {a for a, _ in solution.forced}, solution.left_can_be_unmatched,
        ),
        _decisions(
            right_rows, left_rows, policy.right_source, right_pairs,
            {b for _, b, _ in edges}, {b for _, b in solution.possible},
            {b for _, b in solution.forced}, solution.right_can_be_unmatched,
        ),
    )
