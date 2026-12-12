"""Exact, read-only settlement of two feeds, including split payments."""

from bisect import bisect_left, bisect_right
from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field, fields
from itertools import accumulate

from ..money import Currency
from ..transactions import Transaction, TransactionDirection
from . import (
    DirectionRelation, ReconciliationLimitError, ReconciliationPolicy,
    _eligibility, _EPOCH, _identity, _microseconds,
)
from ._packing import _Paths, _optimal_paths, _pack


@dataclass(frozen=True, slots=True)
class SplitLimits:
    max_transactions: int = 10_000
    max_candidate_work: int = 500_000
    max_candidates: int = 25_000
    max_memberships: int = 100_000
    max_component_transactions: int = 128
    max_component_candidates: int = 10_000
    max_search_states: int = 100_000
    max_search_work: int = 1_000_000
    max_ambiguity_work: int = 1_000_000

    def __post_init__(self) -> None:
        for field in fields(self):
            value = getattr(self, field.name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{field.name} must be a positive integer")


class _BudgetExceeded(ReconciliationLimitError):
    """Identify a failed charge without parsing the public error message."""

    def __init__(self, resource, observed):
        self.resource = resource
        self.observed = observed
        super().__init__(f"Split settlement limit exceeded: {resource}")

    def __reduce__(self):
        return type(self), (self.resource, self.observed), self.__dict__


class _Budget:
    def __init__(self, limits: SplitLimits) -> None:
        self.limits = limits
        self.used: dict[str, int] = defaultdict(int)

    def charge(self, limit: str, units: int = 1) -> None:
        consumed = self.used[limit] + units
        if consumed > getattr(self.limits, limit):
            raise _BudgetExceeded(limit, consumed)
        self.used[limit] = consumed


@dataclass(frozen=True, slots=True, order=True)
class SplitObjective:
    settled_minor_units: int
    settled_left_transactions: int
    evidence_score: int

    def __add__(self, other: "SplitObjective") -> "SplitObjective":
        return SplitObjective(
            self.settled_minor_units + other.settled_minor_units,
            self.settled_left_transactions + other.settled_left_transactions,
            self.evidence_score + other.evidence_score,
        )


@dataclass(frozen=True, slots=True)
class SettlementGroup:
    left: tuple[Transaction, ...]
    right: tuple[Transaction, ...]
    objective: SplitObjective

    @property
    def currency(self) -> Currency:
        return self.left[0].amount.currency


@dataclass(frozen=True, slots=True)
class SettlementDecision:
    group: SettlementGroup
    selected: bool
    possible_in_optimum: bool
    forced_in_every_optimum: bool


@dataclass(frozen=True, slots=True)
class SplitTransactionDecision:
    transaction: Transaction
    selected_group: SettlementGroup | None
    possible_group_count: int
    can_be_unmatched: bool

    @property
    def membership_ambiguous(self) -> bool:
        return self.possible_group_count + self.can_be_unmatched > 1

    @property
    def participation_ambiguous(self) -> bool:
        return self.possible_group_count > 0 and self.can_be_unmatched


@dataclass(frozen=True, slots=True)
class SplitResult:
    objectives: tuple[tuple[Currency, SplitObjective], ...]
    candidates: tuple[SettlementDecision, ...]
    left: tuple[SplitTransactionDecision, ...]
    right: tuple[SplitTransactionDecision, ...]
    search_states: int
    _paths: _Paths = field(repr=False)

    @property
    def matches(self) -> tuple[SettlementGroup, ...]:
        return tuple(decision.group for decision in self.candidates if decision.selected)

    @property
    def has_alternative_optima(self) -> bool:
        return any(decision.selected and not decision.forced_in_every_optimum
                   for decision in self.candidates)

    def optimal_assignments(self) -> Iterator[tuple[SettlementGroup, ...]]:
        """Yield all optima lazily, beginning with the representative assignment."""
        for assignment in _optimal_paths(self._paths):
            yield tuple(self.candidates[index].group for index in sorted(assignment))


@dataclass(frozen=True, slots=True)
class _Row:
    transaction: Transaction
    side: int
    units: int
    timestamp: int


def _collect(left, right, budget):
    identities = set()
    rows = []
    for side, feed in enumerate((left, right)):
        for transaction in feed:
            budget.charge("max_transactions")
            if not isinstance(transaction, Transaction):
                raise TypeError("Reconciliation inputs must be Transaction values")
            identity = _identity(transaction)
            if identity in identities:
                raise ValueError(f"Duplicate reconciliation identity: {identity!r}")
            identities.add(identity)
            # Money already has fixed scale. Decimal arithmetic can round at
            # the ambient precision, so read its exact integer coefficient.
            units = int(format(transaction.amount.amount, "f").replace(".", ""))
            timestamp = _microseconds(transaction.occurred_at - _EPOCH)
            rows.append(_Row(transaction, side, units, timestamp))
    return sorted(rows, key=lambda row: (row.side, _identity(row.transaction)))


def _subsets(options, target, max_parts, budget):
    """Enumerate sorted prefixes and find their final member by amount lookup."""
    amounts = [amount for amount, _ in options]
    largest_sums = list(accumulate(reversed(amounts), initial=0))
    prefix = []
    # Each frame holds its next prefix extension, the remaining amount,
    # and its upper index for extensions that leave room for a final member.
    stack = []

    def enter(start, remaining):
        budget.charge("max_candidate_work")
        slots = min(max_parts - len(prefix), len(amounts) - start)
        if remaining > largest_sums[slots]:
            stack.append((start, start, remaining))
            return
        first = bisect_left(amounts, remaining, start)
        stop = bisect_right(amounts, remaining, first)
        for position in range(first, stop):
            budget.charge("max_candidate_work")
            yield (*prefix, options[position][1])
        end = start
        if len(prefix) + 2 <= max_parts:
            end = bisect_right(amounts, remaining // 2, start)
        stack.append((start, end, remaining))

    yield from enter(0, target)
    while stack:
        start, end, remaining = stack[-1]
        if start == end:
            stack.pop()
            if prefix:
                prefix.pop()
        else:
            stack[-1] = (start + 1, end, remaining)
            amount, index = options[start]
            prefix.append(index)
            yield from enter(start + 1, remaining - amount)


@dataclass(frozen=True, slots=True)
class _Candidate:
    left: tuple[int, ...]
    right: tuple[int, ...]
    objective: SplitObjective

    @property
    def members(self) -> tuple[int, ...]:
        return self.left + self.right


def _generate(rows, policy, max_group_size, budget):
    tolerance = _microseconds(policy.timestamp_tolerance)
    buckets = defaultdict(list)
    exact = defaultdict(list)
    eligible = []
    sources = (policy.left_source, policy.right_source)
    for index, row in enumerate(rows):
        tx = row.transaction
        if _eligibility(tx, sources[row.side]) is None:
            key = (row.side, tx.amount.currency, tx.direction)
            entry = (row.timestamp, index)
            buckets[key].append(entry)
            exact[key, row.units].append(entry)
            eligible.append(index)
    for index in (buckets, exact):
        for entries in index.values():
            entries.sort()

    candidates = []

    def add(anchor, parts):
        budget.charge("max_candidates")
        budget.charge("max_memberships", 1 + len(parts))
        row = rows[anchor]
        parts = tuple(sorted(parts))
        left, right = ((anchor,), parts) if row.side == 0 else (parts, (anchor,))
        # The weakest timestamp link determines the group's evidence.
        score = tolerance - max(abs(row.timestamp - rows[i].timestamp) for i in parts)
        candidates.append(_Candidate(left, right, SplitObjective(row.units, len(left), score)))

    def window(entries, timestamp):
        return range(
            bisect_left(entries, (timestamp - tolerance, -1)),
            bisect_right(entries, (timestamp + tolerance, len(rows))),
        )

    for anchor in eligible:
        budget.charge("max_candidate_work")
        row = rows[anchor]
        tx = row.transaction
        direction = tx.direction
        if policy.direction is DirectionRelation.OPPOSITE:
            direction = (TransactionDirection.OUTFLOW if direction is TransactionDirection.INFLOW
                         else TransactionDirection.INFLOW)
        key = (1 - row.side, tx.amount.currency, direction)
        if row.side == 0:
            entries = exact.get((key, row.units), ())
            for position in window(entries, row.timestamp):
                budget.charge("max_candidate_work")
                add(anchor, (entries[position][1],))
        if max_group_size == 2:
            continue
        entries = buckets.get(key, ())
        options = []
        for position in window(entries, row.timestamp):
            budget.charge("max_candidate_work")
            index = entries[position][1]
            if rows[index].units < row.units:
                options.append((rows[index].units, index))
        if len(options) >= 2:
            options.sort()
            for parts in _subsets(options, row.units, max_group_size - 1, budget):
                add(anchor, parts)
    return sorted(candidates, key=lambda candidate: (candidate.left, candidate.right))


def reconcile_splits(
    left: Iterable[Transaction],
    right: Iterable[Transaction],
    policy: ReconciliationPolicy,
    *,
    max_group_size: int = 4,
    limits: SplitLimits = SplitLimits(),
) -> SplitResult:
    """Prove an optimal settlement and classify all optima independently per currency."""
    if not isinstance(policy, ReconciliationPolicy) or not isinstance(limits, SplitLimits):
        raise TypeError("Expected a ReconciliationPolicy and SplitLimits")
    if type(max_group_size) is not int or max_group_size < 2:
        raise ValueError("max_group_size must be an integer of at least two")
    budget = _Budget(limits)
    rows = _collect(left, right, budget)
    candidates = _generate(rows, policy, max_group_size, budget)
    zero = SplitObjective(0, 0, 0)
    packed = _pack(rows, candidates, budget, zero)

    groups = tuple(SettlementGroup(
        tuple(rows[index].transaction for index in candidate.left),
        tuple(rows[index].transaction for index in candidate.right),
        candidate.objective,
    ) for candidate in candidates)
    selected_for = {}
    possible_count = [0] * len(rows)
    objectives = dict.fromkeys((row.transaction.amount.currency for row in rows), zero)
    for index in packed.selected:
        group = groups[index]
        objectives[group.currency] += group.objective
        for member in candidates[index].members:
            selected_for[member] = group
    for index in packed.possible:
        for member in candidates[index].members:
            possible_count[member] += 1

    decisions = ([], [])
    for index, row in enumerate(rows):
        count = possible_count[index]
        decisions[row.side].append(SplitTransactionDecision(
            row.transaction, selected_for.get(index), count,
            not count or index in packed.unmatched,
        ))
    return SplitResult(
        tuple(sorted(objectives.items())),
        tuple(SettlementDecision(
            group, index in packed.selected, index in packed.possible,
            index in packed.possible and any(
                possible_count[member] == 1 and member not in packed.unmatched
                for member in candidates[index].members
            ),
        ) for index, group in enumerate(groups)),
        tuple(decisions[0]), tuple(decisions[1]), budget.used["max_search_states"], packed.paths,
    )
