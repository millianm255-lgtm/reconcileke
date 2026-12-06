from datetime import UTC, datetime

import pytest

from reconcileke import (
    Money,
    Transaction,
    TransactionDirection,
    TransactionSource,
    TransactionStatus,
)


@pytest.fixture
def transaction():
    return Transaction(
        source=TransactionSource("synthetic.wallet-1"),
        reference="SYN-001",
        amount=Money("125", "KES"),
        occurred_at=datetime(2026, 1, 2, 9, tzinfo=UTC),
        direction=TransactionDirection.INFLOW,
        status=TransactionStatus.POSTED,
    )
