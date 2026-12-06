import csv
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from io import BytesIO, StringIO
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from reconcileke import TransactionSource
from reconcileke.ingestion import (
    BankAdapter,
    CanonicalAdapter,
    Ingestion,
    Location,
    Mode,
    MPesaAdapter,
    Normalization,
    Outcome,
    RowError,
)

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
HEADER = ["source", "reference", "occurred_at", "amount", "currency", "direction", "status"]
ROW = ["synthetic.wallet-1", "SYN-001", "2026-01-02 12:00:00", "125", "KES", "inflow", "posted"]
SOURCE = TransactionSource("synthetic.test")
NORMALIZATION = Normalization(timezone(timedelta(hours=3)), DATE_FORMAT)


def csv_bytes(*rows, delimiter=",", ending="\n"):
    stream = StringIO(newline="")
    writer = csv.writer(stream, delimiter=delimiter, lineterminator=ending)
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def changed(**fields):
    return [fields.get(name, value) for name, value in zip(HEADER, ROW)]


def ingest(data, adapter=None, **options):
    ingestion = Ingestion(BytesIO(data), adapter or CanonicalAdapter(NORMALIZATION), **options)
    return list(ingestion), ingestion.report


@pytest.mark.parametrize(("adapter", "filename", "reference"), [
    (CanonicalAdapter(NORMALIZATION), "canonical.csv", "BANK,002"),
    (BankAdapter(NORMALIZATION, SOURCE), "bank.csv", "BANK-002"),
    (MPesaAdapter(NORMALIZATION, SOURCE), "mpesa.csv", "WALLET-002"),
])
def test_example_schemas(adapter, filename, reference):
    with (EXAMPLES / filename).open("rb") as stream:
        ingestion = Ingestion(stream, adapter)
        first, second = ingestion
    assert first.transaction.direction == "inflow"
    assert second.transaction.direction == "outflow"
    assert second.transaction.reference == reference
    assert first.transaction.occurred_at == datetime(2026, 1, 2, 9, tzinfo=UTC)
    assert first.transaction.source == (adapter.default_source or TransactionSource(ROW[0]))
    assert ingestion.report.new_records == 2


def test_phase_one_compatibility(transaction):
    records, _ = ingest(csv_bytes(HEADER, ROW))
    assert records[0].transaction == transaction
    assert records[0].transaction.fingerprint == transaction.fingerprint


@pytest.mark.parametrize("ending", ["\r\n", "\n"])
def test_bom_mapping_quoting_and_multiline(ending):
    header = ["Reference ID", *HEADER[:1], *HEADER[2:], "Comment"]
    row = ['a;"b"', ROW[0], *ROW[2:], f'first;"part"{ending}second']
    data = b"\xef\xbb\xbf" + csv_bytes(header, row, [*ROW[1:2], ROW[0], *ROW[2:], ""],
                                        delimiter=";", ending=ending)
    records, report = ingest(data, delimiter=";", column_mapping={"reference": "Reference ID"},
                             allow_extra_columns=True)
    assert [record.location for record in records] == [Location(1, 2, 3), Location(2, 4, 4)]
    assert records[0].transaction.reference == 'a;"b"'
    assert report.valid_records == 2


@pytest.mark.parametrize(("data", "code", "field"), [
    (b"", "missing_header", None),
    (b"\xef\xbb\xbf", "missing_header", None),
    (b"\n", "missing_column", "source"),
    (csv_bytes([*HEADER[:-1], ""]), "invalid_header", None),
    (csv_bytes([*HEADER, "reference"]), "duplicate_column", "reference"),
    (csv_bytes(HEADER[:-1]), "missing_column", "status"),
    (csv_bytes([*HEADER, "notes"]), "extra_column", "notes"),
])
def test_header_errors(data, code, field):
    records, report = ingest(data, mode=Mode.TOLERANT)
    assert [record.outcome for record in records] == [Outcome.FATAL]
    assert report.fatal_error == records[0].error
    assert (report.fatal_error.code, report.fatal_error.field) == (code, field)
    assert report.total_records == 0
    assert report.error_counts == {code: 1}


def test_header_only():
    records, report = ingest(csv_bytes(HEADER).rstrip(b"\n"))
    assert records == []
    assert report.total_records == 0
    assert report.fatal_error is None


@pytest.mark.parametrize(("bad", "code", "field"), [
    (b'synthetic.source,"open\ncontinued', "malformed_csv", "reference"),
    (b'synthetic.source,"closed"x\n', "malformed_csv", "reference"),
    (b'synthetic.source,in"side\n', "malformed_csv", "reference"),
    (b'synthetic.source,invalid\rvalue\n', "malformed_csv", None),
    (b'\xff\n', "invalid_encoding", None),
])
def test_fatal_csv_errors_keep_prior_progress(bad, code, field):
    records, report = ingest(csv_bytes(HEADER, ROW) + bad, mode="tolerant")
    assert [record.outcome for record in records] == [Outcome.NEW, Outcome.FATAL]
    assert report.total_records == 1
    assert report.fatal_error.code == code
    assert report.fatal_error.field == field
    assert report.fatal_error.location == Location(2, 3, 4 if b"continued" in bad else 3)


def test_strict_and_tolerant_modes_and_counts():
    data = csv_bytes(HEADER, ROW, [], ["short"], changed(amount="2e3"),
                     changed(reference="second"), [*ROW, "extra"])
    strict, strict_report = ingest(data)
    assert [r.outcome for r in strict] == [Outcome.NEW, Outcome.REJECTED]
    assert strict_report.total_records == 2
    tolerant, report = ingest(data, mode="tolerant")
    assert [r.error.code for r in tolerant if r.error] == [
        "empty_record", "wrong_column_count", "invalid_amount", "wrong_column_count",
    ]
    assert report.total_records == report.valid_records + report.rejected_records == 6
    assert report.error_counts == {"empty_record": 1, "wrong_column_count": 2, "invalid_amount": 1}
    assert report.by_source[None].rejected_records == 3
    assert report.by_source[ROW[0]].total_records == 3


@pytest.mark.parametrize(("changes", "code", "field"), [
    ({"amount": "1,234"}, "invalid_amount", "amount"),
    ({"amount": "1 234"}, "invalid_amount", "amount"),
    ({"amount": "+1"}, "invalid_amount", "amount"),
    ({"amount": "-1"}, "invalid_amount", "amount"),
    ({"amount": " 1 "}, "invalid_amount", "amount"),
    ({"amount": "１２"}, "invalid_amount", "amount"),
    ({"amount": "NaN"}, "invalid_amount", "amount"),
    ({"amount": "0.00"}, "invalid_amount", "amount"),
    ({"amount": "1.001"}, "invalid_monetary_value", "amount"),
    ({"amount": "1.01", "currency": "UGX"}, "invalid_monetary_value", "amount"),
    ({"amount": "9" * 39}, "invalid_monetary_value", "amount"),
    ({"currency": "kes"}, "unsupported_currency", "currency"),
    ({"source": "invalid source"}, "invalid_source", "source"),
    ({"reference": "bad\nreference"}, "invalid_reference", "reference"),
    ({"status": "paid"}, "invalid_status", "status"),
    ({"direction": "credit"}, "invalid_direction", "direction"),
    ({"occurred_at": "2026-02-29 12:00:00"}, "invalid_timestamp", "occurred_at"),
    ({"occurred_at": "2026-1-02 12:00:00"}, "invalid_timestamp", "occurred_at"),
    ({"occurred_at": "02/01/26 12:00:00"}, "invalid_timestamp", "occurred_at"),
    ({"occurred_at": "2026-01-02 12:00:60"}, "invalid_timestamp", "occurred_at"),
])
def test_row_validation(changes, code, field):
    records, report = ingest(csv_bytes(HEADER, changed(**changes)))
    assert (records[0].error.code, records[0].error.field) == (code, field)
    assert report.rejected_records == 1


def test_explicit_numeric_format_and_unbounded_exact_report_total():
    adapter = CanonicalAdapter(Normalization(UTC, DATE_FORMAT, ",", "."))
    data = csv_bytes(HEADER, changed(amount="1.234,5600"),
                     changed(reference="bad-group", amount="12.34,56"),
                     changed(reference="large-a", amount="9" * 36 + ",99"),
                     changed(reference="large-b", amount="9" * 36 + ",99"))
    with localcontext() as context:
        context.prec = 2
        records, report = ingest(data, adapter, mode="tolerant")
        assert records[0].transaction.amount.amount == Decimal("1234.56")
        assert records[1].error.code == "invalid_amount"
        assert report.accepted_totals == {"KES": {"inflow": Decimal("2000000000000000000000000000000001234.54")}}


@pytest.mark.parametrize(("value", "code"), [
    ("2026-03-08 02:30:00", "invalid_timestamp"),
    ("2026-11-01 01:30:00", "ambiguous_timestamp"),
])
def test_dst_gap_and_fold(value, code):
    adapter = CanonicalAdapter(Normalization(ZoneInfo("America/New_York"), DATE_FORMAT))
    records, _ = ingest(csv_bytes(HEADER, changed(occurred_at=value),
                                   changed(occurred_at="2026-11-01 02:30:00")),
                        adapter, mode="tolerant")
    assert records[0].error.code == code
    assert records[1].transaction.occurred_at == datetime(2026, 11, 1, 7, 30, tzinfo=UTC)


@pytest.mark.parametrize("date_format", ["%m/%d/%y", "%Y-%m-%d%z", "%Y-%m-%d %f", "%Y-%m-%d %Y"])
def test_invalid_date_format_configuration(date_format):
    with pytest.raises(ValueError):
        Normalization(UTC, date_format)


def test_configured_date_order_and_fraction():
    adapter = CanonicalAdapter(Normalization(UTC, "%d/%m/%Y %H:%M:%S.%f"))
    records, _ = ingest(csv_bytes(HEADER, changed(occurred_at="02/01/2026 12:00:00.1")), adapter)
    assert records[0].transaction.occurred_at == datetime(2026, 1, 2, 12, microsecond=100000, tzinfo=UTC)


@pytest.mark.parametrize(("debit", "credit", "code"), [
    ("1", "2", "invalid_debit_credit"), ("", "", "invalid_debit_credit"),
    ("0", "0.0", "invalid_debit_credit"), ("-1", "", "invalid_amount"),
    ("1", "0.001", "invalid_monetary_value"),
])
def test_bank_contradictory_or_invalid_sides(debit, credit, code):
    adapter = BankAdapter(NORMALIZATION, SOURCE)
    data = csv_bytes(adapter.columns.values(), ["BANK", ROW[2], debit, credit, "KES", "posted"])
    records, report = ingest(data, adapter)
    assert records[0].error.code == code
    assert report.by_source[SOURCE.identifier].rejected_records == 1


def test_deterministic_variants_duplicates_and_source_totals():
    data = csv_bytes(HEADER, ROW, changed(amount="125.000"), changed(status="pending"),
                     changed(amount="125.00", status="pending"), changed(amount="126"),
                     changed(source="synthetic.other", currency="USD", direction="outflow"), ROW)
    result = ingest(data)
    assert ingest(data) == result
    records, report = result
    assert [record.outcome for record in records] == [
        Outcome.NEW, Outcome.EXACT_DUPLICATE, Outcome.CONFLICT, Outcome.EXACT_DUPLICATE,
        Outcome.CONFLICT, Outcome.NEW, Outcome.EXACT_DUPLICATE,
    ]
    assert records[2].previous_transaction == records[0].transaction
    assert records[2].transaction.fingerprint == records[0].transaction.fingerprint
    assert records[3].previous_location == records[2].location
    assert records[4].previous_location == records[0].location
    assert report.valid_records == report.new_records + report.exact_duplicates + report.conflicts == 7
    assert (report.new_records, report.exact_duplicates, report.conflicts) == (2, 3, 2)
    assert report.accepted_totals == {"KES": {"inflow": Decimal("125.00")},
                                      "USD": {"outflow": Decimal("125.00")}}
    assert sum(stats.total_records for stats in report.by_source.values()) == report.total_records


def test_limits_and_exact_input_boundary():
    data = csv_bytes(HEADER, ROW)
    records, _ = ingest(data, max_input_bytes=len(data))
    assert records[0].outcome is Outcome.NEW
    for options, code in [
        ({"max_input_bytes": len(data) - 1}, "input_too_large"),
        ({"max_field_chars": 18}, "field_too_long"),
        ({"max_record_bytes": len(data.splitlines()[0]) + 1}, "record_too_large"),
    ]:
        records, report = ingest(data, **options)
        assert records[0].outcome is Outcome.FATAL
        assert report.fatal_error.code == code
        assert report.fatal_error.location == Location(1, 2, 2)


def test_multiline_field_budget_and_record_budget():
    data = csv_bytes(HEADER, changed(reference="a\n" * 60))
    for options, code in [
        ({"max_field_chars": 100}, "field_too_long"),
        ({"max_record_bytes": 100}, "record_too_large"),
    ]:
        records, _ = ingest(data, **options)
        assert records[0].error.code == code
        assert records[0].location.start_line == 2
        assert records[0].location.end_line > 2


def test_incremental_reads_and_strict_stop():
    class ReadlineOnly(BytesIO):
        def read(self, *args):
            pytest.fail("Whole-stream read")

        def readline(self, size=-1):
            assert size > 0
            return super().readline(size)

    unread = changed(reference="unread")
    prefix = csv_bytes(HEADER, ROW, changed(amount="bad"), unread)
    stream = ReadlineOnly(prefix)
    ingestion = Ingestion(stream, CanonicalAdapter(NORMALIZATION))
    assert stream.tell() == 0
    assert next(ingestion).outcome is Outcome.NEW
    assert stream.tell() == len(csv_bytes(HEADER, ROW))
    assert next(ingestion).outcome is Outcome.REJECTED
    assert list(ingestion) == []
    assert stream.tell() == len(prefix) - len(csv_bytes(unread))
    assert not stream.closed


def test_future_adapter_protocol():
    class CustomAdapter:
        columns = {"id": "Custom ID"}
        default_source = SOURCE

        def source_for(self, row):
            return self.default_source

        def normalize(self, row, source):
            if row["id"] != "abc":
                raise RowError("invalid_id", "id", "Unexpected ID")
            return CanonicalAdapter(NORMALIZATION).normalize(changed_row, source)

    changed_row = dict(zip(HEADER, ROW))
    records, report = ingest(b"Custom ID\nabc\nxyz\n", CustomAdapter())
    assert records[0].transaction.source == SOURCE
    assert records[1].error.field == "Custom ID"
    assert report.by_source[SOURCE.identifier].error_counts == {"invalid_id": 1}


def test_large_synthetic_file(tmp_path):
    size = 20_000
    path = tmp_path / "synthetic.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(HEADER)
        for number in range(size):
            writer.writerow(changed(reference=f"SYN-{number:06}", amount="1.25"))
    with path.open("rb") as stream:
        ingestion = Ingestion(stream, CanonicalAdapter(NORMALIZATION))
        assert sum(record.outcome is Outcome.NEW for record in ingestion) == size
    assert ingestion.report.accepted_totals == {"KES": {"inflow": Decimal("25000.00")}}


@pytest.mark.parametrize("options", [
    {"delimiter": "\t"},
    {"max_input_bytes": 0},
    {"max_field_chars": True},
    {"max_record_bytes": -1},
    {"column_mapping": {"unknown": "New name"}},
    {"column_mapping": {"amount": "currency"}},
])
def test_invalid_ingestion_configuration(options):
    with pytest.raises(ValueError):
        Ingestion(BytesIO(), CanonicalAdapter(NORMALIZATION), **options)


def test_input_read_failure_keeps_accepted_rows():
    class FailingStream(BytesIO):
        def readline(self, size=-1):
            line = super().readline(size)
            if not line:
                raise OSError("synthetic read failure")
            return line

    with FailingStream(csv_bytes(HEADER, ROW)) as stream:
        ingestion = Ingestion(stream, CanonicalAdapter(NORMALIZATION), mode="tolerant")
        records = list(ingestion)
    assert [record.outcome for record in records] == [Outcome.NEW, Outcome.FATAL]
    assert records[-1].error.code == "input_read_error"
    assert records[-1].location == Location(2, 3, 3)
    assert ingestion.report.total_records == 1
