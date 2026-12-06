"""Generate a synthetic CSV and measure streaming ingestion on Linux/macOS."""

import argparse
import resource
import sys
from datetime import UTC
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from reconcileke.ingestion import CanonicalAdapter, Ingestion, Normalization


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--records", type=int, default=100_000)
    args = parser.parse_args()
    if args.records < 100_000:
        parser.error("--records must be at least 100000")

    with TemporaryDirectory(dir=Path(__file__).resolve().parent) as temporary:
        path = Path(temporary) / "synthetic.csv"
        with path.open("w", encoding="utf-8", newline="") as output:
            output.write("source,reference,occurred_at,amount,currency,direction,status\n")
            for number in range(args.records):
                output.write(f"synthetic.benchmark,TX-{number:09},2026-01-02 09:00:00,125.00,KES,inflow,posted\n")

        size = path.stat().st_size
        adapter = CanonicalAdapter(Normalization(UTC, "%Y-%m-%d %H:%M:%S"))
        with path.open("rb") as stream:
            ingestion = Ingestion(stream, adapter, max_input_bytes=size)
            start = perf_counter()
            for record in ingestion:
                if record.error:
                    raise RuntimeError(record.error)
            elapsed = perf_counter() - start
        if ingestion.report.new_records != args.records:
            raise RuntimeError("Unexpected transaction count")
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_mib = peak / (1024 ** 2 if sys.platform == "darwin" else 1024)
        print(f"{args.records:,} records, {size:,} bytes")
        print(f"{elapsed:.3f} s, {args.records / elapsed:,.0f} records/s, {peak_mib:.1f} MiB peak RSS")


if __name__ == "__main__":
    main()
