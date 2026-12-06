"""Benchmark durable SQLite imports with synthetic data."""

import argparse
from datetime import UTC
from pathlib import Path
import platform
import resource
import sqlite3
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

from reconcileke.ingestion import CanonicalAdapter, Normalization
from reconcileke.persistence import Repository


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--records", type=int, default=100_000)
    args = parser.parse_args()
    if args.records < 1:
        parser.error("--records must be positive")

    root = Path(__file__).resolve().parents[1]
    print(f"{platform.platform()}, Python {platform.python_version()}, SQLite {sqlite3.sqlite_version}")
    print(f"Rows: {args.records:,}")
    with TemporaryDirectory(dir=root) as directory:
        csv_path = Path(directory) / "synthetic.csv"
        db_path = Path(directory) / "ledger.sqlite"
        with csv_path.open("w", encoding="ascii", newline="\n") as stream:
            stream.write("source,reference,occurred_at,amount,currency,direction,status\n")
            for index in range(args.records):
                stream.write(f"synthetic.wallet,SYN-{index},2026-01-01,123.45,KES,inflow,posted\n")
        print(f"CSV bytes: {csv_path.stat().st_size:,}")
        adapter = CanonicalAdapter(Normalization(UTC, "%Y-%m-%d"))
        with Repository(db_path) as repo:
            for label, namespace in [
                ("first import", "first"),
                ("file replay", "first"),
                ("persistent duplicates", "second"),
            ]:
                with csv_path.open("rb") as stream:
                    started = perf_counter()
                    result = repo.import_csv(stream, adapter, namespace=namespace,
                                             max_input_bytes=csv_path.stat().st_size)
                    elapsed = perf_counter() - started
                print(f"{label}: {elapsed:.4f} s, {args.records / elapsed:,.0f} input rows/s, {result}")
            wal = db_path.with_name(db_path.name + "-wal")
            print(f"Database + WAL before close: {db_path.stat().st_size + wal.stat().st_size:,} bytes")
        print(f"Database after close: {db_path.stat().st_size:,} bytes")
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_bytes = rss if sys.platform == "darwin" else rss * 1024
    print(f"Peak process RSS: {peak_bytes / 1024**2:.2f} MiB")


if __name__ == "__main__":
    main()
