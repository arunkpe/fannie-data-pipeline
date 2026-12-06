
#!/usr/bin/env python3
"""
Fannie Mae monthly performance -> loan-level Parquet.

Reads ZIP directly, without extracting CSV.
Streams one loan at a time, assuming rows are grouped by loan.
Fails if a loan reappears after its group has ended.

Schema: 114 fields, based on inspected 2017Q1 sample.
Field positions are 1-based in Fannie Mae documentation.
"""

import argparse
import csv
import io
import json
import os
import zipfile
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

RAW = Path(os.environ.get("FANNIE_RAW_DIR", "/data/fannie/raw"))
OUT = Path(os.environ.get("FANNIE_SEQUENCE_DIR", "/data/fannie/sequences"))

# Python uses zero-based indices.
LOAN_ID = 1
REPORT_MONTH = 2
LOAN_AGE = 15
DPD = 39
EXPECTED_FIELDS = 114

SCHEMA = pa.schema([
    ("loan_id", pa.string()),
    ("first_month", pa.string()),
    ("last_month", pa.string()),
    ("n_observations", pa.int32()),
    ("n_missing_months", pa.int32()),
    ("months", pa.list_(pa.string())),
    ("ages", pa.list_(pa.int32())),
    ("states", pa.list_(pa.string())),
])


def month_number(value):
    """MMYYYY -> integer month index."""
    if len(value) != 6 or not value.isdigit():
        raise ValueError(f"Invalid month: {value!r}")
    month = int(value[:2])
    year = int(value[2:])
    if not 1 <= month <= 12:
        raise ValueError(f"Invalid month: {value!r}")
    return year * 12 + month


def parse_age(value):
    value = value.strip()
    return int(value) if value else None


def process_quarter(quarter):
    path = RAW / f"{quarter}.zip"
    output = OUT / f"{quarter}.parquet"
    qa_path = OUT / f"{quarter}.qa.json"

    OUT.mkdir(parents=True, exist_ok=True)

    if not path.exists():
        raise FileNotFoundError(path)

    # Avoid overwriting validated results accidentally.
    if output.exists():
        raise FileExistsError(output)

    tmp = output.with_suffix(".parquet.part")
    tmp.unlink(missing_ok=True)

    stats = Counter()
    state_counts = Counter()
    batch = []
    current_id = None
    current_rows = []
    last_completed_id = None
    writer = None

    def flush_batch():
        nonlocal batch, writer

        if not batch:
            return

        table = pa.Table.from_pylist(batch, schema=SCHEMA)

        if writer is None:
            writer = pq.ParquetWriter(
                tmp,
                SCHEMA,
                compression="zstd",
            )

        writer.write_table(table)
        batch = []

    def finish_loan():
        nonlocal current_rows

        if not current_rows:
            return

        # Order observations chronologically within each loan.
        current_rows.sort(key=lambda x: x[0])

        months = [r[1] for r in current_rows]
        ages = [r[2] for r in current_rows]
        states = [r[3] for r in current_rows]

        indices = [r[0] for r in current_rows]

        gaps = 0
        for previous, current in zip(indices, indices[1:]):
            delta = current - previous

            if delta == 0:
                raise ValueError(
                    f"Duplicate loan-month: {current_id}"
                )

            if delta > 1:
                gaps += delta - 1

        stats["loans"] += 1
        stats["missing_months"] += gaps

        if gaps:
            stats["loans_with_gaps"] += 1

        if any(a is None for a in ages):
            stats["loans_with_missing_age"] += 1

        batch.append({
            "loan_id": current_id,
            "first_month": months[0],
            "last_month": months[-1],
            "n_observations": len(months),
            "n_missing_months": gaps,
            "months": months,
            "ages": ages,
            "states": states,
        })

        current_rows = []

        if len(batch) >= 10000:
            flush_batch()

    try:
        with zipfile.ZipFile(path) as z:
            members = [
                name for name in z.namelist()
                if name.lower().endswith(".csv")
            ]

            if len(members) != 1:
                raise ValueError(
                    f"Expected one CSV in {path}, found {members}"
                )

            with z.open(members[0]) as binary:
                with io.TextIOWrapper(
                    binary,
                    encoding="utf-8-sig",
                    newline=""
                ) as text:
                    reader = csv.reader(text, delimiter="|")

                    for row in reader:
                        stats["input_rows"] += 1

                        if len(row) != EXPECTED_FIELDS:
                            raise ValueError(
                                f"Row {stats['input_rows']}: "
                                f"expected {EXPECTED_FIELDS} fields, "
                                f"got {len(row)}"
                            )

                        loan_id = row[LOAN_ID].strip()
                        period = row[REPORT_MONTH].strip()
                        age = parse_age(row[LOAN_AGE])
                        state = row[DPD].strip()

                        if not loan_id:
                            raise ValueError("Missing loan identifier")

                        index = month_number(period)

                        if loan_id != current_id:
                            if current_id is not None:
                                finish_loan()
                                last_completed_id = current_id

                            # Verify monotonic loan grouping.
                            # A later loan ID cannot be smaller or equal.
                            if (
                                last_completed_id is not None
                                and loan_id <= last_completed_id
                            ):
                                raise ValueError(
                                    "Loan IDs are not strictly grouped "
                                    "in ascending order. Use an external "
                                    "sort/grouping pipeline instead. "
                                    f"Previous={last_completed_id}, "
                                    f"Current={loan_id}"
                                )

                            current_id = loan_id

                        current_rows.append(
                            (index, period, age, state)
                        )
                        state_counts[state or "<BLANK>"] += 1

                        if stats["input_rows"] % 1000000 == 0:
                            print(
                                quarter,
                                f"rows={stats['input_rows']:,}",
                                f"loans={stats['loans']:,}",
                                flush=True,
                            )

                    finish_loan()
                    flush_batch()

        if writer is None:
            raise ValueError("No rows found")

        writer.close()
        writer = None

        report = {
            "quarter": quarter,
            **dict(stats),
            "state_counts": dict(state_counts),
        }

        qa_path.write_text(json.dumps(report, indent=2))
        tmp.rename(output)

        print("\nCOMPLETE")
        print(json.dumps(report, indent=2))
        print(f"Output: {output}")

    except Exception:
        if writer is not None:
            writer.close()
        tmp.unlink(missing_ok=True)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("quarter", help="e.g. 2017Q1")
    args = parser.parse_args()

    process_quarter(args.quarter)

