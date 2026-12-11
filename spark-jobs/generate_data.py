"""Creates the nightly input: one large, unsorted, deliberately messy CSV in S3.

Runs as a plain Python process inside a Kubernetes Job (no Spark needed).
The file is streamed to S3 as a multipart upload, so memory use stays flat
whatever the size.

What is messy about it (the Spark job has to cope with all of this):
  * about 2 percent exact duplicate rows. A duplicate is written half a file
    away from its original, so the two copies always sit in different 128 MB
    chunks and only a shuffle can bring them together.
  * five "hot" customers own a quarter of all rows (data skew).
  * about 2 percent bad rows: empty customer id, negative amount, non numeric
    amount, unparseable date.
  * stray whitespace, lower case customer ids and mixed case status values on
    rows that are otherwise valid.
  * rows are in random order (scrambled transaction ids, random times).

Every row is a pure function of (seed, block number), so the file is identical
on every run and the expected results can be counted exactly while writing.
They are stored next to the data as _expected.json.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

import boto3
import numpy as np
from botocore.config import Config

HEADER = "transaction_id,customer_id,amount,currency,created_at,status\n"

ROWS_PER_BLOCK = 200_000
PART_SIZE = 64 * 1024 * 1024  # S3 multipart part size (10,000 parts = 640 GB max)

HOT_CUSTOMERS = 5
HOT_SHARE = 0.25  # share of rows that belong to the hot customers
DUPLICATE_SHARE = 0.02  # duplicates as a share of the unique rows

# Each bad kind gets 0.5 percent of rows; "messy but valid" gets 2 percent.
KIND_VALID, KIND_NULL_CUSTOMER, KIND_NEGATIVE, KIND_NON_NUMERIC, KIND_BAD_DATE, KIND_MESSY = range(6)
KIND_EDGES = [0.005, 0.010, 0.015, 0.020, 0.040]

NON_NUMERIC = ["abc", "N/A", '"12,50"', "", "1O.5"]
BAD_DATES = ["31/12/2026 10:00", "not-a-date", "2026-13-45 99:99:99", "", "20261231"]
STATUSES = ["COMPLETED", "completed", "Completed", "PENDING", "pending", "Refunded", "REFUNDED", "failed"]
CURRENCIES = ["USD", "USD", "USD", "usd", "Usd"]

# Transaction ids are i * A mod 10^12. A is coprime with 10^12, so ids are
# unique, and consecutive rows get ids that are far apart (the file is unsorted).
ID_MULTIPLIER = 7_777_777_777
ID_MODULUS = 10**12


def build_block(seed: int, block: int, customers: int, run_date: str):
    """Returns (lines, valid_mask, customer_index, amount_cents) for one block."""
    rng = np.random.default_rng([seed, block])
    n = ROWS_PER_BLOCK
    first = block * n

    ids = ((np.arange(first, first + n, dtype=np.int64) * ID_MULTIPLIER) % ID_MODULUS).tolist()
    hot = rng.random(n) < HOT_SHARE
    customer = np.where(hot, rng.integers(0, HOT_CUSTOMERS, n), rng.integers(HOT_CUSTOMERS, customers, n))
    cents = rng.integers(100, 500_000, n)
    seconds = rng.integers(0, 86_400, n).tolist()
    kind = np.searchsorted(KIND_EDGES, rng.random(n), side="right")
    kind = np.where(kind == 5, KIND_VALID, np.where(kind == 4, KIND_MESSY, kind + 1))
    pick = rng.integers(0, 1_000_000, n).tolist()

    valid = (kind == KIND_VALID) | (kind == KIND_MESSY)
    lines = []
    for tid, cust, amount, sec, k, p in zip(ids, customer.tolist(), cents.tolist(), seconds, kind.tolist(), pick):
        txn = f"T{tid:012d}"
        cid = f"C{cust:08d}"
        amt = f"{amount // 100}.{amount % 100:02d}"
        ts = f"{run_date} {sec // 3600:02d}:{sec % 3600 // 60:02d}:{sec % 60:02d}"
        cur = CURRENCIES[p % 5]
        status = STATUSES[p % 8]
        if k == KIND_NULL_CUSTOMER:
            cid = "" if p % 2 else "   "
        elif k == KIND_NEGATIVE:
            amt = "-" + amt
        elif k == KIND_NON_NUMERIC:
            amt = NON_NUMERIC[p % 5]
        elif k == KIND_BAD_DATE:
            ts = BAD_DATES[p % 5]
        elif k == KIND_MESSY:
            # Still a valid row once trimmed and upper-cased.
            txn = f" {txn} "
            cid = f"  {cid.lower()} "
            amt = f" {amt}  "
            ts = f" {ts} "
            status = f"  {status} "
        lines.append(f"{txn},{cid},{amt},{cur},{ts},{status}\n")
    return lines, valid, customer, cents


class MultipartWriter:
    """Streams bytes to one S3 object using the multipart upload API."""

    def __init__(self, s3, bucket: str, key: str):
        self.s3, self.bucket, self.key = s3, bucket, key
        self.upload_id = s3.create_multipart_upload(Bucket=bucket, Key=key, ContentType="text/csv")["UploadId"]
        self.parts = []
        self.buffer = bytearray()
        self.bytes_written = 0

    def write(self, data: bytes):
        self.buffer += data
        self.bytes_written += len(data)
        while len(self.buffer) >= PART_SIZE:
            self._flush(PART_SIZE)

    def _flush(self, size: int):
        number = len(self.parts) + 1
        etag = self.s3.upload_part(
            Bucket=self.bucket, Key=self.key, UploadId=self.upload_id, PartNumber=number, Body=bytes(self.buffer[:size])
        )["ETag"]
        del self.buffer[:size]
        self.parts.append({"PartNumber": number, "ETag": etag})

    def close(self):
        if self.buffer or not self.parts:
            self._flush(len(self.buffer))
        self.s3.complete_multipart_upload(
            Bucket=self.bucket, Key=self.key, UploadId=self.upload_id, MultipartUpload={"Parts": self.parts}
        )

    def abort(self):
        self.s3.abort_multipart_upload(Bucket=self.bucket, Key=self.key, UploadId=self.upload_id)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--size-gb", type=float, required=True, help="approximate size of the CSV")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--prefix", default="transactions")
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD, the day the transactions belong to")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    # Credentials come from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY (a Kubernetes Secret).
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
        config=Config(
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    folder = f"{args.prefix}/dt={args.run_date}"
    data_key, expected_key = f"{folder}/transactions.csv", f"{folder}/_expected.json"

    # Size the file: measure one block, then use an even number of blocks so the
    # second half can carry the duplicates of the first half.
    target_bytes = int(args.size_gb * 1024**3)
    sample_lines, *_ = build_block(args.seed, 0, 1000, args.run_date)
    block_bytes = sum(len(line) for line in sample_lines) * (1 + DUPLICATE_SHARE)
    blocks = max(2, round(target_bytes / block_bytes / 2) * 2)
    half = blocks // 2
    unique_rows = blocks * ROWS_PER_BLOCK
    customers = max(1000, unique_rows // 40)
    print(f"Writing s3://{args.bucket}/{data_key}: {blocks} blocks, {unique_rows:,} unique rows, "
          f"{customers:,} customers, target {args.size_gb} GB", flush=True)

    seen_customer = np.zeros(customers, dtype=bool)
    total_rows = valid_rows = distinct_transactions = sum_cents = 0
    hot_rows = 0
    started = time.time()
    writer = MultipartWriter(s3, args.bucket, data_key)
    try:
        writer.write(HEADER.encode())
        for block in range(blocks):
            lines, valid, customer, cents = build_block(args.seed, block, customers, args.run_date)
            total_rows += len(lines)
            valid_count = int(valid.sum())
            valid_rows += valid_count
            distinct_transactions += valid_count
            sum_cents += int(cents[valid].sum())
            seen_customer[customer[valid]] = True
            hot_rows += int((customer[valid] < HOT_CUSTOMERS).sum())

            if block >= half:
                # Exact duplicates of rows from the block half a file earlier.
                old_lines, old_valid, _, _ = build_block(args.seed, block - half, customers, args.run_date)
                dup_rng = np.random.default_rng([args.seed, block, 1])
                chosen = np.flatnonzero(dup_rng.random(ROWS_PER_BLOCK) < DUPLICATE_SHARE * 2)
                positions = dup_rng.integers(0, len(lines), len(chosen))
                for row, position in zip(chosen.tolist(), positions.tolist()):
                    lines.insert(position, old_lines[row])
                total_rows += len(chosen)
                valid_rows += int(old_valid[chosen].sum())

            writer.write("".join(lines).encode())
            if block % 20 == 0 or block == blocks - 1:
                print(f"  block {block + 1}/{blocks}, {writer.bytes_written / 1024**3:.2f} GB, "
                      f"{time.time() - started:.0f}s", flush=True)
        writer.close()
    except BaseException:
        writer.abort()
        raise

    expected = {
        "run_date": args.run_date,
        "file": f"s3://{args.bucket}/{data_key}",
        "file_bytes": writer.bytes_written,
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "invalid_rows": total_rows - valid_rows,
        "duplicate_rows": total_rows - unique_rows,
        "distinct_transactions": distinct_transactions,
        "distinct_customers": int(seen_customer.sum()),
        "sum_amount": f"{sum_cents // 100}.{sum_cents % 100:02d}",
        "hot_customer_rows": hot_rows,
        "expected_input_splits_128mb": -(-writer.bytes_written // (128 * 1024 * 1024)),
    }
    s3.put_object(Bucket=args.bucket, Key=expected_key, Body=json.dumps(expected, indent=2).encode(),
                  ContentType="application/json")
    print(json.dumps(expected, indent=2))
    print(f"Done in {time.time() - started:.0f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
