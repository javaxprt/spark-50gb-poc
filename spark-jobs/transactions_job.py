"""Nightly transactions job: clean, dedupe, total per customer, write Parquet.

    spark-submit transactions_job.py --input s3a://landing/.../transactions.csv \
        --output s3a://curated/customer_totals --run-date 2026-12-09

All tuning (S3A endpoint, executor sizes, shuffle partitions, adaptive query
execution) arrives as Spark configuration from the SparkApplication object, so
this file is the same for the laptop and the full size profile.

Where each part runs:
  DRIVER    builds the query plan, splits the file into ~128 MB byte ranges,
            schedules tasks, commits the output. It never sees row data.
  EXECUTORS read their byte range from S3, clean it, shuffle, aggregate and
            write their own Parquet part file to S3.
"""

from __future__ import annotations

import argparse
import json
import sys

from pyspark.sql import Observation, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Explicit schema: no inference pass over the whole file. Every column is read
# as text on purpose; the casts below turn bad values into NULL instead of
# failing the job (ANSI mode is the default in Spark 4, so a plain cast of
# "abc" to a number would throw).
SCHEMA = StructType(
    [
        StructField("transaction_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("amount", StringType()),
        StructField("currency", StringType()),
        StructField("created_at", StringType()),
        StructField("status", StringType()),
    ]
)


def clean(raw):
    """Trim, normalise case, cast types, drop invalid rows. Runs on EXECUTORS."""
    typed = raw.select(
        F.trim("transaction_id").alias("transaction_id"),
        F.upper(F.trim("customer_id")).alias("customer_id"),
        F.expr("try_cast(trim(amount) AS DECIMAL(18,2))").alias("amount"),
        F.upper(F.trim("currency")).alias("currency"),
        F.try_to_timestamp(F.trim("created_at"), F.lit("yyyy-MM-dd HH:mm:ss")).alias("created_at"),
        F.upper(F.trim("status")).alias("status"),
    )
    return typed.where(
        (F.length("transaction_id") > 0)
        & (F.length("customer_id") > 0)
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
        & F.col("created_at").isNotNull()
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", required=True, help="s3a:// path of the day's CSV")
    parser.add_argument("--output", required=True, help="s3a:// base folder for the Parquet output")
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD; decides the output folder")
    args = parser.parse_args()

    # DRIVER: start the session. Executors are requested from Kubernetes on demand.
    spark = SparkSession.builder.appName(f"nightly-transactions-{args.run_date}").getOrCreate()
    conf = spark.conf
    print(
        "CONFIG "
        + json.dumps(
            {
                "adaptive": conf.get("spark.sql.adaptive.enabled"),
                "shuffle_partitions": conf.get("spark.sql.shuffle.partitions"),
                "max_partition_bytes": conf.get("spark.sql.files.maxPartitionBytes"),
                "dynamic_allocation": conf.get("spark.dynamicAllocation.enabled", "false"),
            }
        ),
        flush=True,
    )

    # DRIVER: plan only. Listing the file and cutting it into byte ranges
    # (spark.sql.files.maxPartitionBytes each) happens here; no data is read yet.
    raw = spark.read.schema(SCHEMA).option("header", "true").option("mode", "PERMISSIVE").csv(args.input)

    # Observations are counters filled in by the executors while the real job
    # runs. They give row counts without a second pass and without collect().
    seen_raw, seen_valid, seen_unique, seen_out = (Observation(n) for n in ("raw", "valid", "unique", "out"))

    # DRIVER: cheap guard. An empty or corrupt file has no valid rows; fail now
    # instead of replacing a previous good output with an empty one. Each task
    # stops at its first valid row, so on good data this takes seconds. It
    # runs on a copy of the plan without counters, so the counters below are
    # filled by the real job alone.
    if clean(raw).isEmpty():
        print(f"ERROR no valid rows found in {args.input}; refusing to write output", flush=True)
        spark.stop()
        return 2

    # EXECUTORS: each task reads its own byte range straight from S3 and cleans it.
    valid = clean(raw.observe(seen_raw, F.count(F.lit(1)).alias("rows"))).observe(
        seen_valid, F.count(F.lit(1)).alias("rows")
    )

    # EXECUTORS + SHUFFLE: copies of a transaction can sit in different chunks,
    # so rows are shuffled by transaction_id to bring them to the same executor.
    unique = valid.dropDuplicates(["transaction_id"]).observe(seen_unique, F.count(F.lit(1)).alias("rows"))

    # EXECUTORS + SHUFFLE: second shuffle, this time by customer_id. Partial
    # sums are computed before the shuffle, so a customer with millions of rows
    # (skew) sends only one small row per task across the network.
    totals = (
        unique.groupBy("customer_id")
        .agg(F.sum("amount").alias("total_amount"), F.count(F.lit(1)).alias("transaction_count"))
        .observe(
            seen_out,
            F.count(F.lit(1)).alias("rows"),
            F.sum("total_amount").alias("amount"),
        )
    )

    # EXECUTORS write one Parquet part file each, directly to S3.
    # DRIVER then commits the job. Overwrite replaces this date's folder only,
    # so running the same date again gives the same result, never a second copy.
    target = f"{args.output.rstrip('/')}/dt={args.run_date}"
    totals.write.mode("overwrite").parquet(target)

    # DRIVER: only these few numbers come back; never the rows themselves.
    summary = {
        "run_date": args.run_date,
        "output": target,
        "rows_read": seen_raw.get["rows"],
        "rows_valid": seen_valid.get["rows"],
        "rows_after_dedupe": seen_unique.get["rows"],
        "customers_written": seen_out.get["rows"],
        "sum_amount": str(seen_out.get["amount"]),
    }
    print("SUMMARY " + json.dumps(summary), flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
