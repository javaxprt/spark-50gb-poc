"""Shared helpers for the nightly transactions DAG: config, S3 checks, alerts.

Also runnable on its own inside an Airflow pod, which is what `make verify` does:

    python /opt/airflow/dags/pipeline_common.py verify --run-date 2026-12-09
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

log = logging.getLogger(__name__)

CONFIG_FILE = Path("/opt/airflow/pipeline/pipeline.json")
S3_CONN_ID = "minio_s3"


def load_config() -> dict:
    """Pipeline settings written by the pipeline Helm chart (ConfigMap pipeline-config)."""
    return json.loads(CONFIG_FILE.read_text())


def _s3():
    # Keys and endpoint come from the Airflow connection, which is filled from a Kubernetes Secret.
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=S3_CONN_ID)


def input_key(cfg: dict, run_date: str) -> str:
    return f"{cfg['s3']['inputPrefix']}/dt={run_date}/transactions.csv"


def expected_key(cfg: dict, run_date: str) -> str:
    return f"{cfg['s3']['inputPrefix']}/dt={run_date}/_expected.json"


def output_prefix(cfg: dict, run_date: str) -> str:
    return f"{cfg['s3']['outputPrefix']}/dt={run_date}/"


def check_input(cfg: dict, run_date: str) -> dict:
    """Fails unless the day's input file exists and is not empty."""
    bucket, key = cfg["s3"]["landingBucket"], input_key(cfg, run_date)
    hook = _s3()
    if not hook.check_for_key(key, bucket):
        raise FileNotFoundError(f"Input file s3://{bucket}/{key} does not exist")
    size = hook.head_object(key, bucket)["ContentLength"]
    if size == 0:
        # Waiting will not fix an empty file, so skip the task's retries.
        from airflow.sdk.exceptions import AirflowFailException

        raise AirflowFailException(f"Input file s3://{bucket}/{key} is empty")
    log.info("Input s3://%s/%s is present, %.2f GB", bucket, key, size / 1024**3)
    return {"bucket": bucket, "key": key, "bytes": size}


def read_output(cfg: dict, run_date: str) -> dict:
    """Reads the Parquet output for one date and returns a few small numbers.

    The output is one row per customer, so it is small enough to read here.
    The rows themselves stay in this function; only the summary leaves it.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    bucket, prefix = cfg["s3"]["curatedBucket"], output_prefix(cfg, run_date)
    hook = _s3()
    keys = [k for k in (hook.list_keys(bucket, prefix=prefix) or []) if k.endswith(".parquet")]
    if not keys:
        raise FileNotFoundError(f"No Parquet files under s3://{bucket}/{prefix}")
    client = hook.get_conn()
    tables = []
    with tempfile.TemporaryDirectory() as tmp:
        for number, key in enumerate(sorted(keys)):
            local = f"{tmp}/part-{number}.parquet"
            client.download_file(bucket, key, local)
            tables.append(pq.read_table(local))
    table = pa.concat_tables(tables).sort_by("customer_id")

    # A fingerprint of the content, independent of file names and row order.
    digest = hashlib.sha256()
    for name in ("customer_id", "total_amount", "transaction_count"):
        for value in table.column(name).to_pylist():
            digest.update(f"{value}|".encode())

    return {
        "location": f"s3://{bucket}/{prefix}",
        "part_files": len(keys),
        "rows": table.num_rows,
        "distinct_customers": pc.count_distinct(table.column("customer_id")).as_py(),
        "sum_amount": str(pc.sum(table.column("total_amount")).as_py()),
        "transactions": pc.sum(table.column("transaction_count")).as_py(),
        "content_sha256": digest.hexdigest(),
    }


def verify_output(cfg: dict, run_date: str) -> dict:
    """Compares the Parquet output with the numbers the generator wrote down."""
    hook = _s3()
    expected = json.loads(hook.read_key(expected_key(cfg, run_date), cfg["s3"]["landingBucket"]))
    actual = read_output(cfg, run_date)

    checks = {
        "one row per customer (no duplicate customers)": (actual["distinct_customers"], actual["rows"]),
        "customer count": (actual["rows"], expected["distinct_customers"]),
        "transactions after dedupe": (actual["transactions"], expected["distinct_transactions"]),
        "sum of amounts": (Decimal(actual["sum_amount"]), Decimal(expected["sum_amount"])),
    }
    failures = []
    for name, (got, want) in checks.items():
        ok = got == want
        log.info("%s %s: got %s, expected %s", "PASS" if ok else "FAIL", name, got, want)
        print(f"{'PASS' if ok else 'FAIL'}  {name}: got {got}, expected {want}")
        if not ok:
            failures.append(name)
    print(f"      output: {actual['location']} ({actual['part_files']} part files), content sha256 {actual['content_sha256']}")
    if failures:
        raise ValueError(f"Output verification failed for {run_date}: {', '.join(failures)}")
    return actual


def send_alert(cfg: dict, subject: str, body: str) -> None:
    """Sends an alert to the local Mailpit inbox and always writes a loud log line."""
    import requests

    log.error("PIPELINE ALERT: %s | %s", subject, body.replace("\n", " | "))
    alerts = cfg["alerts"]
    try:
        requests.post(
            f"{alerts['mailpitUrl']}/api/v1/send",
            json={
                "From": {"Email": alerts["from"], "Name": "Nightly pipeline"},
                "To": [{"Email": alerts["to"]}],
                "Subject": subject,
                "Text": body,
            },
            timeout=10,
        ).raise_for_status()
    except Exception:  # an alert that cannot be delivered must not hide the real failure
        log.exception("Could not deliver the alert to Mailpit")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["verify", "summary"])
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    config = load_config()
    try:
        if args.command == "verify":
            verify_output(config, args.run_date)
            print("VERIFY OK")
        else:
            print(json.dumps(read_output(config, args.run_date)))
    except Exception as error:
        print(f"VERIFY FAILED: {error}")
        sys.exit(1)
