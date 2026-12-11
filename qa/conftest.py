"""Shared setup for the CSV to Parquet record checks.

The tests answer one question: if I pick a record at random from the input
CSV, did it end up correctly in the Parquet output?

How it works
  * DuckDB reads the input CSV and the output Parquet straight from MinIO.
  * The cleaning rules are written here a second time, in SQL, on purpose.
    This copy shares no code with the Spark job, so a bug in the job cannot
    hide by also being in the test.
  * QA_SAMPLE_SIZE records (default 10) are picked by line number with a
    seeded random generator. The seed is printed; set QA_SEED to repeat a run.

Settings come from environment variables (scripts/qa.sh fills them in):
  QA_RUN_DATE, QA_SEED, QA_SAMPLE_SIZE, QA_S3_ENDPOINT (host:port),
  AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
  QA_LANDING_BUCKET, QA_CURATED_BUCKET, QA_INPUT_PREFIX, QA_OUTPUT_PREFIX
"""
from __future__ import annotations

import json
import os
import random
import time

import duckdb
import pytest

SAMPLE_SIZE = int(os.environ.get("QA_SAMPLE_SIZE", "10"))
SEED = int(os.environ.get("QA_SEED") or random.SystemRandom().randrange(1, 10**9))

# The pipeline's rules for a usable row, restated independently of the Spark job:
#   ids present after trimming, amount is a number above zero,
#   timestamp is a real "YYYY-MM-DD HH:MM:SS" value.
CLEAN_SQL = """
    SELECT *,
           (length(coalesce(transaction_id, '')) > 0
            AND length(coalesce(customer_id, '')) > 0
            AND amount IS NOT NULL AND amount > 0
            AND created_at IS NOT NULL) AS is_valid
    FROM (
        SELECT line_no,
               trim(transaction_id)                                 AS transaction_id,
               upper(trim(customer_id))                             AS customer_id,
               try_cast(trim(amount) AS DECIMAL(18,2))              AS amount,
               try_strptime(trim(created_at), '%Y-%m-%d %H:%M:%S')  AS created_at
        FROM raw
    )
"""


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if not value:
        pytest.exit(f"{name} is not set. Run the tests with: make qa", returncode=2)
    return value


def pytest_report_header(config):
    return [
        f"QA sample: {SAMPLE_SIZE} random CSV records, seed {SEED} (repeat with QA_SEED={SEED})",
        f"run date: {os.environ.get('QA_RUN_DATE', '(not set)')}",
    ]


@pytest.fixture(scope="session")
def paths() -> dict:
    run_date = _env("QA_RUN_DATE")
    landing = os.environ.get("QA_LANDING_BUCKET", "landing")
    curated = os.environ.get("QA_CURATED_BUCKET", "curated")
    in_prefix = os.environ.get("QA_INPUT_PREFIX", "transactions")
    out_prefix = os.environ.get("QA_OUTPUT_PREFIX", "customer_totals")
    return {
        "run_date": run_date,
        "csv": f"s3://{landing}/{in_prefix}/dt={run_date}/transactions.csv",
        "expected": f"s3://{landing}/{in_prefix}/dt={run_date}/_expected.json",
        "parquet": f"s3://{curated}/{out_prefix}/dt={run_date}/*.parquet",
    }


@pytest.fixture(scope="session")
def db(tmp_path_factory, paths):
    """One DuckDB database for the session, with the CSV loaded once."""
    work = tmp_path_factory.mktemp("duckdb")
    con = duckdb.connect(str(work / "qa.duckdb"))
    con.execute(f"SET temp_directory = '{work}'")
    con.execute("SET memory_limit = '3GB'")
    con.execute("SET preserve_insertion_order = true")  # line numbers must follow file order
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    con.execute(
        """
        CREATE OR REPLACE SECRET minio (
            TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL false, REGION 'us-east-1'
        )
        """,
        [_env("AWS_ACCESS_KEY_ID"), _env("AWS_SECRET_ACCESS_KEY"), _env("QA_S3_ENDPOINT", "localhost:9000")],
    )

    started = time.time()
    # Every column as text, exactly as it sits in the file. Line 1 is the first data row.
    con.execute(
        f"""
        CREATE TABLE raw AS
        SELECT row_number() OVER () AS line_no, transaction_id, customer_id, amount, created_at
        FROM read_csv('{paths["csv"]}', header = true, all_varchar = true,
                      columns = {{'transaction_id': 'VARCHAR', 'customer_id': 'VARCHAR', 'amount': 'VARCHAR',
                                  'currency': 'VARCHAR', 'created_at': 'VARCHAR', 'status': 'VARCHAR'}},
                      auto_detect = false, delim = ',', quote = '"', escape = '"', parallel = false)
        """
    )
    con.execute(f"CREATE VIEW cleaned AS {CLEAN_SQL}")
    con.execute("CREATE VIEW valid AS SELECT * FROM cleaned WHERE is_valid")
    con.execute(f"CREATE TABLE output AS SELECT * FROM read_parquet('{paths['parquet']}')")
    rows = con.execute("SELECT count(*) FROM raw").fetchone()[0]
    print(f"\nloaded {rows:,} CSV rows and the Parquet output in {time.time() - started:.0f}s")
    yield con
    con.close()


@pytest.fixture(scope="session")
def expected_counts(db, paths) -> dict:
    """The generator's own record of what it wrote."""
    text = db.execute(f"SELECT content FROM read_text('{paths['expected']}')").fetchone()[0]
    return json.loads(text)


@pytest.fixture(scope="session")
def samples(db) -> list[dict]:
    """SAMPLE_SIZE random CSV records, each with what the output should say about its customer."""
    total = db.execute("SELECT count(*) FROM raw").fetchone()[0]
    lines = sorted(random.Random(SEED).sample(range(1, total + 1), SAMPLE_SIZE))
    db.execute("CREATE OR REPLACE TEMP TABLE picked AS SELECT unnest(?::BIGINT[]) AS line_no", [lines])

    picked = db.execute(
        """
        SELECT r.line_no, r.transaction_id AS raw_transaction_id, r.customer_id AS raw_customer_id,
               r.amount AS raw_amount, r.created_at AS raw_created_at,
               c.transaction_id, c.customer_id, c.amount, c.is_valid
        FROM raw r JOIN picked p USING (line_no) JOIN cleaned c USING (line_no)
        ORDER BY r.line_no
        """
    )
    columns = [d[0] for d in picked.description]
    records = [dict(zip(columns, row)) for row in picked.fetchall()]

    # What the output must contain for each sampled customer: every valid
    # transaction counted once, however many copies the file holds.
    customers = sorted({r["customer_id"] for r in records if r["customer_id"]})
    oracle = db.execute(
        """
        WITH one_per_transaction AS (
            SELECT customer_id, transaction_id, any_value(amount) AS amount,
                   count(*) AS copies, count(DISTINCT amount) AS different_amounts
            FROM valid WHERE customer_id IN (SELECT unnest(?::VARCHAR[]))
            GROUP BY customer_id, transaction_id
        )
        SELECT customer_id, sum(amount) AS total_amount, count(*) AS transaction_count,
               max(different_amounts) AS max_different_amounts
        FROM one_per_transaction GROUP BY customer_id
        """,
        [customers],
    ).fetchall()
    by_customer = {row[0]: {"total_amount": row[1], "transaction_count": row[2], "max_different_amounts": row[3]}
                   for row in oracle}

    copies = dict(
        db.execute(
            "SELECT transaction_id, count(*) FROM valid "
            "WHERE transaction_id IN (SELECT unnest(?::VARCHAR[])) GROUP BY 1",
            [[r["transaction_id"] for r in records if r["transaction_id"]]],
        ).fetchall()
    )
    for record in records:
        record["expected"] = by_customer.get(record["customer_id"])
        record["valid_copies_in_file"] = copies.get(record["transaction_id"], 0)
    return records
