"""Do random records from the input CSV arrive correctly in the Parquet output?

The output holds one row per customer (total amount and number of
transactions), so a CSV record is "in" the output when its customer's row
matches what the CSV says that customer should have.
"""
from __future__ import annotations

import pytest

from conftest import SAMPLE_SIZE


def describe(record: dict) -> str:
    kind = "valid" if record["is_valid"] else "INVALID (the pipeline must drop it)"
    if record["is_valid"] and record["valid_copies_in_file"] > 1:
        kind += f", appears {record['valid_copies_in_file']} times in the file (must count once)"
    return (
        f"CSV line {record['line_no']}: transaction_id={record['raw_transaction_id']!r} "
        f"customer_id={record['raw_customer_id']!r} amount={record['raw_amount']!r} "
        f"created_at={record['raw_created_at']!r} -> {kind}"
    )


def test_sample_size(samples):
    assert len(samples) == SAMPLE_SIZE


def test_independent_rules_agree_with_the_generator(db, expected_counts):
    """Guards the test itself: the SQL copy of the cleaning rules must count
    the same valid rows and distinct transactions as the data generator recorded."""
    total, = db.execute("SELECT count(*) FROM raw").fetchone()
    valid_rows, distinct = db.execute("SELECT count(*), count(DISTINCT transaction_id) FROM valid").fetchone()
    assert total == expected_counts["total_rows"]
    assert valid_rows == expected_counts["valid_rows"]
    assert distinct == expected_counts["distinct_transactions"]


@pytest.mark.parametrize("index", range(SAMPLE_SIZE), ids=lambda i: f"record-{i + 1}")
def test_random_csv_record_is_correct_in_parquet(db, samples, index, record_property):
    record = samples[index]
    info = describe(record)
    print(info)
    record_property("csv_record", info)

    customer = record["customer_id"]
    if not customer:
        # A record without a customer cannot belong to anyone: nothing may be written for it.
        blank, = db.execute(
            "SELECT count(*) FROM output WHERE customer_id IS NULL OR length(trim(customer_id)) = 0"
        ).fetchone()
        assert blank == 0, f"{info}\nThe output has {blank} row(s) with an empty customer id."
        return

    rows = db.execute(
        "SELECT total_amount, transaction_count FROM output WHERE customer_id = ?", [customer]
    ).fetchall()
    expected = record["expected"]

    if expected is None:
        # Every record of this customer is invalid, so the customer must not appear at all.
        assert rows == [], f"{info}\nCustomer {customer} has no valid records but is in the output: {rows}"
        return

    assert len(rows) == 1, f"{info}\nExpected exactly one output row for customer {customer}, found {len(rows)}."
    total_amount, transaction_count = rows[0]
    print(f"  customer {customer}: output total={total_amount} count={transaction_count}; "
          f"CSV says total={expected['total_amount']} count={expected['transaction_count']}")

    assert expected["max_different_amounts"] == 1, (
        f"{info}\nCopies of one transaction disagree on the amount for customer {customer}; "
        "the expected total is not well defined."
    )
    assert transaction_count == expected["transaction_count"], (
        f"{info}\nCustomer {customer}: output counts {transaction_count} transactions, "
        f"the CSV has {expected['transaction_count']} valid distinct ones."
    )
    assert total_amount == expected["total_amount"], (
        f"{info}\nCustomer {customer}: output total {total_amount}, CSV total {expected['total_amount']}."
    )
