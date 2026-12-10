"""Unit tests for the transform and validation modules (no Airflow, MinIO or Postgres)."""

import pandas as pd
import pandera.pandas as pa
import pytest
from sales_etl import transform, validation


def make_raw(**overrides) -> pd.DataFrame:
    """One valid raw row (all text, like a freshly read CSV), with optional overrides."""
    row = {
        "order_id": "ORD-1-00001",
        "order_date": "2026-11-20 10:30:00",
        "customer_id": "C0001",
        "customer_name": "Aline Uwase",
        "region": "Kigali",
        "product": "Laptop",
        "category": "Electronics",
        "quantity": "2",
        "unit_price": "500.00",
        "payment_method": "Card",
        "status": "completed",
    }
    row.update(overrides)
    return pd.DataFrame([row])


def run_pipeline(raw: pd.DataFrame):
    validation.validate_raw(raw)
    standardized, duplicates = transform.standardize(raw)
    valid, rejected = validation.split_valid_invalid(standardized)
    return valid, rejected, duplicates


def test_valid_row_passes():
    valid, rejected, _ = run_pipeline(make_raw())
    assert len(valid) == 1
    assert rejected.empty
    assert valid.iloc[0]["total_amount"] == 1000.0


def test_messy_values_are_standardized():
    raw = make_raw(
        region="  KIGALI ",
        unit_price="$500.00",
        order_date="20/11/2026 10:30",
        customer_name="",
        status="COMPLETED",
    )
    valid, rejected, _ = run_pipeline(raw)
    row = valid.iloc[0]
    assert rejected.empty
    assert row["region"] == "Kigali"
    assert row["unit_price"] == 500.0
    assert row["order_date"] == pd.Timestamp("2026-11-20 10:30")
    assert row["customer_name"] == "Unknown"
    assert row["status"] == "completed"


@pytest.mark.parametrize(
    "overrides, failed_column",
    [
        ({"quantity": "-3"}, "quantity"),
        ({"quantity": "abc"}, "quantity"),
        ({"unit_price": ""}, "unit_price"),
        ({"order_date": "not a date"}, "order_date"),
        ({"status": "lost"}, "status"),
        ({"payment_method": "Bitcoin"}, "payment_method"),
        ({"customer_id": "X1"}, "customer_id"),
    ],
)
def test_invalid_rows_are_rejected_with_reason(overrides, failed_column):
    raw = pd.concat([make_raw(), make_raw(order_id="ORD-1-00002", **overrides)])
    valid, rejected, _ = run_pipeline(raw)
    assert len(valid) == 1
    assert len(rejected) == 1
    assert failed_column in rejected.iloc[0]["rejection_reason"]


def test_duplicates_are_removed():
    raw = pd.concat([make_raw(), make_raw(), make_raw(region="Huye")])
    valid, _, duplicates = run_pipeline(raw)
    assert len(valid) == 1
    assert duplicates == 2


def test_missing_column_fails_the_whole_file():
    raw = make_raw().drop(columns=["unit_price"])
    with pytest.raises(pa.errors.SchemaError):
        validation.validate_raw(raw)


def test_finalize_returns_table_columns_with_int_quantity():
    valid, _, _ = run_pipeline(make_raw())
    final = transform.finalize(valid)
    assert list(final.columns)[0] == "order_id"
    assert final["quantity"].dtype.kind == "i"


def test_wrong_total_is_rejected_as_row_check():
    standardized, _ = transform.standardize(make_raw())
    standardized.loc[0, "total_amount"] = 1.0
    valid, rejected = validation.split_valid_invalid(standardized)
    assert valid.empty
    assert rejected.iloc[0]["rejection_reason"] == (
        "row: total_amount must equal quantity * unit_price"
    )
