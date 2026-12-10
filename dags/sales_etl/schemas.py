"""Pandera schemas: the data contracts for raw and clean sales data."""

from datetime import datetime, timedelta

import pandera.pandas as pa

from sales_etl import config

# ---------------------------------------------------------------------------
# Raw file contract: checks the STRUCTURE of a file before we touch it.
# Every value is still text here; a failure means the whole file is bad.
# ---------------------------------------------------------------------------
RawSalesSchema = pa.DataFrameSchema(
    columns={col: pa.Column(str, nullable=True) for col in config.RAW_COLUMNS},
    strict=False,  # extra columns are allowed and ignored
    coerce=True,
    name="RawSalesSchema",
)


def _not_in_future(series):
    return series <= datetime.now() + timedelta(days=1)


# ---------------------------------------------------------------------------
# Clean data contract: checks every ROW after standardisation.
# Rows that fail are quarantined instead of loaded.
# ---------------------------------------------------------------------------
CleanSalesSchema = pa.DataFrameSchema(
    columns={
        "order_id": pa.Column(str, pa.Check.str_matches(r"^ORD-[\w-]+$"), unique=True),
        "order_date": pa.Column(
            "datetime64[ns]",
            pa.Check(_not_in_future, error="order_date is in the future"),
        ),
        "customer_id": pa.Column(str, pa.Check.str_matches(r"^C\d{4,}$")),
        "customer_name": pa.Column(str, pa.Check.str_length(min_value=1)),
        "region": pa.Column(str, pa.Check.str_length(min_value=1)),
        "product": pa.Column(str, pa.Check.str_length(min_value=1)),
        "category": pa.Column(str, pa.Check.str_length(min_value=1)),
        "quantity": pa.Column(
            float,
            [
                pa.Check.gt(0),
                pa.Check.le(1000),
                pa.Check(lambda s: s % 1 == 0, error="quantity must be a whole number"),
            ],
        ),
        "unit_price": pa.Column(float, [pa.Check.gt(0), pa.Check.le(100_000)]),
        "total_amount": pa.Column(float, pa.Check.ge(0)),
        "payment_method": pa.Column(str, pa.Check.isin(config.PAYMENT_METHODS)),
        "status": pa.Column(str, pa.Check.isin(config.STATUSES)),
    },
    checks=[
        pa.Check(
            lambda df: (
                (df["total_amount"] - df["quantity"] * df["unit_price"])
                .abs()
                .fillna(0)  # missing values are already caught by the null checks
                < 0.01
            ),
            error="total_amount must equal quantity * unit_price",
        ),
    ],
    strict="filter",  # drop any column not listed above
    coerce=True,
    name="CleanSalesSchema",
)
