"""Standardise raw sales data: trim, normalise text, convert types, deduplicate.

This module only reshapes data. Deciding which rows are valid is the job
of the Pandera schemas in schemas.py (applied in validation.py).
"""

import pandas as pd

from sales_etl import config


def parse_dates(series: pd.Series) -> pd.Series:
    """Try each known date format; values matching none become NaT."""
    result = pd.to_datetime(series, format=config.DATE_FORMATS[0], errors="coerce")
    for fmt in config.DATE_FORMATS[1:]:
        result = result.fillna(pd.to_datetime(series, format=fmt, errors="coerce"))
    return result


def standardize(raw: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Return the standardised DataFrame and the number of duplicates removed."""
    df = raw[config.RAW_COLUMNS].fillna("").astype(str)
    rows_in = len(df)

    # Trim whitespace everywhere
    for col in config.RAW_COLUMNS:
        df[col] = df[col].str.strip()

    # Normalise text values
    df["region"] = df["region"].str.title()
    df["status"] = df["status"].str.lower()
    df["customer_name"] = df["customer_name"].replace("", "Unknown")

    # Convert types: bad values become NaN/NaT so validation can flag them
    df["unit_price"] = pd.to_numeric(
        df["unit_price"].str.replace("$", "", regex=False), errors="coerce"
    ).round(2)
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["order_date"] = parse_dates(df["order_date"]).astype("datetime64[ns]")
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)

    # Exact duplicates first, then keep one row per order_id
    df = df.drop_duplicates()
    df = df.drop_duplicates(subset="order_id", keep="first")

    duplicates_removed = rows_in - len(df)
    return df.reset_index(drop=True), duplicates_removed


def finalize(valid: pd.DataFrame) -> pd.DataFrame:
    """Final types for loading into PostgreSQL."""
    df = valid[config.TABLE_COLUMNS].copy()
    df["quantity"] = df["quantity"].astype(int)
    return df
