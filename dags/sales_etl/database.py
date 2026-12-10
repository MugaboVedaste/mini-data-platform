"""Create tables and load sales data (valid + rejected) into PostgreSQL."""

import pandas as pd
from psycopg2.extras import execute_values

from sales_etl import config

CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS sales_orders (
    order_id        TEXT PRIMARY KEY,
    order_date      TIMESTAMP      NOT NULL,
    customer_id     TEXT           NOT NULL,
    customer_name   TEXT,
    region          TEXT,
    product         TEXT,
    category        TEXT,
    quantity        INTEGER        NOT NULL,
    unit_price      NUMERIC(10, 2) NOT NULL,
    total_amount    NUMERIC(12, 2) NOT NULL,
    payment_method  TEXT,
    status          TEXT,
    source_file     TEXT,
    loaded_at       TIMESTAMP      NOT NULL DEFAULT now()
);

-- Rows that failed Pandera validation. Every value column is nullable
-- because a rejected row can have missing or broken values.
CREATE TABLE IF NOT EXISTS rejected_sales (
    id                BIGSERIAL PRIMARY KEY,
    order_id          TEXT,
    order_date        TIMESTAMP,
    customer_id       TEXT,
    customer_name     TEXT,
    region            TEXT,
    product           TEXT,
    category          TEXT,
    quantity          NUMERIC,
    unit_price        NUMERIC,
    total_amount      NUMERIC,
    payment_method    TEXT,
    status            TEXT,
    rejection_reason  TEXT      NOT NULL,
    source_file       TEXT      NOT NULL,
    rejected_at       TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rejected_sales_source_file ON rejected_sales (source_file);

CREATE TABLE IF NOT EXISTS file_load_log (
    source_file         TEXT PRIMARY KEY,
    rows_in             INTEGER   NOT NULL,
    duplicates_removed  INTEGER   NOT NULL,
    rows_rejected       INTEGER   NOT NULL,
    rows_loaded         INTEGER   NOT NULL,
    loaded_at           TIMESTAMP NOT NULL DEFAULT now()
);
"""

_update_cols = ", ".join(
    f"{col} = EXCLUDED.{col}" for col in config.TABLE_COLUMNS[1:] + ["source_file"]
)
UPSERT_ORDERS_SQL = f"""
INSERT INTO sales_orders ({", ".join(config.TABLE_COLUMNS)}, source_file)
VALUES %s
ON CONFLICT (order_id) DO UPDATE SET {_update_cols}, loaded_at = now()
"""

# Rejected rows have no reliable key, so a re-run replaces the file's rows
DELETE_REJECTED_SQL = "DELETE FROM rejected_sales WHERE source_file = %s"
INSERT_REJECTED_SQL = f"""
INSERT INTO rejected_sales ({", ".join(config.REJECTED_COLUMNS)}, source_file)
VALUES %s
"""

UPSERT_LOG_SQL = """
INSERT INTO file_load_log
    (source_file, rows_in, duplicates_removed, rows_rejected, rows_loaded)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (source_file) DO UPDATE SET
    rows_in = EXCLUDED.rows_in,
    duplicates_removed = EXCLUDED.duplicates_removed,
    rows_rejected = EXCLUDED.rows_rejected,
    rows_loaded = EXCLUDED.rows_loaded,
    loaded_at = now()
"""


def _hook():
    # Imported here so this module can be imported in tests without the provider
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=config.POSTGRES_CONN_ID)


def create_tables() -> None:
    _hook().run(CREATE_TABLES_SQL)


def to_records(df: pd.DataFrame, columns: list[str], source_file: str) -> list[tuple]:
    """DataFrame -> list of tuples with plain Python types (NaN/NaT -> None) for psycopg2."""
    subset = df[columns]
    clean = subset.astype(object).where(subset.notna(), None)
    return [(*row, source_file) for row in clean.values.tolist()]


def load_file(
    valid: pd.DataFrame, rejected: pd.DataFrame, source_file: str, stats: dict
) -> tuple[int, int]:
    """Load one file's valid orders, rejected rows and stats in a single transaction.

    Returns (rows_loaded, rows_rejected).
    """
    order_rows = to_records(valid, config.TABLE_COLUMNS, source_file)
    rejected_rows = to_records(rejected, config.REJECTED_COLUMNS, source_file)

    conn = _hook().get_conn()
    try:
        with conn, conn.cursor() as cur:  # commit on success, roll back on any error
            if order_rows:
                execute_values(cur, UPSERT_ORDERS_SQL, order_rows)

            cur.execute(DELETE_REJECTED_SQL, (source_file,))
            if rejected_rows:
                execute_values(cur, INSERT_REJECTED_SQL, rejected_rows)

            cur.execute(
                UPSERT_LOG_SQL,
                (
                    source_file,
                    stats["rows_in"],
                    stats["duplicates_removed"],
                    len(rejected_rows),
                    len(order_rows),
                ),
            )
    finally:
        conn.close()
    return len(order_rows), len(rejected_rows)
