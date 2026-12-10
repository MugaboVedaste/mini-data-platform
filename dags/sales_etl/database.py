"""Create tables and load clean sales data into PostgreSQL."""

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


def to_records(df: pd.DataFrame, source_file: str) -> list[tuple]:
    """DataFrame -> list of tuples with plain Python types for psycopg2."""
    clean = df[config.TABLE_COLUMNS].astype(object).where(df[config.TABLE_COLUMNS].notna(), None)
    return [(*row, source_file) for row in clean.values.tolist()]


def load_orders(df: pd.DataFrame, source_file: str, stats: dict) -> int:
    """Upsert orders and record file stats in a single transaction."""
    rows = to_records(df, source_file)
    conn = _hook().get_conn()
    try:
        with conn, conn.cursor() as cur:  # commit on success, roll back on error
            if rows:
                execute_values(cur, UPSERT_ORDERS_SQL, rows)
            cur.execute(
                UPSERT_LOG_SQL,
                (
                    source_file,
                    stats["rows_in"],
                    stats["duplicates_removed"],
                    stats["rows_rejected"],
                    len(rows),
                ),
            )
    finally:
        conn.close()
    return len(rows)
