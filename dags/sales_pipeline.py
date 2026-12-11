"""
### Sales pipeline

MinIO (`incoming/*.csv`) -> validate & clean (Pandera) -> PostgreSQL (`sales` database)

1. **create_tables** - make sure the target tables exist
2. **detect_new_files** - list CSV files waiting in `incoming/`
3. **validate_and_clean** - per file: check the raw schema, standardise,
   validate rows; valid rows go to `processed/`, failed rows to `rejected/`
4. **load_to_postgres** - per file, in one transaction: upsert valid rows into
   `sales_orders`, store failed rows in `rejected_sales`, log stats in `file_load_log`
5. **clear_incoming** - remove loaded files from `incoming/`

Bucket layout:
- `raw/`       permanent copy of every file, written by the generator (never touched)
- `incoming/`  work queue for this DAG (emptied after a successful load)
- `processed/` cleaned, validated data (kept)
- `rejected/`  rows that failed validation, with reasons (kept)

Alerts (email): a task fails after all retries, or a file's reject rate is above
`ALERT_REJECT_RATE`. See `sales_etl/alerts.py`.

All logic lives in the `sales_etl` package; this file only wires the tasks.
"""

from datetime import UTC, datetime, timedelta

import pandas as pd
from airflow.sdk import dag, task
from sales_etl import alerts, config, database, storage, transform, validation


@dag(
    dag_id="sales_pipeline",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": alerts.task_failure_alert,  # email after the last retry
    },
    tags=["sales", "minio", "postgres", "pandera"],
    doc_md=__doc__,
)
def sales_pipeline():
    @task
    def create_tables() -> None:
        database.create_tables()

    @task
    def detect_new_files() -> list[str]:
        keys = storage.list_csv_keys(config.INCOMING)
        print(f"Found {len(keys)} new file(s): {keys}")
        return keys

    @task
    def validate_and_clean(incoming_key: str) -> dict:
        raw = storage.read_csv(incoming_key, dtype=str, keep_default_na=False)
        validation.validate_raw(raw)

        standardized, duplicates_removed = transform.standardize(raw)
        valid, rejected = validation.split_valid_invalid(standardized)

        processed_key = storage.rename_prefix(incoming_key, config.INCOMING, config.PROCESSED)
        storage.write_csv(transform.finalize(valid), processed_key)

        rejected_key = None
        if not rejected.empty:
            rejected_key = storage.rename_prefix(incoming_key, config.INCOMING, config.REJECTED)
            storage.write_csv(rejected[config.REJECTED_COLUMNS], rejected_key)

        stats = {
            "rows_in": len(raw),
            "duplicates_removed": duplicates_removed,
            "rows_rejected": len(rejected),
            "rows_valid": len(valid),
        }
        rate = alerts.check_reject_rate(incoming_key, stats)  # emails if above threshold
        print(f"{incoming_key}: {stats}, reject rate {rate:.1%}")
        return {
            "incoming_key": incoming_key,
            "processed_key": processed_key,
            "rejected_key": rejected_key,
            **stats,
        }

    @task
    def load_to_postgres(file_info: dict) -> dict:
        read_opts = {
            "parse_dates": ["order_date"],
            "dtype": dict.fromkeys(config.TEXT_COLUMNS, str),
        }
        valid = storage.read_csv(file_info["processed_key"], **read_opts)
        if file_info["rejected_key"]:
            rejected = storage.read_csv(file_info["rejected_key"], **read_opts)
        else:
            rejected = pd.DataFrame(columns=config.REJECTED_COLUMNS)

        source_file = file_info["incoming_key"].removeprefix(config.INCOMING)
        loaded, rejected_count = database.load_file(valid, rejected, source_file, file_info)
        print(f"{source_file}: loaded {loaded} rows, stored {rejected_count} rejected rows")
        return file_info

    @task
    def clear_incoming(file_infos: list[dict]) -> None:
        """Runs only after every load succeeded, so a failed file stays in incoming/.

        The original is already safe in raw/ (written by the generator).
        """
        for info in file_infos:
            storage.delete(info["incoming_key"])
            print(f"Removed {info['incoming_key']} from the queue")

    new_files = detect_new_files()
    create_tables() >> new_files

    cleaned = validate_and_clean.expand(incoming_key=new_files)
    loaded = load_to_postgres.expand(file_info=cleaned)
    clear_incoming(loaded)


sales_pipeline()
