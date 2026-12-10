"""
### Sales pipeline

MinIO (`incoming/*.csv`) -> validate & clean (Pandera) -> PostgreSQL (`sales` database)

1. **create_tables** - make sure the target tables exist
2. **detect_new_files** - list CSV files waiting in `incoming/`
3. **validate_and_clean** - per file: check the raw schema, standardise,
   validate rows; valid rows go to `processed/`, failed rows to `rejected/`
4. **load_to_postgres** - per file: upsert valid rows into `sales_orders`
5. **archive_raw_files** - move the original files from `incoming/` to `raw/`

Bucket layout: `raw/` (originals), `processed/` (clean), `rejected/` (bad rows)
are all kept; `incoming/` is only a landing zone and is emptied after loading.

All logic lives in the `sales_etl` package; this file only wires the tasks.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from sales_etl import config, database, storage, transform, validation


@dag(
    dag_id="sales_pipeline",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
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
    def validate_and_clean(raw_key: str) -> dict:
        raw = storage.read_csv(raw_key, dtype=str, keep_default_na=False)
        validation.validate_raw(raw)

        standardized, duplicates_removed = transform.standardize(raw)
        valid, rejected = validation.split_valid_invalid(standardized)

        processed_key = storage.rename_prefix(raw_key, config.INCOMING, config.PROCESSED)
        storage.write_csv(transform.finalize(valid), processed_key)
        if not rejected.empty:
            rejected_key = storage.rename_prefix(raw_key, config.INCOMING, config.REJECTED)
            storage.write_csv(rejected, rejected_key)

        stats = {
            "rows_in": len(raw),
            "duplicates_removed": duplicates_removed,
            "rows_rejected": len(rejected),
            "rows_valid": len(valid),
        }
        print(f"{raw_key}: {stats}")
        return {"raw_key": raw_key, "processed_key": processed_key, **stats}

    @task
    def load_to_postgres(file_info: dict) -> dict:
        df = storage.read_csv(file_info["processed_key"], parse_dates=["order_date"])
        source_file = file_info["raw_key"].removeprefix(config.INCOMING)
        loaded = database.load_orders(df, source_file, file_info)
        print(f"Loaded {loaded} rows from {source_file}")
        return file_info

    @task
    def archive_raw_files(file_infos: list[dict]) -> None:
        """Runs only after every load succeeded, so a failed file stays in incoming/."""
        for info in file_infos:
            archive_key = storage.rename_prefix(info["raw_key"], config.INCOMING, config.RAW)
            storage.move(info["raw_key"], archive_key)
            print(f"Archived original {info['raw_key']} -> {archive_key}")

    new_files = detect_new_files()
    create_tables() >> new_files

    cleaned = validate_and_clean.expand(raw_key=new_files)
    loaded = load_to_postgres.expand(file_info=cleaned)
    archive_raw_files(loaded)


sales_pipeline()
