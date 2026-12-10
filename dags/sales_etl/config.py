"""Settings shared by every module of the sales pipeline."""

import os

# MinIO
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "")
BUCKET = os.environ.get("MINIO_RAW_BUCKET", "sales-raw")

# Folder layout inside the bucket
INCOMING = "incoming/"  # landing zone: new files from the generator
RAW = "raw/"  # original files, exactly as received (kept forever)
PROCESSED = "processed/"  # cleaned, validated data that was loaded (kept forever)
REJECTED = "rejected/"  # rows that failed validation, with reasons (kept forever)

# PostgreSQL connection id (created from the AIRFLOW_CONN_SALES_DB env variable)
POSTGRES_CONN_ID = "sales_db"

# Columns we expect in every raw file
RAW_COLUMNS = [
    "order_id",
    "order_date",
    "customer_id",
    "customer_name",
    "region",
    "product",
    "category",
    "quantity",
    "unit_price",
    "payment_method",
    "status",
]

# Columns written to the sales_orders table (order matters for the INSERT)
TABLE_COLUMNS = [
    "order_id",
    "order_date",
    "customer_id",
    "customer_name",
    "region",
    "product",
    "category",
    "quantity",
    "unit_price",
    "total_amount",
    "payment_method",
    "status",
]

# Allowed values
STATUSES = ["completed", "cancelled", "returned"]
PAYMENT_METHODS = ["Mobile Money", "Card", "Cash", "Bank Transfer"]

# Date formats seen in raw files
DATE_FORMATS = ["%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M"]
