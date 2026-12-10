"""Small helpers for reading and writing CSV files in MinIO (S3 API)."""

import io

import boto3
import pandas as pd

from sales_etl import config


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=config.MINIO_ENDPOINT,
        aws_access_key_id=config.MINIO_ACCESS_KEY,
        aws_secret_access_key=config.MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def list_csv_keys(prefix: str) -> list[str]:
    """All .csv object keys under a prefix, sorted by name."""
    paginator = s3_client().get_paginator("list_objects_v2")
    keys = [
        obj["Key"]
        for page in paginator.paginate(Bucket=config.BUCKET, Prefix=prefix)
        for obj in page.get("Contents", [])
        if obj["Key"].endswith(".csv")
    ]
    return sorted(keys)


def read_csv(key: str, **kwargs) -> pd.DataFrame:
    body = s3_client().get_object(Bucket=config.BUCKET, Key=key)["Body"].read()
    return pd.read_csv(io.BytesIO(body), **kwargs)


def write_csv(df: pd.DataFrame, key: str) -> None:
    s3_client().put_object(
        Bucket=config.BUCKET,
        Key=key,
        Body=df.to_csv(index=False).encode("utf-8"),
        ContentType="text/csv",
    )


def move(src_key: str, dest_key: str) -> None:
    s3 = s3_client()
    s3.copy_object(
        Bucket=config.BUCKET,
        CopySource={"Bucket": config.BUCKET, "Key": src_key},
        Key=dest_key,
    )
    s3.delete_object(Bucket=config.BUCKET, Key=src_key)


def delete(key: str) -> None:
    s3_client().delete_object(Bucket=config.BUCKET, Key=key)


def rename_prefix(key: str, old_prefix: str, new_prefix: str) -> str:
    """incoming/sales_1.csv -> processed/sales_1.csv"""
    return new_prefix + key.removeprefix(old_prefix)
