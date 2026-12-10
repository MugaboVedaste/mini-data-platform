"""Generate synthetic sales orders and upload them to MinIO as CSV files.

Examples:
    python generate_sales.py                      # 1 file, 500 rows, upload to MinIO
    python generate_sales.py --rows 1000 --files 3
    python generate_sales.py --output-dir ./out   # write locally, no upload
"""

import argparse
import csv
import io
import os
import random
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

# category -> list of (product, min_price, max_price)
CATALOG = {
    "Electronics": [
        ("Laptop", 450, 1500),
        ("Smartphone", 120, 900),
        ("Headphones", 15, 250),
        ("Monitor", 100, 600),
    ],
    "Groceries": [
        ("Coffee 1kg", 8, 25),
        ("Rice 5kg", 6, 18),
        ("Cooking Oil 3L", 5, 15),
    ],
    "Clothing": [
        ("T-Shirt", 5, 30),
        ("Jeans", 15, 70),
        ("Sneakers", 25, 150),
    ],
    "Home": [
        ("Blender", 20, 120),
        ("Desk Lamp", 10, 60),
        ("Office Chair", 60, 300),
    ],
}
REGIONS = ["Kigali", "Musanze", "Huye", "Rubavu", "Rwamagana", "Nyagatare"]
PAYMENT_METHODS = ["Mobile Money", "Card", "Cash", "Bank Transfer"]
STATUSES = ["completed", "cancelled", "returned"]
STATUS_WEIGHTS = [85, 10, 5]
FIRST_NAMES = [
    "Aline",
    "Eric",
    "Grace",
    "Jean",
    "Diane",
    "Patrick",
    "Claudine",
    "Olivier",
    "Sandrine",
    "Emmanuel",
    "Josiane",
    "Fabrice",
]
LAST_NAMES = [
    "Uwase",
    "Habimana",
    "Mukamana",
    "Niyonzima",
    "Ingabire",
    "Nshimiyimana",
    "Uwimana",
    "Mugisha",
    "Iradukunda",
    "Ndayisaba",
]

FIELDS = [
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


def make_customers(rng: random.Random, count: int) -> list[dict]:
    """A fixed pool of customers, so the same customer can order many times."""
    return [
        {
            "customer_id": f"C{i:04d}",
            "customer_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
            "region": rng.choice(REGIONS),
        }
        for i in range(1, count + 1)
    ]


def make_order(
    rng: random.Random,
    customers: list[dict],
    start: datetime,
    days: int,
    order_num: int,
    batch_id: str,
) -> dict:
    customer = rng.choice(customers)
    category = rng.choice(list(CATALOG))
    product, low, high = rng.choice(CATALOG[category])
    order_date = start + timedelta(seconds=rng.randint(0, days * 86400))
    return {
        "order_id": f"ORD-{batch_id}-{order_num:05d}",
        "order_date": order_date.strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id": customer["customer_id"],
        "customer_name": customer["customer_name"],
        "region": customer["region"],
        "product": product,
        "category": category,
        "quantity": rng.randint(1, 5),
        "unit_price": round(rng.uniform(low, high), 2),
        "payment_method": rng.choice(PAYMENT_METHODS),
        "status": rng.choices(STATUSES, STATUS_WEIGHTS)[0],
    }


def make_messy(rng: random.Random, row: dict) -> dict:
    """Introduce one realistic data-quality problem for the DAG to clean."""
    row = dict(row)
    problem = rng.choice(
        [
            "missing_customer",
            "negative_quantity",
            "price_as_text",
            "other_date_format",
            "messy_region",
            "missing_price",
        ]
    )
    if problem == "missing_customer":
        row["customer_name"] = ""
    elif problem == "negative_quantity":
        row["quantity"] = -abs(int(row["quantity"]))
    elif problem == "price_as_text":
        row["unit_price"] = f"${row['unit_price']}"
    elif problem == "other_date_format":
        parsed = datetime.strptime(row["order_date"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
        row["order_date"] = parsed.strftime("%d/%m/%Y %H:%M")
    elif problem == "messy_region":
        row["region"] = f"  {row['region'].upper()} "
    elif problem == "missing_price":
        row["unit_price"] = ""
    return row


def generate_rows(
    rng: random.Random, rows: int, days: int, dirty_rate: float, batch_id: str
) -> list[dict]:
    customers = make_customers(rng, count=max(20, rows // 5))
    start = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=days)

    data = []
    for n in range(1, rows + 1):
        row = make_order(rng, customers, start, days, n, batch_id)
        if rng.random() < dirty_rate:
            row = make_messy(rng, row)
        data.append(row)

    # Exact duplicates: a classic ingestion problem
    duplicates = [rng.choice(data) for _ in range(int(rows * dirty_rate / 2))]
    data.extend(duplicates)
    rng.shuffle(data)
    return data


def to_csv(rows: list[dict]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def upload_to_minio(key: str, body: str) -> None:
    import boto3  # imported here so --output-dir works without boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        region_name="us-east-1",
    )
    bucket = os.environ["MINIO_RAW_BUCKET"]
    s3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"), ContentType="text/csv")
    print(f"Uploaded s3://{bucket}/{key}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic sales CSVs.")
    parser.add_argument("--rows", type=int, default=500, help="orders per file")
    parser.add_argument("--files", type=int, default=1, help="number of files")
    parser.add_argument("--days", type=int, default=30, help="spread orders over the last N days")
    parser.add_argument(
        "--dirty-rate", type=float, default=0.05, help="share of messy rows (0 to 1)"
    )
    parser.add_argument("--seed", type=int, default=None, help="random seed for repeatable output")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="write files here instead of uploading to MinIO",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not 0 <= args.dirty_rate <= 1:
        print("--dirty-rate must be between 0 and 1", file=sys.stderr)
        return 1

    rng = random.Random(args.seed)
    timestamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")

    for i in range(1, args.files + 1):
        batch_id = f"{timestamp.replace('_', '')}{i:02d}"
        rows = generate_rows(rng, args.rows, args.days, args.dirty_rate, batch_id)
        body = to_csv(rows)
        filename = f"sales_{timestamp}_{i:02d}.csv"

        if args.output_dir:
            args.output_dir.mkdir(parents=True, exist_ok=True)
            path = args.output_dir / filename
            path.write_text(body, encoding="utf-8")
            print(f"Wrote {path} ({len(rows)} rows)")
        else:
            upload_to_minio(f"raw/{filename}", body)  # permanent copy
            upload_to_minio(f"incoming/{filename}", body)  # queue for the DAG

    return 0


if __name__ == "__main__":
    sys.exit(main())
