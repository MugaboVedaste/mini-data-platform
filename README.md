# Mini Data Platform (Dockerized)

[![CI/CD](https://github.com/MugaboVedaste/mini-data-platform/actions/workflows/main.yml/badge.svg?branch=main)](https://github.com/MugaboVedaste/mini-data-platform/actions/workflows/main.yml)

An end-to-end data platform that runs entirely on **Docker Compose** and covers the full data
lifecycle: **collection → processing → storage → visualization**.

Synthetic sales orders are uploaded to **MinIO**, validated and cleaned by an **Apache Airflow**
pipeline (with **Pandera** data contracts and email alerts), stored in **PostgreSQL**, and explored
in **Metabase** dashboards. Every push is linted, unit-tested and verified end to end in **GitHub Actions**, and
every change on `main` is published and deployed to a test environment.

---

## Architecture

```mermaid
flowchart LR
    G[Data generator<br/>Python] -->|CSV| R[(MinIO<br/>raw/)]
    G -->|CSV| I[(MinIO<br/>incoming/)]
    I --> A[Airflow DAG<br/>sales_pipeline]
    A -->|clean rows| P[(MinIO<br/>processed/)]
    A -->|bad rows + reason| X[(MinIO<br/>rejected/)]
    A -->|upsert| DB[(PostgreSQL<br/>sales DB)]
    DB --> M[Metabase<br/>dashboards]
```

| Component | Technology | Purpose | URL |
| :--- | :--- | :--- | :--- |
| **Storage** | MinIO | S3-compatible object storage for raw and processed CSV files | http://localhost:9001 |
| **Processing** | Apache Airflow 3.1 | Orchestrates the pipeline (LocalExecutor) | http://localhost:8080 |
| **Database** | PostgreSQL 16 | `sales` warehouse, plus Airflow and Metabase metadata | `localhost:5433` |
| **Dashboards** | Metabase | KPIs, trends and data-quality reporting | http://localhost:3000 |

All services share one bridge network (`platform-net`) and reach each other by service name,
e.g. Airflow connects to `minio:9000` and `postgres:5432`. Data persists in named volumes
(`postgres-data`, `minio-data`, `airflow-logs`).

### Services in `docker-compose.yml`

| Service | Type | Description |
| :--- | :--- | :--- |
| `postgres` | long-running | One server, three databases: `airflow`, `sales`, `metabase` (created by `config/postgres/init.sql`) |
| `minio` | long-running | Object storage (Chainguard build of MinIO, see [notes](#notes)) |
| `minio-init` | one-off | Creates the `sales-raw` bucket, then exits |
| `airflow-init` | one-off | Runs the Airflow DB migration and creates the admin user, then exits |
| `airflow-apiserver` | long-running | Airflow UI and REST API |
| `airflow-scheduler` | long-running | Schedules and runs tasks |
| `airflow-dag-processor` | long-running | Parses DAG files |
| `metabase` | long-running | BI tool; stores its own settings in the `metabase` database |
| `data-generator` | on demand (`tools` profile) | Uploads synthetic sales CSVs to MinIO |

---

## Quick start

**Requirements:** Docker Desktop (WSL 2 on Windows) with **at least 4 GB of RAM** for Docker,
Docker Compose v2, Git.

```bash
# 1. Clone and configure
git clone https://github.com/MugaboVedaste/mini-data-platform.git
cd mini-data-platform
cp .env.example .env          # then change the passwords and secrets

# 2. Build and start everything
docker compose --profile tools build
docker compose up -d

# 3. Check status (wait until services show "healthy")
docker compose ps -a
```

`minio-init` and `airflow-init` should show `Exited (0)`. Everything else should be `Up` and
`healthy`. The first start takes a few minutes.

| Open | Login |
| :--- | :--- |
| Airflow: http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO console: http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Metabase: http://localhost:3000 | create an admin on first visit |

### Run the pipeline

```bash
# Upload 2 files of 500 orders each
docker compose run --rm data-generator --rows 500 --files 2
```

In Airflow, **unpause** `sales_pipeline` and click **Trigger** (it also runs every 5 minutes).

```bash
# Check the results
docker compose exec -T postgres sh -c \
  'psql -U "$POSTGRES_USER" -d sales -c "SELECT * FROM file_load_log ORDER BY loaded_at DESC;"'
```

### Generate data continuously

```bash
while true; do
  docker compose run --rm data-generator --rows 200
  sleep 120
done
# Ctrl+C to stop
```

Generator options: `--rows`, `--files`, `--days` (spread of order dates), `--dirty-rate`
(share of messy rows, default `0.05`), `--seed` (repeatable output), `--output-dir` (write
locally instead of uploading).

---

## How the pipeline works

### Bucket layout (`sales-raw`)

| Prefix | Written by | Contents | Kept? |
| :--- | :--- | :--- | :--- |
| `raw/` | generator | Original file, exactly as received | Forever, never modified |
| `incoming/` | generator | Work queue for the DAG | Cleared after a successful load |
| `processed/` | DAG | Cleaned, validated rows (what was loaded) | Forever |
| `rejected/` | DAG | Rows that failed validation, with `rejection_reason` | Forever |

### DAG: `sales_pipeline`

```
create_tables → detect_new_files → validate_and_clean[per file] → load_to_postgres[per file] → clear_incoming
```

| Task | What it does |
| :--- | :--- |
| `create_tables` | Creates the target tables if they do not exist |
| `detect_new_files` | Lists CSV files in `incoming/`; if there are none, the rest is skipped |
| `validate_and_clean` | Dynamically mapped (one task per file). Validates the file structure, standardises values, validates every row with Pandera, writes `processed/` and `rejected/` |
| `load_to_postgres` | One task per file. Upserts valid rows into `sales_orders`, stores rejected rows in `rejected_sales` and records counts in `file_load_log`, **in a single transaction** |
| `clear_incoming` | Removes loaded files from `incoming/` (the original is already in `raw/`) |

Design choices:

- **Safe to retry.** Orders are upserted on `order_id`; a file's rejected rows are replaced, not
  duplicated. A file stays in `incoming/` until every load succeeds.
- **Data moves through MinIO, not XCom.** Tasks only pass small dicts (file keys and counts).
- **Thin DAG file.** All logic lives in the `dags/sales_etl/` package; `sales_pipeline.py` only
  wires tasks together. `.airflowignore` stops Airflow from parsing the package as DAGs.

| Module | Responsibility |
| :--- | :--- |
| `sales_etl/config.py` | Settings, bucket prefixes, column lists, allowed values |
| `sales_etl/storage.py` | MinIO helpers (list, read, write, move, delete) |
| `sales_etl/schemas.py` | Pandera schemas (data contracts) |
| `sales_etl/transform.py` | Standardisation: trim, normalise case, strip `$`, parse dates, deduplicate |
| `sales_etl/validation.py` | Applies the schemas and splits rows into valid and rejected |
| `sales_etl/database.py` | Table DDL and transactional loading |
| `sales_etl/alerts.py` | Email alerts for task failures and high reject rates |

### Data quality (Pandera)

**`RawSalesSchema`** checks the **file**: all 11 expected columns must be present. A failure fails
the task, because the whole file is unusable.

**`CleanSalesSchema`** checks every **row** (run with `lazy=True` to collect all errors):

| Column | Rule |
| :--- | :--- |
| `order_id` | matches `ORD-...`, unique |
| `order_date` | valid timestamp, not in the future |
| `customer_id` | matches `C0001` |
| `customer_name`, `region`, `product`, `category` | not empty |
| `quantity` | whole number, 1–1000 |
| `unit_price` | greater than 0, at most 100,000 |
| `payment_method` | one of Mobile Money, Card, Cash, Bank Transfer |
| `status` | one of completed, cancelled, returned |
| *(row check)* | `total_amount = quantity × unit_price` |

Fixable problems are repaired before validation (extra spaces, upper-case regions, `$` in prices,
`dd/mm/yyyy` dates, missing names → `Unknown`, exact duplicates). Rows that still fail are
quarantined with a reason such as `quantity: greater_than(0)`.

### Data model (`sales` database)

| Table | Contents |
| :--- | :--- |
| `sales_orders` | One row per valid order (`order_id` primary key), plus `total_amount`, `source_file`, `loaded_at` |
| `rejected_sales` | Rows that failed validation; all value columns nullable, plus `rejection_reason`, `source_file`, `rejected_at` |
| `file_load_log` | One row per file: `rows_in`, `duplicates_removed`, `rows_rejected`, `rows_loaded`, `loaded_at` |

### Alerts (email)

The pipeline sends email alerts through Gmail (or any SMTP server with STARTTLS):

| Alert | When | What happens to the data |
| :--- | :--- | :--- |
| **Task failed** | A task fails after all its retries (2) | The file stays in `incoming/` and is retried on the next run |
| **High reject rate** | More than `ALERT_REJECT_RATE` (default 20%) of a file's rows fail validation, after duplicates are removed | Valid rows are still loaded; rejected rows are in `rejected/` and `rejected_sales` |

The task-failure email includes the DAG, task, run, error and a link to the task logs.

Setup:

1. Turn on 2-Step Verification for the Gmail account, then create an **App Password** at
   https://myaccount.google.com/apppasswords
2. Add to `.env`:

   ```env
   SMTP_USER=yourname@gmail.com
   SMTP_PASSWORD=your16charapppassword
   ALERT_EMAIL_TO=yourname@gmail.com
   ALERT_REJECT_RATE=0.2
   ```

3. Restart Airflow: `docker compose up -d`

If these settings are empty (as in CI), alerts are only written to the task logs. A failed email
never fails the pipeline.

To test:

```bash
# High reject rate: about 30% of rows get rejected
docker compose run --rm data-generator --rows 300 --dirty-rate 0.9

# Task failure: a file with no expected columns (remove it afterwards)
printf 'a,b\n1,2\n' | docker compose run --rm -T minio-init pipe local/sales-raw/incoming/broken.csv
docker compose run --rm minio-init rm local/sales-raw/incoming/broken.csv
```

---

## Dashboards (Metabase)

Connect Metabase to the warehouse in **Admin settings → Databases → Add database**:
PostgreSQL, host `postgres`, port `5432`, database `sales`, and the credentials from `.env`.

**Sales Overview**

- KPIs: Total Revenue, Total Orders, Average Order Value, Cancellation & Return Rate, Unique Customers
- Daily Revenue (line), Daily Orders by Status (stacked bar)
- Revenue by Region, Revenue by Category, Top 10 Products, Orders by Payment Method
- Top 10 Customers (table)

**Data Quality**

- KPIs: Data Quality Rate %, Total Rejected Rows, Files Processed
- Loaded vs Rejected vs Duplicates per Day (stacked bar)
- Top Rejection Reasons, Files Processed (table), Latest Rejected Rows (table)

### Screenshots

- [Sales Overview dashboard](docs/sales-overview.png)
- [Data Quality dashboard](docs/data-quality.png)
- [Airflow DAG graph](docs/airflow-dag.png)

---

## CI/CD (GitHub Actions)

Defined in `.github/workflows/main.yml`.

```
lint ─────────────┐
lint-dockerfiles ─┤
validate-compose ─┼─> integration-test ─> publish-images ─> deploy-test
unit-tests ───────┘                       (main only)       (main only)
```

| Job | What it checks |
| :--- | :--- |
| `lint` | pre-commit hooks: whitespace, line endings, YAML (yamllint), Python (ruff) |
| `lint-dockerfiles` | hadolint on every Dockerfile |
| `validate-compose` | `docker compose config` syntax, and every variable set in `.env.example` |
| `unit-tests` | pytest on the cleaning, Pandera validation and alert logic |
| `integration-test` | Builds the images, starts the full stack (`scripts/start_stack.sh`) and runs the **data-flow test** (`scripts/integration_test.sh`) |
| `publish-images` | Pushes `mdp-airflow` and `mdp-data-generator` to GitHub Container Registry, tagged with the commit SHA and `latest` |
| `deploy-test` | Deploys the **published** images to the `test` environment, then runs the data-flow test against them |

**Data-flow test** (`scripts/integration_test.sh`):

1. **MinIO:** generates a seeded file and checks it is in `raw/` and `incoming/`
2. **Airflow:** triggers `sales_pipeline` and waits for the run to succeed
3. **PostgreSQL:** `sales_orders` and `rejected_sales` row counts match `file_load_log`
4. **MinIO:** file cleared from `incoming/`, present in `processed/`, `rejected/` and `raw/`
5. **Metabase API:** connects Metabase to `sales` and runs a query through Metabase that must
   return the same row count

### Proof of runs

Development happens on the `main` branch, and **every push to `main` runs the full pipeline**.
The badge at the top of this README shows the result of the latest run.

| What | Where |
| :--- | :--- |
| All workflow runs (one per push) | [Actions → CI/CD](https://github.com/MugaboVedaste/mini-data-platform/actions/workflows/main.yml) |
| Test deployments | [Deployments → test](https://github.com/MugaboVedaste/mini-data-platform/deployments) |
| Published images | [Packages](https://github.com/MugaboVedaste?tab=packages&repo_name=mini-data-platform) |

Screenshots:

- [Workflow run history: every push passing](docs/ci-runs.png)
- [One run: all 7 jobs green, in order](docs/ci-pipeline-graph.png)
- [Test deployment history](docs/deployments.png)

### Quality gate: nothing is deployed unless every test passes

The jobs are chained with `needs:`, so each stage only starts when the previous one succeeded:

```
lint + lint-dockerfiles + validate-compose + unit-tests
        └─> integration-test
                └─> publish-images
                        └─> deploy-test
```

If any lint, unit or integration check fails, the run stops: **no images are published and
nothing is deployed**. Only commits that passed every check become a release in GitHub Container
Registry and a deployment in the `test` environment.

The `test` environment is a temporary GitHub-hosted machine: it proves each release works and is
removed afterwards. To run the data-flow test locally against a running stack (with your Metabase
admin login):

```bash
METABASE_ADMIN_EMAIL=you@example.com METABASE_ADMIN_PASSWORD='...' bash scripts/integration_test.sh
```

---

## Development workflow

### Pre-commit hooks (run in Docker)

Hooks run inside Docker, because local security policies can block Python tools on Windows.

```bash
# One-time setup after cloning: install the Git hook
cat > .git/hooks/pre-commit << 'EOF'
#!/usr/bin/env bash
bash scripts/pre-commit-docker.sh --all-files
EOF
chmod +x .git/hooks/pre-commit

# Run all hooks manually
bash scripts/pre-commit-docker.sh

# Stage everything, run hooks, re-stage fixes and commit in one step
bash scripts/commit.sh "Your commit message"
```

The first run builds a small `mdp-pre-commit` image; later runs work offline.

### Unit tests

```bash
# In Docker
docker run --rm -v "$(pwd):/src" -w /src python:3.12-slim \
  sh -c "pip install -q -r requirements-dev.txt && pytest tests -v"
```

In Git Bash on Windows, prefix with `MSYS_NO_PATHCONV=1` and use `$(pwd -W)`.

### Useful commands

```bash
docker compose logs -f airflow-scheduler   # follow one service's logs
docker compose down                        # stop everything (data kept)
docker compose down -v                     # stop and DELETE all data
docker compose up -d --build               # rebuild after changing a Dockerfile
```

---

## Repository structure

```text
├── .github/workflows/main.yml   # CI/CD pipeline
├── config/
│   ├── airflow/                 # Custom Airflow image (Dockerfile, requirements.txt)
│   └── postgres/init.sql        # Creates the sales and metabase databases
├── dags/
│   ├── .airflowignore           # Keeps Airflow from parsing sales_etl/ as DAGs
│   ├── sales_pipeline.py        # The DAG (task wiring only)
│   └── sales_etl/               # Pipeline logic: config, storage, schemas, transform,
│                                #   validation, database, alerts
├── data_generator/              # Synthetic sales data generator (Dockerfile, script)
├── scripts/
│   ├── start_stack.sh           # Start the platform in order and wait for health
│   ├── integration_test.sh      # End-to-end data-flow test
│   ├── pre-commit-docker.sh     # Run pre-commit inside Docker
│   ├── pre-commit.Dockerfile    # Image for the pre-commit hooks
│   └── commit.sh                # Stage, run hooks, commit
├── docs/                        # Dashboard and Airflow screenshots
├── tests/                       # pytest unit tests: transform, validation, alerts
├── docker-compose.yml           # Platform orchestration
├── .env.example                 # Template for .env (copy it; never commit .env)
├── .pre-commit-config.yaml      # Hook definitions
├── pyproject.toml               # ruff configuration
├── requirements-dev.txt         # Test dependencies
├── .editorconfig, .gitattributes, .yamllint
├── .gitignore                   # Excludes .env, logs, generated data
└── README.md
```

---

## Configuration

All settings live in `.env` (copied from `.env.example`):

| Variable | Purpose |
| :--- | :--- |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | PostgreSQL credentials; `POSTGRES_DB` is Airflow's metadata DB |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | MinIO credentials (password at least 8 characters; avoid `@ : /`) |
| `MINIO_RAW_BUCKET` | Bucket name (default `sales-raw`) |
| `AIRFLOW_UID` | User the Airflow containers run as (default `50000`) |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | Airflow UI login |
| `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET_KEY` | Long random strings, identical for all Airflow services |
| `SMTP_USER`, `SMTP_PASSWORD` | Gmail address and App Password used to send alerts (optional) |
| `ALERT_EMAIL_TO` | Who receives alerts; comma-separated for several people |
| `ALERT_REJECT_RATE` | Reject-rate threshold for alerts (default `0.2` = 20%) |
| `AIRFLOW_IMAGE`, `GENERATOR_IMAGE` | Optional: use published images instead of local builds (set by the deploy job) |

---

## Troubleshooting

| Problem | Fix |
| :--- | :--- |
| `init.sql` changes have no effect | Postgres only runs init scripts on an empty volume: `docker compose down -v`, then start again |
| Airflow API server keeps restarting | Give Docker more memory (4 GB minimum) |
| Port already in use | Change the left side of the port mapping in `docker-compose.yml` (e.g. `5434:5432`) |
| `sales_pipeline` missing in Airflow | `docker compose logs airflow-dag-processor`; check `PYTHONPATH` is `/opt/airflow/dags` |
| Files stay in `incoming/` | A task failed; open the red task's **Logs** tab in Airflow |
| Empty folders disappear in MinIO | Normal: S3 has no real folders, only prefixes of object names |
| Commit blocked by the hook | The hook fixed files; run `git add` again (or use `scripts/commit.sh`) |
| `docker compose exec` prints nothing in Git Bash | Add `-T` (or use `winpty` for interactive shells) |
| No alert emails | Check the task log for `[alerts]` lines; make sure `SMTP_PASSWORD` is a Gmail **App Password**, not your normal password |
| A broken file fails every run | Remove it from `incoming/` (it is still in `raw/` if it came from the generator) |

---

## Notes

- **MinIO image:** MinIO stopped publishing free community images in October 2025, so
  `minio/minio` can no longer be pulled. This project uses Chainguard's free build of the same
  server (`cgr.dev/chainguard/minio`).
- **Local development only:** credentials in `.env.example` are placeholders; change them, and do
  not use this setup as-is in production.
