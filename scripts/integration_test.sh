#!/usr/bin/env bash
# End-to-end data-flow test:
#   MinIO (ingestion) -> Airflow (processing) -> PostgreSQL (storage) -> Metabase (API)
#
# Run from the project root with the whole stack already up:
#   bash scripts/integration_test.sh
#
# On a Metabase that is already set up, pass the admin login:
#   METABASE_ADMIN_EMAIL=you@example.com METABASE_ADMIN_PASSWORD=... bash scripts/integration_test.sh
set -euo pipefail

set -a
# shellcheck disable=SC1091
. ./.env
set +a

DAG_ID="sales_pipeline"
RUN_ID="ci_test_$(date +%s)"
METABASE_URL="http://localhost:3000"
MB_EMAIL="${METABASE_ADMIN_EMAIL:-ci-admin@example.com}"
MB_PASSWORD="${METABASE_ADMIN_PASSWORD:-Ci-Test-Passw0rd-2026}"

# Use jq from Docker if it is not installed (e.g. Git Bash on Windows)
if ! command -v jq > /dev/null 2>&1; then
  jq() { MSYS_NO_PATHCONV=1 docker run --rm -i ghcr.io/jqlang/jq:latest "$@"; }
fi

step() { echo; echo "==> $*"; }
pass() { echo "    OK: $*"; }
fail() { echo "    FAIL: $*" >&2; exit 1; }

# Run a query in PostgreSQL and print the bare result
psql_q() {
  docker compose exec -T postgres \
    psql -U "$POSTGRES_USER" -d "$1" -tAc "$2"
}

# List objects in the MinIO bucket under a prefix
minio_ls() {
  docker compose run --rm -T minio-init ls "local/${MINIO_RAW_BUCKET}/$1" 2>/dev/null || true
}

# ---------------------------------------------------------------------------
step "1. Ingestion: generate a file and upload it to MinIO"
# ---------------------------------------------------------------------------
gen_output=$(docker compose run --rm -T data-generator --rows 200 --dirty-rate 0.2 --seed 42)
echo "$gen_output"

FILE=$(echo "$gen_output" | grep -o 'incoming/[^ ]*\.csv' | head -1 | sed 's|^incoming/||')
[ -n "$FILE" ] || fail "could not find the uploaded file name in the generator output"
pass "generator uploaded $FILE"

minio_ls "raw/" | grep -q "$FILE" || fail "$FILE is not in raw/"
pass "$FILE is in raw/"
minio_ls "incoming/" | grep -q "$FILE" || fail "$FILE is not in incoming/"
pass "$FILE is in incoming/"

# ---------------------------------------------------------------------------
step "2. Processing: run the Airflow DAG"
# ---------------------------------------------------------------------------
for _ in $(seq 1 30); do
  found=$(psql_q airflow "SELECT COUNT(*) FROM dag WHERE dag_id = '$DAG_ID'")
  [ "$found" = "1" ] && break
  echo "    waiting for Airflow to parse $DAG_ID..."
  sleep 5
done
[ "$found" = "1" ] || fail "$DAG_ID was never parsed (check the dag-processor logs)"
pass "$DAG_ID is registered"

docker compose exec -T airflow-scheduler airflow dags unpause "$DAG_ID" > /dev/null 2>&1
docker compose exec -T airflow-scheduler airflow dags trigger "$DAG_ID" --run-id "$RUN_ID" \
  > /dev/null 2>&1 || fail "could not trigger $DAG_ID"
pass "triggered run $RUN_ID"

state=""
for _ in $(seq 1 60); do
  state=$(psql_q airflow \
    "SELECT state FROM dag_run WHERE dag_id = '$DAG_ID' AND run_id = '$RUN_ID'")
  echo "    run state: ${state:-not created yet}"
  case "$state" in
    success) break ;;
    failed)
      psql_q airflow "SELECT task_id, map_index, state FROM task_instance
                      WHERE dag_id = '$DAG_ID' AND run_id = '$RUN_ID' ORDER BY task_id"
      fail "DAG run failed"
      ;;
  esac
  sleep 10
done
[ "$state" = "success" ] || fail "DAG run did not finish in time (last state: ${state:-none})"
pass "DAG run succeeded"

# ---------------------------------------------------------------------------
step "3. Storage: check PostgreSQL"
# ---------------------------------------------------------------------------
log_row=$(psql_q sales \
  "SELECT rows_loaded || ' ' || rows_rejected FROM file_load_log WHERE source_file = '$FILE'")
[ -n "$log_row" ] || fail "$FILE is missing from file_load_log"
read -r rows_loaded rows_rejected <<< "$log_row"
pass "file_load_log: $rows_loaded loaded, $rows_rejected rejected"

[ "$rows_loaded" -gt 0 ] || fail "no rows were loaded"

orders=$(psql_q sales "SELECT COUNT(*) FROM sales_orders WHERE source_file = '$FILE'")
[ "$orders" = "$rows_loaded" ] || fail "sales_orders has $orders rows, log says $rows_loaded"
pass "sales_orders has $orders rows for $FILE"

rejects=$(psql_q sales "SELECT COUNT(*) FROM rejected_sales WHERE source_file = '$FILE'")
[ "$rejects" = "$rows_rejected" ] || fail "rejected_sales has $rejects rows, log says $rows_rejected"
[ "$rejects" -gt 0 ] || fail "expected some rejected rows with --dirty-rate 0.2"
pass "rejected_sales has $rejects rows for $FILE"

# ---------------------------------------------------------------------------
step "4. MinIO after processing"
# ---------------------------------------------------------------------------
if minio_ls "incoming/" | grep -q "$FILE"; then fail "$FILE is still in incoming/"; fi
pass "$FILE was cleared from incoming/"
minio_ls "processed/" | grep -q "$FILE" || fail "$FILE is not in processed/"
pass "$FILE is in processed/"
minio_ls "rejected/" | grep -q "$FILE" || fail "$FILE is not in rejected/"
pass "$FILE is in rejected/"
minio_ls "raw/" | grep -q "$FILE" || fail "$FILE disappeared from raw/"
pass "$FILE is still in raw/"

# ---------------------------------------------------------------------------
step "5. Metabase: query the data through the Metabase API"
# ---------------------------------------------------------------------------
curl -sf "$METABASE_URL/api/health" | grep -q '"ok"' || fail "Metabase is not healthy"
pass "Metabase is healthy"

setup_token=$(curl -sf "$METABASE_URL/api/session/properties" | jq -r '."setup-token" // empty')

if [ -n "$setup_token" ]; then
  # Fresh Metabase (CI): create the admin user through the setup API
  session=$(curl -sf -X POST "$METABASE_URL/api/setup" \
    -H "Content-Type: application/json" \
    -d "$(jq -n --arg t "$setup_token" --arg e "$MB_EMAIL" --arg p "$MB_PASSWORD" '{
          token: $t,
          user: {first_name: "CI", last_name: "Admin", email: $e, password: $p},
          prefs: {site_name: "Mini Data Platform", allow_tracking: false}
        }')" | jq -r '.id')
  pass "Metabase set up with a CI admin user"
else
  # Already set up (local run): log in
  session=$(curl -sf -X POST "$METABASE_URL/api/session" \
    -H "Content-Type: application/json" \
    -d "$(jq -n --arg e "$MB_EMAIL" --arg p "$MB_PASSWORD" '{username: $e, password: $p}')" \
    | jq -r '.id') || fail "Metabase login failed (set METABASE_ADMIN_EMAIL/PASSWORD)"
  pass "logged in to Metabase"
fi
[ -n "$session" ] && [ "$session" != "null" ] || fail "no Metabase session"

mb() { curl -sf -H "X-Metabase-Session: $session" -H "Content-Type: application/json" "$@"; }

db_id=$(mb "$METABASE_URL/api/database" \
  | jq -r '(.data // .)[] | select(.engine == "postgres" and .details.dbname == "sales") | .id' \
  | head -1)

if [ -z "$db_id" ]; then
  db_id=$(mb -X POST "$METABASE_URL/api/database" \
    -d "$(jq -n --arg u "$POSTGRES_USER" --arg p "$POSTGRES_PASSWORD" '{
          engine: "postgres",
          name: "Sales Warehouse",
          details: {host: "postgres", port: 5432, dbname: "sales", user: $u, password: $p}
        }')" | jq -r '.id')
  pass "connected Metabase to the sales database (id $db_id)"
else
  pass "Metabase already has the sales database (id $db_id)"
fi

mb_count=$(mb -X POST "$METABASE_URL/api/dataset" \
  -d "$(jq -n --argjson db "$db_id" --arg f "$FILE" '{
        database: $db,
        type: "native",
        native: {query: ("SELECT COUNT(*) FROM sales_orders WHERE source_file = '"'"'" + $f + "'"'"'")}
      }')" | jq -r '.data.rows[0][0]')

[ "$mb_count" = "$rows_loaded" ] || fail "Metabase returned $mb_count rows, expected $rows_loaded"
pass "Metabase sees the same $mb_count rows"

echo
echo "All data-flow checks passed: MinIO -> Airflow -> PostgreSQL -> Metabase"
