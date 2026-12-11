#!/usr/bin/env bash
# Start the whole platform in the right order and wait until it is healthy.
# Used by CI (integration test) and CD (test deployment). Images must already
# be built or pulled; nothing is built here.
#
#   bash scripts/start_stack.sh
set -euo pipefail

# Use jq from Docker if it is not installed (e.g. Git Bash on Windows)
if ! command -v jq > /dev/null 2>&1; then
  jq() { MSYS_NO_PATHCONV=1 docker run --rm -i ghcr.io/jqlang/jq:latest "$@"; }
fi

step() { echo; echo "==> $*"; }

step "Start PostgreSQL and MinIO"
docker compose up -d --wait --no-build postgres minio

step "Check that PostgreSQL has all databases"
dbs=$(docker compose exec -T postgres sh -c \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT datname FROM pg_database"')
for db in airflow sales metabase; do
  echo "$dbs" | grep -qx "$db" || { echo "Missing database: $db"; exit 1; }
done
echo "airflow, sales and metabase databases exist"

step "Wait for MinIO"
for _ in $(seq 1 15); do
  curl -sf http://localhost:9000/minio/health/live > /dev/null && break
  sleep 2
done
curl -sf http://localhost:9000/minio/health/live > /dev/null || { echo "MinIO did not respond"; exit 1; }
echo "MinIO is live"

step "Create the bucket"
for i in 1 2 3 4 5; do
  docker compose run --rm minio-init && break
  echo "Bucket creation failed (attempt $i), retrying..."
  sleep 3
  [ "$i" = 5 ] && exit 1
done

step "Initialise Airflow (DB migration + admin user)"
docker compose run --rm airflow-init

step "Start Airflow and Metabase"
docker compose up -d --wait --wait-timeout 300 --no-deps --no-build \
  airflow-apiserver airflow-scheduler airflow-dag-processor metabase

step "Check Airflow health"
health=$(curl -sf http://localhost:8080/api/v2/monitor/health)
echo "$health"
echo "$health" | jq -e '.metadatabase.status == "healthy" and .scheduler.status == "healthy"' \
  > /dev/null || { echo "Airflow is not healthy"; exit 1; }
echo "Airflow metadata DB and scheduler are healthy"

step "Check Airflow can reach MinIO and PostgreSQL"
docker compose exec -T airflow-scheduler \
  curl -sf -o /dev/null http://minio:9000/minio/health/live
echo "Airflow -> MinIO OK"
docker compose exec -T airflow-scheduler airflow db check > /dev/null 2>&1
echo "Airflow -> PostgreSQL OK"

echo
echo "Platform is up: Airflow :8080, MinIO :9001, Metabase :3000"
