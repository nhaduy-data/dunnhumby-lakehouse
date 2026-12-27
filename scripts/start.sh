#!/usr/bin/env bash
# Bật lại stack sau khi mở máy (TV1). Chạy trong Ubuntu ở thư mục repo:
#   bash scripts/start.sh            -> core + serve (Trino, Metabase)
#   bash scripts/start.sh all        -> thêm batch (Spark, Airflow)
set -euo pipefail
cd "$(dirname "$0")/.."

if ! docker info >/dev/null 2>&1; then
  echo "Docker chưa chạy: mở Docker Desktop trên Windows, đợi biểu tượng cá voi đứng yên rồi chạy lại."; exit 1
fi

profiles=(--profile serve)
[[ "${1:-}" == "all" ]] && profiles=(--profile batch --profile serve)

docker compose "${profiles[@]}" up -d
printf "Đợi Trino"
until docker exec bde-trino trino --execute "SELECT 1" >/dev/null 2>&1; do printf "."; sleep 5; done
echo
docker exec -i bde-trino trino --catalog lake -f /sql/init_schemas.sql | grep -v "CREATE SCHEMA"
docker compose "${profiles[@]}" ps --format 'table {{.Name}}\t{{.Status}}'
echo "Trino http://localhost:8085 | Metabase http://localhost:3000 | Superset http://localhost:8088$([[ "${1:-}" == "all" ]] && echo ' | Airflow http://localhost:8080')"
