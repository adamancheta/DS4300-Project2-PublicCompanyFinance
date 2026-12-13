#!/bin/sh
# Bootstraps the emulated AWS account (runs in spark-iceberg before the pipeline).
#   s3://lake            bronze landing zone: raw/<dataset>/<date_loaded>/
#   s3://warehouse       Iceberg table data for silver and gold
#   s3://athena-results  Athena query output
#   Glue databases       silver, gold (with LocationUri; Floci requires one)
# Idempotent: safe to rerun on every container start.
set -eu
ENDPOINT="${AWS_ENDPOINT_URL:-http://localhost:4566}"

ensure_bucket() {
  if aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$1" >/dev/null 2>&1; then
    echo "[bootstrap] s3://$1 exists"
  else
    echo "[bootstrap] creating s3://$1"
    aws --endpoint-url "$ENDPOINT" s3 mb "s3://$1"
  fi
}

ensure_db() {
  if aws --endpoint-url "$ENDPOINT" glue get-database --name "$1" >/dev/null 2>&1; then
    echo "[bootstrap] Glue database '$1' exists"
  else
    echo "[bootstrap] creating Glue database '$1'"
    aws --endpoint-url "$ENDPOINT" glue create-database \
      --database-input "{\"Name\":\"$1\",\"Description\":\"$2\",\"LocationUri\":\"s3://warehouse/$1\"}"
  fi
}

ensure_bucket "${LAKE_BUCKET:-lake}"
ensure_bucket warehouse
ensure_bucket athena-results
ensure_db silver "Cleaned, typed SEC + S&P 500 tables"
ensure_db gold "Curated tables answering the business questions"
echo "[bootstrap] done"
