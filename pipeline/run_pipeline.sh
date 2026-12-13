#!/bin/sh
# End-to-end ELT pipeline. Runs automatically on `docker compose up`
# (see docker-compose.yaml); can be rerun any time with
#   docker exec p2-spark-iceberg /home/iceberg/pipeline/run_pipeline.sh
set -eu
cd /home/iceberg/pipeline
OUT="${OUTPUT_DIR:-/home/iceberg/output}"
mkdir -p "$OUT"
rm -f "$OUT/PIPELINE_SUCCESS"
LOG="$OUT/pipeline.log"
: > "$LOG"
export PYSPARK_PYTHON=python3
unset PYSPARK_DRIVER_PYTHON PYSPARK_DRIVER_PYTHON_OPTS

step() {
  echo "==== [$(date -u +%H:%M:%S)] $1" | tee -a "$LOG"
  shift
  "$@" 2>&1 | grep -v -E "WARN (NativeCodeLoader|MetricsConfig|SparkStringUtils)|^\s*$" | tee -a "$LOG"
}
spark() { spark-submit --master "${SPARK_MASTER:-local[4]}" --driver-memory "${SPARK_DRIVER_MEMORY:-4g}" --py-files common.py "$@"; }

step "1/7 fetch public datasets (cached in ./data)"     python3 fetch_sources.py
step "2/7 bootstrap source systems (Postgres, MongoDB)" python3 load_sources.py
step "3/7 extract + load bronze (s3://lake/raw/...)"    python3 extract_load_bronze.py
step "4/7 clean -> silver Iceberg tables"               spark clean_silver.py
step "5/7 integrate -> gold Iceberg tables"             spark integrate_gold.py
step "6/7 validate"                                     spark validate.py
step "7/7 serve via Glue + Athena"                      python3 serve_athena.py

date -u +%Y-%m-%dT%H:%M:%SZ > "$OUT/PIPELINE_SUCCESS"
echo "==== pipeline finished; results in ./output" | tee -a "$LOG"
