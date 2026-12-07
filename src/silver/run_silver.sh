#!/usr/bin/env bash
# Run the silver step: quality checks on bronze, then build the silver tables.
set -euo pipefail

if [ -z "${KUBERNETES_NAMESPACE:-}" ]; then
    echo "Error: KUBERNETES_NAMESPACE is empty, run this on the Onyxia service." >&2
    exit 1
fi

endpoint=${AWS_S3_ENDPOINT:-minio.lab.sspcloud.fr}
endpoint=${endpoint#https://}
dir=$(dirname "$0")

# The S3 secret is built from the Onyxia env vars at run time, never written to a file.
s3_secret="CREATE OR REPLACE SECRET s3 (
    TYPE s3,
    KEY_ID '$AWS_ACCESS_KEY_ID',
    SECRET '$AWS_SECRET_ACCESS_KEY',
    SESSION_TOKEN '${AWS_SESSION_TOKEN:-}',
    ENDPOINT '$endpoint',
    URL_STYLE 'path',
    REGION 'us-east-1'
);"

run_sql() {
    echo "== $1"
    { echo "INSTALL httpfs; LOAD httpfs;"; echo "$s3_secret"; sed "s|__BUCKET__|$KUBERNETES_NAMESPACE|g" "$1"; } | duckdb
}

date
echo "$KUBERNETES_NAMESPACE"
run_sql "$dir/quality_checks.sql"
run_sql "$dir/build_silver.sql"
