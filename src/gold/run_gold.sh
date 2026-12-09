#!/usr/bin/env bash
# Run the gold step: build the gold tables with PySpark, then check them with DuckDB.
# Run it on the Onyxia vscode-pyspark service, from the repo root, after the silver step.
set -euo pipefail

if [ -z "${KUBERNETES_NAMESPACE:-}" ]; then
    echo "Error: KUBERNETES_NAMESPACE is empty, run this on the Onyxia service." >&2
    exit 1
fi

dir=$(dirname "$0")

# Same init.sql as run_silver.sh: ~/.duckdbrc keeps the S3 settings of the service.
{
    [ -f "$HOME/.duckdbrc" ] && echo ".read $HOME/.duckdbrc"
    cat <<SQL
SET VARIABLE bucket = 's3://$KUBERNETES_NAMESPACE';
SET TimeZone = 'UTC';
SQL
} > init.sql

date
echo "$KUBERNETES_NAMESPACE"

echo "== $dir/gold.py"
date
echo "$KUBERNETES_NAMESPACE"
python "$dir/gold.py"

echo "== $dir/verify_gold.sql"
date
echo "$KUBERNETES_NAMESPACE"
# The output is kept to look for the result line, the SQL prints the differences but does not fail.
out=$(duckdb -init init.sql -c ".read $dir/verify_gold.sql") || true
echo "$out"
if ! grep -q "all gold checks passed" <<< "$out"; then
    echo "Error: the gold check failed, see the output above." >&2
    exit 1
fi

echo "== $dir/spot_check.sql"
date
echo "$KUBERNETES_NAMESPACE"
duckdb -init init.sql -c ".read $dir/spot_check.sql"
