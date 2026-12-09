#!/usr/bin/env bash
# Run the silver step: every .sql file of src/silver/ in name order (01_, 02_, ...).
# Run it on the Onyxia vscode-pyspark service, from the repo root.
set -euo pipefail

if [ -z "${KUBERNETES_NAMESPACE:-}" ]; then
    echo "Error: KUBERNETES_NAMESPACE is empty, run this on the Onyxia service." >&2
    exit 1
fi

dir=$(dirname "$0")

# init.sql is in .gitignore, it is written again at each run.
# duckdb -init skips ~/.duckdbrc, so it is read first to keep the S3 settings of the service.
{
    [ -f "$HOME/.duckdbrc" ] && echo ".read $HOME/.duckdbrc"
    cat <<SQL
SET VARIABLE bucket = 's3://$KUBERNETES_NAMESPACE';
SET TimeZone = 'UTC';
SQL
} > init.sql

date
echo "$KUBERNETES_NAMESPACE"

for f in "$dir"/*.sql; do
    echo "== $f"
    date
    echo "$KUBERNETES_NAMESPACE"
    duckdb -init init.sql -c ".read $f"
done
