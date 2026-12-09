#!/usr/bin/env bash
# Run the measurements: build the scaled copies, then time DuckDB and Spark on them.
# Run it on the Onyxia vscode-pyspark service, from the repo root, after the gold step.
set -euo pipefail

if [ -z "${KUBERNETES_NAMESPACE:-}" ]; then
    echo "Error: KUBERNETES_NAMESPACE is empty, run this on the Onyxia service." >&2
    exit 1
fi

dir=$(dirname "$0")

date
echo "$KUBERNETES_NAMESPACE"
# Machine seen by the service: nproc and MemTotal can show the whole node, the cgroup files show the limits.
echo "nproc: $(nproc), $(grep MemTotal /proc/meminfo)"
echo "cgroup cpu.max: $(cat /sys/fs/cgroup/cpu.max 2>/dev/null || echo not found)," \
     "memory.max: $(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo not found)"

echo "== $dir/make_scaled.py"
date
echo "$KUBERNETES_NAMESPACE"
python "$dir/make_scaled.py"

echo "== $dir/bench.py"
date
echo "$KUBERNETES_NAMESPACE"
# Spark progress bars would cover the results table on screen.
export PYSPARK_SUBMIT_ARGS="--conf spark.ui.showConsoleProgress=false pyspark-shell"
python "$dir/bench.py"
