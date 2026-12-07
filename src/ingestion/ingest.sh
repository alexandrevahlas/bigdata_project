#!/usr/bin/env bash
# Download or copy the raw files of a dataset, check their total size and upload them to bronze.
set -euo pipefail

min_size=1048576
max_size=5000000

if [ $# -lt 2 ]; then
    echo "Usage: bash src/ingestion/ingest.sh <dataset_name> <url_or_local_path> [more ...]" >&2
    exit 1
fi

dataset=$1
shift

# The name is used in local paths and S3 keys, so only simple characters are allowed.
case $dataset in
    '' | *[!a-z0-9_-]*)
        echo "Error: dataset name '$dataset' must only contain a-z, 0-9, _ and -" >&2
        exit 1
        ;;
esac

raw_dir="data/raw/$dataset"
mkdir -p "$raw_dir"

files=()
names=()

for src in "$@"; do
    case $src in
        http://* | https://*)
            is_url=yes
            name=${src%%[?#]*}
            name=${name##*/}
            ;;
        *)
            is_url=no
            if [ ! -f "$src" ]; then
                echo "Error: local file not found: $src" >&2
                exit 1
            fi
            name=$(basename "$src")
            ;;
    esac

    if [ -z "$name" ]; then
        echo "Error: no file name in $src" >&2
        exit 1
    fi
    for used in "${names[@]}"; do
        if [ "$used" = "$name" ]; then
            echo "Error: two sources have the same file name $name" >&2
            exit 1
        fi
    done
    names+=("$name")

    dest="$raw_dir/$name"
    if [ "$is_url" = yes ]; then
        echo "Downloading $src"
        curl -fsSL -o "$dest" "$src"
    elif [ "$src" -ef "$dest" ]; then
        echo "$src is already in $raw_dir"
    else
        cp "$src" "$dest"
    fi
    files+=("$dest")
done

total=0
for f in "${files[@]}"; do
    total=$((total + $(wc -c < "$f")))
done

if [ "$total" -lt "$min_size" ] || [ "$total" -gt "$max_size" ]; then
    echo "Error: total size is $total bytes, it must be between $min_size and $max_size bytes. Nothing uploaded." >&2
    exit 1
fi

echo "Total size: $total bytes"
for f in "${files[@]}"; do
    echo "$(basename "$f")  $(wc -c < "$f") bytes  sha256 $(sha256sum "$f" | cut -d' ' -f1)"
done
echo "Ingestion date (UTC): $(date -u '+%Y-%m-%d %H:%M:%S')"

if [ -z "${KUBERNETES_NAMESPACE:-}" ]; then
    echo "Error: KUBERNETES_NAMESPACE is empty, run this on the Onyxia service. Nothing uploaded." >&2
    exit 1
fi

# The trailing slash matters: without it, rm would also match bronze/<dataset>2/.
prefix="s3://$KUBERNETES_NAMESPACE/bronze/$dataset/"

# Bronze must hold exactly the files of this run, silver reads the whole prefix.
echo "Deleting old objects under $prefix"
aws s3 rm --profile default --recursive "$prefix"

for f in "${files[@]}"; do
    aws s3 cp --profile default "$f" "$prefix$(basename "$f")"
done

date
echo "$KUBERNETES_NAMESPACE"
aws s3 ls --profile default --recursive "$prefix"
