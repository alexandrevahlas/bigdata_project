# bigdata_project

## Authors

- VAHLAS Alexandre
- GILLET Adrien

## Prerequisites

## Dataset

## Problem statement

## S3 paths

Bucket: `$KUBERNETES_NAMESPACE`, the Onyxia bucket `user-<username>`. It is read from the environment, never written in the code.

- raw (bronze): `s3://$KUBERNETES_NAMESPACE/bronze/<dataset>/`

## Reproduction procedure

1. Ingest the raw files into bronze. Run this on the Onyxia vscode-pyspark service, from the repo root:

   ```bash
   bash src/ingestion/ingest.sh <dataset> <url_or_local_path> [more ...]
   ```

   The script stops if the files total less than 1,048,576 or more than 5,000,000 bytes. Otherwise it prints the size and sha256 of each file, deletes the old objects under `bronze/<dataset>/` and uploads the new files.
   If a source is a zip archive, from any site, extract it by hand and pass the extracted files as local paths. The size rule applies to the extracted files, not to the archive. If a source needs a login (Kaggle for example), download it by hand the same way and give the date of that manual download in the Dataset section.
   To restart, run the same command again: `bronze/<dataset>/` is rebuilt with exactly these files. If S3 returns ExpiredToken, restart the Onyxia service first.
