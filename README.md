# bigdata_project

## Authors

- VAHLAS Alexandre
- GILLET Adrien

## Prerequisites

- An account on the Onyxia datalab with a running `vscode-pyspark` service. All commands are run in its terminal.
- The S3 `default` profile of the aws CLI set up as in the S3 lab, so that `aws s3 ls --profile default s3://$KUBERNETES_NAMESPACE/` works.
- Tools available on the service (versions checked on 2026-12-08): git 2.55.0, bash 5.2.21, curl 8.5.0, aws-cli 2.36.40, duckdb CLI v1.5.5, PySpark 4.1.1.

## Dataset

- Name: TracingInsights RaceData, Formula 1 data from 1950 to 2026 in the Ergast schema, data from jolpica-f1
- URL: https://github.com/TracingInsights/RaceData/tree/e3dc87c4862e1cfeb2fbfec758233484defd3bc3 pinned to this commit, since the repo is updated after every race
- License: CC BY-NC-SA 4.0, credit to jolpica-f1 and TracingInsights. The data is also subject to the jolpica-f1 Terms of Use: https://github.com/jolpica/jolpica-f1/blob/main/TERMS.md
- Download date: 2026-12-07
- Size: 3,234,378 bytes over 7 CSV files: races, results, qualifying, pit_stops, drivers, constructors, status

## Problem statement

How much does the starting grid position decide the result of a Formula 1 race, and how has that changed from one era to another? Since 2011, do the number of pit stops and the time lost in the pits change how many positions a driver gains?

## S3 paths

Bucket: `$KUBERNETES_NAMESPACE`, the Onyxia bucket `user-<username>`. It is read from the environment, never written in the code.

- raw (bronze): `s3://$KUBERNETES_NAMESPACE/bronze/f1/`
- cleaned (silver): `s3://$KUBERNETES_NAMESPACE/silver/f1/`, one Parquet file per table
- final (gold): `s3://$KUBERNETES_NAMESPACE/gold/f1/`, one folder per table: `season_grid/`, `win_rate_by_grid/`, `pit_stops_effect/`, `pit_stops_corr/`
- measurements: `s3://$KUBERNETES_NAMESPACE/measurements/f1/`, `timings.csv` and `sizes.csv`
- scaled copies for the measurements: `s3://$KUBERNETES_NAMESPACE/scratch/f1_x1/`, `f1_x10/`, `f1_x100/`. They are generated from silver, not raw data: the raw dataset stays the 7 files of bronze.

## Reproduction procedure

1. Ingest the raw files into bronze. Run this on the Onyxia vscode-pyspark service, from the repo root:

   ```bash
   base=https://raw.githubusercontent.com/TracingInsights/RaceData/e3dc87c4862e1cfeb2fbfec758233484defd3bc3/data
   bash src/ingestion/ingest.sh f1 \
     $base/races.csv $base/results.csv $base/qualifying.csv $base/pit_stops.csv \
     $base/drivers.csv $base/constructors.csv $base/status.csv
   ```

   The script stops if the files total less than 1,048,576 or more than 5,000,000 bytes. Otherwise it prints the size and sha256 of each file, deletes the old objects under `bronze/f1/` and uploads the new files. The ingestion date it prints is the download date of the Dataset section.
   If a source is a zip archive, from any site, extract it by hand and pass the extracted files as local paths. The size rule applies to the extracted files, not to the archive. If a source needs a login (Kaggle for example), download it by hand the same way and give the date of that manual download in the Dataset section.
   To restart, run the same command again: `bronze/f1/` is rebuilt with exactly these files. If S3 returns ExpiredToken, restart the Onyxia service first.

2. Build the silver layer with DuckDB, from the repo root:

   ```bash
   bash src/silver/run_silver.sh
   ```

   The script writes `init.sql` (bucket, TimeZone UTC and the S3 settings of `~/.duckdbrc`), then runs the 3 SQL files of `src/silver/` in order. `01_quality_checks.sql` prints the number of affected rows and one example for each data quality issue. `02_build_silver.sql` writes 7 Parquet files to `silver/f1/`: races, results, qualifying, pit_stops, drivers, constructors and status. `03_checks.sql` checks the silver tables (row counts bronze = silver, unique ids, pit lane starts, no orphans) and shows each check failing on a copy with one bad row; `failed_checks` must be 0. Check them with `aws s3 ls --profile default --recursive s3://$KUBERNETES_NAMESPACE/silver/f1/`.
   To restart, run the same command again: each Parquet file is overwritten. If S3 returns InvalidAccessKeyId or ExpiredToken, restart the Onyxia service and set the `default` profile again.

3. Build the gold tables with PySpark and check them with DuckDB, once silver is built:

   ```bash
   bash src/gold/run_gold.sh
   ```

   gold.py prints and writes the gold tables, and the number of rows left out of the pit stop table. verify_gold.sql recomputes the tables from silver with DuckDB and compares them with the Spark files: row counts, duplicate keys and values. The same comparison runs on copies with one thing changed on purpose, which must fail. The script stops with an error if a check does not give the expected result. spot_check.sql prints the 2023 races with the driver who started first and the winner, to compare with the Wikipedia race pages.
   To restart, run the same command again: the gold folders are overwritten.

4. Measure DuckDB against Spark and CSV against Parquet, once gold is built:

   ```bash
   bash src/measurements/run_measurements.sh
   ```

   The script prints the CPU and memory limits of the service. make_scaled.py writes a CSV export of silver results and races, and copies 10 and 100 times larger with shifted ids, as Parquet and CSV. bench.py first checks its DuckDB result against the gold files. Then it computes season_grid and win_rate_by_grid with DuckDB and with Spark, for each format and scale: 1 warm-up run, then 5 timed runs. The warm-up result is checked against x1 (counts n times larger, same rates) and the script stops if it does not match. It prints one results table and writes `timings.csv` and `sizes.csv`.
   To restart, run the same command again: the copies and the CSV files are overwritten.
