# bigdata_project

**Authors:** VAHLAS Alexandre, GILLET Adrien

**Prerequisites**
- An Onyxia `vscode-pyspark` service with 4 CPU and 4 GiB: at 2 GiB the Spark JVM of gold.py is killed. All commands run in its terminal.
- S3 credentials: the Onyxia "S3 Profile Details" script for the aws CLI sets the `default` profile. `aws s3 ls --profile default s3://$KUBERNETES_NAMESPACE/` must work.
- Tools available on the service (versions checked on 2026-12-08): git 2.55.0, bash 5.2.21, curl 8.5.0, aws-cli 2.36.40, duckdb CLI v1.5.5, PySpark 4.1.1.

**Dataset:** TracingInsights RaceData, Formula 1 from 1950 to 2026, data from jolpica-f1. URL at the pinned commit: https://github.com/TracingInsights/RaceData/tree/e3dc87c4862e1cfeb2fbfec758233484defd3bc3. License: CC BY-NC-SA 4.0 and the jolpica-f1 terms, https://github.com/jolpica/jolpica-f1/blob/main/TERMS.md. Downloaded on 2026-12-07. Size: 3,234,378 bytes, 7 CSV files.

**Problem statement:** How much does the starting grid position decide the result of a Formula 1 race, and how has that changed from one era to another? Since 2011, do the number of pit stops and the time lost in the pits change how many positions a driver gains?

**S3 paths:** bucket `s3://<namespace>`, read from `$KUBERNETES_NAMESPACE`. Raw: `bronze/f1/`. Processed: `silver/f1/`, `gold/f1/`, `scratch/` and `measurements/f1/`.

**Reproduction**, steps in this order:
```bash
git clone https://github.com/alexandrevahlas/bigdata_project.git
cd bigdata_project
c=e3dc87c4862e1cfeb2fbfec758233484defd3bc3
b=https://raw.githubusercontent.com/TracingInsights/RaceData/$c/data
bash src/ingestion/ingest.sh f1 $b/{races,results,qualifying,pit_stops}.csv \
  $b/{drivers,constructors,status}.csv  # must print: Total size: 3234378 bytes
bash src/silver/run_silver.sh  # must print: all silver checks passed
bash src/gold/run_gold.sh  # must print: all gold checks passed
bash src/measurements/run_measurements.sh  # must print: all 12 results match
```
- Silver: 01_quality_checks.sql counts the rows of each data quality issue and the `\N` lines per file, see evidence 04 and the report. 03_checks.sql runs 24 checks, then 8 copies with one thing changed on purpose, and each copy must make its own check fail.
- Gold: gold.py builds 4 tables with PySpark, verify_gold.sql rebuilds them with DuckDB and compares.
- Measurements: bench.py checks its DuckDB x1 result against gold and every warm-up result against it, and stops if a check fails.

**Restart:** each script can be run again. ingest.sh empties `bronze/f1/` first, the others overwrite their files in `silver/f1/`, `gold/f1/`, `scratch/` and `measurements/f1/`. Then run the later steps again. On ExpiredToken or InvalidAccessKeyId, restart the service and set the `default` profile again.
