# bigdata_project

**Authors:** VAHLAS Alexandre, GILLET Adrien

**Prerequisites**
- An Onyxia `vscode-pyspark` service with 4 CPU and 4 GiB, as in our evidence; at 2 GiB the Spark JVM of gold.py was killed. It takes the whole namespace quota, so stop other services first. Launch it from the catalog form with CPU 4000 m and memory at its maximum, then run `kubectl set resources statefulset/<service> -c vscode-pyspark --limits=cpu=4,memory=4Gi` with `<service>` from `kubectl get statefulsets`; the pod restarts, so reopen the service before the next steps. All commands run in its terminal.
- S3 credentials: run the Onyxia script from Data Storage -> S3 profile details, format "AWS CLI / shared profile". Then `aws s3 ls --profile default s3://$KUBERNETES_NAMESPACE/` must work.
- Tools on the service, checked on 2026-12-09: git 2.56.1, bash 5.2.21, curl 8.5.0, aws-cli 2.42.1, duckdb v2.0.1, PySpark 4.3.0.

**Dataset:** TracingInsights RaceData, Formula 1 from 1950 to 2026, data from jolpica-f1. URL: https://github.com/TracingInsights/RaceData/tree/e3dc87c4862e1cfeb2fbfec758233484defd3bc3. License: CC BY-NC-SA 4.0 and the jolpica-f1 terms, https://github.com/jolpica/jolpica-f1/blob/main/TERMS.md. Downloaded on 2026-12-07. Size: 3,234,378 bytes, 7 CSV files.

**Problem statement:** How much does the starting grid position decide the result of a Formula 1 race, and how has that changed from one era to another? Since 2011, do the number of pit stops and the time lost in the pits change how many positions a driver gains?

**S3 paths:** bucket `s3://$KUBERNETES_NAMESPACE`. Raw: `bronze/f1/`. Processed: `silver/f1/`, `gold/f1/`, `scratch/f1_x1/`, `f1_x10/`, `f1_x100/` and `measurements/f1/`.

**Reproduction**, steps in this order:
```bash
cd ~/work
git clone https://github.com/alexandrevahlas/bigdata_project.git
cd bigdata_project
commit=e3dc87c4862e1cfeb2fbfec758233484defd3bc3
base=https://raw.githubusercontent.com/TracingInsights/RaceData/$commit/data
bash src/ingestion/ingest.sh f1 $base/{races,results,qualifying,pit_stops}.csv \
  $base/{drivers,constructors,status}.csv  # must print: the 7 files of bronze/f1/
bash src/silver/run_silver.sh  # must print: all silver checks passed
bash src/gold/run_gold.sh  # must print: all gold checks passed
bash src/measurements/run_measurements.sh  # must print: all 12 results match
```
- Silver: 01_quality_checks.sql counts the rows of each data quality issue and the `\N` lines per file, evidence 04. 03_checks.sql runs 24 checks on silver, then on 8 copies each broken on purpose, which must make their own check fail.
- Gold and measurements: gold.py builds 4 tables in PySpark and verify_gold.sql checks them against DuckDB; bench.py checks its x1 result against gold and every warm-up result against it.

**Restart:** each script can be run again; ingest.sh empties `bronze/f1/` and the others overwrite their output, so rerun the later steps. Only when the S3 keys expire (ExpiredToken or InvalidAccessKeyId), run the new profile script, then `source src/refresh_credentials.sh`.
