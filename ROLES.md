# Roles and organisation

Team: VAHLAS Alexandre, GILLET Adrien
Deadline: Friday 11 December 2026, -1 point per day late

## Pipeline overview

A public dataset between 1 and 5 MB, stored on Onyxia S3, then processed in three layers:

- bronze: raw files as downloaded, on S3
- silver: cleaned data, built with DuckDB SQL
- gold: final dataset answering the research question, built with PySpark, and the same result recomputed with DuckDB as an independent check

Everything runs on Onyxia (vscode-pyspark service). The bucket name is never hardcoded, it is read from `$KUBERNETES_NAMESPACE` like in the labs, so the same code works in each member's namespace.

## Who does what

### Alexandre

Module 1, bronze ingestion (Mon 7)
- choose the dataset and the research question, together with Adrien
- download and upload script in `src/`
- screenshots: bronze bucket contents, upload execution trace

Module 3, gold and verification (Wed 9)
- final dataset with PySpark, written to S3 under `gold/`
- same computation with DuckDB to check at least one result
- timing of DuckDB vs Spark on the same transformation, used to justify the technical choices
- screenshots: gold bucket contents, Spark and DuckDB execution traces

### Adrien

Module 2, silver cleaning (Tue 8)
- explore the bronze data and list the real data quality issues: duplicates, missing values, inconsistent formats, outliers...
- for each issue, one real example and the number of affected rows, kept in `src/silver/quality_checks.sql` or similar
- DuckDB SQL queries that build the silver layer on S3 under `silver/`
- screenshots: silver bucket contents, DuckDB execution trace

### Both

- README: one page, order fixed by the instructions. Each member writes the reproduction steps of his own module, Alexandre does the final read on Thu 10.
- evidence/: each member adds his screenshots, numbered in pipeline order (01_, 02_, ...)
- report: split later

## How we work

- One branch per module (`feat/ingestion`, `feat/silver`, `feat/gold`), then a PR into main. Nobody pushes directly to main. Merge with "Create a merge commit".
- Small, regular commits with short English messages ("Add silver dedup query"). We need at least 10 commits over several days with visible work from both of us, so each member commits on at least two or three different days.
- Set git to the email of your GitHub account, otherwise commits are not linked to the account.
- Never commit data (csv, parquet, duckdb), credentials or .env files.
- Screenshots must show the Onyxia namespace or ID and the date and time, otherwise they don't count.
- If S3 credentials expire (ExpiredToken), restart the Onyxia service.

## Schedule

| Day | Alexandre | Adrien |
|-----|-----------|--------|
| Mon 7 | dataset choice, module 1 | accept the invite, first commit |
| Tue 8 | review silver PR | module 2 |
| Wed 9 | module 3 | review gold PR, screenshots |
| Thu 10 | final README, global check | evidence, README review |
| Fri 11 | report PDF and email | report |

Adrien needs the bronze data on S3 before starting module 2. The module 1 script will be in the repo on Monday evening, he only has to run it in his own namespace.
