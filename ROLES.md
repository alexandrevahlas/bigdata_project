# Roles

Team: VAHLAS Alexandre, GILLET Adrien. Group 8, ECE ING4 Big Data project, December 2026.

This is a record of who did what, taken from the git history and the pull requests of the repository.

## Adrien

- Silver layer, `src/silver/`: the silver skeleton and `run_silver.sh`, which runs the SQL files in order, the data quality checks of `01_quality_checks.sql`, the cleaning queries of `02_build_silver.sql` and the checks with bad cases of `03_checks.sql`.
- README Prerequisites, first version, with the tool versions.
- Evidence 03, the tool versions, taken in his namespace.
- Reviews: approved PRs #2, #3, #9 and #10, and merged PR #8.

## Alexandre

- Dataset and research question.
- Bronze ingestion, `src/ingestion/`.
- Gold layer and its verification, `src/gold/`: the gold tables in PySpark, the same tables in DuckDB and the comparison, the 2023 spot check.
- Measurements of DuckDB and Spark, and the Iceberg probe, `src/measurements/`.
- Quality fixes of PR #10, in silver and gold.
- Evidence 01, 02, 03b and 04 to 12.
- Final README and the report.
- Reviews of Adrien's PRs #5 and #6, and the merges of the other PRs.

## How we worked

- One branch per piece of work and a pull request into main, merged with "Create a merge commit". Nobody pushed directly to main.
- Each member committed under his own GitHub account.
- No data, credentials or .env files in the repository.
