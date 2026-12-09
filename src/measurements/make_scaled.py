"""Build the scaled copies of silver results and races used by bench.py, with DuckDB.

Copy k (0 to n-1, 0 = the original rows) shifts race_id by k * 1000000 and result_id by k * 10000000,
so the keys stay unique. Every other column is unchanged. These copies are generated, not raw data.
Writes scratch/f1_x1/ (CSV export of silver) and scratch/f1_x10/, scratch/f1_x100/ (Parquet and CSV).
Run on the Onyxia vscode-pyspark service, from the repo root: python src/measurements/make_scaled.py
"""
import os

import duckdb

ROOT = f"s3://{os.environ['KUBERNETES_NAMESPACE']}"
SCALES = [1, 10, 100]
SHIFTS = {
    "results": "CAST(s.result_id + k * 10000000 AS INTEGER) AS result_id, "
               "CAST(s.race_id + k * 1000000 AS INTEGER) AS race_id",
    "races": "CAST(s.race_id + k * 1000000 AS INTEGER) AS race_id",
}


def main():
    con = duckdb.connect()
    for scale in SCALES:
        # Scale 1 Parquet is silver itself, only its CSV export is written.
        formats = ["csv"] if scale == 1 else ["parquet", "csv"]
        counts = []
        for table, shifts in SHIFTS.items():
            con.execute(f"""
                CREATE OR REPLACE TEMP TABLE scaled AS
                SELECT s.* REPLACE ({shifts})
                FROM read_parquet('{ROOT}/silver/f1/{table}.parquet') s, range({scale}) t(k)
            """)
            for fmt in formats:
                path = f"{ROOT}/scratch/f1_x{scale}/{table}.{fmt}"
                options = "FORMAT parquet" if fmt == "parquet" else "FORMAT csv, HEADER"
                rows = con.execute(f"COPY scaled TO '{path}' ({options})").fetchone()[0]
            counts.append(f"{table} {rows} rows")
        print(f"x{scale}: {', '.join(counts)}, written as {' and '.join(formats)} to scratch/f1_x{scale}/")


if __name__ == "__main__":
    main()
