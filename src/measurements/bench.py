"""Time DuckDB against Spark on season_grid and win_rate_by_grid, from Parquet and CSV, at x1, x10 and x100.

Needs the scaled copies of make_scaled.py. Prints one results table and writes
measurements/f1/timings.csv and measurements/f1/sizes.csv.
Run on the Onyxia vscode-pyspark service, from the repo root: python src/measurements/bench.py
"""
import os
import statistics
import subprocess
import sys
import time

import duckdb
import pyspark

# src/gold is not a package: its folder is added to the path to reuse the Spark code of gold.py.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "gold"))
import gold  # noqa: E402

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
ROOT = f"s3://{BUCKET}"
SPARK_ROOT = f"s3a://{BUCKET}"
ENGINES = ["duckdb", "spark"]
FORMATS = ["parquet", "csv"]
SCALES = [1, 10, 100]
RUNS = 5
TOLERANCE = 1e-9  # same as verify_gold.sql

# At scale n the counts must be n times larger and the rates must not change.
TABLES = {
    "season_grid": {"key": ["year", "decade"], "counts": ["races", "races_with_pole", "pole_wins"],
                    "rates": ["pole_win_rate", "avg_positions_gained", "dnf_rate"]},
    "win_rate_by_grid": {"key": ["decade", "grid_slot"], "counts": ["starts", "wins"], "rates": ["win_rate"]},
}

# The DuckDB side keeps its own copy of the two gold queries, checked against the gold files before timing.
JOINED = """
WITH res AS (
    SELECT r.race_id, r.grid, r.finish_position, ra.year,
           r.grid IS NOT NULL AND r.position_text NOT IN ('W', 'F') AS started
    FROM {results} r JOIN {races} ra ON ra.race_id = r.race_id
)"""

SEASON_GRID_SQL = JOINED + """,
per_season AS (
    SELECT year,
           count(DISTINCT race_id) AS races,
           count(DISTINCT race_id) FILTER (WHERE started AND grid = 1) AS races_with_pole,
           count(DISTINCT race_id) FILTER (WHERE started AND grid = 1 AND finish_position = 1) AS pole_wins,
           avg(grid - finish_position) FILTER (WHERE started) AS avg_positions_gained,
           count(*) FILTER (WHERE started AND finish_position IS NULL)
               / count(*) FILTER (WHERE started) AS dnf_rate
    FROM res GROUP BY year
)
SELECT year, year - year % 10 AS decade, races, races_with_pole, pole_wins,
       pole_wins / races_with_pole AS pole_win_rate, avg_positions_gained, dnf_rate
FROM per_season"""

WIN_RATE_BY_GRID_SQL = JOINED + """
SELECT year - year % 10 AS decade, least(grid, 11) AS grid_slot, count(*) AS starts,
       count(*) FILTER (WHERE finish_position = 1) AS wins,
       count(*) FILTER (WHERE finish_position = 1) / count(*) AS win_rate
FROM res WHERE started GROUP BY ALL"""


def path(table, fmt, scale):
    # Scale 1 Parquet is silver itself.
    if fmt == "parquet" and scale == 1:
        return f"silver/f1/{table}.parquet"
    return f"scratch/f1_x{scale}/{table}.{fmt}"


def duckdb_source(columns, table, fmt, scale):
    if fmt == "parquet":
        return f"read_parquet('{ROOT}/{path(table, fmt, scale)}')"
    # CSV types are given, the same as silver Parquet, so there is no type detection.
    types = ", ".join(f"'{name}': '{type_}'" for name, type_ in columns[table])
    return f"read_csv('{ROOT}/{path(table, fmt, scale)}', header = true, auto_detect = false, columns = {{{types}}})"


def fetch(con, sql):
    cur = con.execute(sql)
    names = [d[0] for d in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def run_duckdb(con, columns, fmt, scale):
    sources = {t: duckdb_source(columns, t, fmt, scale) for t in ["results", "races"]}
    return {"season_grid": fetch(con, SEASON_GRID_SQL.format(**sources)),
            "win_rate_by_grid": fetch(con, WIN_RATE_BY_GRID_SQL.format(**sources))}


def spark_read(spark, columns, table, fmt, scale):
    p = f"{SPARK_ROOT}/{path(table, fmt, scale)}"
    if fmt == "parquet":
        return spark.read.parquet(p)
    schema = ", ".join(f"{name} {'STRING' if type_ == 'VARCHAR' else type_}" for name, type_ in columns[table])
    return spark.read.schema(schema).csv(p, header=True)


def run_spark(spark, columns, fmt, scale):
    # Nothing is cached: each collect reads the files again, like each DuckDB query.
    races = spark_read(spark, columns, "races", fmt, scale).select("race_id", "year")
    results = spark_read(spark, columns, "results", fmt, scale).join(races, "race_id")
    return {"season_grid": [r.asDict() for r in gold.season_grid(results).collect()],
            "win_rate_by_grid": [r.asDict() for r in gold.win_rate_by_grid(results).collect()]}


def differences(base, other, n):
    """List what is wrong in other, which should be base with every count n times larger."""
    problems = []
    for table, cols in TABLES.items():
        b = {tuple(r[c] for c in cols["key"]): r for r in base[table]}
        o = {tuple(r[c] for c in cols["key"]): r for r in other[table]}
        if len(b) != len(base[table]):
            problems.append(f"{table}: duplicate keys in the base")
        if len(o) != len(other[table]):
            problems.append(f"{table}: duplicate keys")
        if b.keys() != o.keys():
            problems.append(f"{table}: {len(b.keys() ^ o.keys())} keys on one side only")
        for k in sorted(b.keys() & o.keys()):
            for c in cols["counts"]:
                if o[k][c] != b[k][c] * n:
                    problems.append(f"{table} {k} {c}: {o[k][c]} instead of {b[k][c] * n}")
            for c in cols["rates"]:
                x, y = b[k][c], o[k][c]
                if (x is None) != (y is None) or (x is not None and abs(x - y) > TOLERANCE):
                    problems.append(f"{table} {k} {c}: {y} instead of {x}")
    return problems


def stop_if(problems, message):
    if problems:
        sys.exit(f"\nError: {message}: {len(problems)} differences, first ones: {problems[:3]}")


def changed_copies(base):
    """Copies of the x1 result with one value changed by hand, which the check must catch."""
    count_changed = {t: [dict(r) for r in rows] for t, rows in base.items()}
    next(r for r in count_changed["season_grid"] if r["year"] == 2023)["pole_wins"] += 1
    rate_changed = {t: [dict(r) for r in rows] for t, rows in base.items()}
    rate_changed["win_rate_by_grid"][0]["win_rate"] += 1e-6
    return {"pole_wins 2023 + 1": count_changed, "one win_rate + 1e-6": rate_changed}


def s3_sizes():
    """Object sizes in bytes of silver/f1/ and scratch/, by key, from aws s3 ls."""
    sizes = {}
    for prefix in ["silver/f1/", "scratch/"]:
        out = subprocess.run(["aws", "s3", "ls", "--profile", "default", "--recursive", f"{ROOT}/{prefix}"],
                             capture_output=True, text=True, check=True).stdout
        for line in out.splitlines():
            _, _, size, key = line.split()
            sizes[key] = int(size)
    return sizes


def write_csv(con, name, header, rows):
    con.execute(f"CREATE OR REPLACE TEMP TABLE out ({header})")
    con.executemany(f"INSERT INTO out VALUES ({', '.join(['?'] * len(rows[0]))})", rows)
    con.execute(f"COPY out TO '{ROOT}/measurements/f1/{name}' (FORMAT csv, HEADER)")


def main():
    con = duckdb.connect()
    # Without this DuckDB keeps the files in memory after the warm-up, while Spark reads S3 on every run.
    con.execute("SET enable_external_file_cache = false")
    start = time.perf_counter()
    spark = gold.get_spark()
    spark_start = time.perf_counter() - start

    threads, memory, cache = con.execute("SELECT current_setting('threads'), current_setting('memory_limit'), "
                                         "current_setting('enable_external_file_cache')").fetchone()
    parallelism = spark.sparkContext.defaultParallelism
    print(f"duckdb {duckdb.__version__}: threads {threads}, memory_limit {memory}, external file cache {cache}")
    print(f"pyspark {pyspark.__version__}: defaultParallelism {parallelism}, session start {spark_start:.2f} s "
          "(not in the timings)")
    if threads != parallelism:
        print("DuckDB and Spark do not use the same number of CPUs")

    columns = {}
    for table in ["results", "races"]:
        described = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ROOT}/silver/f1/{table}.parquet')").fetchall()
        columns[table] = [(c[0], c[1]) for c in described]

    base = run_duckdb(con, columns, "parquet", 1)
    gold_files = {t: fetch(con, f"SELECT * FROM read_parquet('{ROOT}/gold/f1/{t}/*.parquet')") for t in TABLES}
    stop_if(differences(gold_files, base, 1), "the DuckDB x1 result does not match the gold files")
    print("check: DuckDB x1 result = gold files, 0 differences")
    copies = changed_copies(base)
    for name, changed in copies.items():
        if not differences(base, changed, 1):
            sys.exit(f"Error: the check does not catch the changed copy '{name}'")
    # The gold files are on the base side of the gold check, so a duplicated gold row must be caught there too.
    doubled = dict(base)
    doubled["season_grid"] = base["season_grid"] + base["season_grid"][:1]
    if not differences(doubled, base, 1):
        sys.exit("Error: the check does not catch a duplicated gold row")
    print(f"check: the {len(copies)} changed copies and a duplicated gold row are caught")

    sizes = s3_sizes()
    size_rows = []
    for table in ["results", "races"]:
        for scale in SCALES:
            for fmt in FORMATS:
                if path(table, fmt, scale) not in sizes:
                    sys.exit(f"Error: {path(table, fmt, scale)} not found, run make_scaled.py first")
                size_rows.append((table, scale, fmt, sizes[path(table, fmt, scale)]))
    input_rows = {(fmt, scale): con.execute(f"SELECT count(*) FROM {duckdb_source(columns, 'results', fmt, scale)}")
                  .fetchone()[0] for fmt in FORMATS for scale in SCALES}

    runners = {"duckdb": lambda fmt, scale: run_duckdb(con, columns, fmt, scale),
               "spark": lambda fmt, scale: run_spark(spark, columns, fmt, scale)}
    timings = []
    for engine in ENGINES:
        print(f"running {engine}:", end="", flush=True)
        for fmt in FORMATS:
            for scale in SCALES:
                print(f" {fmt} x{scale}", end="", flush=True)
                # Warm-up run, not timed: its result is checked against the DuckDB x1 result.
                stop_if(differences(base, runners[engine](fmt, scale), scale),
                        f"{engine} {fmt} x{scale} does not match the x1 result")
                times = []
                for _ in range(RUNS):
                    start = time.perf_counter()
                    runners[engine](fmt, scale)
                    times.append(time.perf_counter() - start)
                timings.append((engine, fmt, scale, input_rows[(fmt, scale)],
                                round(statistics.median(times), 4), round(min(times), 4), round(max(times), 4)))
        print()
    print(f"check: all {len(timings)} results match the DuckDB x1 result (counts x n, rates within {TOLERANCE})")

    print(f"\n{'engine':<7} {'format':<8} {'scale':>5} {'input_rows':>11} {'size_MB':>8} "
          f"{'median_s':>9} {'min_s':>8} {'max_s':>8}")
    for engine, fmt, scale, rows, median, low, high in timings:
        mb = sum(s[3] for s in size_rows if s[1] == scale and s[2] == fmt) / 1e6
        print(f"{engine:<7} {fmt:<8} {scale:>5} {rows:>11} {mb:>8.2f} {median:>9.3f} {low:>8.3f} {high:>8.3f}")
    print("size_MB: results and races files on S3, median, min and max of 5 timed runs after 1 warm-up run")

    write_csv(con, "timings.csv", "engine VARCHAR, format VARCHAR, scale INTEGER, input_rows BIGINT, "
              "median_s DOUBLE, min_s DOUBLE, max_s DOUBLE", timings)
    write_csv(con, "sizes.csv", "table_name VARCHAR, scale INTEGER, format VARCHAR, bytes BIGINT", size_rows)
    print(f"written: {ROOT}/measurements/f1/timings.csv and sizes.csv")


if __name__ == "__main__":
    main()
