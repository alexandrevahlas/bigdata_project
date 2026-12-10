"""Build the gold tables from the silver layer with PySpark and write them to gold/f1/.

Run on the Onyxia vscode-pyspark service, from the repo root: python src/gold/gold.py
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
SILVER = f"s3a://{BUCKET}/silver/f1/"
GOLD = f"s3a://{BUCKET}/gold/f1/"


def get_spark():
    spark = (
        SparkSession.builder
        .appName("f1-gold")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_silver(spark, name):
    return spark.read.parquet(f"{SILVER}{name}.parquet")


def write_gold(df, name):
    # One part file per table, replaced on every run.
    df.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}{name}")


def show(df, order, capped=None):
    """Print a gold table with rates rounded to 4 digits, only for display.

    capped is (column, value) when the highest value of that column means "or more", printed as "11+".
    """
    cols = []
    for c, t in df.dtypes:
        if t == "double":
            cols.append(F.round(c, 4).alias(c))
        elif capped and c == capped[0]:
            cols.append(F.when(F.col(c) == capped[1], F.lit(f"{capped[1]}+"))
                        .otherwise(F.col(c).cast("string")).alias(c))
        else:
            cols.append(F.col(c))
    df.orderBy(order).select(cols).show(200, truncate=False)


def started():
    # A grid slot is not enough: withdrawn (W) and failed to qualify (F) cars can have one too.
    return F.col("grid").isNotNull() & ~F.col("position_text").isin("W", "F")


def season_grid(results):
    classified = F.col("finish_position").isNotNull()
    pole = started() & (F.col("grid") == 1)
    # Pole wins are counted per race: shared cars in the 1950s give two rows on grid 1 or two winners.
    return (
        results.groupBy("year")
        .agg(
            F.countDistinct("race_id").alias("races"),
            F.countDistinct(F.when(pole, F.col("race_id"))).alias("races_with_pole"),
            F.countDistinct(F.when(pole & (F.col("finish_position") == 1), F.col("race_id")))
            .alias("pole_wins"),
            F.avg(F.when(started() & classified, F.col("grid") - F.col("finish_position")))
            .alias("avg_positions_gained"),
            (F.count(F.when(started() & ~classified, 1)) / F.count(F.when(started(), 1))).alias("dnf_rate"),
        )
        .select(
            F.col("year").cast("int").alias("year"),
            (F.col("year") - F.col("year") % 10).cast("int").alias("decade"),
            "races",
            "races_with_pole",
            "pole_wins",
            (F.col("pole_wins") / F.col("races_with_pole")).alias("pole_win_rate"),
            "avg_positions_gained",
            "dnf_rate",
        )
    )


def win_rate_by_grid(results):
    # grid_slot 11 stands for "11 or more", so the column stays an integer.
    # Starts and wins are counted per row: with shared cars in the 1950s a decade can have more wins than races.
    return (
        results.filter(started())
        .withColumn("decade", (F.col("year") - F.col("year") % 10).cast("int"))
        .withColumn("grid_slot", F.least(F.col("grid").cast("int"), F.lit(11)))
        .groupBy("decade", "grid_slot")
        .agg(
            F.count("*").alias("starts"),
            F.count(F.when(F.col("finish_position") == 1, 1)).alias("wins"),
        )
        .withColumn("win_rate", F.col("wins") / F.col("starts"))
    )


def pit_stop_rows(results, pit_stops):
    """One row per driver who started and was classified, 2011 onwards, with stops and pit time.

    Rows are left out in this order, and each count is printed:
    1. races where at least half of these drivers have an outlier stop, called races with many long stops,
    2. drivers with no pit stop row,
    3. drivers with an outlier stop in the other races.
    """
    base = (
        results.filter((F.col("year") >= 2011) & started() & F.col("finish_position").isNotNull())
        .join(pit_stops.select("race_id").distinct(), "race_id", "left_semi")
        .select("race_id", "driver_id", (F.col("grid") - F.col("finish_position")).alias("positions_gained"))
    )
    duplicates = base.groupBy("race_id", "driver_id").count().filter(F.col("count") > 1).count()
    if duplicates > 0:
        raise ValueError(f"{duplicates} (race_id, driver_id) pairs appear twice since 2011")

    stops = pit_stops.groupBy("race_id", "driver_id").agg(
        F.count("*").alias("n_stops"),
        F.sum("duration_ms").alias("pit_ms"),
        F.max(F.col("is_outlier").cast("int")).alias("outlier"),
    )
    rows = base.join(stops, ["race_id", "driver_id"], "left").fillna(0, ["n_stops", "outlier"])

    long_stop_races = (
        rows.groupBy("race_id")
        .agg(F.count("*").alias("drivers"), F.sum("outlier").alias("with_outlier"))
        .filter(F.col("with_outlier") * 2 >= F.col("drivers"))
        .select("race_id")
    )
    in_long_stop_races = rows.join(long_stop_races, "race_id", "left_semi")
    rest = rows.join(long_stop_races, "race_id", "left_anti")
    no_stop = rest.filter(F.col("n_stops") == 0)
    single_outlier = rest.filter((F.col("n_stops") > 0) & (F.col("outlier") == 1))
    kept = rest.filter((F.col("n_stops") > 0) & (F.col("outlier") == 0))

    print(f"pit stop rows 2011+: {rows.count()}")
    print(f"  races with many long stops left out: {long_stop_races.count()} races, {in_long_stop_races.count()} rows")
    print(f"  rows with no pit stop left out: {no_stop.count()}")
    print(f"  rows with an outlier stop left out (other races): {single_outlier.count()}")
    print(f"  rows kept: {kept.count()}")
    return kept.withColumn("pit_time_s", F.col("pit_ms") / 1000)


def pit_stops_effect(rows):
    # n_stops 4 stands for "4 or more".
    return (
        rows.withColumn("n_stops", F.least(F.col("n_stops").cast("int"), F.lit(4)))
        .groupBy("n_stops")
        .agg(
            F.count("*").alias("drivers"),
            F.avg("positions_gained").alias("avg_positions_gained"),
            F.avg("pit_time_s").alias("avg_pit_time_s"),
        )
    )


if __name__ == "__main__":
    spark = get_spark()
    races = read_silver(spark, "races").select("race_id", "year")
    results = read_silver(spark, "results").join(races, "race_id")
    pit_stops = read_silver(spark, "pit_stops")

    print(f"silver read from {SILVER}: {results.count()} results rows, {pit_stops.count()} pit stop rows")

    # Built first: it stops on duplicate (race_id, driver_id) pairs before anything is written to gold.
    kept = pit_stop_rows(results, pit_stops)

    seasons = season_grid(results)
    write_gold(seasons, "season_grid")
    print("season_grid")
    show(seasons, "year")

    by_grid = win_rate_by_grid(results)
    write_gold(by_grid, "win_rate_by_grid")
    print("win_rate_by_grid")
    show(by_grid, ["decade", "grid_slot"], capped=("grid_slot", 11))

    effect = pit_stops_effect(kept)
    write_gold(effect, "pit_stops_effect")
    print("pit_stops_effect")
    show(effect, "n_stops", capped=("n_stops", 4))

    # Written too, so verify_gold.sql can check it against DuckDB.
    corr = kept.agg(F.count("*").alias("drivers"),
                    F.corr("pit_time_s", "positions_gained").alias("corr_pit_time_gained"))
    write_gold(corr, "pit_stops_corr")
    print("correlation between total pit time and positions gained")
    show(corr, "drivers")
