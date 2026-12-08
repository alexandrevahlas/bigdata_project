"""Build the gold tables from the silver layer with PySpark and write them to gold/f1/.

Run on the Onyxia vscode-pyspark service, from the repo root: python src/gold/gold.py
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
SILVER = f"s3a://{BUCKET}/silver/f1/"
GOLD = f"s3a://{BUCKET}/gold/f1/"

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


def read_silver(name):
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


def season_grid(results):
    started = F.col("grid").isNotNull()
    classified = F.col("finish_position").isNotNull()
    # Pole wins are counted per race: shared cars in the 1950s give two rows on grid 1 or two winners.
    return (
        results.groupBy("year")
        .agg(
            F.countDistinct("race_id").alias("races"),
            F.countDistinct(F.when(F.col("grid") == 1, F.col("race_id"))).alias("races_with_pole"),
            F.countDistinct(F.when((F.col("grid") == 1) & (F.col("finish_position") == 1),
                                   F.col("race_id"))).alias("pole_wins"),
            F.avg(F.when(started & classified, F.col("grid") - F.col("finish_position")))
            .alias("avg_positions_gained"),
            (F.count(F.when(started & ~classified, 1)) / F.count(F.when(started, 1))).alias("dnf_rate"),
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
    return (
        results.filter(F.col("grid").isNotNull())
        .withColumn("decade", (F.col("year") - F.col("year") % 10).cast("int"))
        .withColumn("grid_slot", F.least(F.col("grid").cast("int"), F.lit(11)))
        .groupBy("decade", "grid_slot")
        .agg(
            F.count("*").alias("starts"),
            F.count(F.when(F.col("finish_position") == 1, 1)).alias("wins"),
        )
        .withColumn("win_rate", F.col("wins") / F.col("starts"))
    )


races = read_silver("races").select("race_id", "year")
results = read_silver("results").join(races, "race_id")
pit_stops = read_silver("pit_stops")

print(f"silver read from {SILVER}: {results.count()} results rows, {pit_stops.count()} pit stop rows")

seasons = season_grid(results)
write_gold(seasons, "season_grid")
print("season_grid")
show(seasons, "year")

by_grid = win_rate_by_grid(results)
write_gold(by_grid, "win_rate_by_grid")
print("win_rate_by_grid")
show(by_grid, ["decade", "grid_slot"], capped=("grid_slot", 11))
