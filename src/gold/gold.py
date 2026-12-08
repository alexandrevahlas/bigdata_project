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


races = read_silver("races").select("race_id", "year")
results = read_silver("results").join(races, "race_id")
pit_stops = read_silver("pit_stops")

print(f"silver read from {SILVER}: {results.count()} results rows, {pit_stops.count()} pit stop rows")
