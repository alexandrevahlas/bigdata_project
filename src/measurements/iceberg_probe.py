"""Check if Spark on this service can use Iceberg: list the Iceberg Spark runtimes on Maven Central,
load the newest one and create one table in a Hadoop catalog under scratch/iceberg/probe/, deleted at the end.
Exits 1 if the table cannot be created.
Run on the Onyxia vscode-pyspark service, from the repo root: python src/measurements/iceberg_probe.py
"""
import os
import re
import subprocess
import sys
import time
import urllib.request

import pyspark
from py4j.protocol import Py4JJavaError

# src/gold is not a package: its folder is added to the path to reuse the Spark session of gold.py.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "gold"))
import gold  # noqa: E402

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
PROBE = "scratch/iceberg/probe"
MAVEN = "https://repo1.maven.org/maven2/org/apache/iceberg"


def get(url):
    with urllib.request.urlopen(url, timeout=30) as response:
        return response.read().decode()


def runtimes():
    """Latest release of each iceberg-spark-runtime for Scala 2.13, by Spark version, oldest first."""
    versions = set(re.findall(r"iceberg-spark-runtime-(\d+\.\d+)_2\.13/", get(MAVEN + "/")))
    found = {}
    for v in sorted(versions, key=lambda v: tuple(int(x) for x in v.split("."))):
        metadata = get(f"{MAVEN}/iceberg-spark-runtime-{v}_2.13/maven-metadata.xml")
        found[v] = re.search(r"<release>([^<]+)</release>", metadata).group(1)
    return found


def main():
    print(time.strftime("%a %b %d %H:%M:%S UTC %Y", time.gmtime()))
    print(BUCKET)
    print(f"pyspark {pyspark.__version__}")

    found = runtimes()
    print("iceberg-spark-runtime on Maven Central, Scala 2.13, latest release by Spark version:")
    for v, release in found.items():
        print(f"  Spark {v}: {release}")
    ours = ".".join(pyspark.__version__.split(".")[:2])
    print(f"runtime for Spark {ours}: {'yes' if ours in found else 'none'}")

    newest = list(found)[-1]
    package = f"org.apache.iceberg:iceberg-spark-runtime-{newest}_2.13:{found[newest]}"
    print(f"trying the newest: {package}")
    # Set before the session starts, so get_spark() of gold.py is reused unchanged.
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        f"--packages {package} "
        "--conf spark.sql.catalog.probe=org.apache.iceberg.spark.SparkCatalog "
        "--conf spark.sql.catalog.probe.type=hadoop "
        f"--conf spark.sql.catalog.probe.warehouse=s3a://{BUCKET}/{PROBE} "
        "--conf spark.ui.showConsoleProgress=false pyspark-shell"
    )
    spark = gold.get_spark()
    jars = spark.sparkContext.getConf().get("spark.jars", "").split(",")
    print("loaded:", ", ".join(os.path.basename(j) for j in jars if "iceberg" in j))

    ok = False
    step = "CREATE TABLE"
    try:
        spark.sql("CREATE TABLE probe.db.t (id INT) USING iceberg")
        step = "INSERT"
        spark.sql("INSERT INTO probe.db.t VALUES (1)")
        step = "read back"
        print(f"read back: {spark.table('probe.db.t').count()} row")
        step = "DROP TABLE"
        spark.sql("DROP TABLE probe.db.t PURGE")
        print("Iceberg works on this service")
        ok = True
    except Py4JJavaError as e:
        error = e.java_exception
        first_line = str(error.getMessage()).splitlines()[0]
        print(f"Iceberg probe failed at {step}: {error.getClass().getName()}: {first_line}")
    finally:
        spark.stop()
        subprocess.run(["aws", "s3", "rm", "--profile", "default", "--recursive", "--quiet",
                        f"s3://{BUCKET}/{PROBE}/"], check=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
