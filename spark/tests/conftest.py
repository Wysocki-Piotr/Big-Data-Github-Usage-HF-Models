"""Local Spark for the tests: no cluster, no Hive, no HDFS.

    docker compose exec spark-master python3 -m pytest /project/spark/tests
"""
import os
import sys
from pathlib import Path

import pytest

SPARK_PYTHON = Path(os.environ.get("SPARK_HOME", "/opt/spark")) / "python"
sys.path[:0] = [
    str(Path(__file__).resolve().parents[1] / "jobs"),
    str(SPARK_PYTHON),
    *map(str, SPARK_PYTHON.glob("lib/py4j-*.zip")),
]


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]").appName("tests")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.warehouse.dir", tmp_path_factory.mktemp("warehouse").as_uri())
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", 1)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
