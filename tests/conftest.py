import shutil
import tempfile

import pytest


@pytest.fixture(scope="session")
def spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    wh = tempfile.mkdtemp(prefix="fabric-wh-")
    builder = (SparkSession.builder.master("local[2]").appName("fabric-medallion-tests")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", wh)
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.default.parallelism", "2")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false"))
    s = configure_spark_with_delta_pip(builder).getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
    shutil.rmtree(wh, ignore_errors=True)


@pytest.fixture()
def fw(spark):
    """Framework namespace in a throw-away database."""
    from nbrunner import load_framework
    import uuid
    db = "t_" + uuid.uuid4().hex[:8]
    spark.sql(f"CREATE DATABASE {db}")
    ns = load_framework(spark)
    ns["DB"] = db
    yield ns
    spark.sql(f"DROP DATABASE {db} CASCADE")
