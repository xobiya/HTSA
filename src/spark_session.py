import os
from pyspark.sql import SparkSession


def build_spark(app_name="GroupF-Week2-ETL"):
    """Create a local Spark session configured for this machine."""
    # Ensure Spark workers use the same Python as the driver (fixes Windows worker crashes).
    python_exe = os.environ.get("PYSPARK_PYTHON") or os.environ.get("PYSPARK_DRIVER_PYTHON")
    if not python_exe:
        python_exe = os.sys.executable
        os.environ["PYSPARK_PYTHON"] = python_exe
        os.environ["PYSPARK_DRIVER_PYTHON"] = python_exe

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
