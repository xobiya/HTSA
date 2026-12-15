
from pathlib import Path
from pyspark.sql import SparkSession


BASE_DIR = Path(r"C:\HTSA")
RAW_DIR = BASE_DIR / "data" / "raw"


def create_spark_session():
    """Create the Spark session for the Group F project."""

    return (
        SparkSession.builder
        .appName("GroupF-Hospitality-Tourism-Analysis")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def load_csv(spark, city, filename):
    """Load one compressed Airbnb CSV dataset."""

    file_path = RAW_DIR / city / filename

    if not file_path.exists():
        raise FileNotFoundError(f"Dataset not found: {file_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .option("escape", '"')
        .csv(str(file_path))
    )

    return df


def load_city_datasets(spark, city):
    """Load listings, calendar and reviews for a city."""

    print(f"\nLoading datasets for: {city.upper()}")

    datasets = {
        "listings": load_csv(spark, city, "listings.csv.gz"),
        "calendar": load_csv(spark, city, "calendar.csv.gz"),
        "reviews": load_csv(spark, city, "reviews.csv.gz"),
    }

    return datasets


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        for city in ["london", "new_york"]:

            datasets = load_city_datasets(spark, city)

            for name, df in datasets.items():
                print(f"{city} - {name}: {len(df.columns)} columns")
                df.printSchema()
                df.show(3, truncate=50)

    finally:
        spark.stop()
