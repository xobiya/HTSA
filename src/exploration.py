
from pathlib import Path
import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, when, trim


BASE_DIR = Path(r"C:\HTSA")
RAW_DIR = BASE_DIR / "data" / "raw"
REPORT_DIR = BASE_DIR / "reports"

CITIES = ["london", "new_york"]

DATASETS = [
    "listings",
    "calendar",
    "reviews"
]

# Important columns to inspect for missing values
KEY_COLUMNS = {
    "listings": [
        "id", "name", "host_id", "latitude",
        "longitude", "room_type", "price"
    ],
    "calendar": [
        "listing_id", "date", "available", "price"
    ],
    "reviews": [
        "listing_id", "date", "comments"
    ]
}


def create_spark():
    return (
        SparkSession.builder
        .appName("GroupF-Data-Exploration")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def load_dataset(spark, city, dataset):
    path = RAW_DIR / city / f"{dataset}.csv.gz"

    if not path.exists():
        raise FileNotFoundError(f"Missing dataset: {path}")

    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("mode", "PERMISSIVE")
        .option("escape", '"')
        .csv(str(path))
    )


def inspect_missing_values(df, dataset):
    available_columns = [
        name for name in KEY_COLUMNS[dataset]
        if name in df.columns
    ]

    if not available_columns:
        return {}

    expressions = [
        spark_sum(
            when(
                col(name).isNull() | (trim(col(name)) == ""),
                1
            ).otherwise(0)
        ).alias(name)
        for name in available_columns
    ]

    result = df.agg(*expressions).first().asDict()

    return {
        name: int(value or 0)
        for name, value in result.items()
    }


def inspect_geojson(city):
    path = RAW_DIR / city / "neighbourhoods.geojson"

    if not path.exists():
        return f"GeoJSON file not found: {path}"

    try:
        with open(path, "r", encoding="utf-8") as file:
            geo_data = json.load(file)

        features = geo_data.get("features", [])

        return (
            f"GeoJSON features: {len(features)}\n"
            f"GeoJSON type: {geo_data.get('type')}\n"
        )

    except Exception as error:
        return f"GeoJSON inspection error: {error}"


def explore_city(spark, city, report):
    report.write("\n" + "=" * 65 + "\n")
    report.write(f"CITY: {city.upper()}\n")
    report.write("=" * 65 + "\n")

    for dataset in DATASETS:

        print(f"\nExploring {city} - {dataset}")

        df = load_dataset(spark, city, dataset)

        # Count records
        total_rows = df.count()

        # Record report
        report.write(f"\nDATASET: {dataset.upper()}\n")
        report.write(f"Total rows: {total_rows:,}\n")
        report.write(f"Total columns: {len(df.columns)}\n")

        report.write("\nCOLUMN NAMES:\n")
        report.write(", ".join(df.columns) + "\n")

        report.write("\nDATA TYPES:\n")
        for column_name, data_type in df.dtypes:
            report.write(f"{column_name}: {data_type}\n")

        # Missing values in important columns
        missing = inspect_missing_values(df, dataset)

        report.write("\nMISSING VALUES IN KEY COLUMNS:\n")

        for column_name, count in missing.items():
            report.write(f"{column_name}: {count:,}\n")

        # Display sample records
        print(f"\n{dataset.upper()} - {city.upper()}")
        print(f"Total records: {total_rows:,}")
        print(f"Total columns: {len(df.columns)}")

        print("\nSchema:")
        df.printSchema()

        print("\nSample records:")
        df.show(5, truncate=70)

        print("\nMissing values in key columns:")
        for column_name, count in missing.items():
            print(f"{column_name}: {count:,}")

    # Inspect geographical data
    report.write("\nNEIGHBOURHOOD DATA:\n")
    report.write(inspect_geojson(city))


def main():

    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    spark = create_spark()

    spark.sparkContext.setLogLevel("ERROR")

    report_path = REPORT_DIR / "exploration_report.txt"

    try:
        with open(
            report_path,
            "w",
            encoding="utf-8"
        ) as report:

            report.write("GROUP F - HOSPITALITY AND TOURISM ANALYSIS\n")
            report.write("DATA INGESTION AND EXPLORATION REPORT\n")

            for city in CITIES:
                explore_city(spark, city, report)

        print("\n" + "=" * 60)
        print("DATA EXPLORATION COMPLETED")
        print("=" * 60)
        print(f"Report saved to: {report_path}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
