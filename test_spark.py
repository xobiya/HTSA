from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("HTSA-Setup-Test")
    .master("local[*]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

print("Spark version:", spark.version)

data = [
    (1, "Great stay", 5),
    (2, "Very clean room", 5),
    (3, "Could be better", 3)
]

df = spark.createDataFrame(
    data,
    ["review_id", "review_text", "rating"]
)

df.show(truncate=False)

print("Total rows:", df.count())

spark.stop()
