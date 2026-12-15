from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T


def _has_cols(df: DataFrame, cols):
    return [c for c in cols if c in df.columns]


def clean_price_column(df: DataFrame, column: str) -> DataFrame:
    """Parse price strings like '$1,234.00' into double."""
    if column not in df.columns:
        return df
    cleaned = F.regexp_replace(F.col(column).cast("string"), r"[\$,]", "")
    cleaned = F.when(F.trim(cleaned) == "", None).otherwise(cleaned)
    return df.withColumn(column, cleaned.cast("double"))


def clean_boolean_column(df: DataFrame, column: str) -> DataFrame:
    """Convert t/f strings to boolean."""
    if column not in df.columns:
        return df
    value = F.lower(F.trim(F.col(column).cast("string")))
    return df.withColumn(
        column,
        F.when(value == "t", F.lit(True))
        .when(value == "f", F.lit(False))
        .otherwise(F.lit(None).cast("boolean")),
    )


def clean_integer_column(df: DataFrame, column: str) -> DataFrame:
    if column not in df.columns:
        return df
    cleaned = F.regexp_replace(F.col(column).cast("string"), r"[,\s]", "")
    cleaned = F.when(F.trim(cleaned) == "", None).otherwise(cleaned)
    return df.withColumn(column, cleaned.cast("int"))


def clean_double_column(df: DataFrame, column: str) -> DataFrame:
    if column not in df.columns:
        return df
    cleaned = F.when(F.trim(F.col(column).cast("string")) == "", None).otherwise(F.col(column))
    return df.withColumn(column, cleaned.cast("double"))


def clean_listings(df: DataFrame, city: str) -> DataFrame:
    """Clean raw listings data (Week 2: type casting, basic normalization, dedupe)."""
    out = df
    # standardize key columns
    if "id" in out.columns:
        out = out.withColumn("listing_id", F.col("id").cast("long"))
    elif "listing_id" in out.columns:
        out = out.withColumn("listing_id", F.col("listing_id").cast("long"))

    # types
    out = clean_price_column(out, "price")
    out = clean_boolean_column(out, "host_is_superhost")
    out = clean_boolean_column(out, "host_identity_verified")
    for c in ["accommodates", "bedrooms", "minimum_nights", "maximum_nights", "availability_365", "number_of_reviews"]:
        out = clean_integer_column(out, c)
    for c in ["bathrooms", "latitude", "longitude", "review_scores_rating", "review_scores_accuracy",
              "review_scores_cleanliness", "review_scores_checkin", "review_scores_communication",
              "review_scores_location", "review_scores_value"]:
        out = clean_double_column(out, c)

    # trim text fields
    for c in ["name", "description", "neighborhood_overview", "neighbourhood_cleansed", "property_type", "room_type", "amenities"]:
        if c in out.columns:
            out = out.withColumn(c, F.trim(F.col(c).cast("string")))

    # basic validity flags / filters
    if "price" in out.columns:
        out = out.withColumn("price_is_valid", (F.col("price").isNotNull()) & (F.col("price") > 0) & (F.col("price") <= 10000))
    if "latitude" in out.columns and "longitude" in out.columns:
        out = out.withColumn(
            "geo_is_valid",
            F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180),
        )

    # dedupe by listing_id
    if "listing_id" in out.columns:
        out = out.dropDuplicates(["listing_id"])

    out = out.withColumn("city", F.lit(city.lower()))
    out = out.withColumn("ingested_at", F.current_timestamp())
    return out


def clean_calendar(df: DataFrame, city: str) -> DataFrame:
    """Clean raw calendar data."""
    out = df
    if "listing_id" in out.columns:
        out = out.withColumn("listing_id", F.col("listing_id").cast("long"))
    if "date" in out.columns:
        out = out.withColumn("date", F.to_date(F.col("date")))
    out = clean_boolean_column(out, "available")
    for c in ["minimum_nights", "maximum_nights"]:
        out = clean_integer_column(out, c)

    # remove invalid rows
    if "listing_id" in out.columns:
        out = out.filter(F.col("listing_id").isNotNull())
    if "date" in out.columns:
        out = out.filter(F.col("date").isNotNull())

    out = out.dropDuplicates(["listing_id", "date"]) if _has_cols(out, ["listing_id", "date"]) == ["listing_id", "date"] else out
    out = out.withColumn("city", F.lit(city.lower()))
    return out


def clean_reviews(df: DataFrame, city: str) -> DataFrame:
    """Clean raw reviews data (Week 2: type casting, dedupe, basic text cleaning)."""
    out = df
    for c in ["listing_id", "id", "reviewer_id"]:
        if c in out.columns:
            out = out.withColumn(c, F.col(c).cast("long"))
    if "date" in out.columns:
        out = out.withColumn("review_date", F.to_date(F.col("date")))
    if "comments" in out.columns:
        out = out.withColumn("comments_raw", F.col("comments").cast("string"))
        # basic text cleanup: remove HTML tags, normalize whitespace
        cleaned = F.regexp_replace(F.col("comments_raw"), r"<[^>]+>", " ")
        cleaned = F.regexp_replace(cleaned, r"[\r\n\t]+", " ")
        cleaned = F.regexp_replace(cleaned, r"\s+", " ")
        cleaned = F.trim(cleaned)
        out = out.withColumn("comments_clean", cleaned)
        out = out.withColumn("comment_length", F.length(F.col("comments_clean")))
        # simple English-candidate heuristic (transparent; full lang detection is a next step)
        ascii_chars = F.length(F.regexp_replace(F.col("comments_clean"), r"[^\x00-\x7F]", ""))
        total_chars = F.greatest(F.length(F.col("comments_clean")), F.lit(1))
        out = out.withColumn("ascii_ratio", (ascii_chars / total_chars).cast("double"))
        out = out.withColumn(
            "is_english_candidate",
            (F.col("comment_length") >= 10) & (F.col("ascii_ratio") >= 0.7),
        )

    # remove rows without core identifiers or empty comments
    if "listing_id" in out.columns:
        out = out.filter(F.col("listing_id").isNotNull())
    if "id" in out.columns:
        out = out.filter(F.col("id").isNotNull())
    if "comments_clean" in out.columns:
        out = out.filter(F.col("comments_clean").isNotNull() & (F.length(F.col("comments_clean")) > 0))

    # dedupe by review id
    if "id" in out.columns:
        out = out.dropDuplicates(["id"])

    out = out.withColumn("city", F.lit(city.lower()))
    return out
