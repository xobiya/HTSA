from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_reviews_enriched(reviews: DataFrame, listings: DataFrame) -> DataFrame:
    """Join reviews with listing attributes (cleaning+merging start for Week 2)."""
    listing_cols = listings.select(
        "listing_id",
        "city",
        F.col("name").alias("listing_name"),
        "neighbourhood_cleansed",
        "latitude",
        "longitude",
        "property_type",
        "room_type",
        "accommodates",
        "price",
        "number_of_reviews",
        "review_scores_rating",
        "host_is_superhost",
    )
    joined = reviews.join(listing_cols, on=["listing_id", "city"], how="left")
    joined = joined.withColumn("listing_match_found", F.col("listing_name").isNotNull())
    if "review_date" in joined.columns:
        joined = joined.withColumn("review_year", F.year("review_date"))
        joined = joined.withColumn("review_month", F.month("review_date"))
    return joined


def build_listing_review_summary(reviews: DataFrame) -> DataFrame:
    """Aggregate review features per listing (for later ML/BI)."""
    group_cols = ["city", "listing_id"]
    agg = reviews.groupBy(*group_cols).agg(
        F.count("*").alias("review_count"),
        F.countDistinct("id").alias("distinct_review_count"),
        F.avg("comment_length").alias("avg_comment_length"),
        F.min("review_date").alias("first_review_date"),
        F.max("review_date").alias("last_review_date"),
        F.avg(F.when(F.col("is_english_candidate") == True, 1).otherwise(0)).alias("english_candidate_share"),
    )
    return agg


def build_neighbourhood_summary(listings: DataFrame) -> DataFrame:
    """Simple neighbourhood-level listing summary for BI start."""
    group_cols = ["city", "neighbourhood_cleansed", "room_type"]
    return listings.groupBy(*group_cols).agg(
        F.count("*").alias("listing_count"),
        F.avg("price").alias("avg_price"),
        F.expr("percentile_approx(price, 0.5)").alias("median_price"),
        F.avg("availability_365").alias("avg_availability_365"),
        F.avg("review_scores_rating").alias("avg_review_score_rating"),
        F.avg("number_of_reviews").alias("avg_number_of_reviews"),
    )
