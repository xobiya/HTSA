"""Joins, aggregations and curated zone tables (Week 2/3 ETL)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config import CITY_CENTERS


def build_reviews_enriched(reviews: DataFrame, listings: DataFrame) -> DataFrame:
    """Join scored reviews with listing attributes."""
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
        "price_capped",
        "number_of_reviews",
        "review_scores_rating",
        "host_is_superhost",
    )
    joined = reviews.join(F.broadcast(listing_cols), on=["listing_id", "city"], how="left")
    joined = joined.withColumn("listing_match_found", F.col("listing_name").isNotNull())
    joined = joined.withColumn("review_year", F.year("review_date"))
    joined = joined.withColumn("review_month", F.month("review_date"))
    # drop redundant / personal columns from curated table
    for c in ["reviewer_id", "comments_raw", "date"]:
        if c in joined.columns:
            joined = joined.drop(c)
    return joined


def build_listing_review_summary(reviews: DataFrame, recent_cutoff=None) -> DataFrame:
    """Per-listing review aggregation including sentiment features."""
    eligible = (
        (F.col("is_english_candidate") == True)  # noqa: E712
        & (~F.coalesce(F.col("is_automated_message"), F.lit(False)))
        & F.col("sentiment_compound").isNotNull()
    )
    aggs = [
        F.count("*").alias("review_count_total"),
        F.sum(F.when(eligible, 1).otherwise(0)).alias("review_count_english"),
        F.avg("comment_length").alias("avg_comment_length"),
        F.min("review_date").alias("first_review_date"),
        F.max("review_date").alias("last_review_date"),
        F.avg(F.when(F.col("is_english_candidate") == True, 1.0).otherwise(0.0)).alias("english_share"),
        F.avg(F.when(eligible, F.col("sentiment_compound"))).alias("avg_sentiment"),
        F.sum(F.when(eligible, F.col("sentiment_compound"))).alias("sentiment_sum"),
        F.avg(F.when(eligible, F.when(F.col("sentiment_label") == "negative", 1.0).otherwise(0.0))).alias("share_negative"),
        F.avg(F.when(eligible, F.when(F.col("sentiment_label") == "positive", 1.0).otherwise(0.0))).alias("share_positive"),
        F.avg(F.when(eligible, F.when(F.col("sentiment_label") == "neutral", 1.0).otherwise(0.0))).alias("share_neutral"),
    ]
    if recent_cutoff is not None:
        recent_flag = eligible & (F.col("review_date") >= F.lit(recent_cutoff))
        aggs.extend([
            F.sum(F.when(recent_flag, 1).otherwise(0)).alias("recent_review_count"),
            F.avg(F.when(recent_flag, F.col("sentiment_compound"))).alias("recent_avg_sentiment"),
        ])
    return reviews.groupBy("city", "listing_id").agg(*aggs)


def build_calendar_availability_summary(calendar: DataFrame) -> DataFrame:
    """Per-listing calendar availability / occupancy proxy summary."""
    agg = calendar.groupBy("city", "listing_id").agg(
        F.count("*").alias("calendar_days"),
        F.sum(F.when(F.col("available") == True, 1).otherwise(0)).alias("available_days"),  # noqa: E712
        F.sum(F.when(F.col("available") == False, 1).otherwise(0)).alias("unavailable_days"),  # noqa: E712
        F.min("date").alias("first_calendar_date"),
        F.max("date").alias("last_calendar_date"),
    )
    agg = agg.withColumn("availability_rate", (F.col("available_days") / F.col("calendar_days")).cast("double"))
    agg = agg.withColumn("occupancy_proxy", (F.col("unavailable_days") / F.col("calendar_days")).cast("double"))
    agg = agg.withColumn("is_active_listing", F.col("available_days") > 0)
    return agg


def build_calendar_month_occupancy(calendar: DataFrame, listing_dims: DataFrame) -> DataFrame:
    """Monthly occupancy proxy by city / neighbourhood / room type."""
    dims = listing_dims.select(
        "city", "listing_id", "neighbourhood_cleansed", "room_type",
    )
    cal = calendar.withColumn("year", F.year("date")).withColumn("month", F.month("date"))
    joined = cal.join(F.broadcast(dims), on=["city", "listing_id"], how="left")
    joined = joined.withColumn(
        "neighbourhood_cleansed", F.coalesce(F.col("neighbourhood_cleansed"), F.lit("Unknown"))
    ).withColumn("room_type", F.coalesce(F.col("room_type"), F.lit("Unknown")))
    agg = joined.groupBy("city", "neighbourhood_cleansed", "room_type", "year", "month").agg(
        F.count("*").alias("calendar_days"),
        F.sum(F.when(F.col("available") == True, 1).otherwise(0)).alias("available_days"),  # noqa: E712
        F.sum(F.when(F.col("available") == False, 1).otherwise(0)).alias("unavailable_days"),  # noqa: E712
        F.countDistinct(
            F.when(F.col("available") == True, F.col("listing_id"))  # noqa: E712
        ).alias("active_listings_with_calendar"),
        F.countDistinct("listing_id").alias("listings_in_calendar"),
    )
    agg = agg.withColumn(
        "occupancy_proxy", (F.col("unavailable_days") / F.col("calendar_days")).cast("double")
    ).withColumn(
        "availability_rate", (F.col("available_days") / F.col("calendar_days")).cast("double")
    )
    return agg


def build_price_context(listing_master: DataFrame) -> DataFrame:
    """Per city/neighbourhood/room type price context for monthly tables."""
    return listing_master.groupBy("city", "neighbourhood_cleansed", "room_type").agg(
        F.count("*").alias("listing_count"),
        F.sum(F.when(F.col("price_is_valid") == True, 1).otherwise(0)).alias("priced_listing_count"),  # noqa: E712
        F.expr("percentile_approx(CASE WHEN price_is_valid THEN price_capped END, 0.5)").alias("median_price"),
        F.avg(F.when(F.col("price_is_valid") == True, F.col("price_capped"))).alias("avg_price"),  # noqa: E712
        F.avg("review_scores_rating").alias("avg_rating"),
        F.avg("availability_365").alias("avg_availability_365"),
    )


def build_listing_master(
    listings: DataFrame,
    calendar_summary: DataFrame,
    review_summary: DataFrame,
    city: str,
) -> DataFrame:
    """One-row-per-listing curated master table."""
    drop_text_cols = [
        "id", "name", "description", "neighborhood_overview", "amenities",
        "price_cap_p99", "price_is_zero", "price_is_outlier",
    ]
    base = listings.drop(*[c for c in drop_text_cols if c in listings.columns])

    cal = calendar_summary.drop("city")
    rev = review_summary.drop("city")

    out = base.join(cal, on="listing_id", how="left").join(rev, on="listing_id", how="left")

    for c, default in [
        ("review_count_total", 0),
        ("review_count_english", 0),
        ("recent_review_count", 0),
    ]:
        if c in out.columns:
            out = out.withColumn(c, F.coalesce(F.col(c), F.lit(default)))

    # distance to city centre (haversine, km)
    center_lat, center_lon = CITY_CENTERS[city]
    lat1 = F.radians(F.lit(center_lat))
    lon1 = F.radians(F.lit(center_lon))
    lat2 = F.radians(F.col("latitude"))
    lon2 = F.radians(F.col("longitude"))
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = F.pow(F.sin(dlat / 2), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlon / 2), 2)
    dist = 2 * 6371.0 * F.asin(F.sqrt(F.least(a, F.lit(1.0))))
    out = out.withColumn(
        "distance_to_center_km",
        F.when(F.col("geo_is_valid") == True, dist).otherwise(F.lit(None).cast("double")),  # noqa: E712
    )
    out = out.withColumn(
        "is_active_listing",
        F.when(F.col("calendar_days").isNull(), F.lit(None).cast("boolean")).otherwise(F.col("available_days") > 0),
    )
    return out


def build_neighbourhood_summary(listing_master: DataFrame) -> DataFrame:
    """Neighbourhood x room type BI summary."""
    agg = listing_master.groupBy("city", "neighbourhood_cleansed", "room_type").agg(
        F.count("*").alias("listing_count"),
        F.sum(F.when(F.col("is_active_listing") == True, 1).otherwise(0)).alias("active_listing_count"),  # noqa: E712
        F.sum(F.when(F.col("price_is_valid") == True, 1).otherwise(0)).alias("priced_listing_count"),  # noqa: E712
        F.expr("percentile_approx(CASE WHEN price_is_valid THEN price_capped END, 0.5)").alias("median_price"),
        F.avg(F.when(F.col("price_is_valid") == True, F.col("price_capped"))).alias("avg_price"),  # noqa: E712
        F.avg("availability_365").alias("avg_availability_365"),
        F.avg("calendar_days").alias("avg_calendar_days"),
        F.avg("occupancy_proxy").alias("avg_occupancy_proxy"),
        F.avg("review_scores_rating").alias("avg_rating"),
        F.avg("number_of_reviews").alias("avg_review_count"),
        F.avg("review_count_english").alias("avg_english_review_count"),
        F.avg("avg_sentiment").alias("avg_sentiment"),
        F.avg("share_negative").alias("avg_share_negative"),
        F.avg("amenity_count").alias("avg_amenity_count"),
        F.avg("distance_to_center_km").alias("avg_distance_to_center_km"),
    )
    return agg


def build_neighbourhood_month_review(reviews_enriched: DataFrame) -> DataFrame:
    """Monthly review volume and sentiment by neighbourhood / room type."""
    scored = reviews_enriched.filter(
        (F.coalesce(F.col("is_english_candidate"), F.lit(False)) == True)  # noqa: E712
        & (~F.coalesce(F.col("is_automated_message"), F.lit(False)))
        & F.col("sentiment_compound").isNotNull()
    )
    scored = scored.withColumn("year", F.col("review_year")).withColumn("month", F.col("review_month"))
    agg = scored.groupBy("city", "neighbourhood_cleansed", "room_type", "year", "month").agg(
        F.count("*").alias("review_count"),
        F.avg("sentiment_compound").alias("avg_sentiment"),
        F.sum("sentiment_compound").alias("sentiment_sum"),
        F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)).alias("negative_review_count"),
        F.sum(F.when(F.col("sentiment_label") == "positive", 1).otherwise(0)).alias("positive_review_count"),
        F.sum(F.when(F.col("sentiment_label") == "neutral", 1).otherwise(0)).alias("neutral_review_count"),
    )
    agg = agg.withColumn(
        "share_negative",
        F.when(F.col("review_count") > 0, F.col("negative_review_count") / F.col("review_count")).otherwise(F.lit(None)),
    )
    return agg


def build_neighbourhood_month_summary(
    occupancy: DataFrame,
    reviews_month: DataFrame,
    price_ctx: DataFrame,
) -> DataFrame:
    """Curated neighbourhood-month table joining occupancy, reviews and price context."""
    keys = ["city", "neighbourhood_cleansed", "room_type", "year", "month"]
    out = occupancy.join(reviews_month, on=keys, how="left")
    out = out.join(
        price_ctx.select("city", "neighbourhood_cleansed", "room_type", "listing_count",
                         "priced_listing_count", "median_price", "avg_price",
                         "avg_rating", "avg_availability_365"),
        on=["city", "neighbourhood_cleansed", "room_type"],
        how="left",
    )
    for c in ["review_count", "negative_review_count", "positive_review_count", "neutral_review_count", "sentiment_sum"]:
        out = out.withColumn(c, F.coalesce(F.col(c), F.lit(0)))
    out = out.withColumn(
        "share_negative",
        F.when(F.col("review_count") > 0, F.col("negative_review_count") / F.col("review_count")).otherwise(F.lit(None)),
    )
    return out
