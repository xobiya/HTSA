"""Automated data-quality checks for the ETL pipeline."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def null_counts(df: DataFrame, columns):
    existing = [c for c in columns if c in df.columns]
    if not existing:
        return {}
    exprs = [
        F.sum(
            F.when(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), 1).otherwise(0)
        ).alias(c)
        for c in existing
    ]
    row = df.select(exprs).first()
    return {c: int(row[c] or 0) for c in existing}


def duplicate_count(df: DataFrame, keys):
    keys = [k for k in keys if k in df.columns]
    if not keys:
        return 0
    dup_rows = df.groupBy(*keys).count().filter(F.col("count") > 1).count()
    return int(dup_rows)


def _opt_int(row, name):
    try:
        val = row[name]
    except Exception:
        return None
    return int(val) if val is not None else None


def _opt_float(row, name):
    try:
        val = row[name]
    except Exception:
        return None
    return float(val) if val is not None else None


def listings_quality(df: DataFrame, city: str) -> dict:
    exprs = [
        F.count("*").alias("row_count"),
        F.countDistinct("listing_id").alias("distinct_listing_ids"),
        F.sum(F.when(F.col("price").isNull(), 1).otherwise(0)).alias("missing_price_count"),
        F.sum(F.when(F.coalesce(F.col("price_is_zero"), F.lit(False)) == True, 1).otherwise(0)).alias("zero_price_count"),  # noqa: E712
        F.sum(F.when(F.col("price_is_valid") == False, 1).otherwise(0)).alias("invalid_price_count"),  # noqa: E712
        F.sum(F.when(F.coalesce(F.col("price_is_outlier"), F.lit(False)) == True, 1).otherwise(0)).alias("price_outlier_count"),  # noqa: E712
        F.max("price_cap_p99").alias("price_cap_p99"),
        F.sum(F.when(F.coalesce(F.col("bedrooms_imputed"), F.lit(False)) == True, 1).otherwise(0)).alias("bedrooms_imputed_count"),  # noqa: E712
        F.sum(F.when(F.coalesce(F.col("bathrooms_imputed"), F.lit(False)) == True, 1).otherwise(0)).alias("bathrooms_imputed_count"),  # noqa: E712
        F.sum(F.when(F.col("amenity_count").isNull(), 1).otherwise(0)).alias("missing_amenities_count"),
        F.sum(F.when(F.coalesce(F.col("neighbourhood_in_geojson"), F.lit(False)) == False, 1).otherwise(0)).alias("unmatched_neighbourhood_count"),  # noqa: E712
        F.sum(F.when(F.coalesce(F.col("geo_is_valid"), F.lit(False)) == False, 1).otherwise(0)).alias("invalid_geo_count"),  # noqa: E712
    ]
    row = df.agg(*exprs).first()
    unmatched_names = []
    if "neighbourhood_in_geojson" in df.columns:
        unmatched_names = [
            r["neighbourhood_cleansed"]
            for r in df.filter(F.coalesce(F.col("neighbourhood_in_geojson"), F.lit(False)) == False)  # noqa: E712
            .select("neighbourhood_cleansed").distinct().limit(15).collect()
        ]
    checks = {
        "city": city,
        "dataset": "listings_clean",
        "row_count": _opt_int(row, "row_count"),
        "distinct_listing_ids": _opt_int(row, "distinct_listing_ids"),
        "duplicate_listing_id_groups": duplicate_count(df, ["listing_id"]),
        "missing_price_count": _opt_int(row, "missing_price_count"),
        "zero_price_count": _opt_int(row, "zero_price_count"),
        "invalid_price_count": _opt_int(row, "invalid_price_count"),
        "price_outlier_count": _opt_int(row, "price_outlier_count"),
        "price_cap_p99": _opt_float(row, "price_cap_p99"),
        "bedrooms_imputed_count": _opt_int(row, "bedrooms_imputed_count"),
        "bathrooms_imputed_count": _opt_int(row, "bathrooms_imputed_count"),
        "missing_amenities_count": _opt_int(row, "missing_amenities_count"),
        "unmatched_neighbourhood_count": _opt_int(row, "unmatched_neighbourhood_count"),
        "unmatched_neighbourhood_names": unmatched_names,
        "invalid_geo_count": _opt_int(row, "invalid_geo_count"),
        "nulls": null_counts(
            df, ["listing_id", "host_id", "neighbourhood_cleansed", "room_type", "price",
                 "latitude", "longitude", "bedrooms", "bathrooms", "amenity_count"]
        ),
    }
    return checks


def calendar_quality(df: DataFrame, city: str) -> dict:
    row = df.agg(
        F.count("*").alias("row_count"),
        F.countDistinct("listing_id").alias("distinct_listings"),
        F.min("date").alias("min_date"),
        F.max("date").alias("max_date"),
    ).first()
    checks = {
        "city": city,
        "dataset": "calendar_clean",
        "row_count": _opt_int(row, "row_count"),
        "distinct_listings": _opt_int(row, "distinct_listings"),
        "date_range": [str(row["min_date"]), str(row["max_date"])],
        "duplicate_listing_date_groups": duplicate_count(df, ["listing_id", "date"]),
        "nulls": null_counts(df, ["listing_id", "date", "available"]),
    }
    return checks


def reviews_quality(df: DataFrame, city: str) -> dict:
    exprs = [F.count("*").alias("row_count")]
    if "is_english_candidate" in df.columns:
        exprs.append(F.sum(F.when(F.col("is_english_candidate") == True, 1).otherwise(0)).alias("english_candidate_count"))  # noqa: E712
    if "is_automated_message" in df.columns:
        exprs.append(F.sum(F.when(F.col("is_automated_message") == True, 1).otherwise(0)).alias("automated_message_count"))  # noqa: E712
    row = df.agg(*exprs).first()
    checks = {
        "city": city,
        "dataset": "reviews_clean",
        "row_count": _opt_int(row, "row_count"),
        "duplicate_review_id_groups": duplicate_count(df, ["id"]),
        "english_candidate_count": _opt_int(row, "english_candidate_count"),
        "automated_message_count": _opt_int(row, "automated_message_count"),
        "nulls": null_counts(df, ["id", "listing_id", "review_date", "comments_clean"]),
    }
    return checks


def sentiment_quality(df: DataFrame, city: str) -> dict:
    exprs = [
        F.count("*").alias("row_count"),
        F.sum(F.when(F.col("sentiment_label") == "positive", 1).otherwise(0)).alias("positive_count"),
        F.sum(F.when(F.col("sentiment_label") == "neutral", 1).otherwise(0)).alias("neutral_count"),
        F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)).alias("negative_count"),
        F.sum(F.when(F.col("sentiment_compound").isNotNull(), 1).otherwise(0)).alias("scored_count"),
        F.avg("sentiment_compound").alias("avg_compound"),
    ]
    row = df.agg(*exprs).first()
    return {
        "city": city,
        "dataset": "reviews_enriched_sentiment",
        "row_count": _opt_int(row, "row_count"),
        "scored_count": _opt_int(row, "scored_count"),
        "positive_count": _opt_int(row, "positive_count"),
        "neutral_count": _opt_int(row, "neutral_count"),
        "negative_count": _opt_int(row, "negative_count"),
        "avg_compound": round(float(row["avg_compound"]), 4) if row["avg_compound"] is not None else None,
    }


def enriched_quality(df: DataFrame, city: str) -> dict:
    agg = [F.count("*").alias("row_count")]
    if "listing_match_found" in df.columns:
        agg.append(F.sum(F.when(F.col("listing_match_found") == True, 1).otherwise(0)).alias("matched_listing_rows"))  # noqa: E712
    row = df.agg(*agg).first()
    total = int(row["row_count"] or 0)
    matched = int(row["matched_listing_rows"]) if row["matched_listing_rows"] is not None else None
    checks = {
        "city": city,
        "dataset": "reviews_enriched",
        "row_count": total,
        "matched_listing_rows": matched,
        "unmatched_listing_rows": (total - matched) if matched is not None else None,
        "match_rate_pct": round((matched / total) * 100, 4) if matched is not None and total else None,
    }
    return checks


def calendar_listing_referential_quality(calendar: DataFrame, listings: DataFrame, city: str) -> dict:
    """Distinct calendar listing_ids that are missing from the listings table."""
    cal_ids = calendar.select("listing_id").distinct()
    missing = cal_ids.join(listings.select("listing_id").distinct(), on="listing_id", how="left_anti")
    missing_count = missing.count()
    return {
        "city": city,
        "dataset": "calendar_listing_referential",
        "distinct_calendar_listing_ids": cal_ids.count(),
        "missing_listing_ids": int(missing_count),
    }
