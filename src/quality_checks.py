from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def null_counts(df: DataFrame, columns):
    existing = [c for c in columns if c in df.columns]
    if not existing:
        return {}
    exprs = [F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), 1).otherwise(0)).alias(c) for c in existing]
    row = df.select(exprs).first()
    return {c: int(row[c] or 0) for c in existing}


def duplicate_count(df: DataFrame, keys):
    keys = [k for k in keys if k in df.columns]
    if not keys:
        return 0
    # single-pass approximation via grouping (cheaper than two full counts on big CSV-derived frames)
    dup_rows = df.groupBy(*keys).count().filter(F.col("count") > 1).count()
    return int(dup_rows)


def listings_quality(df: DataFrame, city: str) -> dict:
    agg_exprs = [
        F.count("*").alias("row_count"),
        F.sum(F.when(F.col("price").isNull(), 1).otherwise(0)).alias("missing_price_count") if "price" in df.columns else F.lit(None).alias("missing_price_count"),
        F.sum(F.when(~F.col("price_is_valid"), 1).otherwise(0)).alias("invalid_price_count") if "price_is_valid" in df.columns else F.lit(None).alias("invalid_price_count"),
    ]
    row = df.select(*agg_exprs).first()
    checks = {
        "city": city,
        "dataset": "listings_clean",
        "row_count": int(row["row_count"] or 0),
        "duplicate_listing_id_groups": duplicate_count(df, ["listing_id"]),
        "missing_price_count": int(row["missing_price_count"]) if row["missing_price_count"] is not None else None,
        "invalid_price_count": int(row["invalid_price_count"]) if row["invalid_price_count"] is not None else None,
        "nulls": null_counts(df, ["listing_id", "host_id", "neighbourhood_cleansed", "room_type", "price", "latitude", "longitude"]),
    }
    return checks


def calendar_quality(df: DataFrame, city: str) -> dict:
    row = df.select(F.count("*").alias("row_count")).first()
    checks = {
        "city": city,
        "dataset": "calendar_clean",
        "row_count": int(row["row_count"] or 0),
        "duplicate_listing_date_groups": duplicate_count(df, ["listing_id", "date"]),
        "nulls": null_counts(df, ["listing_id", "date", "available"]),
    }
    return checks


def reviews_quality(df: DataFrame, city: str) -> dict:
    agg_exprs = [F.count("*").alias("row_count")]
    if "is_english_candidate" in df.columns:
        agg_exprs.append(F.sum(F.when(F.col("is_english_candidate") == True, 1).otherwise(0)).alias("english_candidate_count"))
    row = df.select(*agg_exprs).first()
    checks = {
        "city": city,
        "dataset": "reviews_clean",
        "row_count": int(row["row_count"] or 0),
        "duplicate_review_id_groups": duplicate_count(df, ["id"]),
        "english_candidate_count": int(row["english_candidate_count"]) if "english_candidate_count" in row.asDict() and row["english_candidate_count"] is not None else None,
        "nulls": null_counts(df, ["id", "listing_id", "review_date", "comments_clean"]),
    }
    return checks


def enriched_quality(df: DataFrame, city: str) -> dict:
    agg = [F.count("*").alias("row_count")]
    if "listing_match_found" in df.columns:
        agg.append(F.sum(F.when(F.col("listing_match_found") == True, 1).otherwise(0)).alias("matched_listing_rows"))
    row = df.select(*agg).first()
    total = int(row["row_count"] or 0)
    matched = int(row["matched_listing_rows"]) if "matched_listing_rows" in row.asDict() and row["matched_listing_rows"] is not None else None
    checks = {
        "city": city,
        "dataset": "reviews_enriched",
        "row_count": total,
        "matched_listing_rows": matched,
        "unmatched_listing_rows": (total - matched) if matched is not None else None,
        "match_rate_pct": round((matched / total) * 100, 4) if matched is not None and total else None,
    }
    return checks
