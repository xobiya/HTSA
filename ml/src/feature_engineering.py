"""Domain-specific feature engineering for Airbnb nightly price prediction."""
from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.config.ml_config import SNAPSHOT_DATES

ENGINEERED_CORE_FEATURES = [
    "beds_per_guest",
    "bedrooms_per_guest",
    "bathrooms_per_bedroom",
    "is_multi_listing_host",
    "log_minimum_nights",
    "log_host_listings_count",
    "log_distance_to_center_km",
    "short_stay_allowed",
]

ENGINEERED_SENTIMENT_FEATURES = [
    "log_review_count_total",
    "has_any_english_review",
    "sentiment_balance",
    "days_since_last_review",
    "rating_minus_city_neutral",
]


def add_engineered_features(df: DataFrame, city: str, include_sentiment: bool = True) -> DataFrame:
    """Add meaningful, leakage-free derived features for price modeling.

    All transformations are deterministic row-wise operations (no cross-row
    statistics), so they are safe to apply before or after train/test split.
    """
    out = df

    # Capacity & density ratios (captures space quality beyond raw counts)
    out = out.withColumn(
        "beds_per_guest",
        F.col("beds").cast("double") / F.greatest(F.col("accommodates").cast("double"), F.lit(1.0)),
    )
    out = out.withColumn(
        "bedrooms_per_guest",
        F.col("bedrooms").cast("double") / F.greatest(F.col("accommodates").cast("double"), F.lit(1.0)),
    )
    out = out.withColumn(
        "bathrooms_per_bedroom",
        F.col("bathrooms").cast("double") / F.greatest(F.col("bedrooms").cast("double"), F.lit(1.0)),
    )

    # Host scale indicator (professional vs casual host)
    out = out.withColumn(
        "is_multi_listing_host",
        F.when(F.coalesce(F.col("calculated_host_listings_count"), F.lit(1)) > 1, F.lit(1.0)).otherwise(F.lit(0.0)),
    )

    # Log-transforms for heavily right-skewed positive features
    out = out.withColumn(
        "log_minimum_nights",
        F.log1p(F.greatest(F.coalesce(F.col("minimum_nights").cast("double"), F.lit(1.0)), F.lit(0.0))),
    )
    out = out.withColumn(
        "log_host_listings_count",
        F.log1p(F.greatest(F.coalesce(F.col("calculated_host_listings_count").cast("double"), F.lit(1.0)), F.lit(0.0))),
    )
    out = out.withColumn(
        "log_distance_to_center_km",
        F.log1p(F.greatest(F.coalesce(F.col("distance_to_center_km").cast("double"), F.lit(0.0)), F.lit(0.0))),
    )

    # Short-stay flexibility (important in NYC 30-day rule vs London short-stay market)
    out = out.withColumn(
        "short_stay_allowed",
        F.when(F.coalesce(F.col("minimum_nights"), F.lit(30)) <= 7, F.lit(1.0)).otherwise(F.lit(0.0)),
    )

    if include_sentiment:
        snapshot_date = F.to_date(F.lit(SNAPSHOT_DATES.get(city.lower(), "2026-09-19")))
        out = out.withColumn(
            "log_review_count_total",
            F.log1p(F.greatest(F.coalesce(F.col("review_count_total").cast("double"), F.lit(0.0)), F.lit(0.0))),
        )
        out = out.withColumn(
            "has_any_english_review",
            F.when(F.coalesce(F.col("review_count_english"), F.lit(0)) > 0, F.lit(1.0)).otherwise(F.lit(0.0)),
        )
        out = out.withColumn(
            "sentiment_balance",
            F.coalesce(F.col("share_positive").cast("double"), F.lit(0.0))
            - F.coalesce(F.col("share_negative").cast("double"), F.lit(0.0)),
        )
        out = out.withColumn(
            "days_since_last_review",
            F.when(
                F.col("last_review_date").isNotNull(),
                F.greatest(F.datediff(snapshot_date, F.col("last_review_date")).cast("double"), F.lit(0.0)),
            ).otherwise(F.lit(None).cast("double")),
        )
        out = out.withColumn(
            "rating_minus_city_neutral",
            F.coalesce(F.col("review_scores_rating").cast("double"), F.lit(4.5)) - F.lit(4.5),
        )

    return out


def get_engineered_feature_names(include_sentiment: bool = True) -> List[str]:
    """Return the list of engineered numeric feature names."""
    if include_sentiment:
        return ENGINEERED_CORE_FEATURES + ENGINEERED_SENTIMENT_FEATURES
    return list(ENGINEERED_CORE_FEATURES)
