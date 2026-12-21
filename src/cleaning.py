import json
from functools import lru_cache

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config import (
    AUTOMATED_MESSAGE_PATTERN,
    ENGLISH_ASCII_RATIO,
    MIN_REVIEW_LENGTH,
    PRICE_CAP_PERCENTILE,
    PRICE_MAX_ABS,
    RAW_DIR,
)


def _has_cols(df: DataFrame, cols):
    return [c for c in cols if c in df.columns]


def _col_or_null(df: DataFrame, name: str):
    return F.col(name) if name in df.columns else F.lit(None)


@lru_cache(maxsize=8)
def load_geojson_neighbourhoods(city: str) -> dict:
    """Return {lower-case name: canonical name} from the city's GeoJSON boundaries."""
    path = RAW_DIR / city / "neighbourhoods.geojson"
    if not path.exists():
        return {}
    with open(path, encoding="utf-8") as fh:
        gj = json.load(fh)
    mapping = {}
    for feature in gj.get("features", []):
        name = (feature.get("properties") or {}).get("neighbourhood")
        if name:
            name = str(name).strip()
            mapping[name.lower()] = name
    return mapping


def clean_price_column(df: DataFrame, column: str) -> DataFrame:
    """Parse price strings like '$1,234.00' into double."""
    if column not in df.columns:
        return df
    cleaned = F.regexp_replace(F.col(column).cast("string"), r"[\$,£€\s]", "")
    cleaned = F.when(F.trim(cleaned) == "", None).otherwise(cleaned)
    return df.withColumn(column, cleaned.cast("double"))


def clean_percent_column(df: DataFrame, column: str) -> DataFrame:
    """Parse percentage strings like '98%' into a 0-1 double."""
    if column not in df.columns:
        return df
    cleaned = F.regexp_replace(F.col(column).cast("string"), r"[%\s]", "")
    cleaned = F.when(F.trim(cleaned) == "", None).otherwise(cleaned)
    return df.withColumn(column, (cleaned.cast("double") / F.lit(100.0)).cast("double"))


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
    cleaned = F.regexp_replace(F.col(column).cast("string"), r"[,\s]", "")
    cleaned = F.when(F.trim(cleaned) == "", None).otherwise(cleaned)
    return df.withColumn(column, cleaned.cast("double"))


def clean_listings(df: DataFrame, city: str) -> DataFrame:
    """Clean and enrich the raw listings snapshot (Week 2/3 ETL)."""
    out = df

    # --- identifiers and basic types ---
    if "id" in out.columns:
        out = out.withColumn("listing_id", F.col("id").cast("long"))
    elif "listing_id" in out.columns:
        out = out.withColumn("listing_id", F.col("listing_id").cast("long"))
    if "host_id" in out.columns:
        out = out.withColumn("host_id", F.col("host_id").cast("long"))

    out = clean_price_column(out, "price")
    out = clean_percent_column(out, "host_response_rate")
    out = clean_percent_column(out, "host_acceptance_rate")
    for c in ["host_is_superhost", "host_identity_verified", "has_availability", "instant_bookable"]:
        out = clean_boolean_column(out, c)

    int_cols = [
        "accommodates", "bedrooms", "beds", "minimum_nights", "maximum_nights",
        "availability_30", "availability_60", "availability_90", "availability_365",
        "number_of_reviews", "number_of_reviews_ltm", "host_listings_count",
        "calculated_host_listings_count", "estimated_occupancy_l365d",
    ]
    for c in int_cols:
        out = clean_integer_column(out, c)

    double_cols = [
        "bathrooms", "latitude", "longitude", "reviews_per_month", "estimated_revenue_l365d",
        "review_scores_rating", "review_scores_accuracy", "review_scores_cleanliness",
        "review_scores_checkin", "review_scores_communication", "review_scores_location",
        "review_scores_value",
    ]
    for c in double_cols:
        out = clean_double_column(out, c)

    # keep only rows with a valid listing identifier, then deduplicate
    if "listing_id" in out.columns:
        out = out.filter(F.col("listing_id").isNotNull())
    if "listing_id" in out.columns:
        out = out.dropDuplicates(["listing_id"])

    # --- bathroom text parsing when numeric bathrooms is empty ---
    if "bathrooms_text" in out.columns:
        btxt = F.lower(F.col("bathrooms_text").cast("string"))
        extracted = F.regexp_extract(btxt, r"([0-9]+(?:\.[0-9]+)?)", 1)
        parsed_num = F.when(F.length(extracted) > 0, extracted.cast("double"))
        parsed = F.when(btxt.rlike(r"half"), F.lit(0.5)).otherwise(parsed_num)
        parsed = F.when(parsed == F.lit(0.0), F.lit(None)).otherwise(parsed)
        out = out.withColumn("bathrooms_from_text", parsed)
    else:
        out = out.withColumn("bathrooms_from_text", F.lit(None).cast("double"))

    if "bathrooms" in out.columns:
        out = out.withColumn("bathrooms", F.coalesce(F.col("bathrooms"), F.col("bathrooms_from_text")))

    # --- missing bedrooms / bathrooms imputation by group median ---
    bed_missing = F.col("bedrooms").isNull() if "bedrooms" in out.columns else F.lit(False)
    bath_missing = F.col("bathrooms").isNull() if "bathrooms" in out.columns else F.lit(False)
    out = out.withColumn("_bed_missing", bed_missing).withColumn("_bath_missing", bath_missing)

    if "room_type" in out.columns and "accommodates" in out.columns:
        grp = out.groupBy("room_type", "accommodates").agg(
            F.expr("percentile_approx(bedrooms, 0.5)").alias("_bed_median"),
            F.expr("percentile_approx(bathrooms, 0.5)").alias("_bath_median"),
        )
        out = out.join(grp, on=["room_type", "accommodates"], how="left")
    else:
        out = out.withColumn("_bed_median", F.lit(None).cast("double")).withColumn("_bath_median", F.lit(None).cast("double"))

    # global fallback medians for rows whose grouping key is null/rare
    overall_bed = out.agg(F.expr("percentile_approx(bedrooms, 0.5)")).first()[0]
    overall_bath = out.agg(F.expr("percentile_approx(bathrooms, 0.5)")).first()[0]
    out = out.withColumn(
        "bedrooms",
        F.coalesce(F.col("bedrooms"), F.col("_bed_median"), F.lit(overall_bed).cast("double")).cast("double"),
    ).withColumn(
        "bathrooms",
        F.coalesce(F.col("bathrooms"), F.col("_bath_median"), F.lit(overall_bath).cast("double")).cast("double"),
    )
    out = out.withColumn("bedrooms_imputed", F.col("_bed_missing") & F.col("bedrooms").isNotNull())
    out = out.withColumn("bathrooms_imputed", F.col("_bath_missing") & F.col("bathrooms").isNotNull())
    for tmp in ["_bed_missing", "_bath_missing", "_bed_median", "_bath_median", "bathrooms_from_text"]:
        if tmp in out.columns:
            out = out.drop(tmp)

    # --- price validity, outliers and winsorised price ---
    if "price" in out.columns:
        out = out.withColumn(
            "price_is_zero",
            F.col("price").isNotNull() & (F.col("price") <= 0),
        )
        out = out.withColumn(
            "price_is_valid",
            F.col("price").isNotNull() & (F.col("price") > 0) & (F.col("price") <= PRICE_MAX_ABS),
        )
        stats = out.filter(F.col("price_is_valid")).approxQuantile("price", [PRICE_CAP_PERCENTILE], 0.001)
        price_cap = float(stats[0]) if stats else float(PRICE_MAX_ABS)
        out = out.withColumn("price_cap_p99", F.lit(price_cap))
        out = out.withColumn(
            "price_is_outlier",
            F.col("price_is_valid") & (F.col("price") > price_cap),
        )
        out = out.withColumn(
            "price_capped",
            F.when(F.col("price_is_valid"), F.least(F.col("price"), F.lit(price_cap))).otherwise(F.lit(None).cast("double")),
        )
    else:
        for c in ["price_is_zero", "price_is_valid", "price_is_outlier", "price_capped"]:
            out = out.withColumn(c, F.lit(None))

    # --- geo validation ---
    if "latitude" in out.columns and "longitude" in out.columns:
        out = out.withColumn(
            "geo_is_valid",
            F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180),
        )
    else:
        out = out.withColumn("geo_is_valid", F.lit(False))

    # --- amenities parsing: count + flags for key amenities ---
    if "amenities" in out.columns:
        arr = F.from_json(F.col("amenities"), "array<string>")
        out = out.withColumn("_amenities_arr", arr)
        out = out.withColumn("amenity_count", F.coalesce(F.size("_amenities_arr"), F.lit(0)))
        for flag, needle in [
            ("has_air_conditioning", "air conditioning"),
            ("has_kitchen", "kitchen"),
            ("has_wifi", "wifi"),
            ("has_washer", "washer"),
            ("has_free_parking", "free parking"),
        ]:
            out = out.withColumn(
                flag,
                F.coalesce(F.exists("_amenities_arr", lambda x: F.lower(x).contains(needle)), F.lit(False)),
            )
        out = out.drop("_amenities_arr")
    else:
        out = out.withColumn("amenity_count", F.lit(None).cast("int"))

    # --- standardise neighbourhood spelling against GeoJSON names ---
    geo_map = load_geojson_neighbourhoods(city)
    if "neighbourhood_cleansed" in out.columns:
        out = out.withColumn("neighbourhood_cleansed", F.trim(F.col("neighbourhood_cleansed").cast("string")))
        if geo_map:
            pairs = []
            for k, v in sorted(geo_map.items()):
                pairs.extend([F.lit(k), F.lit(v)])
            map_expr = F.create_map(*pairs)
            out = out.withColumn("_geo_name", map_expr[F.lower(F.col("neighbourhood_cleansed"))])
            out = out.withColumn("neighbourhood_in_geojson", F.col("_geo_name").isNotNull())
            out = out.withColumn(
                "neighbourhood_cleansed",
                F.coalesce(F.col("_geo_name"), F.col("neighbourhood_cleansed")),
            )
            out = out.drop("_geo_name")
        else:
            out = out.withColumn("neighbourhood_in_geojson", F.lit(False).cast("boolean"))

    # --- overview text fields and flags ---
    for c in ["name", "description", "neighborhood_overview", "property_type", "room_type", "neighbourhood_group_cleansed"]:
        if c in out.columns:
            out = out.withColumn(c, F.trim(F.col(c).cast("string")))
    if "review_scores_rating" in out.columns:
        out = out.withColumn("has_review_score", F.col("review_scores_rating").isNotNull())

    out = out.withColumn("city", F.lit(city.lower()))
    return out


def clean_calendar(df: DataFrame, city: str) -> DataFrame:
    """Clean the calendar snapshot."""
    out = df
    if "listing_id" in out.columns:
        out = out.withColumn("listing_id", F.col("listing_id").cast("long"))
    if "date" in out.columns:
        out = out.withColumn("date", F.to_date(F.col("date")))
    out = clean_boolean_column(out, "available")
    for c in ["minimum_nights", "maximum_nights"]:
        out = clean_integer_column(out, c)

    if "listing_id" in out.columns:
        out = out.filter(F.col("listing_id").isNotNull())
    if "date" in out.columns:
        out = out.filter(F.col("date").isNotNull())
    if "available" in out.columns:
        out = out.filter(F.col("available").isNotNull())
    if _has_cols(out, ["listing_id", "date"]) == ["listing_id", "date"]:
        out = out.dropDuplicates(["listing_id", "date"])
    out = out.withColumn("city", F.lit(city.lower()))
    return out


def clean_reviews(df: DataFrame, city: str) -> DataFrame:
    """Clean the review corpus: types, text cleanup, language heuristic, automated-message flag."""
    out = df
    for c in ["listing_id", "id", "reviewer_id"]:
        if c in out.columns:
            out = out.withColumn(c, F.col(c).cast("long"))
    if "date" in out.columns:
        out = out.withColumn("review_date", F.to_date(F.col("date")))
    if "comments" in out.columns:
        out = out.withColumn("comments_raw", F.col("comments").cast("string"))
        cleaned = F.regexp_replace(F.col("comments_raw"), r"<[^>]+>", " ")
        for entity, repl in [("&amp;", "&"), ("&#39;", "'"), ("&quot;", '"'), ("&nbsp;", " "), ("&lt;", "<"), ("&gt;", ">")]:
            cleaned = F.regexp_replace(cleaned, entity, repl)
        cleaned = F.regexp_replace(cleaned, r"[\r\n\t]+", " ")
        cleaned = F.regexp_replace(cleaned, r"\s+", " ")
        cleaned = F.trim(cleaned)
        out = out.withColumn("comments_clean", cleaned)
        out = out.withColumn("comment_length", F.length(F.col("comments_clean")))
        ascii_chars = F.length(F.regexp_replace(F.col("comments_clean"), r"[^\x00-\x7F]", ""))
        total_chars = F.greatest(F.length(F.col("comments_clean")), F.lit(1))
        out = out.withColumn("ascii_ratio", (ascii_chars / total_chars).cast("double"))
        out = out.withColumn(
            "is_english_candidate",
            (F.col("comment_length") >= MIN_REVIEW_LENGTH) & (F.col("ascii_ratio") >= ENGLISH_ASCII_RATIO),
        )
        out = out.withColumn(
            "is_automated_message",
            F.col("comments_clean").rlike(AUTOMATED_MESSAGE_PATTERN),
        )
        out = out.drop("comments")

    if "listing_id" in out.columns:
        out = out.filter(F.col("listing_id").isNotNull())
    if "id" in out.columns:
        out = out.filter(F.col("id").isNotNull())
    if "comments_clean" in out.columns:
        out = out.filter(F.col("comments_clean").isNotNull() & (F.length(F.col("comments_clean")) > 0))
    if "id" in out.columns:
        out = out.dropDuplicates(["id"])
    out = out.withColumn("city", F.lit(city.lower()))
    return out
