"""Configuration for the Week 4 Machine Learning Pipeline (Phase 1).

Primary Task (RQ5 from Proposal & Week 3 Report):
    Nightly asking price regression (`log1p(price_capped)`) trained separately
    per city (London in GBP, New York in USD) using PySpark MLlib.
"""
from pathlib import Path

BASE_DIR = Path(r"C:\HTSA")
PROCESSED_DIR = BASE_DIR / "data" / "processed"
LISTING_MASTER_PATH = PROCESSED_DIR / "listing_master"

ML_DIR = BASE_DIR / "ml"
MODELS_DIR = ML_DIR / "models"
OUTPUTS_DIR = ML_DIR / "outputs"
METRICS_DIR = OUTPUTS_DIR / "metrics"
PREDICTIONS_DIR = OUTPUTS_DIR / "predictions"
FIGURES_DIR = OUTPUTS_DIR / "figures"
ML_REPORTS_DIR = ML_DIR / "reports"

CITIES = ["london", "new_york"]
CITY_CURRENCY = {
    "london": "GBP (£)",
    "new_york": "USD ($)",
}
CITY_LABELS = {
    "london": "London",
    "new_york": "New York",
}

# Reproducibility & evaluation settings
RANDOM_SEED = 42
TRAIN_RATIO = 0.80
TEST_RATIO = 0.20
CV_FOLDS = 5

# Target column (log-transformed during training; inverted with expm1 for currency-scale metrics)
RAW_TARGET_COL = "price_capped"
TARGET_COL = "log_price_capped"
PRICE_VALID_COL = "price_is_valid"

# Columns strictly excluded from all models (identifiers, raw target, leakage, 100%-null, constant)
IDENTIFIER_COLS = ["listing_id", "host_id"]
LEAKAGE_COLS = [
    "price",
    "price_capped",
    "log_price_capped",
    "price_is_valid",
    "estimated_revenue_l365d",  # derived from price * estimated_occupancy_l365d
]
NULL_OR_CONSTANT_COLS = [
    "host_response_rate",           # 100% null
    "host_acceptance_rate",         # 100% null
    "instant_bookable",             # 100% null
    "neighbourhood_group_cleansed", # 100% null in London
    "geo_is_valid",                 # constant True on valid-price listings
    "neighbourhood_in_geojson",     # constant True
    "is_active_listing",            # constant True
    "has_availability",             # near-constant
    "city",                         # modeled separately
]
DATE_TEXT_COLS = [
    "first_review",
    "last_review",
    "first_calendar_date",
    "last_calendar_date",
    "first_review_date",
    "last_review_date",
    "bathrooms_text",
]
REDUNDANT_COLS = [
    "calendar_days",
    "available_days",
    "unavailable_days",
    "availability_rate",  # 1 - occupancy_proxy
    "sentiment_sum",      # review_count_english * avg_sentiment
]

# Core numerical & boolean features (Feature Set A: Listing + Calendar)
CORE_NUMERIC_FEATURES = [
    "accommodates",
    "bedrooms",
    "bathrooms",
    "beds",
    "latitude",
    "longitude",
    "distance_to_center_km",
    "minimum_nights",
    "maximum_nights",
    "availability_30",
    "availability_60",
    "availability_90",
    "availability_365",
    "occupancy_proxy",
    "host_listings_count",
    "calculated_host_listings_count",
    "amenity_count",
]

CORE_BOOL_FEATURES = [
    "host_is_superhost",
    "host_identity_verified",
    "has_air_conditioning",
    "has_kitchen",
    "has_wifi",
    "has_washer",
    "has_free_parking",
    "bedrooms_imputed",
    "bathrooms_imputed",
]

CORE_CATEGORICAL_FEATURES = [
    "room_type",
    "neighbourhood_cleansed",
    "property_type",
]

# Review & Sentiment features added in Feature Set B (answers RQ5)
SENTIMENT_NUMERIC_FEATURES = [
    "number_of_reviews",
    "number_of_reviews_ltm",
    "reviews_per_month",
    "review_count_total",
    "review_count_english",
    "avg_comment_length",
    "english_share",
    "avg_sentiment",
    "share_negative",
    "share_positive",
    "share_neutral",
    "recent_review_count",
    "recent_avg_sentiment",
    "review_scores_rating",
    "review_scores_accuracy",
    "review_scores_cleanliness",
    "review_scores_checkin",
    "review_scores_communication",
    "review_scores_location",
    "review_scores_value",
]

SENTIMENT_BOOL_FEATURES = [
    "has_review_score",
]

# Rare-category grouping thresholds (fit on training split only)
MIN_CATEGORY_FREQ = {
    "room_type": 1,
    "neighbourhood_cleansed": 20,
    "property_type": 25,
}

# Feature selection settings (Pearson correlation threshold on training set only)
MIN_ABS_CORR_WITH_TARGET = 0.02
MAX_SELECTED_NUMERIC_FEATURES = 30

# Snapshot dates (for review recency derived feature)
SNAPSHOT_DATES = {
    "london": "2026-09-19",
    "new_york": "2026-09-14",
}

def ensure_ml_dirs() -> None:
    """Create all ML output, model, and report directories."""
    for d in [
        MODELS_DIR,
        OUTPUTS_DIR,
        METRICS_DIR,
        PREDICTIONS_DIR,
        FIGURES_DIR,
        ML_REPORTS_DIR,
    ]:
        d.mkdir(parents=True, exist_ok=True)
    for city in CITIES:
        (MODELS_DIR / city).mkdir(parents=True, exist_ok=True)
