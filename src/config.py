from pathlib import Path

BASE_DIR = Path(r"C:\HTSA")
RAW_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DIR = BASE_DIR / "data" / "processed"
OUTPUTS_DIR = BASE_DIR / "data" / "outputs"
REPORTS_DIR = BASE_DIR / "reports"

CITIES = ["london", "new_york"]

RAW_FILES = {
    "listings": "listings.csv.gz",
    "calendar": "calendar.csv.gz",
    "reviews": "reviews.csv.gz",
}

# Columns selected for the Week 2 ETL (keeps pipeline focused and faster).
LISTING_COLUMNS = [
    "id",
    "host_id",
    "name",
    "description",
    "neighborhood_overview",
    "host_is_superhost",
    "host_identity_verified",
    "neighbourhood_cleansed",
    "latitude",
    "longitude",
    "property_type",
    "room_type",
    "accommodates",
    "bathrooms",
    "bedrooms",
    "amenities",
    "price",
    "minimum_nights",
    "maximum_nights",
    "availability_365",
    "number_of_reviews",
    "review_scores_rating",
    "review_scores_accuracy",
    "review_scores_cleanliness",
    "review_scores_checkin",
    "review_scores_communication",
    "review_scores_location",
    "review_scores_value",
]

CALENDAR_COLUMNS = [
    "listing_id",
    "date",
    "available",
    "minimum_nights",
    "maximum_nights",
]

REVIEW_COLUMNS = [
    "listing_id",
    "id",
    "date",
    "reviewer_id",
    "comments",
]
