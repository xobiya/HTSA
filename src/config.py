from pathlib import Path

BASE_DIR = Path(r"C:\HTSA")
RAW_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DIR = BASE_DIR / "data" / "processed"
OUTPUTS_DIR = BASE_DIR / "data" / "outputs"
REPORTS_DIR = BASE_DIR / "reports"
FIGURES_DIR = REPORTS_DIR / "figures" / "week3"
DASHBOARD_EXPORT_DIR = REPORTS_DIR / "dashboard_exports"

CITIES = ["london", "new_york"]

CITY_LABELS = {
    "london": "London",
    "new_york": "New York",
}

# Approximate city-centre coordinates used to derive distance-to-centre.
CITY_CENTERS = {
    "london": (51.5074, -0.1278),
    "new_york": (40.7128, -74.0060),
}

RAW_FILES = {
    "listings": "listings.csv.gz",
    "calendar": "calendar.csv.gz",
    "reviews": "reviews.csv.gz",
    "neighbourhoods": "neighbourhoods.geojson",
}

# Columns selected from the raw listings snapshot.
LISTING_COLUMNS = [
    "id",
    "host_id",
    "name",
    "description",
    "neighborhood_overview",
    "host_is_superhost",
    "host_identity_verified",
    "host_response_rate",
    "host_acceptance_rate",
    "host_listings_count",
    "calculated_host_listings_count",
    "neighbourhood_cleansed",
    "neighbourhood_group_cleansed",
    "latitude",
    "longitude",
    "property_type",
    "room_type",
    "accommodates",
    "bathrooms",
    "bathrooms_text",
    "bedrooms",
    "beds",
    "amenities",
    "price",
    "minimum_nights",
    "maximum_nights",
    "availability_30",
    "availability_60",
    "availability_90",
    "availability_365",
    "has_availability",
    "instant_bookable",
    "number_of_reviews",
    "number_of_reviews_ltm",
    "reviews_per_month",
    "first_review",
    "last_review",
    "review_scores_rating",
    "review_scores_accuracy",
    "review_scores_cleanliness",
    "review_scores_checkin",
    "review_scores_communication",
    "review_scores_location",
    "review_scores_value",
    "estimated_occupancy_l365d",
    "estimated_revenue_l365d",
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

# Cleaning / feature parameters (documented in reports and docs/schema.md)
PRICE_MAX_ABS = 10000.0          # prices above this are treated as invalid placeholders
PRICE_CAP_PERCENTILE = 0.99      # per-city upper-tail cap used for price_winsorized
MIN_REVIEW_LENGTH = 10
ENGLISH_ASCII_RATIO = 0.70

SENTIMENT_POS_THRESHOLD = 0.05
SENTIMENT_NEG_THRESHOLD = -0.05

# Patterns used to flag automated platform messages inside review comments.
AUTOMATED_MESSAGE_PATTERN = (
    r"(?i)(this is an automated|automated message|auto-generated|auto generated message|"
    r"reservation (?:was|has been) (?:cancel+ed|changed|updated|modif(?:ied|ed))|"
    r"booking (?:was|has been) (?:cancel+ed|changed|updated)|"
    r"your reservation .{0,40}(?:cancel+ed|changed|modif(?:ied|ed))|"
    r"do not reply to this (?:message|email))"
)

# Keyword rules for the "what guests talk about" theme analysis (Week 3 EDA).
THEME_PATTERNS = {
    "Cleanliness": r"\b(clean|dirty|dust|stain|smell|smelly|hygien|mold|mould|tid(y|iness)|spotless|linen|towel)\w*",
    "Location": r"\b(location|located|neighbou?rhood|central|walking distance|walk to|close to|near|nearby|area|district)\w*",
    "Check-in": r"\b(check[- ]?in|check[- ]?out|key|lockbox|self[- ]?check|arrival|arrived|late|early|entry|access)\w*",
    "Host & communication": r"\b(host|hostess|communicat|responsive|responsive|friendly|helpful|responsive|reply|replied|message|contact)\w*",
    "Comfort & amenities": r"\b(comfort|cosy|cozy|spacious|bed|mattress|pillow|amenit|kitchen|shower|bathroom|hot water|heating|heater|air conditioning|ac|wifi|internet|tv|washer|dryer|furniture)\w*",
    "Noise": r"\b(noise|noisy|loud|quiet|street noise|construction|thin walls|sleepless)\w*",
    "Value & price": r"\b(value|price|expensive|cheap|overpriced|worth|cost|money|budget|affordable)\w*",
    "Accuracy & listing": r"\b(accurate|accuracy|as described|as pictured|photo|picture|misleading|expect|description|described)\w*",
    "Transport & access": r"\b(metro|subway|tube|bus|train|station|transport|transit|parking|taxi|uber|airport)\w*",
    "Safety & issues": r"\b(safe|safety|unsafe|security|broken|leak|leaking|damage|damaged|electrical|fire|alarm|pest|bug|insect)\w*",
}

# Common English stopwords removed before term-frequency analysis.
STOPWORDS = [
    "the", "and", "was", "were", "are", "is", "am", "be", "been", "being", "have", "has", "had",
    "do", "does", "did", "will", "would", "could", "should", "can", "may", "might", "must", "shall",
    "this", "that", "these", "those", "there", "here", "where", "when", "what", "which", "who",
    "whom", "whose", "why", "how", "very", "really", "just", "also", "too", "so", "such", "than",
    "then", "them", "they", "their", "theirs", "we", "our", "ours", "you", "your", "yours", "he",
    "him", "his", "she", "her", "hers", "its", "it", "i", "me", "my", "mine", "a", "an", "as",
    "at", "by", "for", "from", "in", "into", "of", "on", "onto", "or", "out", "over", "per", "to",
    "up", "with", "within", "about", "above", "after", "again", "against", "all", "any", "because",
    "before", "below", "between", "both", "but", "during", "each", "few", "further", "had", "if",
    "more", "most", "no", "nor", "not", "now", "off", "once", "only", "other", "own", "same",
    "some", "through", "under", "until", "while", "one", "two", "get", "got", "also", "well",
    "even", "still", "much", "many", "lot", "lots", "back", "make", "made", "take", "took", "go",
    "went", "going", "come", "came", "place", "stay", "stayed", "staying", "apartment", "flat",
    "room", "place", "airbnb", "guest", "guests", "host", "stay", "time", "night", "nights",
    "day", "days", "week", "weekend", "wonderful", "great", "good", "nice", "amazing", "perfect",
]
