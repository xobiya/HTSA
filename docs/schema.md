# Data Schema and Curated Tables

All curated outputs are Parquet files under `data/processed/` (git-ignored because of size;
rebuild with `python src/pipeline.py`).

## 1. Raw inputs (immutable, `data/raw/<city>/`)

| File | Rows (London / New York) | Notes |
|---|---:|---|
| `listings.csv.gz` | 91,954 / 29,918 | mostly structured + text columns |
| `calendar.csv.gz` | 33,563,890 / 10,920,077 | 5 columns only: `listing_id, date, available, minimum_nights, maximum_nights` - **no price column** |
| `reviews.csv.gz` | 2,323,969 / 999,099 raw rows (2,313,388 / 999,097 cleaned) | one row per review; text field `comments`; no per-review star rating |
| `neighbourhoods.geojson` | 33 / 233 features | neighbourhood polygon boundaries |

## 2. Cleaned tables

### `listings_clean/city=<city>`
One row per listing, deduplicated on `listing_id`.

Key columns / derived rules:
- `price` (double, parsed from text), `price_is_valid` (`price > 0 and price <= 10000`),
  `price_is_zero`, `price_is_outlier` (`price > p99`), `price_cap_p99`, `price_capped`
  (valid prices winsorised at the per-city 99th percentile).
- `bedrooms`, `bathrooms` (parsed from `bathrooms_text` when missing); missing values imputed
  with the median for the same `room_type` + `accommodates` (fallback overall median);
  `bedrooms_imputed`, `bathrooms_imputed` flags.
- `amenity_count`, `has_air_conditioning`, `has_kitchen`, `has_wifi`, `has_washer`,
  `has_free_parking` parsed from the JSON-like `amenities` string.
- `host_is_superhost`, `host_identity_verified`, `has_availability`, `instant_bookable` booleans;
  `host_response_rate`, `host_acceptance_rate` as 0-1 fractions.
- `neighbourhood_cleansed` standardised against GeoJSON names; `neighbourhood_in_geojson` flag.
- `geo_is_valid` (lat/lon in range); `has_review_score`.
- `city` (lower-case city key). Deterministic: no ingest timestamp column.

### `calendar_clean/city=<city>`
Columns: `listing_id, date, available, minimum_nights, maximum_nights, city`.
Invalid rows (null id/date/available) removed; deduplicated on `(listing_id, date)`.

### `reviews_clean/city=<city>`
Columns: `listing_id, id, reviewer_id, review_date, comments_raw, comments_clean, comment_length,
ascii_ratio, is_english_candidate, is_automated_message, city`.
- HTML tags/entities and extra whitespace removed into `comments_clean`; `comments_raw` keeps the
  original text for audit/error analysis; empty comments and null ids dropped; deduplicated on review `id`.
- `is_english_candidate`: `comment_length >= 10` and `ascii_ratio >= 0.70` (validated against
  `langdetect` on a sample in Week 3 EDA; see `reports/week3_eda_stats.json`). It is a high-recall
  English-candidate filter and retains some Latin-script non-English text; theme/top-term EDA
  applies a stricter lexical English filter (>=2 common English function words and >=10% English
  function-word share), also validated against `langdetect` in `week3_eda_report.md`.
- `is_automated_message`: pattern-flagged platform/automation messages; excluded from
  sentiment and BI aggregates.

### `reviews_enriched/city=<city>`
Scored reviews joined with listing attributes (`listing_name`, `neighbourhood_cleansed`,
`latitude`, `longitude`, `property_type`, `room_type`, `accommodates`, `price`, `price_capped`,
`number_of_reviews`, `review_scores_rating`, `host_is_superhost`, `listing_match_found`).
Adds `review_year`, `review_month`, `sentiment_compound` (VADER compound, -1 to 1),
`sentiment_label` (`positive` >= 0.05, `negative` <= -0.05, else `neutral`; null for
non-English/automated reviews). `reviewer_id` and raw comments are not duplicated here
(they remain in `reviews_clean`).

## 3. Curated tables

### `listing_master`
One row per listing: cleaned listing attributes (without long free-text columns) +
calendar summary + review summary + `distance_to_center_km` (haversine from city-centre
coordinates) + `is_active_listing` (`available_days > 0`).

Review summary columns: `review_count_total`, `review_count_english`, `avg_comment_length`,
`first_review_date`, `last_review_date`, `english_share`, `avg_sentiment`, `sentiment_sum`,
`share_negative`, `share_positive`, `share_neutral`, `recent_review_count`,
`recent_avg_sentiment` (reviews in the last 365 days relative to the latest review date).

### `calendar_availability_summary`
Per city/listing: `calendar_days`, `available_days`, `unavailable_days`, `availability_rate`,
`occupancy_proxy` (`unavailable_days / calendar_days`), `is_active_listing`,
`first_calendar_date`, `last_calendar_date`.

### `listing_review_summary`
Same review aggregates as `listing_master`, per `(city, listing_id)`.

### `neighbourhood_summary`
Per `(city, neighbourhood_cleansed, room_type)`: listing counts (all, active, priced),
`median_price`, `avg_price`, `avg_availability_365`, `avg_calendar_days`,
`avg_occupancy_proxy`, `avg_rating`, `avg_review_count`, `avg_english_review_count`,
`avg_sentiment`, `avg_share_negative`, `avg_amenity_count`, `avg_distance_to_center_km`.

### `neighbourhood_month_summary`
Per `(city, neighbourhood_cleansed, room_type, year, month)` from the calendar snapshot:
`calendar_days`, `available_days`, `unavailable_days`, `occupancy_proxy`,
`availability_rate`, `active_listings_with_calendar`, `listings_in_calendar`,
plus monthly English review metrics (`review_count`, `avg_sentiment`, `sentiment_sum`,
`negative_review_count`, `positive_review_count`, `neutral_review_count`, `share_negative`)
and price context (`listing_count`, `priced_listing_count`, `median_price`, `avg_price`,
`avg_rating`, `avg_availability_365`).

## 4. Analysis / dashboard outputs (`reports/dashboard_exports/`, generated by `src/eda.py`)

`city_kpis.csv`, `price_by_roomtype.csv`, `price_distribution.csv`,
`price_by_neighbourhood.csv` (adds `price_rank_eligible` for `priced_listing_count >= 20`),
`neighbourhood_summary.csv`, `neighbourhood_month_summary.csv`, `city_month_summary.csv`
(adds `is_partial_month` for the partial first/last snapshot months),
`sentiment_distribution.csv`, `sentiment_by_month.csv`,
`sentiment_by_neighbourhood.csv`, `top_terms.csv` (10% sample, lexically English-filtered),
`themes_by_city_sentiment.csv` (mention rates over lexically English-filtered reviews).

## 5. Known data limitations

- Calendar snapshot has no `price` column; all price measures use `listings.price`
  (asking price, not realised revenue).
- Calendar dates cover a forward 365-day horizon per city (London: 2026-09-18 to 2027-09-22;
  New York: 2026-09-14 to 2027-09-14 in this snapshot)
  while reviews are historical, so monthly occupancy (forward window) and monthly review
  sentiment (history) are analysed separately; the joined `neighbourhood_month_summary`
  review columns overlap the calendar window only at the snapshot month.
- ~35% of listings have blank price; excluded from price KPIs/models and reported.
- Availability/unavailable days are an occupancy proxy, not confirmed bookings.
- Reviews have no per-review star rating; VADER compound scores are silver labels.
- Public reviews skew positive; negative reviews are a small minority.
- Some neighbourhoods have very few priced listings; price rankings/maps therefore require at
  least 20 priced listings (`price_rank_eligible`), and sentiment rankings require at least 100
  reviews.
- The first and last calendar snapshot months are partial and flagged `is_partial_month`; they
  are excluded from occupancy peak/low comparisons.
