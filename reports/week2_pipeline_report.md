# Week 2 - Data Engineering Pipeline Report

- **Project:** Group F - Hospitality & Tourism Sentiment Analysis
- **Pipeline:** Week 2 Data Engineering Pipeline
- **Started (UTC):** 2026-12-08T14:55:43.983169+00:00
- **Finished (UTC):** 2026-12-08T15:12:09.593079+00:00
- **Duration (s):** 985.61
- **Cities:** london, new_york

## What was done

1. Ingested raw Inside Airbnb CSV.GZ files (listings, calendar, reviews) for selected cities.
2. Applied initial cleaning: type casting, price parsing, boolean/date normalization, deduplication, basic text cleanup.
3. Started merging: joined reviews with listing attributes to create `reviews_enriched`.
4. Stored processed/curated outputs as Parquet under `data/processed/`.
5. Generated quality checks (row counts, duplicates, nulls, join match rate).

## Outputs

- `listings_clean/london`: `C:\HTSA\data\processed\listings_clean\city=london`
- `calendar_clean/london`: `C:\HTSA\data\processed\calendar_clean\city=london`
- `reviews_clean/london`: `C:\HTSA\data\processed\reviews_clean\city=london`
- `listings_clean/new_york`: `C:\HTSA\data\processed\listings_clean\city=new_york`
- `calendar_clean/new_york`: `C:\HTSA\data\processed\calendar_clean\city=new_york`
- `reviews_clean/new_york`: `C:\HTSA\data\processed\reviews_clean\city=new_york`
- `reviews_enriched`: `C:\HTSA\data\processed\reviews_enriched`
- `listing_review_summary`: `C:\HTSA\data\processed\listing_review_summary`
- `neighbourhood_summary`: `C:\HTSA\data\processed\neighbourhood_summary`
- `calendar_availability_summary`: `C:\HTSA\data\processed\calendar_availability_summary`

## Step summary

| City | Dataset | Raw rows | Rows written | Missing expected cols |
|---|---|---:|---:|---|
| london | listings |  | 91954 | none |
| london | calendar |  | 33563890 | none |
| london | reviews |  | 2313388 | none |
| new_york | listings |  | 29918 | none |
| new_york | calendar |  | 10920077 | none |
| new_york | reviews |  | 999098 | none |
| all | reviews_enriched |  | 3312486 |  |
| all | listing_review_summary |  | 92863 |  |
| all | neighbourhood_summary |  | 628 |  |
| all | calendar_availability_summary |  | 121872 |  |

## Quality checks

### london - listings_clean
- row_count: 91954
- duplicate_listing_id_groups: 0
- missing_price_count: 32049
- invalid_price_count: 32073
- nulls:
  - listing_id: 0
  - host_id: 0
  - neighbourhood_cleansed: 0
  - room_type: 0
  - price: 32049
  - latitude: 0
  - longitude: 0

### london - calendar_clean
- row_count: 33563890
- duplicate_listing_date_groups: 0
- nulls:
  - listing_id: 0
  - date: 0
  - available: 0

### london - reviews_clean
- row_count: 2313388
- duplicate_review_id_groups: 0
- english_candidate_count: 2229504
- nulls:
  - id: 0
  - listing_id: 0
  - review_date: 0
  - comments_clean: 0

### new_york - listings_clean
- row_count: 29918
- duplicate_listing_id_groups: 0
- missing_price_count: 10512
- invalid_price_count: 10522
- nulls:
  - listing_id: 0
  - host_id: 0
  - neighbourhood_cleansed: 0
  - room_type: 0
  - price: 10512
  - latitude: 0
  - longitude: 0

### new_york - calendar_clean
- row_count: 10920077
- duplicate_listing_date_groups: 0
- nulls:
  - listing_id: 0
  - date: 0
  - available: 0

### new_york - reviews_clean
- row_count: 999098
- duplicate_review_id_groups: 0
- english_candidate_count: 973156
- nulls:
  - id: 0
  - listing_id: 0
  - review_date: 0
  - comments_clean: 0

### london - reviews_enriched
- row_count: 2313388
- matched_listing_rows: 2313388
- unmatched_listing_rows: 0
- match_rate_pct: 100.0

### new_york - reviews_enriched
- row_count: 999098
- matched_listing_rows: 999098
- unmatched_listing_rows: 0
- match_rate_pct: 100.0

## Notes / limitations

- Calendar snapshot contains no price column; price analysis uses listings.price (asking price).
- Availability is treated as an occupancy proxy (not confirmed bookings).
- Review language detection is a simple ASCII-ratio heuristic (full language detection is a next step).
