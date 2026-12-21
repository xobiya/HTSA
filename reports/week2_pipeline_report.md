# Week 2 / Week 3 - Data Engineering Pipeline Report

- **Project:** Group F - Hospitality & Tourism Sentiment Analysis
- **Pipeline:** Week 2/3 Data Engineering Pipeline
- **Started (UTC):** 2026-12-21T10:23:27.543319+00:00
- **Finished (UTC):** 2026-12-21T10:59:33.359258+00:00
- **Duration (s):** 2165.82
- **Cities:** london, new_york

## What was done

1. Ingested raw Inside Airbnb CSV.GZ files (listings, calendar, reviews) with schema validation.
2. Cleaned listings: type casting, price parsing/flags, 99th-percentile cap, bedroom/bathroom median imputation, amenity parsing/flags, GeoJSON neighbourhood validation, geo flags.
3. Cleaned calendar: typed dates/availability, deduplication, monthly occupancy proxy by neighbourhood and room type.
4. Cleaned reviews: HTML/whitespace cleanup, language-candidate heuristic, automated-message flag, deduplication.
5. Scored English non-automated reviews with VADER and built silver sentiment labels.
6. Merged reviews with listing attributes (`reviews_enriched`), built `listing_master`, `listing_review_summary`, `neighbourhood_summary`, `calendar_availability_summary`, `neighbourhood_month_summary`.
7. Stored processed/curated outputs as Parquet under `data/processed/` and ran quality checks.

## Outputs

- `listings_clean/london`: `C:\HTSA\data\processed\listings_clean\city=london`
- `calendar_clean/london`: `C:\HTSA\data\processed\calendar_clean\city=london`
- `reviews_clean/london`: `C:\HTSA\data\processed\reviews_clean\city=london`
- `reviews_enriched/london`: `C:\HTSA\data\processed\reviews_enriched\city=london`
- `listings_clean/new_york`: `C:\HTSA\data\processed\listings_clean\city=new_york`
- `calendar_clean/new_york`: `C:\HTSA\data\processed\calendar_clean\city=new_york`
- `reviews_clean/new_york`: `C:\HTSA\data\processed\reviews_clean\city=new_york`
- `reviews_enriched/new_york`: `C:\HTSA\data\processed\reviews_enriched\city=new_york`
- `listing_master`: `C:\HTSA\data\processed\listing_master`
- `listing_review_summary`: `C:\HTSA\data\processed\listing_review_summary`
- `calendar_availability_summary`: `C:\HTSA\data\processed\calendar_availability_summary`
- `neighbourhood_month_summary`: `C:\HTSA\data\processed\neighbourhood_month_summary`
- `neighbourhood_summary`: `C:\HTSA\data\processed\neighbourhood_summary`

## Step summary

| City | Dataset | Raw rows | Rows written | Missing expected cols |
|---|---|---:|---:|---|
| london | listings | 91954 | 91954 | none |
| london | calendar | 33563890 | 33563890 | none |
| london | reviews | 2323969 | 2313388 | none |
| london | reviews_enriched |  | 2313388 |  |
| new_york | listings | 29918 | 29918 | none |
| new_york | calendar | 10920077 | 10920077 | none |
| new_york | reviews | 999099 | 999097 | none |
| new_york | reviews_enriched |  | 999097 |  |
| all | listing_master |  | 121872 |  |
| all | listing_review_summary |  | 92863 |  |
| all | calendar_availability_summary |  | 121872 |  |
| all | neighbourhood_month_summary |  | 8164 |  |
| all | neighbourhood_summary |  | 628 |  |

## Quality checks

### london - listings_clean
- row_count: 91954
- distinct_listing_ids: 91954
- duplicate_listing_id_groups: 0
- missing_price_count: 32049
- zero_price_count: 0
- invalid_price_count: 32073
- price_outlier_count: 637
- price_cap_p99: 1200.0000
- bedrooms_imputed_count: 45
- bathrooms_imputed_count: 789
- missing_amenities_count: 0
- unmatched_neighbourhood_count: 0
- unmatched_neighbourhood_names: none
- invalid_geo_count: 0
- nulls:
  - listing_id: 0
  - host_id: 0
  - neighbourhood_cleansed: 0
  - room_type: 0
  - price: 32049
  - latitude: 0
  - longitude: 0
  - bedrooms: 0
  - bathrooms: 0
  - amenity_count: 0

### london - calendar_clean
- row_count: 33563890
- distinct_listings: 91954
- date_range: 2026-09-18, 2027-09-22
- duplicate_listing_date_groups: 0
- nulls:
  - listing_id: 0
  - date: 0
  - available: 0

### london - calendar_listing_referential
- distinct_calendar_listing_ids: 91954
- missing_listing_ids: 0

### london - reviews_clean
- row_count: 2313388
- duplicate_review_id_groups: 0
- english_candidate_count: 2229504
- automated_message_count: 262
- nulls:
  - id: 0
  - listing_id: 0
  - review_date: 0
  - comments_clean: 0

### london - reviews_enriched
- row_count: 2313388
- matched_listing_rows: 2313388
- unmatched_listing_rows: 0
- match_rate_pct: 100.0000

### london - reviews_enriched_sentiment
- row_count: 2313388
- scored_count: 2229242
- positive_count: 1905158
- neutral_count: 196402
- negative_count: 127682
- avg_compound: 0.6887

### new_york - listings_clean
- row_count: 29918
- distinct_listing_ids: 29918
- duplicate_listing_id_groups: 0
- missing_price_count: 10512
- zero_price_count: 0
- invalid_price_count: 10522
- price_outlier_count: 212
- price_cap_p99: 1849.2300
- bedrooms_imputed_count: 39
- bathrooms_imputed_count: 327
- missing_amenities_count: 0
- unmatched_neighbourhood_count: 0
- unmatched_neighbourhood_names: none
- invalid_geo_count: 0
- nulls:
  - listing_id: 0
  - host_id: 0
  - neighbourhood_cleansed: 0
  - room_type: 0
  - price: 10512
  - latitude: 0
  - longitude: 0
  - bedrooms: 0
  - bathrooms: 0
  - amenity_count: 0

### new_york - calendar_clean
- row_count: 10920077
- distinct_listings: 29918
- date_range: 2026-09-14, 2027-09-14
- duplicate_listing_date_groups: 0
- nulls:
  - listing_id: 0
  - date: 0
  - available: 0

### new_york - calendar_listing_referential
- distinct_calendar_listing_ids: 29918
- missing_listing_ids: 0

### new_york - reviews_clean
- row_count: 999097
- duplicate_review_id_groups: 0
- english_candidate_count: 973156
- automated_message_count: 86
- nulls:
  - id: 0
  - listing_id: 0
  - review_date: 0
  - comments_clean: 0

### new_york - reviews_enriched
- row_count: 999097
- matched_listing_rows: 999097
- unmatched_listing_rows: 0
- match_rate_pct: 100.0000

### new_york - reviews_enriched_sentiment
- row_count: 999097
- scored_count: 973070
- positive_count: 868820
- neutral_count: 61596
- negative_count: 42654
- avg_compound: 0.7290

## Notes / limitations

- Calendar snapshot contains no price column; price analysis uses listings.price (asking price).
- Availability is treated as an occupancy proxy (unavailable days / calendar days), not confirmed bookings.
- Review language filter is a documented ASCII-ratio + length heuristic; validated against langdetect on a sample in Week 3 EDA.
- Automated platform messages are flagged (is_automated_message) and excluded from sentiment and BI aggregates.
- Prices above the per-city 99th percentile are flagged and winsorised into price_capped for modelling/aggregation; raw price is retained.
- Bedrooms/bathrooms missing values are imputed with the median for the same room type and capacity (flag columns record imputation).
- Review scores are left null for unreviewed listings (has_review_score flag), not imputed.
- VADER compound scores act as silver sentiment labels because the public review file has no per-review star rating.
- Pipeline is deterministic: no timestamp is written into output rows.
