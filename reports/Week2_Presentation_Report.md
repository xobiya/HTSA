# Week 2 Presentation Report — Data Engineering Pipeline

**Project:** Group F — Hospitality & Tourism Sentiment Analysis (Inside Airbnb, London & New York)  
**Course:** Big Data Analytics & Business Intelligence (G5SE A, Section A, 2019 E.C.)  
**Deliverable:** Week 2 — Functional ETL/ELT pipeline code and documentation

## 1. Objective

Build a reproducible, one-command PySpark pipeline that ingests raw Inside Airbnb listings, calendar and review data for London and New York, cleans and validates it, begins merging structured and text data, stores processed Parquet tables and documents the result.

## 2. What was built

The pipeline (`python src/pipeline.py`) runs the following per city:

1. **Extract:** reads `listings.csv.gz`, `calendar.csv.gz`, `reviews.csv.gz` with Spark using explicit header, multiline, quote and escape options; validates expected columns.
2. **Clean listings:** types, `$`/`£` price parsing, price validity/zero/outlier flags, per-city 99th-percentile cap, bedroom/bathroom parsing and group-median imputation with flags, amenity count/flags, GeoJSON neighbourhood standardisation, geo validity, has-review-score.
3. **Clean calendar:** typed date/availability, deduplication on `(listing_id, date)`, availability summary, monthly occupancy proxy by neighbourhood and room type.
4. **Clean reviews:** HTML/whitespace cleanup, length/ASCII English-candidate heuristic, automated-message flag, deduplication on review id.
5. **Sentiment enrichment:** VADER compound score via Spark pandas UDF on English non-automated reviews; positive ≥ +0.05, negative ≤ -0.05, else neutral (silver labels).
6. **Merge and curate:** `reviews_enriched`, `listing_master`, `listing_review_summary`, `calendar_availability_summary`, `neighbourhood_summary`, `neighbourhood_month_summary`.
7. **Load and verify:** Parquet outputs under `data/processed/`; automated quality report (`reports/week2_pipeline_report.md`/`.json`).

## 3. Verified results (full run)

- **Runtime:** 2,165.82 s (~36 min) on local Spark `local[*]`, 8 logical cores, 16 GB RAM.
- **Listings:** 91,954 London / 29,918 New York clean rows; 0 duplicate IDs.
  - Missing price: 32,049 London (34.8%) / 10,512 New York (35.1%).
  - Price outliers above p99 flagged: 637 / 212; p99 caps £1,200 / $1,849.23.
  - Bedrooms imputed: 45 / 39; bathrooms imputed: 789 / 327; unmatched GeoJSON neighbourhoods: 0 / 0; invalid geo: 0 / 0.
- **Calendar:** 33,563,890 London / 10,920,077 New York rows; 0 duplicates; 0 null keys; 0 listing_ids missing from listings.
  - Query dates: London 2026-09-18 to 2027-09-22; New York 2026-09-14 to 2027-09-14.
- **Reviews:** 2,323,969 London / 999,099 New York raw rows → 2,313,388 / 999,097 cleaned rows; 0 duplicate review IDs.
  - English candidates: 2,229,504 (96.4%) / 973,156 (97.4%).
  - Automated messages flagged: 262 / 86.
  - Reviews joined to listings: 100.00% in both cities.
  - Scored English non-automated reviews: 2,229,242 / 973,070.
- **VADER silver sentiment:**
  - London: 85.5% positive, 8.8% neutral, 5.7% negative; mean compound +0.6887.
  - New York: 89.3% positive, 6.3% neutral, 4.4% negative; mean compound +0.7290.
- **Curated outputs:** `listing_master` 121,872 rows; `listing_review_summary` 92,863; `calendar_availability_summary` 121,872; `neighbourhood_summary` 628; `neighbourhood_month_summary` 8,164.

## 4. Key engineering decisions

- **Explicit cleaning flags** instead of silent dropping: missing/invalid/outlier prices, imputed bedrooms/bathrooms, unmatched neighbourhoods, automated messages.
- **Deterministic outputs:** no ingest timestamp inside rows; fixed keys and thresholds; price cap and medians deterministic.
- **Broadcast joins** for listing dimensions to avoid shuffling large review/calendar facts.
- **Scalable sentiment scoring:** VADER runs in vectorised pandas UDF batches; non-English/automated rows receive NULL sentiment rather than guessed labels.
- **Documented data granularity:** calendar snapshot has no price column and covers a forward 365-day window while reviews are historical; monthly occupancy and sentiment are analysed separately in Week 3.

## 5. Why this meets the Week 2 deliverable

| Week 2 requirement | Evidence |
|---|---|
| Begin data ingestion | `read_raw()` in `src/pipeline.py` reads all six raw compressed CSVs; counts and missing-column checks in pipeline report |
| Build first ETL pipeline | One-command modular pipeline (`config`, `spark_session`, `cleaning`, `text_processing`, `transformation`, `quality_checks`, `pipeline`) |
| Data cleaning + merging (start) | Cleaning rules and flags in `src/cleaning.py`; VADER scoring and enriched review/listing joins in `src/text_processing.py` and `src/transformation.py` with 100% match rate |
| Store processed data (start) | Nine curated Parquet tables under `data/processed/` |
| Documentation | `README.md`, `docs/schema.md`, `reports/week2_pipeline_report.md`/`.json`, `reports/Week2_Submission_Report.pdf`, this report |

## 6. Limitations (honest, for presentation)

- ~35% of listings have no price; excluded from price metrics but retained for review/occupancy analysis.
- Calendar has no price column, so price analysis uses listing asking price (`listings.price`), not realised revenue.
- Occupancy is an availability proxy (unavailable days include host-blocked days), not confirmed bookings.
- Reviews have no per-review star rating; VADER scores are silver labels, to be validated against a hand-labelled gold set in Week 4.
- English filter is a fast heuristic (length ≥ 10 and ASCII ratio ≥ 0.70), validated on a sample against `langdetect` in Week 3.
- Local single-machine execution only; not a distributed cluster claim.
- Raw review rows dropped during cleaning were empty/missing comments or duplicate keys (0 duplicate groups after cleaning; 0 nulls in key fields).

## 7. Next step (Week 3)

Run `python src/eda.py` on the curated tables to build the exploratory BI analysis, figures, CSV dashboard extracts and interactive Dashboard v1 covering market overview, seasonality/demand, guest sentiment and guest themes.
