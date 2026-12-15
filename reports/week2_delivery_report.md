# Week 2 Delivery Report — Data Engineering Pipeline

- **Course:** Big Data Analytics & Business Intelligence (G5SE A, 2019 E.C.)
- **Project:** Group F — Hospitality & Tourism Sentiment Analysis
- **Reference:** `Doc/MiniProject Sec A (2).pdf` (Week 2 Deliverable: *Data Engineering Pipeline*)

## 1. Requirements vs. Implementation Checklist

| Requirement (`MiniProject Sec A (2).pdf`) | Status | Codebase Evidence |
|---|---|---|
| Multi-source data (structured + unstructured/text) | Met | Inside Airbnb `listings.csv.gz`, `calendar.csv.gz` (structured) and `reviews.csv.gz` `comments` + listing text fields (unstructured) for `london` and `new_york` (`src/config.py`) |
| Big Data environment | Met | PySpark (`SparkSession` in `local[*]` mode via `src/spark_session.py` and `src/ingestion.py`) |
| Data ingestion (Extract) | Met | `read_raw()` in `src/pipeline.py` reads compressed `.csv.gz` files with multi-line/quote/escape handling |
| Data cleaning & preprocessing (Transform) | Met | `clean_listings`, `clean_calendar`, `clean_reviews` in `src/cleaning.py` (type casting, `$` price parsing, `t`/`f` boolean & date normalization, deduplication, validity flags, HTML/whitespace cleanup, English-candidate heuristic) |
| Merging datasets (Transform) | Met | `build_reviews_enriched` joins reviews with listing attributes; `build_listing_review_summary` and `build_neighbourhood_summary` aggregate metrics (`src/transformation.py`) |
| Store processed data (Load) | Met | `write_parquet()` in `src/pipeline.py` persists cleaned and curated tables as Parquet under `data/processed/` |
| Data quality verification | Met | `src/quality_checks.py` checks row counts, duplicates, nulls, and join match rate |
| Documentation & version control | Met (local) | `README.md`, `reports/week2_pipeline_report.md`, `reports/Week2_Presentation_Report.md`, `.gitignore` created; ready to commit and push to remote repo |

## 2. Verified Pipeline Execution Summary

From `reports/week2_pipeline_report.md` (run duration: `985.61s` across `london` and `new_york`):

| Dataset | Rows Written (Parquet) | Quality Highlights |
|---|---:|---|
| `listings_clean` (London / New York) | 91,954 / 29,918 | 0 duplicate `listing_id` groups |
| `calendar_clean` (London / New York) | 33,563,890 / 10,920,077 | 0 duplicate `(listing_id, date)` groups, 0 nulls in key columns |
| `reviews_clean` (London / New York) | 2,313,388 / 999,098 | 0 duplicate `id` groups; 2,229,504 (London) / 973,156 (NY) English candidates |
| `reviews_enriched` (Combined) | 3,312,486 | 100.0% listing join match rate |
| `listing_review_summary` (Combined) | 92,863 | Per-listing review aggregations |
| `neighbourhood_summary` (Combined) | 628 | Neighbourhood & room-type summary |
| `calendar_availability_summary` (Combined) | 121,872 | Per-listing availability summary |

## 3. Repository Hygiene

- `.gitignore` excludes `.venv/`, `data/` (~3.77 GB raw/processed Parquet), `__pycache__/`, `.vscode/`, Spark temporary directories, and log/temp files.
- Source code (`src/`), documentation (`README.md`, `Doc/`), and reports (`reports/`) are tracked for version control.
