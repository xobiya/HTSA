# Week 2 Delivery Report — Data Engineering Pipeline

- **Course:** Big Data Analytics & Business Intelligence (G5SE A, Section A, 2019 E.C.)
- **Project:** Group F — Hospitality & Tourism Sentiment Analysis
- **Reference:** `Doc/MiniProject Sec A (2).pdf` (Week 2 Deliverable: *Data Engineering Pipeline*)
- **Verified full run:** 2026-12-21, duration **2,165.82 s** (London 1,114.9 s + New York 1,026.2 s)

## 1. Requirements vs. Implementation Checklist

| Requirement (`MiniProject Sec A (2).pdf`) | Status | Codebase Evidence |
|---|---|---|
| Multi-source data (structured + unstructured/text) | Met | Inside Airbnb `listings.csv.gz`, `calendar.csv.gz` (structured) and `reviews.csv.gz` `comments` + listing text fields (unstructured) for `london` and `new_york` (`src/config.py`) |
| Big Data environment | Met | PySpark 4.2.1 (`SparkSession` in `local[*]` mode via `src/spark_session.py`; documented as local single-machine execution) |
| Data ingestion (Extract) | Met | `read_raw()` in `src/pipeline.py` reads compressed `.csv.gz` files with explicit `multiLine`/`quote`/`escape` options and expected-column validation |
| Data cleaning & preprocessing (Transform) | Met | `clean_listings`, `clean_calendar`, `clean_reviews` in `src/cleaning.py`: type casting, price parsing/validity/outlier flags + p99 cap, boolean/date parsing, deduplication, bedroom/bathroom group-median imputation with flags, amenity parsing/flags, GeoJSON neighbourhood validation, HTML/whitespace text cleanup, English-candidate heuristic, automated-message flag |
| Sentiment enrichment | Met | `score_sentiment` in `src/text_processing.py` computes VADER compound scores with a Spark pandas UDF and positive/neutral/negative silver labels |
| Merging datasets (Transform) | Met | `build_reviews_enriched` joins reviews to listing attributes (100% match); `build_listing_master`, `build_listing_review_summary`, `build_calendar_availability_summary`, `build_neighbourhood_summary`, `build_neighbourhood_month_summary` in `src/transformation.py` |
| Store processed data (Load) | Met | `write_parquet()` in `src/pipeline.py` writes cleaned/curated Parquet tables under `data/processed/` (git-ignored, regenerable) |
| Data quality verification | Met | `src/quality_checks.py`: row counts, duplicates, nulls, price validity/outliers, imputation counts, GeoJSON matching, calendar-listing referential integrity, review-listing join match rate and sentiment class counts |
| Documentation | Met | `README.md`, `docs/schema.md`, `reports/week2_pipeline_report.md`/`.json`, `reports/Week2_Submission_Report.md`/`.pdf`, this checklist |
| Version control | Met (local) | Work committed to the local git repository (not pushed) |

## 2. Verified Pipeline Execution Summary

From `reports/week2_pipeline_report.md` / `.json`:

| Dataset | Raw rows (London / New York) | Clean/curated rows written | Quality highlights |
|---|---:|---:|---|
| `listings_clean` | 91,954 / 29,918 | 91,954 / 29,918 | 0 duplicate `listing_id`; missing price 32,049 (34.8%) / 10,512 (35.1%); price outliers flagged 637 / 212; p99 caps £1,200 / $1,849.23; bedrooms imputed 45 / 39; bathrooms imputed 789 / 327; unmatched neighbourhoods 0 / 0; invalid geo 0 / 0 |
| `calendar_clean` | 33,563,890 / 10,920,077 | 33,563,890 / 10,920,077 | 0 duplicate `(listing_id, date)`; 0 null keys; 0 calendar ids missing from listings; date ranges 2026-09-18 to 2027-09-22 (London) / 2026-09-14 to 2027-09-14 (New York); no price column in source |
| `reviews_clean` | 2,323,969 / 999,099 | 2,313,388 / 999,097 | 0 duplicate `id` after cleaning; English candidates 2,229,504 (96.4%) / 973,156 (97.4%); automated messages flagged 262 / 86 |
| `reviews_enriched` | — | 2,313,388 / 999,097 | 100.00% listing join match rate; scored English non-automated reviews 2,229,242 / 973,070 |
| `listing_master` | — | 121,872 combined | One row per listing: attributes + calendar summary + review summary + distance to centre |
| `listing_review_summary` | — | 92,863 combined | Per-listing review volume/date/length/sentiment + recent-365-day summary |
| `calendar_availability_summary` | — | 121,872 combined | Available/unavailable days, availability rate, occupancy proxy, active flag |
| `neighbourhood_summary` | — | 628 combined | Neighbourhood × room-type BI summary |
| `neighbourhood_month_summary` | — | 8,164 combined | Neighbourhood × room-type × month occupancy + review + price context |

### Sentiment summary (VADER silver labels)

| City | Scored | Positive | Neutral | Negative | Mean compound |
|---|---:|---:|---:|---:|---:|
| London | 2,229,242 | 1,905,158 (85.5%) | 196,402 (8.8%) | 127,682 (5.7%) | +0.6887 |
| New York | 973,070 | 868,820 (89.3%) | 61,596 (6.3%) | 42,654 (4.4%) | +0.7290 |

## 3. Reproducibility

One command from the repository root (with the `.venv` activated and Spark Python variables set as in `README.md`):

```powershell
python .\src\pipeline.py
```

- Row payloads are deterministic (no ingest timestamp; fixed cleaning rules and deduplication keys).
- Pinned dependencies are in `requirements.txt`.
- `data/` is git-ignored; all Parquet outputs are rebuilt from `data/raw/` by the pipeline.
- The ~36-minute runtime is dominated by reading large compressed CSV files and scoring ~3.2 million reviews with VADER via a Python UDF.

## 4. Honest Limitations

- ~35% of listings have no price; they are retained for review/occupancy analysis but excluded from price metrics.
- The calendar snapshot has no price column and covers a forward 365-day horizon; occupancy is an availability proxy, not confirmed bookings.
- Reviews have no per-review star rating, so VADER sentiment labels are silver labels for Week 3 EDA and Week 4-5 modelling.
- The English-language filter is a deterministic length + ASCII-ratio heuristic, validated against `langdetect` on a sample in Week 3.
- Spark runs locally (`local[*]`), not on a distributed cluster.

## 5. Repository Hygiene

- `.gitignore` excludes `.venv/`, `data/`, `__pycache__/`, `.vscode/`, Spark temporary directories, logs and intermediate report HTML.
- Source code (`src/`), documentation (`README.md`, `docs/`), raw-data notes and reports (`reports/`) are tracked.
