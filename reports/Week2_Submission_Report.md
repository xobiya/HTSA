# Week 2 Submission Report - Data Engineering Pipeline

**Project:** Group F - Hospitality & Tourism Sentiment Analysis (Inside Airbnb: London & New York)  
**Course:** Big Data Analytics & Business Intelligence (G5SE A, Section A, 2019 E.C.)  
**Deliverable:** Week 2 - Functional ETL/ELT pipeline code and documentation  
**Pipeline run:** 2026-12-21 (UTC), duration 2165.82 seconds  
**Raw snapshots:** Inside Airbnb London (last scraped 2026-09-19) and New York (last scraped 2026-09-14)

## 1. Executive summary

This deliverable implements a one-command PySpark ETL/ELT pipeline (`python src/pipeline.py`) for the Group F mini-project. The pipeline ingests six large compressed CSV files (three datasets x two cities), validates and cleans them, scores English review text with VADER, merges reviews with listing attributes, builds curated BI tables, writes Parquet outputs and generates a machine-readable and human-readable quality report.

Key results from the verified full run:

- The verified full local run completed in **2165.82 seconds** (~36.1 minutes) on both cities.
- Cleaned **91,954 London** and **29,918 New York** listings; **33,563,890 / 10,920,077** calendar rows; **2,313,388 / 999,097** reviews.
- Scored **3,202,312** English, non-automated reviews with VADER silver sentiment labels.
- Wrote nine curated Parquet datasets under `data/processed/` and documented every table in `docs/schema.md`.
- Automated quality checks cover nulls, duplicates, price validity/outliers, imputation counts, GeoJSON neighbourhood matching, calendar-listing referential integrity, review-listing join match rate and sentiment class counts.

## 2. Pipeline architecture

```text
data/raw/<city>/*.csv.gz
        |  read_raw() with multiLine/quote/escape handling
        v
clean_listings / clean_calendar / clean_reviews   (src/cleaning.py)
        |
        +--> data/processed/listings_clean/city=<city>
        +--> data/processed/calendar_clean/city=<city>
        +--> data/processed/reviews_clean/city=<city>
        |
        +--> VADER sentiment (src/text_processing.py)
        +--> reviews_enriched/city=<city> (join reviews to listing attributes)
        +--> calendar_availability_summary, calendar monthly occupancy
        +--> listing_review_summary, review sentiment by month/neighbourhood
        v
listing_master -> neighbourhood_summary, neighbourhood_month_summary
        +--> quality checks (src/quality_checks.py) -> reports/week2_pipeline_report.{md,json}
```

| Module | Responsibility |
|---|---|
| `src/config.py` | Paths, cities, selected columns, city centres, cleaning thresholds, theme keyword rules, stopwords |
| `src/spark_session.py` | Local SparkSession (`local[*]`, UTF-8/UTC) with venv Python worker configuration |
| `src/pipeline.py` | Orchestrates ingestion, cleaning, sentiment, joins, curated outputs and report generation |
| `src/cleaning.py` | Typed cleaning, price parsing/flags, bedroom/bathroom imputation, amenity parsing, GeoJSON validation, text cleanup, language heuristic, automated-message flag |
| `src/text_processing.py` | VADER compound scoring via pandas UDF and positive/neutral/negative silver labels |
| `src/transformation.py` | Broadcast joins and curated tables (`reviews_enriched`, `listing_master`, summaries) |
| `src/quality_checks.py` | Automated data-quality checks per dataset/city |
| `docs/schema.md` | Schema, cleaning rules and known limitations |

## 3. Ingestion and row counts

Raw files are read with Spark using explicit `header`, `multiLine`, `quote`, `escape` and `PERMISSIVE` options so quoted newlines inside listing/review text do not split rows. Selected columns are validated against the expected column list; missing expected columns are reported.

| City | Dataset | Raw rows | Clean/curated rows written | Missing expected columns |
|---|---|---:|---:|---|
| London | listings | 91,954 | 91,954 | none |
| London | calendar | 33,563,890 | 33,563,890 | none |
| London | reviews | 2,323,969 | 2,313,388 | none |
| London | reviews_enriched | - | 2,313,388 | none |
| New York | listings | 29,918 | 29,918 | none |
| New York | calendar | 10,920,077 | 10,920,077 | none |
| New York | reviews | 999,099 | 999,097 | none |
| New York | reviews_enriched | - | 999,097 | none |
| Both | listing_master | - | 121,872 | - |
| Both | listing_review_summary | - | 92,863 | - |
| Both | calendar_availability_summary | - | 121,872 | - |
| Both | neighbourhood_month_summary | - | 8,164 | - |
| Both | neighbourhood_summary | - | 628 | - |

## 4. Cleaning, feature engineering and sentiment rules

### 4.1 Listings

- Parsed `id` -> `listing_id` (long), numeric fields and `t`/`f` booleans; removed rows with null `listing_id` and deduplicated on `listing_id`.
- Parsed `price` text (`$`, `£`, commas, spaces) to double; defined `price_is_valid = price > 0 and price <= 10000`; flagged zero/invalid prices; computed a per-city 99th-percentile cap (`price_cap_p99`), flagged `price_is_outlier`, and created `price_capped` for modelling/aggregation while retaining raw `price`.
- Parsed `bathrooms_text` (including 'Half-bath') into numeric bathrooms where missing; imputed missing `bedrooms`/`bathrooms` with the median for the same `room_type` + `accommodates` (fallback city median); flags `bedrooms_imputed`/`bathrooms_imputed` record imputation.
- Parsed the JSON-like `amenities` list into `amenity_count` and key flags: air conditioning, kitchen, wifi, washer, free parking.
- Parsed host response/acceptance rate percentages to 0-1 fractions; kept superhost, identity-verified, instant-bookable and availability fields.
- Standardised `neighbourhood_cleansed` against the city GeoJSON names and flagged `neighbourhood_in_geojson`; flagged `geo_is_valid` for lat/lon ranges; flagged `has_review_score`.
- No ingest timestamp is written into rows, so repeated runs produce identical logical output.

### 4.2 Calendar

- Cast `listing_id`, parsed `date`, converted `available` to boolean, cast min/max nights; removed rows with missing `listing_id`/`date`/`available`; deduplicated on `(listing_id, date)`.
- Built per-listing `calendar_availability_summary` (`available_days`, `unavailable_days`, `availability_rate`, `occupancy_proxy = unavailable_days/calendar_days`, `is_active_listing`) and monthly occupancy proxy by neighbourhood and room type.
- The snapshot has **no price column**; price analysis therefore uses listing asking price.

### 4.3 Reviews and text

- Cast IDs and parsed `review_date`; removed HTML tags/entities and normalised whitespace; dropped empty comments and null IDs; deduplicated by review `id`.
- Language heuristic: `is_english_candidate = comment_length >= 10 and ascii_ratio >= 0.70` (validated against `langdetect` on a sample in Week 3 EDA).
- Automated platform-message patterns are flagged in `is_automated_message` and excluded from sentiment and BI aggregates.
- VADER compound score is computed for English, non-automated reviews through a Spark pandas UDF; labels: positive >= +0.05, negative <= -0.05, otherwise neutral. Reviews have no per-review star rating, so these are silver labels.

## 5. Curated outputs and schemas

| Output (`data/processed/`) | Grain | Description |
|---|---|---|
| `listings_clean/city=<city>` | listing | Cleaned listing attributes, flags, imputation, amenity count/flags, GeoJSON check |
| `calendar_clean/city=<city>` | listing-day | Cleaned calendar availability |
| `reviews_clean/city=<city>` | review | Cleaned review text, length, ASCII ratio, English heuristic, automated flag |
| `reviews_enriched/city=<city>` | review | Scored review joined to listing attributes, review year/month, match flag |
| `listing_review_summary` | listing | Review volume/date/length/sentiment aggregates, recent 365-day sentiment |
| `calendar_availability_summary` | listing | Available/unavailable days, availability rate, occupancy proxy, active flag |
| `listing_master` | listing | Attributes + calendar summary + review summary + distance to city centre |
| `neighbourhood_summary` | neighbourhood x room type | Listings, price, availability, occupancy proxy, rating, sentiment |
| `neighbourhood_month_summary` | neighbourhood x room type x year x month | Calendar occupancy + review sentiment + price context |

Full column documentation: `docs/schema.md`.

## 6. Data quality verification (actual run)

### 6.1 Listings

| Check | London | New York |
|---|---:|---:|
| Rows written | 91,954 | 29,918 |
| Distinct listing IDs | 91,954 | 29,918 |
| Duplicate listing_id groups | 0 | 0 |
| Missing price count | 32,049 | 10,512 |
| Zero price count | 0 | 0 |
| Not-valid price count (missing/non-positive/>10k) | 32,073 | 10,522 |
| Price outlier count (> p99) | 637 | 212 |
| Price cap p99 (local currency) | 1,200 | 1,849 |
| Bedrooms imputed | 45 | 39 |
| Bathrooms imputed | 789 | 327 |
| Unmatched GeoJSON neighbourhoods | 0 | 0 |
| Invalid geo coordinates | 0 | 0 |
| Nulls in listing_id | 0 | 0 |

### 6.2 Calendar

| Check | London | New York |
|---|---:|---:|
| Rows written | 33,563,890 | 10,920,077 |
| Distinct listings | 91,954 | 29,918 |
| Date range | 2026-09-18 to 2027-09-22 | 2026-09-14 to 2027-09-14 |
| Duplicate (listing_id, date) groups | 0 | 0 |
| Calendar listing_ids missing from listings | 0 | 0 |

### 6.3 Reviews, joins and sentiment

| Check | London | New York |
|---|---:|---:|
| Cleaned reviews | 2,313,388 | 999,097 |
| Duplicate review id groups | 0 | 0 |
| English-candidate reviews (heuristic) | 2,229,504 (96.4%) | 973,156 (97.4%) |
| Automated messages flagged | 262 | 86 |
| Reviews joined to a listing | 2,313,388 (100.00%) | 999,097 (100.00%) |
| Scored English non-automated reviews | 2,229,242 | 973,070 |
| Positive / neutral / negative | 1,905,158 / 196,402 / 127,682 | 868,820 / 61,596 / 42,654 |
| Mean VADER compound | +0.69 | +0.73 |

Interpretation: all listings and calendar rows have unique keys; review-listings join match rate is 100%; automated-message and language flags make exclusions explicit. Missing prices are retained as a flag rather than silently imputed; bedroom/bathroom imputation is limited to a small number of rows and flagged.

## 7. Reproducibility, determinism and performance

- **One command:** `python src/pipeline.py` (optionally `--cities london` or `--cities new_york`).
- **Deterministic rows:** no current timestamp or random sampling in the pipeline outputs; deduplication keys are stable; price cap and group medians are deterministic.
- **Local Spark:** runs in `local[*]` mode on 8 logical cores, 16 GB RAM, Java 17 and Python 3.10; documented as single-machine execution, not a cluster.
- **Runtime in this run:** 2165.82 s; the dominant cost is VADER scoring of ~3.3 million reviews through a Python pandas UDF.
- **Dependencies:** pinned in `requirements.txt` (PySpark 4.2.1, pandas, pyarrow, numpy, vaderSentiment, matplotlib, plotly, langdetect, markdown).

## 8. How to run

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"
python .\src\pipeline.py
```

Outputs: `data/processed/*` (Parquet), `reports/week2_pipeline_report.md` and `.json`.

## 9. Limitations and honest caveats

- Calendar snapshot contains no price column; price analysis uses listings.price (asking price).
- Availability is treated as an occupancy proxy (unavailable days / calendar days), not confirmed bookings.
- Review language filter is a documented ASCII-ratio + length heuristic; validated against langdetect on a sample in Week 3 EDA.
- Automated platform messages are flagged (is_automated_message) and excluded from sentiment and BI aggregates.
- Prices above the per-city 99th percentile are flagged and winsorised into price_capped for modelling/aggregation; raw price is retained.
- Bedrooms/bathrooms missing values are imputed with the median for the same room type and capacity (flag columns record imputation).
- Review scores are left null for unreviewed listings (has_review_score flag), not imputed.
- VADER compound scores act as silver sentiment labels because the public review file has no per-review star rating.
- Pipeline is deterministic: no timestamp is written into output rows.
- A naive CSV read without `multiLine`/quote options over-counts rows because embedded newlines in quoted text fields are split; the pipeline corrects this and is the authoritative count.
- Review star ratings are not present in the public review file; VADER sentiment is a silver label, not ground truth.

## 10. Week 2 deliverable checklist

| Requirement (course guide) | Status | Evidence |
|---|---|---|
| Begin data ingestion | Complete | `read_raw` in `src/pipeline.py` reads six raw Compressed CSVs with explicit CSV options and column validation |
| Build first ETL pipeline | Complete | One-command PySpark pipeline in `src/pipeline.py` with modular config/cleaning/text/transformation/quality modules |
| Data cleaning + merging (start) | Complete | Cleaning rules and flags in `src/cleaning.py`; broadcast joins and curated tables in `src/transformation.py`; VADER scoring in `src/text_processing.py` |
| Store processed data (start) | Complete | Parquet outputs under `data/processed/` (nine tables) |
| Documentation | Complete | This report, `README.md`, `docs/schema.md`, auto-generated `week2_pipeline_report.md/json` |
| Version control | Complete locally | Work committed to the local git repository |

## 11. Week 3 hand-off

The curated tables are ready for Week 3 EDA/dashboard (`python src/eda.py`): `listing_master`, `neighbourhood_summary`, `neighbourhood_month_summary`, and scored `reviews_enriched`.
