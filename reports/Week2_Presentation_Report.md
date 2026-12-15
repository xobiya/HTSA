# Week 2 Presentation Report — Data Engineering Pipeline
**Project:** Group F — Hospitality & Tourism Sentiment Analysis (Inside Airbnb)  
**Course:** Big Data Analytics & Business Intelligence (G5SE A, 2019 E.C.)  
**Deliverable:** Week 2 — Data Engineering Pipeline (functional ETL/ELT code + documentation)

---

## 1. Week 2 objective (from course guide)

**Deliverable:** Functional ETL/ELT pipeline code and documentation.  
**Key activities:**
1. Begin data ingestion
2. Build first ETL pipeline
3. Data cleaning + merging (start)
4. Store processed data (start)

This week’s outcome is a working first pipeline foundation (not the final dashboard/model).

---

## 2. What we built

We implemented a runnable PySpark ETL pipeline (`src/pipeline.py`) that:

- Ingests raw Inside Airbnb compressed CSV files for **London** and **New York**:
  - `listings.csv.gz`
  - `calendar.csv.gz`
  - `reviews.csv.gz`
- Cleans and standardizes the data (types, missing/invalid values, deduplication, text cleanup).
- Starts merging by joining **reviews** with **listing attributes** (`reviews_enriched`).
- Stores processed/curated datasets as **Parquet** in `data/processed/`.
- Runs automated data-quality checks and generates pipeline reports in `reports/`.

This satisfies the Week 2 requirement: a functional ETL pipeline + documentation.

---

## 3. How it was done (clear step-by-step)

### Step 1 — Setup and environment (prerequisite)
- Used Python 3.10 virtual environment: `.venv`
- Installed/verified PySpark (`pyspark==4.2.1`)
- Verified Spark works locally with `test_spark.py`
- Used local Spark mode (`local[*]`) because the project runs on a student machine (not a multi-node cluster)

**Command (PowerShell):**
```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
python .\test_spark.py
```

### Step 2 — Data ingestion (raw -> Spark DataFrames)
- Kept raw files unchanged in `data/raw/<city>/` (raw zone).
- Read each CSV.GZ with Spark using explicit read options (`header`, multiline, quote/escape handling).
- Selected relevant columns for the Week 2 pipeline (to keep processing focused and reproducible).

**Code:** `src/pipeline.py` (`read_raw`) + `src/config.py` (paths/columns/cities)

### Step 3 — Data cleaning (first ETL transformations)
Applied initial cleaning rules:

**Listings (`clean_listings`)**
- Cast `id` to `listing_id` (long)
- Parsed `price` from text (`$1,234.00`) to numeric (double)
- Converted booleans (`t`/`f`) to true/false (`host_is_superhost`, `host_identity_verified`)
- Cast numeric fields (beds/baths/accommodates/availability/review scores/lat-lon)
- Trimmed text fields
- Added validity flags (`price_is_valid`, `geo_is_valid`)
- Removed duplicate listings by `listing_id`
- Added `city` and `ingested_at`

**Calendar (`clean_calendar`)**
- Cast `listing_id`, parsed `date`, converted `available` to boolean
- Cast min/max nights
- Removed invalid rows (missing listing_id/date)
- Deduplicated by (`listing_id`, `date`)
- Added `city`

**Reviews (`clean_reviews`)**
- Cast IDs and parsed review date
- Cleaned review text (`comments`): removed HTML tags, normalized whitespace
- Added `comment_length`
- Added simple English-candidate heuristic (`ascii_ratio`, `is_english_candidate`) as a transparent Week-2 starting point
- Removed empty/invalid reviews (missing IDs/comments)
- Deduplicated by review `id`
- Added `city`

**Code:** `src/cleaning.py`

### Step 4 — Merging / transformation (start)
- Built `reviews_enriched` by **left-joining reviews with listing attributes** on (`listing_id`, `city`)
- Added `listing_match_found`, `review_year`, `review_month`
- Built aggregated tables for BI/next steps:
  - `listing_review_summary` (review count, avg comment length, English-candidate share, first/last review date)
  - `neighbourhood_summary` (listing count, avg/median price, avg availability, avg review score)
  - `calendar_availability_summary` (available/unavailable days, availability rate per listing)

**Code:** `src/transformation.py`

### Step 5 — Storage (processed/curated Parquet)
- Wrote cleaned and curated outputs to `data/processed/` as Parquet (overwrite mode for reproducible reruns).
- Outputs are organized by dataset (and city for cleaned per-source tables).

**Examples:**
- `data/processed/listings_clean/city=london/`
- `data/processed/listings_clean/city=new_york/`
- `data/processed/reviews_clean/city=.../`
- `data/processed/reviews_enriched/`
- `data/processed/listing_review_summary/`
- `data/processed/neighbourhood_summary/`
- `data/processed/calendar_availability_summary/`

### Step 6 — Data quality checks + documentation
Automated checks were run and saved to reports:
- Row counts
- Duplicate key checks (listing_id / listing_id+date / review id)
- Null counts for key columns
- Price validity/missing counts (listings)
- Join match rate (reviews -> listings)

**Generated reports:**
- `reports/week2_pipeline_report.json` (machine-readable)
- `reports/week2_pipeline_report.md` (human-readable)

**Code:** `src/quality_checks.py` + report rendering in `src/pipeline.py`

---

## 4. How to run the pipeline (demo steps)

### One-command pipeline run (both cities)
```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
python .\src\pipeline.py --cities london new_york
```

### Quick demo run (single city)
```powershell
python .\src\pipeline.py --cities new_york
```

### What to show in the demo/presentation
1. Show raw data folders (`data/raw/london`, `data/raw/new_york`)
2. Show pipeline code structure (`src/config.py`, `cleaning.py`, `transformation.py`, `quality_checks.py`, `pipeline.py`)
3. Run `python .\src\pipeline.py --cities new_york` (or show completed run log)
4. Show generated Parquet folders in `data/processed/`
5. Open `reports/week2_pipeline_report.md` and explain row counts, cleaning results, and 100% join match

---

## 5. Evidence (actual run result: New York)

A successful pipeline run was completed for **New York** (from `reports/week2_pipeline_report.md`):

- **Duration:** 242.2 seconds
- **Rows written (cleaned):**
  - Listings: **29,918**
  - Calendar: **10,920,077**
  - Reviews: **999,098**
- **Curated outputs:**
  - Reviews enriched (reviews + listing attributes): **999,098** rows
  - Listing review summary: **21,804** rows
  - Neighbourhood summary: **514** rows
  - Calendar availability summary: **29,918** rows
- **Quality highlights:**
  - No duplicate listing IDs
  - No duplicate calendar (listing_id, date) groups
  - No duplicate review IDs
  - Reviews-listings join match rate: **100%** (999,098 matched / 0 unmatched)
  - English-candidate reviews (heuristic): **973,156 / 999,098**

This proves the ETL pipeline works end-to-end (ingest -> clean -> merge -> store -> quality report).

> Note: The same pipeline is designed to run for both London and New York in one command (`--cities london new_york`) and writes the same structured outputs for each city.

---

## 6. Why this meets the Week 2 deliverable

| Week 2 requirement | Evidence in this project |
|---|---|
| Begin data ingestion | Raw Airbnb files read from `data/raw/<city>/` via Spark (`src/pipeline.py`) |
| Build first ETL pipeline | Runnable pipeline script with config/clean/transform/quality modules |
| Data cleaning + merging (start) | Cleaning implemented for all 3 datasets; reviews joined with listings (`reviews_enriched`) |
| Store processed data (start) | Cleaned + curated Parquet outputs written to `data/processed/` |
| Documentation | This report + auto generated `week2_pipeline_report.md/json` + README run steps |

---

## 7. Limitations (honest, for presentation)

- Calendar snapshot contains **no price column** (only availability/min/max nights), so calendar price analysis is not possible from this snapshot; listing `price` (asking price) is used.
- `available` in calendar is an **availability/occupancy proxy**, not confirmed bookings.
- Review language detection is currently a **simple ASCII-ratio heuristic** (good start, not final language model).
- Some listing price values are missing/invalid and were flagged (not silently forced into analysis).
- Pipeline runs in **local Spark mode** on one machine (suitable for this course project).

---

## 8. Next step (Week 3 preview)

- Complete ETL/cleaning/merging for all planned analysis fields
- Add more robust language detection for review text
- Build EDA visuals and BI dashboard (Power BI/Tableau)
- Define and validate KPIs (price, availability proxy, sentiment trends) using curated tables
