# Group F - Hospitality & Tourism Sentiment Analysis

Big Data Analytics & Business Intelligence mini project (G5SE A, Section A, 2019 E.C).

This repository contains the PySpark ETL pipeline, exploratory BI analysis, dashboard artifacts and reports for **Group F** using Inside Airbnb public snapshots for **London** and **New York**.

## Quick Start (for anyone setting up this project)

### 1. Prerequisites
- **Python 3.10**
- **Java 17** (required by Apache Spark 4.2.1; set `JAVA_HOME` in your environment)
- *(Optional)* **wkhtmltopdf** (`C:\Program Files\wkhtmltopdf\bin\wkhtmltopdf.exe`) only if rebuilding PDFs with `src/build_pdfs.py`

### 2. Clone & install dependencies (Windows PowerShell)

```powershell
git clone https://github.com/xobiya/HTSA.git
cd HTSA
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Set these environment variables in each PowerShell session before running Spark scripts:

```powershell
$env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"
```

Verify Spark works:

```powershell
python .\test_spark.py
```

### 3. Download raw data (only if `data/raw/` is missing)
Place the Inside Airbnb public snapshot files under:
- `data/raw/london/` (`listings.csv.gz`, `calendar.csv.gz`, `reviews.csv.gz`, `neighbourhoods.geojson`)
- `data/raw/new_york/` (`listings.csv.gz`, `calendar.csv.gz`, `reviews.csv.gz`, `neighbourhoods.geojson`)

### 4. Launch the Unified Web App (All Dashboards, ML UI & Reports in One Sidebar Menu)
```powershell
python -m ml.app
# Then open: http://127.0.0.1:8501
```

Includes one sidebar menu for **Overview**, **BI Dashboard v1 (Week 3)**, **EDA Figures**, **Live ML Price Predictor (Week 4)**, **Model Comparison & RQ5**, **ML Diagnostic Charts**, and **Project Reports**.

*(Or open the static Week 3 Dashboard v1 directly with `Start-Process .\reports\dashboard_v1.html`.)*

### 5. All Service Commands Reference
| Task | Command |
|---|---|
| Spark smoke test | `python .\test_spark.py` |
| Week 2/3 full ETL pipeline (both cities) | `python .\src\pipeline.py` |
| Week 3 EDA, exports, figures & Dashboard v1 | `python .\src\eda.py` |
| Rebuild Week 2/3 Markdown & PDF reports | `python .\src\build_reports.py && python .\src\build_pdfs.py` |
| Week 4 ML training, CV & tuning | `python -m ml.src.train --cities london new_york --folds 3 --seed 42` |
| Week 4 ML diagnostic figures | `python -m ml.src.visualize` |
| Week 4 ML automated tests | `python -m unittest ml.tests.test_ml_pipeline -v` |
| **Start Unified Web App (all views + live ML)** | **`python -m ml.app`** (`http://127.0.0.1:8501`) |

---

## Project goals and research questions

Combine Airbnb listing/price/calendar data with guest review text and neighbourhood boundaries to:

1. **RQ1 — Price & demand:** How do nightly prices and occupancy/availability patterns differ by room type, neighbourhood and season?
2. **RQ2 — Guest sentiment:** What is the sentiment of guest reviews, and how does it vary over time and across neighbourhoods?
3. **RQ3 — Topics/themes:** What do guests praise and complain about most (cleanliness, location, check-in, host communication, amenities, noise, value, etc.)?

These feed the Week 4–5 deliverables (hand-labelled gold sentiment set, TF-IDF sentiment classifiers, price regression with and without sentiment features, and a Streamlit prediction/dashboard app).

## Current status

- **Week 2 (Data Engineering Pipeline): complete.** One-command PySpark pipeline (`python src/pipeline.py`) ingests raw `.csv.gz` files for London and New York, cleans and validates them, scores review sentiment with VADER, merges curated tables and writes Parquet outputs plus an automated pipeline report.
- **Week 3 (Exploratory BI Report + Dashboard v1): complete.** EDA script (`python src/eda.py`) generates dashboard-ready CSV exports, static figures, `reports/week3_eda_report.md`, `reports/week3_eda_stats.json` and an interactive self-contained `reports/dashboard_v1.html` covering the four Dashboard v1 pages from the proposal (Market overview, Seasonality & demand, Guest sentiment, What guests talk about). `python src/build_reports.py` then builds `reports/Week2_Submission_Report.md` and `reports/Week3_BI_Report_Draft.md`, and `python src/build_pdfs.py` converts Markdown reports to PDF. A Power BI / Tableau rebuild guide is in `reports/dashboard_build_guide.md`.
- Raw data is staged in `data/raw/london` and `data/raw/new_york`; processed data is git-ignored (`data/`) and can be rebuilt from raw data in one run.

## Repository layout

```text
C:\HTSA
├── data/
│   ├── raw/                  # Original Inside Airbnb downloads (immutable)
│   └── processed/            # Cleaned/curated Parquet tables (git-ignored, regenerated)
├── docs/
│   └── schema.md             # Table schemas, cleaning rules and known limitations
├── reports/
│   ├── week2_pipeline_report.md / .json     # Auto-generated pipeline metrics & quality checks
│   ├── Week2_Presentation_Report.md         # Week 2 narrative report
│   ├── Week2_Submission_Report.pdf          # Week 2 submission PDF (updated)
│   ├── week3_eda_report.md                  # Exploratory BI report (RQ1–RQ3)
│   ├── Week3_BI_Report_Draft.md             # Draft BI report
│   ├── Week3_BI_Report_Draft.pdf            # PDF version of draft BI report
│   ├── dashboard_v1.html                    # Interactive Dashboard v1 (open in browser)
│   ├── dashboard_build_guide.md             # Power BI / Tableau rebuild instructions
│   ├── dashboard_exports/                   # CSV extracts consumed by dashboard/BI tools
│   ├── week3_eda_stats.json                 # Key EDA/KPI numbers
│   └── figures/week3/                       # Static PNG charts for reports
├── src/
│   ├── config.py             # Paths, columns, thresholds, patterns, stopwords
│   ├── spark_session.py      # Local SparkSession builder
│   ├── ingestion.py          # Earlier raw CSV.GZ loading helpers
│   ├── exploration.py        # Initial data profiling script
│   ├── cleaning.py           # Listings/calendar/reviews cleaning + flags + imputation
│   ├── text_processing.py    # VADER sentiment scoring (pandas UDF) + silver labels
│   ├── transformation.py     # Broadcast joins, review/calendar/listing/neighbourhood tables
│   ├── quality_checks.py     # Automated null/duplicate/price/join/sentiment quality checks
│   ├── pipeline.py           # End-to-end Week 2/3 ETL runner
│   ├── eda.py                # Week 3 EDA, exports, figures, report, Dashboard v1 HTML
│   ├── build_reports.py      # Builds Week 2/3 Markdown reports from generated results
│   └── build_pdfs.py         # Markdown -> styled HTML -> PDF converter (wkhtmltopdf)
├── test_spark.py
├── requirements.txt
└── setup.txt
```

## Environment and setup (Windows PowerShell)

Python virtual environment: `.venv` (Python 3.10). Java 17 is required for Spark 4.2.1.

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
# If starting fresh:
# python -m venv .venv
# .\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Always set these environment variables on this machine so Spark driver/workers use the venv Python and UTF-8 output:

```powershell
$env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"
```

Smoke test Spark:

```powershell
python .\test_spark.py
```

## Run the full pipeline (Week 2 + Week 3 data)

```powershell
python .\src\pipeline.py
```

This reads `data/raw/<city>/{listings,calendar,reviews}.csv.gz` for London and New York and writes cleaned/curated tables under `data/processed/`:

| Table | Grain / purpose |
|---|---|
| `listings_clean/city=<city>` | Cleaned listings + price flags/cap, bedroom/bathroom imputation, amenities flags, GeoJSON neighbourhood check |
| `calendar_clean/city=<city>` | Cleaned daily availability |
| `reviews_clean/city=<city>` | Cleaned review text, language heuristic, automated-message flag |
| `reviews_enriched/city=<city>` | Reviews joined to listing attributes with VADER compound score + sentiment label |
| `listing_master` | One row per listing: attributes + calendar summary + review/sentiment summary + distance to centre |
| `listing_review_summary` | Review counts and sentiment aggregates per listing |
| `calendar_availability_summary` | Available/unavailable days and occupancy proxy per listing |
| `neighbourhood_summary` | Neighbourhood x room-type BI summary |
| `neighbourhood_month_summary` | Curated monthly neighbourhood/room-type occupancy + review + price-context table |

It also writes `reports/week2_pipeline_report.md` and `.json`. The verified full run took 2165.8 seconds (~36 minutes) on this 8-core laptop because VADER scores ~3.2M eligible reviews via Spark Python UDF; a single city can be run with `python .\src\pipeline.py --cities london`.

See `docs/schema.md` for every column and cleaning rule.

## Run Week 3 EDA, figures, reports and dashboard

After the pipeline has produced `data/processed/`:

```powershell
python .\src\eda.py
```

Outputs:
- `reports/dashboard_exports/*.csv` — imports for Power BI / Tableau and dashboard generation.
- `reports/figures/week3/*.png` — static charts for written reports.
- `reports/dashboard_v1.html` — self-contained interactive Dashboard v1 (city and page tabs, Plotly charts, embedded data; open in any browser).
- `reports/week3_eda_stats.json` — KPI/language-validation/pipeline stats.
- `reports/week3_eda_report.md` — exploratory BI report.

To regenerate the Markdown reports from the generated results and then rebuild the Week 2/3 PDFs from Markdown:

```powershell
# Rebuild Week2_Submission_Report.md and Week3_BI_Report_Draft.md from JSON/CSV results
python .\src\build_reports.py
# Markdown -> styled HTML -> PDF using wkhtmltopdf
python .\src\build_pdfs.py
```

## Run the Week 4 ML Pipeline (Phase 1)

After `data/processed/listing_master` is built, run the PySpark MLlib nightly-price regression pipeline (`Linear Regression`, `Decision Tree`, `Random Forest`, `GBT`, plus a Neighbourhood × Room-Type median baseline and RQ5 sentiment ablation):

```powershell
# Train, cross-validate, tune, and evaluate models for both cities
python -m ml.src.train --cities london new_york --folds 3 --seed 42

# Generate diagnostic plots (actual vs. predicted, residuals, feature importances, RQ5 ablation)
python -m ml.src.visualize

# Run automated unit and integration tests
python -m unittest ml.tests.test_ml_pipeline -v
```

See `ml/README.md` and `ml/reports/` for full ML documentation and results.

## Dashboard v1 (Week 3)

Because Power BI/Tableau are not installed on the build machine, Dashboard v1 is delivered as an interactive HTML preview (`reports/dashboard_v1.html`) with the same CSV extracts and a step-by-step rebuild guide (`reports/dashboard_build_guide.md`) for Power BI Desktop / Tableau Public. Dashboard v1 has four pages matching the proposal:

1. **Market overview** — KPIs, median price by room type, neighbourhood median-price map (GeoJSON choropleth), price distribution, top neighbourhoods.
2. **Seasonality & demand** — monthly occupancy proxy by room type and listing-days availability from the calendar snapshot.
3. **Guest sentiment** — sentiment distribution, sentiment trend and review volume over time, neighbourhood negative-review share.
4. **What guests talk about** — complaint theme mention rates, top negative and positive terms.

KPI definitions and data limitations (missing prices, occupancy proxy, partial first/last calendar months, minimum neighbourhood sample thresholds, lexical-English filter for themes/terms, VADER silver labels, 10% term sample) are embedded in the dashboard and repeated in the reports.

## Key limitations (documented in reports)

- **Missing prices:** ~35% of listings in both cities have no price in this snapshot; they stay in review/occupancy analysis but are excluded from price metrics.
- **Calendar snapshot has no price column:** all price analysis uses listing asking price (`listings.price`), not realised revenue.
- **Calendar horizon:** the calendar availability snapshot covers the forward 365 days (London 2026-09-18 to 2027-09-22; New York 2026-09-14 to 2027-09-14) while reviews are historical, so monthly occupancy (forward) and monthly review sentiment (history) are shown separately; the joined `neighbourhood_month_summary` overlaps only at the snapshot month.
- **Occupancy proxy:** unavailable calendar days include host-blocked days and confirmed bookings; it is not confirmed occupancy.
- **Sentiment labels:** the public review file has no per-review star rating, so VADER compound scores are silver labels. Week 4 hand-labelled gold set will evaluate true classifier performance.
- **Language filter:** fast deterministic heuristic (length + ASCII ratio), validated against `langdetect` on a sample; high-recall but keeps some Latin-script non-English reviews, so themes and top terms use a stricter validated lexical English filter. Not a full multilingual detector.
- **Local execution only:** Spark runs in `local[*]` mode; no multi-node cluster is claimed.

## Data source and attribution

Data: Inside Airbnb public snapshots (London and New York), published under a Creative Commons licence and not endorsed by Airbnb. Only aggregate patterns are reported.

## Reports index

- `reports/exploration_report.txt` — initial dataset profiling.
- `reports/week2_pipeline_report.md` / `.json` — automated pipeline metrics and quality checks.
- `reports/Week2_Presentation_Report.md` — Week 2 narrative report.
- `reports/week2_delivery_report.md` — Week 2 checklist against course requirements.
- `reports/Week2_Submission_Report.pdf` — Week 2 submission PDF.
- `reports/week3_eda_report.md` — Week 3 exploratory BI report.
- `reports/Week3_BI_Report_Draft.md` / `.pdf` — Week 3 draft BI report.
- `reports/dashboard_v1.html` — Week 3 interactive Dashboard v1.
- `reports/dashboard_build_guide.md` — Power BI / Tableau rebuild guide.
- `reports/dashboard_exports/` — dashboard CSV extracts.
- `reports/figures/week3/` — static EDA figures.
- `docs/schema.md` — table schema and cleaning rules.
