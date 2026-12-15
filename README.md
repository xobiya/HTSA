# Group F - Hospitality & Tourism Sentiment Analysis

Big Data Analytics & Business Intelligence mini project (Section A, 2019 E.C).

This repository contains the local PySpark pipeline and analysis workspace for the Group F project using Inside Airbnb data (London and New York).

## Project goal

Combine structured Airbnb listing/pricing data with guest review text and neighbourhood boundaries to:
- analyze guest sentiment and price/availability patterns,
- build BI dashboards,
- train sentiment and price models for decision support.

## Current workspace status

- Python venv: `.venv` (Python 3.10.0)
- PySpark: installed (`requirements.txt`)
- Raw data staged in `data/raw/london` and `data/raw/new_york`
- Spark smoke test: passes (`test_spark.py`) when PySpark Python env vars are set (see below)
- Week 2 ETL pipeline: implemented and executed (`src/pipeline.py`), with Parquet outputs in `data/processed/` and reports in `reports/`

## Folder layout

```text
C:\HTSA
├── data/
│   ├── raw/            # Original downloaded datasets (do not overwrite)
│   ├── processed/      # Cleaned/transformed Parquet outputs
│   └── outputs/        # Analysis/model outputs
├── Doc/                # Proposal and course mini-project guide PDFs
├── notebooks/          # Exploration/experiments
├── reports/            # Generated reports
├── src/                # Pipeline code
│   ├── __init__.py
│   ├── config.py       # Paths, cities, and selected column schemas
│   ├── spark_session.py# SparkSession builder
│   ├── ingestion.py    # Raw CSV.GZ loading utilities
│   ├── exploration.py  # Initial data profiling script
│   ├── cleaning.py     # Type casting, price/date/boolean/text cleaning, dedupe
│   ├── transformation.py # Joins and summary aggregations
│   ├── quality_checks.py # Null, duplicate, and join-match checks
│   └── pipeline.py     # End-to-end Week 2 ETL runner
├── test_spark.py
├── requirements.txt
└── setup.txt
```

## Setup / run (Windows PowerShell)

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1

# Required on this machine so Spark workers use the venv Python
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"

python .\test_spark.py
```

## Data exploration

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
python .\src\exploration.py
```

## Week 2 ETL pipeline

Run the full PySpark ETL pipeline (ingests `listings`, `calendar`, and `reviews` for London and New York, cleans/merges them, writes Parquet to `data/processed/`, and generates `reports/week2_pipeline_report.md` and `.json`):

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
python .\src\pipeline.py
```

To run for a single city:

```powershell
python .\src\pipeline.py --cities london
```

## Reports

- `reports/exploration_report.txt` — Initial dataset profiling
- `reports/week2_pipeline_report.md` / `.json` — Pipeline run metrics and data-quality checks
- `reports/Week2_Presentation_Report.md` — Week 2 presentation summary
- `reports/week2_delivery_report.md` — Week 2 deliverable checklist against course requirements

## Notes

- Keep `data/raw` immutable.
- Use local Spark mode (`local[*]`) for this project; do not claim multi-node cluster execution.
- Calendar availability is an occupancy proxy (not confirmed bookings).
- Advertised calendar/listing prices are asking prices (not confirmed revenue).
