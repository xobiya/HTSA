# Week 4 Machine Learning Pipeline (Phase 1)

Modular **PySpark MLlib** regression pipeline for predicting Inside Airbnb nightly asking prices (`log1p(price_capped)`) separately for **London (GBP £)** and **New York (USD $)**, including a controlled **RQ5 ablation** testing whether VADER sentiment and review features improve price prediction.

## Structure

```text
ml/
├── config/ml_config.py            # Paths, feature groups, leakage exclusions, CV settings
├── src/
│   ├── data_loader.py             # Parquet loading & reproducible 80/20 split
│   ├── preprocessing.py           # Train-only median imputation, rare-category grouping, clipping
│   ├── feature_engineering.py     # Ratios, log transforms, short-stay & sentiment features
│   ├── feature_selection.py       # Train-only Pearson correlation filtering
│   ├── model_selection.py         # Spark MLlib pipelines & hyperparameter grids
│   ├── tuning.py                  # 5-fold CrossValidator hyperparameter tuning
│   ├── evaluate.py                # Currency- & log-scale metrics + median baseline
│   ├── visualize.py               # Actual vs. pred, residual, feature importance & RQ5 charts
│   ├── train.py                   # End-to-end training & experiment orchestrator
│   └── predict.py                 # Load saved PipelineModel and score new listings
├── models/<city>/best_model/      # Saved winning Spark PipelineModel per city
├── outputs/
│   ├── metrics/                   # week4_ml_results.json, model_comparison.csv, feature importances
│   ├── predictions/               # Held-out test predictions for best models
│   └── figures/                   # Diagnostic PNG visualizations
├── reports/                       # Academic Markdown reports
└── tests/test_ml_pipeline.py      # Automated stdlib unittest suite
```

## How to Run

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"

# 1. Train, cross-validate (5-fold), tune, and evaluate all models for both cities
python -m ml.src.train --cities london new_york --folds 5 --seed 42

# 2. Generate diagnostic figures from actual experiment outputs
python -m ml.src.visualize

# 3. Run automated unit & integration tests
python -m unittest ml.tests.test_ml_pipeline -v
```
