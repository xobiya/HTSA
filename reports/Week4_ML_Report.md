# Week 4 Detailed Report: Machine Learning Model (Phase 1)

**Arba Minch University**  
**Course:** Big Data Analytics and Business Intelligence (G5SE A, Section A, 2019 E.C.)  
**Project:** Group F / Group 6 — Hospitality and Tourism Sentiment Analysis (Inside Airbnb)  
**Deliverable:** Week 4 — Machine Learning Model (Phase 1)  
**Course Guide Reference:** `Doc/MiniProject Sec A (2).pdf` (Deadline: Wed 16 Dec 2026; 25 pts ML Implementation + 5 pts Code Quality)  
**Cities:** London (GBP £, scraped 2026-09-19) and New York (USD $, scraped 2026-09-14)  
**Framework:** Apache Spark MLlib (`pyspark.ml`, PySpark 4.2.1)  
**Report Date:** 30 December 2026

**Team**

| No. | Name | ID |
|---:|---|---|
| 1 | Feleke Eshetu | NSR/388/15 |
| 2 | Temesgen Godebo | NSR/903/15 |
| 3 | Bemnet Kassa | NSR/159/15 |
| 4 | Roza Nega | NSR/799/15 |
| 5 | Tewodros Belay | NSR/2033/14 |
| 6 | Semira Bahru | NSR/840/15 |

---

## 1. Alignment with Mini Project Package Requirements (`MiniProject Sec A (2).pdf`)

This section maps every Week 4 requirement from the course guide directly to implemented code, verified execution outputs, and documentation.

| PDF Section | Requirement | Status | Codebase & Evidence |
|---|---|---|---|
| **Page 1 — Project Deliverables** | Trained, evaluated, and documented ML model code | **Completed** | Modular pipeline in `ml/src/`, saved Spark `PipelineModel` bundles in `ml/models/<city>/best_model/`, reports in `reports/` and `ml/reports/` |
| **Page 2 — ML Implementation (25 pts)** | Model accuracy, tuning, justification | **Completed** | 4 PySpark MLlib regressors + naive median baseline; justified in `ml/reports/algorithm_selection.md`; tuned via `CrossValidator`; beats baseline by **32.7% RMSE (London)** and **34.9% RMSE (New York)** |
| **Page 2 — Code Quality (5 pts)** | Documentation, modularity, reproducibility | **Completed** | Separated into `config/`, `src/`, `models/`, `outputs/`, `reports/`, `tests/`; fixed `seed = 42`; **7/7 automated tests passing** (`ml/tests/test_ml_pipeline.py`) |
| **Page 4 — Weekly Goal: Select ML algorithms** | Choose appropriate algorithms | **Completed** | Linear Regression (ElasticNet), Decision Tree, Random Forest, Gradient-Boosted Trees (GBT) |
| **Page 4 — Weekly Goal: Feature Engineering** | Create predictive features | **Completed** | `ml/src/feature_engineering.py` (density ratios, log transforms, regulatory/host flags, sentiment balance, review recency) |
| **Page 4 — Weekly Goal: Train initial models** | Fit & record initial models | **Completed** | Both untuned and tuned models trained and logged in `ml/outputs/metrics/week4_ml_results.json` & `model_comparison.csv` |
| **Page 6 — Step 6: Train/test split & CV** | Split and cross-validation setup | **Completed** | Leakage-safe 80/20 split (`seed = 42`) prior to fitting preprocessing; 3-fold `CrossValidator` on training split only *(5-fold noted for Week 5)* |
| **Page 6 — Step 6: Feature selection** | Select relevant features | **Completed** | `ml/src/feature_selection.py` (train-only Pearson correlation filter, `|r| >= 0.02`, top 30 numeric + booleans) |
| **Page 6 — Step 6: Hyperparameter tuning** | Optimize model parameters | **Completed** | `ml/src/tuning.py` using `ParamGridBuilder` + `CrossValidator` across all 4 models |
| **Page 6 — Step 6: Model evaluation** | Evaluate using relevant metrics | **Completed** | RMSE, MAE, MSE, R², MAPE on original currency scale (GBP/USD) + log-scale RMSE/MAE/R² |

---

## 2. ML Problem Definition

- **Problem statement:** Hosts, market analysts, and tourism planners observe public Airbnb listings, calendar availability, and guest reviews, but lack an automated model estimating an expected nightly asking price from listing attributes and guest experience signals.
- **ML approach:** **Supervised Regression** (modeled separately per city because London uses **GBP £** and New York uses **USD $**; pooling raw prices across currencies would bias error metrics).
- **Target variable:** `log1p(price_capped)` during training (`price_capped` is each listing's asking price capped at its city's 99th percentile). Predictions are transformed back via `expm1()` (clipped at `>= 0`) so metrics are reported in actual GBP (£) / USD ($).
- **Research question addressed (RQ5):** *Can machine learning models accurately predict nightly asking prices, and does adding review and VADER sentiment features improve accuracy beyond core listing and calendar features alone?*
- **Why ML is appropriate:** Asking prices depend on complex, non-linear interactions across room type, neighbourhood, capacity, minimum-night rules, amenities, and host/review signals that simple group medians cannot capture.

---

## 3. Dataset Description & Leakage Audit

**Source table:** `data/processed/listing_master` (curated output of the Week 2–3 PySpark ETL pipeline).

| Metric | London (GBP £) | New York (USD $) | Combined |
|---|---:|---:|---:|
| Total listings in `listing_master` | 91,954 | 29,918 | 121,872 |
| Valid-price listings (`price_is_valid = True`) | 59,881 (65.1%) | 19,396 (64.8%) | 79,277 (65.0%) |
| Missing/invalid price (excluded from regression) | 32,073 (34.9%) | 10,522 (35.2%) | 42,595 (35.0%) |
| Training rows (80%, `seed = 42`) | 48,117 | 15,626 | 63,743 |
| Held-out test rows (20%, `seed = 42`) | 11,764 | 3,770 | 15,534 |
| Duplicate `(city, listing_id)` keys | 0 | 0 | 0 |
| Median asking price | £175.00 | $182.34 | — |
| 99th-percentile cap (`price_capped` max) | £1,200.00 | $1,849.23 | — |
| Raw `price` skewness | 12.03 | 8.44 | — |
| `log1p(price_capped)` skewness | **0.15** | **0.39** | — |

**Leakage & unusable columns strictly excluded before training:**
- **Direct target leakage:** `estimated_revenue_l365d` (derived from `price × estimated_occupancy_l365d`), raw `price`, `price_capped`, `price_is_valid`.
- **Identifiers:** `listing_id`, `host_id`.
- **100%-null columns:** `host_response_rate`, `host_acceptance_rate`, `instant_bookable`, `neighbourhood_group_cleansed` (100% null in London).
- **Constant / redundant columns:** `geo_is_valid`, `neighbourhood_in_geojson`, `is_active_listing`, `city`, `sentiment_sum` (`review_count_english × avg_sentiment`), `calendar_days`, `available_days`, `unavailable_days`, `availability_rate` (`1 − occupancy_proxy`).

---

## 4. Feature Engineering, Preprocessing & Feature Selection

All cross-row statistics (medians, outlier clipping bounds, rare-category lists, correlation filters, scalers, and encoders) are fit **strictly on the training split** to prevent data leakage.

### 4.1 Preprocessing (`ml/src/preprocessing.py`)
- Nullable booleans cast to `1.0 / 0.0` (null → `0.0`).
- Missing/blank categorical strings filled with `'UNKNOWN'`.
- Rare categories below training frequency thresholds grouped into `'OTHER'` (`neighbourhood_cleansed >= 20`, `property_type >= 25`, keeping 33 neighbourhoods / 31 property types in London and 107 / 21 in New York).
- Missing numeric features imputed with **training-set approximate medians**.
- Heavily skewed positive covariates (`minimum_nights`, `maximum_nights`, `host_listings_count`, `calculated_host_listings_count`, `distance_to_center_km`) clipped at training-set **99.5th percentile**.

### 4.2 Feature Engineering (`ml/src/feature_engineering.py`)
- **Capacity & density ratios:** `beds_per_guest`, `bedrooms_per_guest`, `bathrooms_per_bedroom`.
- **Log transforms:** `log_minimum_nights`, `log_host_listings_count`, `log_distance_to_center_km`, `log_review_count_total`.
- **Host / regulatory flags:** `is_multi_listing_host`, `short_stay_allowed` (`minimum_nights <= 7`), `has_any_english_review`.
- **Review / sentiment features:** `sentiment_balance` (`share_positive − share_negative`), `days_since_last_review`, `rating_minus_city_neutral`.

### 4.3 Feature Selection (`ml/src/feature_selection.py`)
Applied on the training split only using Pearson correlation ranking (`|r| >= 0.02`, capped at top 30 numeric features plus boolean indicators):
- **London (`core_plus_sentiment`):** 40 numeric/boolean + 3 categorical features (`room_type`, `neighbourhood_cleansed`, `property_type`).
- **New York (`core_plus_sentiment`):** 40 numeric/boolean + 3 categorical features.

---

## 5. Algorithm Selection & Hyperparameter Tuning

Four complementary **PySpark MLlib** regression algorithms were selected alongside a non-ML reference benchmark:

| Algorithm | Inductive Bias | Why Selected | Tuned Hyperparameter Grid |
|---|---|---|---|
| **Neighbourhood × Room-Type Median Baseline** | Non-ML lookup | Reflects Week 3 EDA benchmark | None |
| **Linear Regression (ElasticNet)** | Regularized linear (`StandardScaler` + OHE) | Fast, interpretable linear baseline | `regParam ∈ {0.001, 0.01, 0.1}`, `elasticNetParam ∈ {0.0, 0.5}` |
| **Decision Tree Regressor** | Single non-linear tree | Interpretable threshold interactions | `maxDepth ∈ {6, 10, 14}`, `minInstancesPerNode ∈ {5, 20}` |
| **Random Forest Regressor** | Bagged tree ensemble | Variance reduction, robust to noise | `numTrees ∈ {20, 40}`, `maxDepth ∈ {8, 10}` |
| **Gradient-Boosted Trees (GBT)** | Boosted tree ensemble | Sequential residual correction for tabular accuracy | `maxIter ∈ {20, 40}`, `maxDepth ∈ {4, 6}` |

*(RBF-kernel SVR was excluded because it is not natively implemented in PySpark MLlib and scales poorly to ~48,000 training rows.)*

**Cross-Validation Strategy:** `CrossValidator` with **3 folds** (`parallelism = 1`, `maxBins = 32`, `seed = 42`) optimizing log-scale RMSE strictly on the training split. 3-fold CV was used for computational practicality on a single 4 GB local Spark JVM; upgrading to 5-fold CV is planned for Week 5.

---

## 6. Actual Experimental Results (Held-Out Test Set)

### 6.1 London (GBP £) — `n_train = 48,117`, `n_test = 11,764`

| Model | Stage | CV log RMSE | Test RMSE (£) | Test MAE (£) | Test R² (£) | Test MAPE | Test log RMSE | Test log R² | Best Parameters |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| Neighbourhood × Room-Type Median | baseline | — | 169.23 | 93.93 | 0.2265 | 40.00% | 0.5203 | 0.4990 | — |
| Linear Regression (ElasticNet) | untuned | — | 196.22 | 67.23 | −0.0399 | 29.27% | 0.3802 | 0.7324 | default |
| Linear Regression (ElasticNet) | tuned | 0.3930 | 195.13 | 67.19 | −0.0285 | 29.26% | 0.3802 | 0.7325 | `regParam=0.001, elasticNetParam=0.0` |
| Decision Tree Regressor | untuned | — | 134.12 | 74.19 | 0.5142 | 33.90% | 0.4300 | 0.6577 | default |
| Decision Tree Regressor | tuned | 0.4096 | 122.62 | 66.67 | 0.5939 | 30.19% | 0.3912 | 0.7168 | `maxDepth=10, minInstancesPerNode=20` |
| Random Forest Regressor | untuned | — | 122.08 | 64.88 | 0.5975 | 29.00% | 0.3784 | 0.7351 | default |
| Random Forest Regressor | tuned | **0.3790** | 116.77 | 61.89 | 0.6317 | 27.70% | 0.3642 | 0.7546 | `numTrees=40, maxDepth=10` |
| Gradient-Boosted Trees (GBT) | untuned | — | 117.13 | 62.43 | 0.6294 | 27.99% | 0.3674 | 0.7502 | default |
| **Gradient-Boosted Trees (GBT)** | **tuned** | 0.3794 | **113.96** | **60.82** | **0.6492** | **27.17%** | **0.3576** | **0.7633** | `maxDepth=6, maxIter=40` |
| GBT (Core Only — RQ5) | ablation | — | 113.83 | 61.40 | 0.6500 | 27.56% | 0.3601 | 0.7601 | `maxDepth=6, maxIter=40` |

### 6.2 New York (USD $) — `n_train = 15,626`, `n_test = 3,770`

| Model | Stage | CV log RMSE | Test RMSE ($) | Test MAE ($) | Test R² ($) | Test MAPE | Test log RMSE | Test log R² | Best Parameters |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| Neighbourhood × Room-Type Median | baseline | — | 264.32 | 139.36 | 0.2427 | 47.95% | 0.6594 | 0.3795 | — |
| Linear Regression (ElasticNet) | untuned | — | 257.14 | 94.94 | 0.2833 | 28.99% | 0.3896 | 0.7834 | default |
| Linear Regression (ElasticNet) | tuned | 0.3841 | 251.66 | 94.59 | 0.3135 | 28.97% | 0.3896 | 0.7834 | `regParam=0.001, elasticNetParam=0.5` |
| Decision Tree Regressor | untuned | — | 210.74 | 106.49 | 0.5186 | 36.18% | 0.4727 | 0.6812 | default |
| Decision Tree Regressor | tuned | 0.4059 | 186.12 | 91.24 | 0.6245 | 29.65% | 0.3979 | 0.7741 | `maxDepth=14, minInstancesPerNode=20` |
| Random Forest Regressor | untuned | — | 182.29 | 86.93 | 0.6398 | 27.74% | 0.3746 | 0.7998 | default |
| **Random Forest Regressor** | **tuned** | **0.3549** | **171.95** | **80.87** | **0.6795** | **25.56%** | **0.3522** | **0.8229** | `numTrees=40, maxDepth=10` |
| Gradient-Boosted Trees (GBT) | untuned | — | 180.29 | 88.96 | 0.6477 | 28.34% | 0.3815 | 0.7924 | default |
| Gradient-Boosted Trees (GBT) | tuned | 0.3747 | 173.76 | 83.95 | 0.6727 | 26.85% | 0.3668 | 0.8080 | `maxDepth=6, maxIter=40` |
| Random Forest (Core Only — RQ5) | ablation | — | 173.16 | 81.67 | 0.6750 | 25.88% | 0.3564 | 0.8187 | `numTrees=40, maxDepth=10` |

### 6.3 Interpretation & RQ5 Sentiment Ablation

1. **Improvement over Baseline:** Tuned GBT reduced London RMSE by **32.7%** (£169.23 → £113.96) and MAE by **35.2%**. Tuned Random Forest reduced New York RMSE by **34.9%** ($264.32 → $171.95) and MAE by **42.0%**.
2. **Hyperparameter Tuning Effect:** Tuning improved every model over its untuned default (e.g., London Decision Tree RMSE £134.12 → £122.62; NY Random Forest RMSE $182.29 → $171.95).
3. **Diagnostic Insight on Linear Regression:** London Linear Regression achieved strong log-scale accuracy (`log R² = 0.7325`, MAE = £67.19) but negative currency-scale R² (`−0.0285`) because naive `expm1()` magnifies a small number of large positive log-space errors into extreme GBP squared errors.
4. **RQ5 Sentiment Ablation:**
   - **New York (Random Forest):** Adding review/sentiment features improved **every metric** (RMSE $173.16 → **$171.95**, R² 0.6750 → **0.6795**, log RMSE 0.3564 → **0.3522**).
   - **London (GBT):** Adding review/sentiment features improved **log RMSE** (0.3601 → **0.3576**), **MAE** (£61.40 → **£60.82**), and **MAPE** (27.56% → **27.17%**), while currency-scale RMSE changed by +£0.14.
5. **Top Predictive Features:**
   - **London (GBT):** `room_type__ohe_Entire home/apt` (23.0%), `log_distance_to_center_km` (9.5%), `bathrooms` (8.1%), `amenity_count` (4.1%), `longitude` (3.4%), `avg_sentiment` (3.4%, rank #6).
   - **New York (Random Forest):** `log_minimum_nights` (9.2%), `room_type__ohe_Entire home/apt` (9.1%), `accommodates` (8.4%), `minimum_nights` (8.1%), `short_stay_allowed` (7.5%).

![Model Comparison](../ml/outputs/figures/fig01_model_comparison.png)

![RQ5 Ablation](../ml/outputs/figures/fig05_rq5_ablation.png)

![London Feature Importance](../ml/outputs/figures/fig04_london_feature_importance.png)

![New York Feature Importance](../ml/outputs/figures/fig04_new_york_feature_importance.png)

---

## 7. Reproducibility, Software Quality & Automated Testing

- **Saved models:** `ml/models/london/best_model/`, `ml/models/new_york/best_model/`, each paired with `preprocessing_artifacts.json`.
- **Interactive UI:** `ml/app.py` (`http://127.0.0.1:8501`) unifies the Week 3 BI Dashboard v1, EDA figures, live Week 4 ML price predictor, model comparison table, ML diagnostic charts, and Markdown reports in one sidebar menu.
- **Automated unit & integration tests (`ml/tests/test_ml_pipeline.py`):** Executed with `python -m unittest ml.tests.test_ml_pipeline -v` — caught and fixed a real type-casting bug in `ml/src/predict.py` (`is_multi_listing_host`), then passed **7/7 tests (`OK`, 95.8s)** covering dataset integrity, zero target leakage, metric math, preprocessing/FE, artifact existence, and live saved-model inference.

---

## 8. Limitations & Week 5 (Phase 2) Plan

**Limitations**
- `listings.price` represents advertised asking price rather than confirmed booking price.
- VADER sentiment scores are lexicon-based silver labels (not hand-labeled ground truth).
- Local 4 GB JVM constraints limited hyperparameter search to 3-fold CV with `maxBins = 32`.
- Naive `expm1()` inversion omits Duan's smearing variance-bias correction.

**Planned for Week 5 (Phase 2)**
- Re-run winning models with **5-fold CV** and expanded hyperparameter grids.
- Evaluate Duan's smearing correction for log-to-currency re-transformation.
- Add **supervised TF-IDF sentiment classification** on a hand-labeled gold set.
- Finalize the integrated report and live demo preparation for Week 6.

---

## 9. Screenshots & Live Demo Evidence

Replace each box below with your captured screenshot before final submission.

<div style="border: 2px dashed #94a3b8; border-radius: 6px; padding: 36px 16px; text-align: center; background: #f8fafc; color: #475569; margin: 12px 0;">
  <strong>[ Screenshot 1 — Terminal: ML Pipeline Execution Output ]</strong><br>
  Capture the output of <code>python -m ml.src.train</code> showing London &amp; New York model training completion.
</div>

<div style="border: 2px dashed #94a3b8; border-radius: 6px; padding: 36px 16px; text-align: center; background: #f8fafc; color: #475569; margin: 12px 0;">
  <strong>[ Screenshot 2 — Terminal: Automated Test Suite (7/7 Passing) ]</strong><br>
  Capture the output of <code>python -m unittest ml.tests.test_ml_pipeline -v</code> showing <code>OK</code>.
</div>

<div style="border: 2px dashed #94a3b8; border-radius: 6px; padding: 36px 16px; text-align: center; background: #f8fafc; color: #475569; margin: 12px 0;">
  <strong>[ Screenshot 3 — Web UI: Live Price Predictor (London / New York) ]</strong><br>
  Capture <code>http://127.0.0.1:8501</code> → <strong>Price Predictor</strong> tab with a completed prediction result visible.
</div>

<div style="border: 2px dashed #94a3b8; border-radius: 6px; padding: 36px 16px; text-align: center; background: #f8fafc; color: #475569; margin: 12px 0;">
  <strong>[ Screenshot 4 — Web UI: Model Comparison &amp; Reports Tab ]</strong><br>
  Capture <code>http://127.0.0.1:8501</code> → <strong>Model Comparison</strong> or <strong>BI Dashboard v1</strong> tab.
</div>

---

## 10. How to Reproduce

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"

# Train, cross-validate, tune & evaluate all models
python -m ml.src.train --cities london new_york --folds 3 --seed 42

# Generate diagnostic charts
python -m ml.src.visualize

# Run automated test suite
python -m unittest ml.tests.test_ml_pipeline -v

# Launch unified Web App (dashboards + live ML predictor + reports)
python -m ml.app
```

---

## 11. References

- Inside Airbnb public snapshots (London 2026-09-19, New York 2026-09-14). https://insideairbnb.com/get-the-data/
- Apache Spark 4.2.1 MLlib Documentation. https://spark.apache.org/docs/latest/ml-guide.html
- Hutto, C. J. & Gilbert, E. (2014). *VADER: A Parsimonious Rule-based Model for Sentiment Analysis of Social Media Text*. Proceedings of ICWSM.
- Course Guide: *Big Data Analytics and Business Intelligence — Mini Project Package, Section A* (`Doc/MiniProject Sec A (2).pdf`).
