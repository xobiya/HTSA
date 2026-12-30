# Week 4 Implementation Report: Machine Learning Model (Phase 1)

**Arba Minch University**  
**Course:** Big Data Analytics and Business Intelligence (G5SE A, Section A, 2019 E.C.)  
**Project:** Group F / Group 6 — Hospitality and Tourism Sentiment Analysis (Inside Airbnb)  
**Deliverable:** Week 4 — Machine Learning Model (Phase 1)  
**Framework:** Apache Spark MLlib (`pyspark.ml`, PySpark 4.2.1)  
**Date:** 30 December 2026

---

## 1. Introduction
This report documents the Phase 1 Machine Learning implementation for predicting Inside Airbnb nightly asking prices in **London (GBP £)** and **New York (USD $)**. The ML pipeline builds directly on the curated `data/processed/listing_master` Parquet table produced by the Week 2–3 PySpark ETL pipeline, preserving existing repository components without restructuring.

## 2. Problem Definition
- **Problem statement:** Hosts and market analysts observe public listings, availability, and guest reviews, but lack an automated baseline that estimates an expected nightly asking price from listing attributes and guest experience signals.
- **ML task type:** **Supervised Regression** (modeled separately per city because London is priced in GBP £ and New York in USD $).
- **Target variable:** `log1p(price_capped)` during training, inverted with `expm1()` (clipped at ≥ 0) for evaluation on the original currency scale (`price_capped`, capped at each city's 99th percentile).
- **Research question addressed:** **RQ5** — *Can machine learning models accurately predict nightly asking prices, and does adding review/sentiment features improve predictive accuracy over core listing and calendar features alone?*

## 3. Dataset Description
From `data/processed/listing_master` (**121,872 total listings × 78 columns**, 0 duplicate `(city, listing_id)` keys):
- **London:** 59,881 valid-price listings (`train = 48,117`, `test = 11,764`). Median £175, 99th-pct cap £1,200. Raw skewness **12.03** → `log1p(price_capped)` skewness **0.15**.
- **New York:** 19,396 valid-price listings (`train = 15,626`, `test = 3,770`). Median $182.34, 99th-pct cap $1,849.23. Raw skewness **8.44** → `log1p(price_capped)` skewness **0.39**.
- Listings with missing/invalid price (~35% in both cities) are excluded from supervised price regression. Full details are documented in `ml/reports/dataset_analysis.md`.

## 4. Data Preprocessing (Leakage-Safe)
All cross-row statistics are fit **strictly on the training split** (`ml/src/preprocessing.py`):
- **Excluded columns:** `estimated_revenue_l365d` (direct target leakage: `price × estimated_occupancy_l365d`), raw `price`/`price_capped`/`price_is_valid`, identifiers (`listing_id`, `host_id`), 100%-null columns (`host_response_rate`, `host_acceptance_rate`, `instant_bookable`, `neighbourhood_group_cleansed`), constant columns, and redundant collinear columns (`sentiment_sum`, `availability_rate`, `available_days`, `unavailable_days`, `calendar_days`).
- **Imputation:** Nullable booleans converted to `1.0 / 0.0`; missing categoricals filled with `'UNKNOWN'`; missing numerics imputed with **training-set approximate medians**.
- **Outlier clipping & rare categories:** Extreme positive covariates (`minimum_nights`, `maximum_nights`, `host_listings_count`, `calculated_host_listings_count`, `distance_to_center_km`) clipped at training-set 99.5th percentile; rare categories below `min_freq` grouped into `'OTHER'`.

## 5. Feature Engineering
Implemented deterministically in `ml/src/feature_engineering.py`:
- **Capacity/density ratios:** `beds_per_guest`, `bedrooms_per_guest`, `bathrooms_per_bedroom`.
- **Log transforms:** `log_minimum_nights`, `log_host_listings_count`, `log_distance_to_center_km`, `log_review_count_total`.
- **Domain/regulatory indicators:** `is_multi_listing_host`, `short_stay_allowed` (`minimum_nights <= 7`), `has_any_english_review`.
- **Review/sentiment dynamics:** `sentiment_balance` (`share_positive − share_negative`), `days_since_last_review`, `rating_minus_city_neutral`.

## 6. Feature Selection
Implemented on the **training split only** (`ml/src/feature_selection.py`) using Pearson correlation ranking (`|r| >= 0.02`, capped at top 30 numeric features plus boolean indicators):
- **London (`core_plus_sentiment`):** 40 numeric/boolean + 3 categorical features (`room_type`, `neighbourhood_cleansed`, `property_type`).
- **New York (`core_plus_sentiment`):** 40 numeric/boolean + 3 categorical features.

## 7. Algorithm Selection and Justification
Four PySpark MLlib regression algorithms plus one non-ML benchmark were evaluated (detailed in `ml/reports/algorithm_selection.md`):
1. **Neighbourhood × Room-Type Median Baseline** (reference benchmark).
2. **Linear Regression (ElasticNet)** — interpretable regularized linear baseline (with `StandardScaler`).
3. **Decision Tree Regressor** — interpretable single non-linear tree.
4. **Random Forest Regressor** — bagged ensemble reducing variance.
5. **Gradient-Boosted Trees (GBT)** — boosted ensemble capturing complex tabular interactions.

*(RBF-kernel SVR was excluded because it is not implemented natively in PySpark MLlib and scales poorly to ~48K rows.)*

## 8. Training Methodology, Splitting, and Cross-Validation
- **Train/Test Split:** Reproducible **80/20 random split** (`seed = 42`) performed **before** fitting preprocessing or feature selection.
- **Cross-Validation:** **3-fold `CrossValidator`** (`parallelism = 1`, `maxBins = 32`) on the training split only. *3-fold CV was used for computational practicality on a single 4 GB local Spark JVM; upgrading to 5-fold CV is planned for Week 5.*
- **Hyperparameter Tuning:** Grid search over regularization, depth, leaf size, tree count, and boosting iterations (`ml/src/tuning.py`).

## 9. Evaluation Metrics & Experimental Results

### London (GBP £) — Best: Tuned GBT (`maxDepth=6, maxIter=40`)
- **RMSE:** £113.96 (vs £169.23 median baseline, **−32.7%**)
- **MAE:** £60.82 (vs £93.93 baseline, **−35.2%**)
- **R²:** 0.6492 (log R²: **0.7633**; log RMSE: **0.3576**)
- **MAPE:** 27.17%

### New York (USD $) — Best: Tuned Random Forest (`numTrees=40, maxDepth=10`)
- **RMSE:** $171.95 (vs $264.32 median baseline, **−34.9%**)
- **MAE:** $80.87 (vs $139.36 baseline, **−42.0%**)
- **R²:** 0.6795 (log R²: **0.8229**; log RMSE: **0.3522**)
- **MAPE:** 25.56%

### Model Comparison Highlights
Full table of untuned, tuned, baseline, and ablation runs is in `ml/reports/model_evaluation.md` and `ml/outputs/metrics/model_comparison.csv`.
- **Best overall balance of accuracy and efficiency:** **Random Forest Regressor** (won New York outright in 245.9 s CV; runner-up in London within £2.81 RMSE of GBT).
- **Most interpretable:** Linear Regression (ElasticNet) and Decision Tree Regressor.
- **Key diagnostic finding:** Tuned Linear Regression achieved strong log-scale R² (0.7325 London / 0.7834 NY) but weak currency-scale R² (−0.0285 London / 0.3135 NY) because `expm1()` magnifies extreme positive log-space errors into large squared currency errors.

### RQ5 Sentiment Ablation
- **New York (Random Forest):** Adding review/sentiment features **improved every metric** (RMSE $173.16 → **$171.95**, R² 0.6750 → **0.6795**, log RMSE 0.3564 → **0.3522**).
- **London (GBT):** Adding review/sentiment features improved **log RMSE** (0.3601 → **0.3576**), **MAE** (£61.40 → **£60.82**), and **MAPE** (27.56% → **27.17%**), while raw currency RMSE was essentially unchanged (£113.83 vs £113.96).

## 10. Limitations
1. **Asking price vs. booking price:** `listings.price` reflects advertised asking prices, not realized transaction prices.
2. **Silver sentiment labels:** VADER compound scores are rule-based lexicon labels, not hand-labeled ground truth.
3. **Single-machine Spark execution:** 3-fold CV was used with `maxBins = 32` to fit within local JVM memory.
4. **Log-transform re-transformation bias:** Applying naive `expm1(pred_log)` omits Duan's smearing / variance correction ($\exp(\hat{y} + \sigma^2/2) - 1$), which can be evaluated in Week 5.

## 11. Preparation for Week 5 (Phase 2)
The modular `ml/` package is structured cleanly for Week 5:
- Re-run winning models with **5-fold CV** and expanded hyperparameter grids (including `stepSize` tuning for GBT).
- Test Duan's smearing / bias correction when inverting `log1p` predictions to currency scale.
- Add **TF-IDF supervised sentiment classification** (using a hand-labeled gold set) alongside the price regression model.
- Integrate the saved `ml/models/<city>/best_model` bundles into an interactive demo application alongside Dashboard v1.

## 12. Conclusion
Week 4 (Phase 1) delivers a complete, reproducible, leakage-safe PySpark MLlib regression pipeline with real experimental results across London and New York, beating the neighbourhood-and-room-type median baseline by **32.7% RMSE (London)** and **34.9% RMSE (New York)**. Saved model bundles, diagnostic figures, CSV/JSON metrics, and automated unit tests are ready for Week 5 refinement.

## 13. References
- Inside Airbnb public snapshots (London 2026-09-19, New York 2026-09-14). https://insideairbnb.com/get-the-data/
- Apache Spark 4.2.1 MLlib Documentation. https://spark.apache.org/docs/latest/ml-guide.html
- Hutto, C. J. & Gilbert, E. (2014). *VADER: A Parsimonious Rule-based Model for Sentiment Analysis of Social Media Text*. ICWSM.
