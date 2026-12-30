# Model Evaluation and Comparison Report — Week 4 (Phase 1)

**Framework:** PySpark MLlib 4.2.1  
**Evaluation Split:** 80% Training / 20% Held-Out Test (`random_seed = 42`)  
**Cross-Validation:** 3-Fold CV on Training Split Only (`parallelism = 1`, `maxBins = 32`)  
**Target Transformation:** Trained on `log1p(price_capped)`; evaluated on **both** log scale and inverted original currency scale (`expm1(pred)`, GBP £ / USD $).

---

## 1. London Results (GBP £) — `n_train = 48,117`, `n_test = 11,764`

| Model | Stage | CV log RMSE | Test RMSE (£) | Test MAE (£) | Test R² (£) | Test MAPE | Test log RMSE | Test log R² | Time (s) | Best Hyperparameters |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Neighbourhood × Room-Type Median | baseline | — | 169.23 | 93.93 | 0.2265 | 40.00% | 0.5203 | 0.4990 | 0.0 | — |
| Linear Regression (ElasticNet) | untuned | — | 196.22 | 67.23 | −0.0399 | 29.27% | 0.3802 | 0.7324 | 21.7 | default |
| Linear Regression (ElasticNet) | tuned | 0.3930 | 195.13 | 67.19 | −0.0285 | 29.26% | 0.3802 | 0.7325 | 83.1 | `regParam=0.001, elasticNetParam=0.0` |
| Decision Tree Regressor | untuned | — | 134.12 | 74.19 | 0.5142 | 33.90% | 0.4300 | 0.6577 | 5.7 | default |
| Decision Tree Regressor | tuned | 0.4096 | 122.62 | 66.67 | 0.5939 | 30.19% | 0.3912 | 0.7168 | 135.5 | `maxDepth=10, minInstancesPerNode=20` |
| Random Forest Regressor | untuned | — | 122.08 | 64.88 | 0.5975 | 29.00% | 0.3784 | 0.7351 | 16.6 | default |
| Random Forest Regressor | tuned | **0.3790** | 116.77 | 61.89 | 0.6317 | 27.70% | 0.3642 | 0.7546 | 260.1 | `numTrees=40, maxDepth=10` |
| Gradient-Boosted Trees (GBT) | untuned | — | 117.13 | 62.43 | 0.6294 | 27.99% | 0.3674 | 0.7502 | 47.1 | default |
| **Gradient-Boosted Trees (GBT)** | **tuned** | 0.3794 | **113.96** | **60.82** | **0.6492** | **27.17%** | **0.3576** | **0.7633** | —* | `maxDepth=6, maxIter=40` |
| GBT (Core Only — RQ5 Ablation) | ablation | — | 113.83 | 61.40 | 0.6500 | 27.56% | 0.3601 | 0.7601 | 87.8 | `maxDepth=6, maxIter=40` |

*\*Wall-clock timer for London GBT CV (13,963 s) included a host sleep/resume window between 09:50 and 13:42 local time; single-fit London GBT runtime was 47.1 s (untuned) and 87.8 s (ablation).*

### Key London Observations
- **Best-performing model:** **Tuned GBT** — **32.7% lower RMSE** (£113.96 vs £169.23) and **35.2% lower MAE** (£60.82 vs £93.93) than the median baseline.
- **Why Linear Regression has negative currency-scale R² (−0.0285) despite strong log R² (0.7325):** Because predictions are made in log space, a small number of extreme positive log-space errors expand exponentially under `expm1()`, heavily penalizing squared error (RMSE/R²) on the original GBP scale even though MAE (£67.19) and MAPE (29.26%) remain competitive.
- **Top 5 features (London GBT):** `room_type__ohe_Entire home/apt` (23.0%), `log_distance_to_center_km` (9.5%), `bathrooms` (8.1%), `amenity_count` (4.1%), `longitude` (3.4%), followed closely by **`avg_sentiment` (3.4%, rank #6)**.

---

## 2. New York Results (USD $) — `n_train = 15,626`, `n_test = 3,770`

| Model | Stage | CV log RMSE | Test RMSE ($) | Test MAE ($) | Test R² ($) | Test MAPE | Test log RMSE | Test log R² | Time (s) | Best Hyperparameters |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Neighbourhood × Room-Type Median | baseline | — | 264.32 | 139.36 | 0.2427 | 47.95% | 0.6594 | 0.3795 | 0.0 | — |
| Linear Regression (ElasticNet) | untuned | — | 257.14 | 94.94 | 0.2833 | 28.99% | 0.3896 | 0.7834 | 6.6 | default |
| Linear Regression (ElasticNet) | tuned | 0.3841 | 251.66 | 94.59 | 0.3135 | 28.97% | 0.3896 | 0.7834 | 107.6 | `regParam=0.001, elasticNetParam=0.5` |
| Decision Tree Regressor | untuned | — | 210.74 | 106.49 | 0.5186 | 36.18% | 0.4727 | 0.6812 | 5.7 | default |
| Decision Tree Regressor | tuned | 0.4059 | 186.12 | 91.24 | 0.6245 | 29.65% | 0.3979 | 0.7741 | 146.1 | `maxDepth=14, minInstancesPerNode=20` |
| Random Forest Regressor | untuned | — | 182.29 | 86.93 | 0.6398 | 27.74% | 0.3746 | 0.7998 | 11.1 | default |
| **Random Forest Regressor** | **tuned** | **0.3549** | **171.95** | **80.87** | **0.6795** | **25.56%** | **0.3522** | **0.8229** | 245.9 | `numTrees=40, maxDepth=10` |
| Gradient-Boosted Trees (GBT) | untuned | — | 180.29 | 88.96 | 0.6477 | 28.34% | 0.3815 | 0.7924 | 46.3 | default |
| Gradient-Boosted Trees (GBT) | tuned | 0.3747 | 173.76 | 83.95 | 0.6727 | 26.85% | 0.3668 | 0.8080 | 607.7 | `maxDepth=6, maxIter=40` |
| Random Forest (Core Only — RQ5) | ablation | — | 173.16 | 81.67 | 0.6750 | 25.88% | 0.3564 | 0.8187 | 27.2 | `numTrees=40, maxDepth=10` |

### Key New York Observations
- **Best-performing model:** **Tuned Random Forest** — **34.9% lower RMSE** ($171.95 vs $264.32) and **42.0% lower MAE** ($80.87 vs $139.36) than the median baseline, and explains **82.3% of log-price variance** (`log R² = 0.8229`).
- **Best balance of speed, CV stability, and accuracy:** Random Forest completed 3-fold CV in **245.9 s** (2.5× faster than GBT at 607.7 s) while outperforming GBT on every single metric.
- **Top 5 features (New York Random Forest):** `log_minimum_nights` (9.2%), `room_type__ohe_Entire home/apt` (9.1%), `accommodates` (8.4%), `minimum_nights` (8.1%), `short_stay_allowed` (7.5%) — confirming that NYC's short-term rental minimum-night regime strongly structures asking prices.

---

## 3. RQ5 Ablation — Does Adding Sentiment Improve Price Prediction?

| City | Winning Model | Core-Only RMSE | Core+Sentiment RMSE | Δ RMSE | Core-Only R² | Core+Sentiment R² | Δ log RMSE |
|---|---|---:|---:|---:|---:|---:|---:|
| London | GBT (`maxDepth=6, maxIter=40`) | £113.83 | £113.96 | +£0.14 | 0.6500 | 0.6492 | **−0.0025** (improved) |
| New York | Random Forest (`numTrees=40, maxDepth=10`) | $173.16 | **$171.95** | **−$1.21** | 0.6750 | **0.6795** | **−0.0042** (improved) |

**Conclusion for RQ5:** Structural, location, and minimum-night features carry the vast majority of predictive signal. Adding review and VADER sentiment features produces a **modest, consistent improvement in log-scale RMSE and MAE in both cities** (and in raw currency RMSE/R² for New York).

---

## 4. Diagnostic Figures

All figures are saved in `ml/outputs/figures/`:
- `fig01_model_comparison.png` — RMSE and R² comparison across tuned models and baseline
- `fig02_london_actual_vs_pred.png`, `fig02_new_york_actual_vs_pred.png` — Actual vs. predicted scatter plots
- `fig03_london_residuals.png`, `fig03_new_york_residuals.png` — Residual vs. predicted and error distributions
- `fig04_london_feature_importance.png`, `fig04_new_york_feature_importance.png` — Top 18 features per city
- `fig05_rq5_ablation.png` — Core-Only vs. Core+Sentiment RMSE comparison
