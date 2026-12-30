# Dataset Analysis Report — Week 4 ML Pipeline (Phase 1)

**Project:** Group F / Group 6 — Hospitality and Tourism Sentiment Analysis (Inside Airbnb)  
**Source Table:** `data/processed/listing_master/` (output of the Week 2–3 PySpark ETL pipeline)  
**Snapshots:** London (scraped 2026-09-19, GBP £) and New York (scraped 2026-09-14, USD $)

---

## 1. Dataset Overview

| Metric | London | New York | Combined |
|---|---:|---:|---:|
| Total listings in `listing_master` | 91,954 | 29,918 | 121,872 |
| Listings with valid price (`price_is_valid = True`) | 59,881 (65.1%) | 19,396 (64.8%) | 79,277 (65.0%) |
| Missing or invalid price (excluded from regression) | 32,073 (34.9%) | 10,522 (35.2%) | 42,595 (35.0%) |
| Total columns | 78 | 78 | 78 |
| Duplicate `(city, listing_id)` keys | 0 | 0 | 0 |
| Unique `neighbourhood_cleansed` (priced) | 33 | 223 | — |
| Unique `property_type` (priced) | 84 | 62 | — |

**Column Data Types (78 total):** `float64` (31), `bool` (14), `object`/string (14), `int32` (11), `int64` (8).

> **Why cities are modeled separately:** London asking prices are in **GBP (£)** and New York asking prices are in **USD ($)**. Pooling raw prices across currencies would introduce systematic bias and meaningless error metrics.

---

## 2. Target Variable Distribution & Transformation Justification

The regression target is **nightly asking price** (`price_capped`, capped at each city's 99th percentile by the Week 3 ETL pipeline). Raw asking prices are heavily right-skewed:

| Statistic | London (GBP £) | New York (USD $) |
|---|---:|---:|
| Raw `price` skewness | **12.03** | **8.44** |
| Capped `price_capped` skewness | **2.47** | **2.76** |
| **`log1p(price_capped)` skewness** | **0.15** | **0.39** |
| 5th percentile | £51.43 | $55.05 |
| 25th percentile (Q1) | £99.60 | $103.65 |
| Median (50th percentile) | **£175.00** | **$182.34** |
| 75th percentile (Q3) | £279.50 | $336.36 |
| 95th percentile | £601.50 | $877.06 |
| 99th percentile cap (`max`) | £1,200.00 | $1,849.23 |

Applying **`log1p(price_capped)`** reduces skewness from **12.03 → 0.15** in London and **8.44 → 0.39** in New York. This stabilizes residual variance for linear and tree-based regressors. At evaluation time, predictions are transformed back via `expm1()` (clipped at ≥ 0) so **RMSE, MAE, MSE, and R²** are reported on the interpretable currency scale alongside log-scale metrics.

---

## 3. Room-Type Distribution (Valid-Price Listings)

| Room Type | London Count | New York Count |
|---|---:|---:|
| Entire home/apt | 40,502 | 10,108 |
| Private room | 19,080 | 8,707 |
| Hotel room | 134 | 426 |
| Shared room | 165 | 155 |

---

## 4. Missing Values & Unusable Columns

| Column(s) | Issue | Action Taken |
|---|---|---|
| `host_response_rate`, `host_acceptance_rate`, `instant_bookable` | **100.0% null** in both cities | Dropped from ML features |
| `neighbourhood_group_cleansed` | **100.0% null** in London | Dropped from ML features |
| `price_is_valid`, `geo_is_valid`, `neighbourhood_in_geojson`, `is_active_listing`, `city` | Constant (1 unique value) on valid-price per-city rows | Dropped from ML features |
| `recent_avg_sentiment` | Missing for 33.9% (London) / 52.6% (NY) | Median-imputed on training split only |
| `avg_sentiment`, `share_positive`, `share_negative`, `share_neutral` | Missing for 21.2% (London) / 26.4% (NY) listings with no English reviews | Median-imputed on training split only + `has_any_english_review` indicator |
| `review_scores_*` | Missing for ~20.5% (London) / ~26.1% (NY) | Median-imputed on training split only + `has_review_score` indicator |

---

## 5. Data Leakage & Redundancy Audit

| Excluded Column | Reason for Exclusion |
|---|---|
| `estimated_revenue_l365d` | **Direct target leakage** — derived from `price × estimated_occupancy_l365d` (`r = 0.2936` London, `0.3582` New York). |
| `price`, `price_capped`, `price_is_valid` | Raw target / target validity flag. |
| `listing_id`, `host_id` | Arbitrary identifiers with no generalizable predictive meaning. |
| `sentiment_sum` | Redundant product (`review_count_english × avg_sentiment`). |
| `availability_rate`, `available_days`, `unavailable_days`, `calendar_days` | Linear combinations of `occupancy_proxy`. |

---

## 6. Key Observed Correlations with `log1p(price_capped)`

| Rank | London Feature | Pearson r | New York Feature | Pearson r |
|---:|---|---:|---|---:|
| 1 | `accommodates` | +0.617 | `accommodates` | +0.471 |
| 2 | `bedrooms` | +0.516 | `distance_to_center_km` | −0.400 |
| 3 | `beds` | +0.473 | `beds` | +0.352 |
| 4 | `bathrooms` | +0.376 | `minimum_nights` | −0.326 |
| 5 | `distance_to_center_km` | −0.364 | `longitude` | −0.314 |
| 6 | `amenity_count` | +0.324 | `has_kitchen` | −0.282 |
| 7 | `has_air_conditioning` | +0.286 | `bedrooms` | +0.273 |
| 8 | `has_washer` | +0.196 | `host_listings_count` | +0.258 |

**Key takeaway:** Capacity (`accommodates`, `bedrooms`, `beds`), proximity to city centre (`distance_to_center_km`), and amenities dominate raw linear correlations in both markets. Sentiment and review features provide weaker standalone linear correlation, making **RQ5** (whether adding sentiment improves a non-linear price model) a meaningful empirical test.
