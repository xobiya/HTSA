# Algorithm Selection and Justification — Week 4 ML Pipeline (Phase 1)

**ML Problem:** Supervised Regression — predicting `log1p(price_capped)` (nightly asking price) per city, evaluated on both log scale and original currency scale (GBP / USD).  
**Framework:** Apache Spark MLlib (`pyspark.ml`, PySpark 4.2.1) — chosen to remain natively integrated with the existing PySpark ETL pipeline and Parquet storage with zero extra runtime dependencies.

---

## 1. Benchmark Baseline (Non-ML Reference)

### Neighbourhood × Room-Type Median Baseline
- **How it works:** Assigns each test listing the training-set median price of its `(neighbourhood_cleansed, room_type)` group, falling back to the `room_type` median and then the global training median if unseen.
- **Why included:** Directly reflects the Week 3 EDA recommendation ("compare a listing with the median for its room type and neighbourhood"). Any useful ML model must clearly beat this simple, interpretable benchmark.

---

## 2. Selected Regression Algorithms

We selected **4 complementary regression algorithms** covering distinct inductive biases (linear, single tree, bagged ensemble, boosted ensemble):

### 2.1 Linear Regression (ElasticNet Regularized)
- **How it works:** Fits a weighted linear combination of scaled numeric and one-hot-encoded categorical features minimizing squared error plus combined L1/L2 penalty (`regParam`, `elasticNetParam`).
- **Why suitable:** Fast, stable baseline on ~48K (London) / ~15.5K (New York) training rows; works cleanly after `log1p` target transformation reduces skewness.
- **Strengths:** Highly interpretable coefficients, very fast training, low risk of overfitting with regularization.
- **Limitations:** Cannot automatically capture non-linear interactions (e.g., `accommodates × neighbourhood × room_type`) without manual interaction terms.
- **Hyperparameters tuned:** `regParam ∈ {0.001, 0.01, 0.1}`, `elasticNetParam ∈ {0.0, 0.5}`.

### 2.2 Decision Tree Regressor
- **How it works:** Recursively partitions listings into homogeneous price buckets using greedy axis-aligned threshold splits that minimize within-node variance.
- **Why suitable:** Naturally captures non-linearities and mixed numeric/categorical interactions (such as NYC's 30-day minimum-night rule interacting with `room_type`).
- **Strengths:** Easy to visualize and explain in a university presentation; requires no feature scaling.
- **Limitations:** Single trees have high variance and can overfit without depth/leaf constraints.
- **Hyperparameters tuned:** `maxDepth ∈ {6, 10, 14}`, `minInstancesPerNode ∈ {5, 20}`.

### 2.3 Random Forest Regressor
- **How it works:** Trains an ensemble of independent decision trees on bootstrapped samples and random feature subsets, averaging their predictions.
- **Why suitable:** Strong variance reduction over a single decision tree while scaling efficiently in PySpark across `local[*]` cores.
- **Strengths:** Robust to noisy listing records and outliers, exposes built-in feature importances, requires no feature scaling.
- **Limitations:** Slower and less interpretable than a single tree or linear model; higher memory footprint.
- **Hyperparameters tuned:** `numTrees ∈ {30, 60}`, `maxDepth ∈ {8, 12}`.

### 2.4 Gradient-Boosted Trees Regressor (GBT)
- **How it works:** Builds shallow decision trees sequentially where each new tree fits the negative gradient (residual errors) of the previous ensemble, scaled by `stepSize`.
- **Why suitable:** Consistently among the strongest classical algorithms for structured/tabular pricing regression with rich interaction effects.
- **Strengths:** Often achieves the lowest RMSE and highest R² on tabular datasets; handles skewed covariates and missing-indicator patterns well.
- **Limitations:** Highest computational cost during 5-fold cross-validation; more sensitive to `maxDepth`, `maxIter`, and `stepSize` than Random Forest.
- **Hyperparameters tuned:** `maxIter ∈ {30, 60}`, `maxDepth ∈ {5, 7}`, `stepSize ∈ {0.05, 0.1}`.

---

## 3. Why Support Vector Regression (SVR) Was Excluded

Standard RBF-kernel SVR scales roughly quadratically to cubically with sample count ($O(n^2)$–$O(n^3)$) and is **not implemented natively in PySpark MLlib** for regression. On ~48,000 London training rows, SVR is computationally impractical compared to regularized Linear Regression and Spark tree ensembles.
