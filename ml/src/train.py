"""End-to-end Week 4 ML Pipeline runner (PySpark MLlib).

Usage:
    python -m ml.src.train
    python -m ml.src.train --cities london new_york --folds 5
"""
import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd

# Allow direct execution: python ml/src/train.py
if __name__ == "__main__" and __package__ is None:
    sys.path.append(str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F

from ml.config.ml_config import (
    CITIES,
    CITY_CURRENCY,
    CORE_BOOL_FEATURES,
    CORE_CATEGORICAL_FEATURES,
    CORE_NUMERIC_FEATURES,
    CV_FOLDS,
    METRICS_DIR,
    MODELS_DIR,
    PREDICTIONS_DIR,
    RANDOM_SEED,
    RAW_TARGET_COL,
    SENTIMENT_BOOL_FEATURES,
    SENTIMENT_NUMERIC_FEATURES,
    TARGET_COL,
    TRAIN_RATIO,
    ensure_ml_dirs,
)
from ml.src.data_loader import (
    build_ml_spark_session,
    load_listing_master_spark,
    split_train_test_spark,
)
from ml.src.evaluate import (
    evaluate_median_baseline,
    evaluate_predictions_spark,
    extract_feature_importances,
)
from ml.src.feature_engineering import (
    add_engineered_features,
    get_engineered_feature_names,
)
from ml.src.feature_selection import select_features_by_correlation
from ml.src.model_selection import build_model_pipeline, get_candidate_models
from ml.src.preprocessing import (
    add_log_target,
    apply_numeric_clip_bounds,
    apply_numeric_medians,
    apply_rare_category_maps,
    cast_booleans_to_int,
    fill_missing_categoricals,
    fit_numeric_clip_bounds,
    fit_numeric_medians,
    fit_rare_category_maps,
)
from ml.src.tuning import run_cross_validation_tuning

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("ml.train")


def prepare_city_splits(
    spark: Any,
    city: str,
    include_sentiment: bool,
    seed: int = RANDOM_SEED,
) -> Dict[str, Any]:
    """Load, split, engineer, preprocess, and select features for one city (train-only fits)."""
    raw_df = load_listing_master_spark(spark, city=city, valid_price_only=True)
    raw_df = add_log_target(raw_df)

    # Split BEFORE any cross-row preprocessing / feature selection to avoid leakage
    train_raw, test_raw = split_train_test_spark(raw_df, train_ratio=TRAIN_RATIO, seed=seed)

    # Deterministic row-wise feature engineering
    train_fe = add_engineered_features(train_raw, city=city, include_sentiment=include_sentiment)
    test_fe = add_engineered_features(test_raw, city=city, include_sentiment=include_sentiment)

    bool_cols = list(CORE_BOOL_FEATURES) + (list(SENTIMENT_BOOL_FEATURES) if include_sentiment else [])
    cat_cols = list(CORE_CATEGORICAL_FEATURES)
    num_cols = (
        list(CORE_NUMERIC_FEATURES)
        + (list(SENTIMENT_NUMERIC_FEATURES) if include_sentiment else [])
        + get_engineered_feature_names(include_sentiment=include_sentiment)
    )

    # Cast booleans & fill blank categoricals
    train_p = fill_missing_categoricals(cast_booleans_to_int(train_fe, bool_cols), cat_cols)
    test_p = fill_missing_categoricals(cast_booleans_to_int(test_fe, bool_cols), cat_cols)

    # Fit rare-category maps, medians, and outlier clipping bounds on TRAIN ONLY
    cat_maps = fit_rare_category_maps(train_p, cat_cols)
    train_p = apply_rare_category_maps(train_p, cat_maps)
    test_p = apply_rare_category_maps(test_p, cat_maps)

    medians = fit_numeric_medians(train_p, num_cols)
    train_p = apply_numeric_medians(train_p, medians)
    test_p = apply_numeric_medians(test_p, medians)

    clip_candidates = [
        c for c in num_cols
        if c in {"minimum_nights", "maximum_nights", "host_listings_count", "calculated_host_listings_count", "distance_to_center_km"}
    ]
    clip_bounds = fit_numeric_clip_bounds(train_p, clip_candidates, lower_q=0.0, upper_q=0.995)
    train_p = apply_numeric_clip_bounds(train_p, clip_bounds)
    test_p = apply_numeric_clip_bounds(test_p, clip_bounds)

    # Feature selection on TRAIN ONLY
    selected_num, corr_ranking = select_features_by_correlation(
        train_p,
        candidate_numeric_cols=num_cols,
        target_col=TARGET_COL,
    )
    all_selected_num = list(dict.fromkeys(selected_num + [c for c in bool_cols if c in train_p.columns]))

    # Keep only needed columns and cache for fast repeated CV fits
    keep_cols = list(dict.fromkeys(["listing_id", RAW_TARGET_COL, TARGET_COL] + all_selected_num + cat_cols))
    train_final = train_p.select(*keep_cols).cache()
    test_final = test_p.select(*keep_cols).cache()
    train_count = train_final.count()
    test_count = test_final.count()

    return {
        "train_df": train_final,
        "test_df": test_final,
        "train_count": train_count,
        "test_count": test_count,
        "selected_numeric_features": all_selected_num,
        "categorical_features": cat_cols,
        "correlation_ranking": corr_ranking,
        "preprocessing_artifacts": {
            "category_maps": cat_maps,
            "numeric_medians": medians,
            "clip_bounds": {k: list(v) for k, v in clip_bounds.items()},
        },
    }


def run_city_experiment(
    spark: Any,
    city: str,
    folds: int = CV_FOLDS,
    seed: int = RANDOM_SEED,
) -> Dict[str, Any]:
    """Run baseline + 4 ML algorithms (untuned & tuned) + RQ5 feature-set comparison for one city."""
    logger.info("========== CITY: %s (%s) ==========", city.upper(), CITY_CURRENCY[city])
    city_results: Dict[str, Any] = {
        "city": city,
        "currency": CITY_CURRENCY[city],
        "feature_sets": {},
        "models": [],
    }

    # --- Feature Set B (Core + Review & Sentiment) - main tuned benchmark ---
    prep_b = prepare_city_splits(spark, city=city, include_sentiment=True, seed=seed)
    train_b = prep_b["train_df"]
    test_b = prep_b["test_df"]
    num_b = prep_b["selected_numeric_features"]
    cat_cols = prep_b["categorical_features"]

    city_results["train_rows"] = prep_b["train_count"]
    city_results["test_rows"] = prep_b["test_count"]
    city_results["feature_sets"]["core_plus_sentiment"] = {
        "n_numeric_features": len(num_b),
        "numeric_features": num_b,
        "categorical_features": cat_cols,
        "top_correlations": dict(list(prep_b["correlation_ranking"].items())[:20]),
    }

    # Save preprocessing artifacts for reproducibility / predict.py
    meta_path = MODELS_DIR / city / "preprocessing_artifacts.json"
    meta_path.write_text(
        json.dumps(
            {
                "city": city,
                "random_seed": seed,
                "train_rows": prep_b["train_count"],
                "test_rows": prep_b["test_count"],
                "selected_numeric_features": num_b,
                "categorical_features": cat_cols,
                "preprocessing_artifacts": prep_b["preprocessing_artifacts"],
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    # 0. Naive Neighbourhood x Room-Type Median Baseline
    logger.info("[%s] Evaluating Neighbourhood x Room-Type Median Baseline", city)
    baseline_metrics = evaluate_median_baseline(train_b, test_b)
    city_results["models"].append(
        {
            "city": city,
            "feature_set": "core_plus_sentiment",
            "model_key": "median_baseline",
            "model_name": "Neighbourhood x Room-Type Median Baseline",
            "stage": "baseline",
            "cv_log_rmse": None,
            "training_time_sec": 0.0,
            "best_params": {},
            **baseline_metrics,
        }
    )

    candidates = get_candidate_models(seed=seed)
    best_model_entry: Dict[str, Any] | None = None
    best_fitted_model: Any = None
    best_test_preds: Any = None

    for key, spec in candidates.items():
        display = spec["display_name"]
        scale = spec["scale_features"]

        # 1. Untuned model fit & test evaluation
        logger.info("[%s] Training untuned %s", city, display)
        pipeline_untuned, _ = build_model_pipeline(num_b, cat_cols, spec["estimator"], scale_features=scale)
        t0 = time.perf_counter()
        fitted_untuned = pipeline_untuned.fit(train_b)
        untuned_sec = round(time.perf_counter() - t0, 2)
        untuned_preds = fitted_untuned.transform(test_b)
        untuned_metrics = evaluate_predictions_spark(untuned_preds)

        city_results["models"].append(
            {
                "city": city,
                "feature_set": "core_plus_sentiment",
                "model_key": key,
                "model_name": display,
                "stage": "untuned",
                "cv_log_rmse": None,
                "training_time_sec": untuned_sec,
                "best_params": {},
                **untuned_metrics,
            }
        )

        # 2. Tuned model via K-fold CrossValidator on TRAIN ONLY
        logger.info("[%s] Tuning %s (%d-fold CV, %d configs)", city, display, folds, len(spec["param_grid"]))
        pipeline_cv, _ = build_model_pipeline(num_b, cat_cols, spec["estimator"], scale_features=scale)
        fitted_tuned, tune_info = run_cross_validation_tuning(
            pipeline=pipeline_cv,
            param_grid=spec["param_grid"],
            train_df=train_b,
            num_folds=folds,
            seed=seed,
            parallelism=1,
        )
        tuned_preds = fitted_tuned.transform(test_b)
        tuned_metrics = evaluate_predictions_spark(tuned_preds)

        entry = {
            "city": city,
            "feature_set": "core_plus_sentiment",
            "model_key": key,
            "model_name": display,
            "stage": "tuned",
            "cv_log_rmse": tune_info["best_cv_log_rmse"],
            "training_time_sec": tune_info["tuning_time_sec"],
            "num_folds": tune_info["num_folds"],
            "num_param_configs": tune_info["num_param_configs"],
            "best_params": tune_info["best_params"],
            **tuned_metrics,
        }
        city_results["models"].append(entry)

        if best_model_entry is None or entry["rmse"] < best_model_entry["rmse"]:
            best_model_entry = entry
            best_fitted_model = fitted_tuned
            best_test_preds = tuned_preds

    # Save best model for this city
    assert best_model_entry is not None and best_fitted_model is not None and best_test_preds is not None
    best_model_path = MODELS_DIR / city / "best_model"
    best_fitted_model.write().overwrite().save(str(best_model_path))
    city_results["best_model"] = {
        **best_model_entry,
        "saved_path": str(best_model_path),
    }
    logger.info(
        "[%s] BEST MODEL: %s (RMSE=%.2f, MAE=%.2f, R²=%.4f) saved to %s",
        city,
        best_model_entry["model_name"],
        best_model_entry["rmse"],
        best_model_entry["mae"],
        best_model_entry["r2"],
        best_model_path,
    )

    # Save test predictions sample (all test rows, compact columns) for diagnostics/visualizations
    pred_pdf = (
        best_test_preds.select(
            "listing_id",
            "room_type",
            "neighbourhood_cleansed",
            F.col(RAW_TARGET_COL).cast("double").alias("actual_price"),
            F.col(TARGET_COL).cast("double").alias("actual_log_price"),
            F.col("prediction").cast("double").alias("pred_log_price"),
        )
        .withColumn("pred_price", F.greatest(F.expm1(F.col("pred_log_price")), F.lit(0.0)))
        .withColumn("residual", F.col("actual_price") - F.col("pred_price"))
        .toPandas()
    )
    pred_pdf.to_csv(PREDICTIONS_DIR / f"{city}_best_model_test_predictions.csv", index=False)

    # Save feature importances of best model
    fi_df = extract_feature_importances(
        model_name=best_model_entry["model_key"],
        fitted_pipeline=best_fitted_model,
        numeric_cols=num_b,
        cat_cols=cat_cols,
        train_df=train_b,
    )
    fi_df.to_csv(METRICS_DIR / f"{city}_feature_importance.csv", index=False)

    # --- Feature Set A (Core Listing & Calendar ONLY) for RQ5 ablation comparison ---
    logger.info("[%s] Running RQ5 ablation: Core-Only vs Core+Sentiment using best architecture (%s)", city, best_model_entry["model_key"])
    prep_a = prepare_city_splits(spark, city=city, include_sentiment=False, seed=seed)
    train_a = prep_a["train_df"]
    test_a = prep_a["test_df"]
    num_a = prep_a["selected_numeric_features"]
    city_results["feature_sets"]["core_only"] = {
        "n_numeric_features": len(num_a),
        "numeric_features": num_a,
        "categorical_features": cat_cols,
    }

    best_spec = get_candidate_models(seed=seed)[best_model_entry["model_key"]]
    # Apply winning hyperparameters directly for clean controlled ablation
    est_a = best_spec["estimator"].copy()
    for p_name, p_val in best_model_entry["best_params"].items():
        if est_a.hasParam(p_name):
            est_a.set(est_a.getParam(p_name), p_val)

    pipe_a, _ = build_model_pipeline(num_a, cat_cols, est_a, scale_features=best_spec["scale_features"])
    t0 = time.perf_counter()
    fitted_a = pipe_a.fit(train_a)
    sec_a = round(time.perf_counter() - t0, 2)
    metrics_a = evaluate_predictions_spark(fitted_a.transform(test_a))

    city_results["models"].append(
        {
            "city": city,
            "feature_set": "core_only",
            "model_key": best_model_entry["model_key"],
            "model_name": f"{best_model_entry['model_name']} (Core Only)",
            "stage": "ablation",
            "cv_log_rmse": None,
            "training_time_sec": sec_a,
            "best_params": best_model_entry["best_params"],
            **metrics_a,
        }
    )

    # Save city ablation summary delta
    delta_rmse = round(best_model_entry["rmse"] - metrics_a["rmse"], 4)
    delta_r2 = round(best_model_entry["r2"] - metrics_a["r2"], 4)
    city_results["rq5_sentiment_ablation"] = {
        "model_architecture": best_model_entry["model_name"],
        "core_only_rmse": metrics_a["rmse"],
        "core_plus_sentiment_rmse": best_model_entry["rmse"],
        "rmse_change": delta_rmse,
        "core_only_r2": metrics_a["r2"],
        "core_plus_sentiment_r2": best_model_entry["r2"],
        "r2_change": delta_r2,
        "sentiment_improved_rmse": delta_rmse < 0,
    }

    train_b.unpersist()
    test_b.unpersist()
    train_a.unpersist()
    test_a.unpersist()
    return city_results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Week 4 ML Pipeline (PySpark MLlib)")
    parser.add_argument("--cities", nargs="+", default=CITIES, help="Cities to train (default: london new_york)")
    parser.add_argument("--folds", type=int, default=CV_FOLDS, help="Cross-validation folds (default: 5)")
    parser.add_argument("--seed", type=int, default=RANDOM_SEED, help="Random seed (default: 42)")
    args = parser.parse_args()

    ensure_ml_dirs()
    spark = build_ml_spark_session()
    started = datetime.now(timezone.utc)
    t_start = time.perf_counter()

    summary: Dict[str, Any] = {
        "project": "Group F / Group 6 - Hospitality & Tourism Sentiment Analysis",
        "phase": "Week 4 - Machine Learning Model (Phase 1)",
        "framework": f"PySpark MLlib ({spark.version})",
        "started_at_utc": started.isoformat(),
        "random_seed": args.seed,
        "train_ratio": TRAIN_RATIO,
        "cv_folds": args.folds,
        "cities": {},
    }
    all_rows: List[Dict[str, Any]] = []

    try:
        for city in [c.lower() for c in args.cities]:
            res = run_city_experiment(spark, city=city, folds=args.folds, seed=args.seed)
            summary["cities"][city] = res
            all_rows.extend(res["models"])
    finally:
        spark.stop()

    finished = datetime.now(timezone.utc)
    summary["finished_at_utc"] = finished.isoformat()
    summary["total_duration_sec"] = round(time.perf_counter() - t_start, 2)

    # Persist JSON & flat CSV comparison table
    json_path = METRICS_DIR / "week4_ml_results.json"
    json_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    csv_df = pd.DataFrame(all_rows)
    csv_df["best_params"] = csv_df["best_params"].apply(lambda d: json.dumps(d) if isinstance(d, dict) else str(d))
    csv_path = METRICS_DIR / "model_comparison.csv"
    csv_df.to_csv(csv_path, index=False)

    logger.info("Saved metrics JSON: %s", json_path)
    logger.info("Saved comparison CSV: %s", csv_path)
    logger.info("WEEK 4 ML PIPELINE COMPLETED in %.1fs", summary["total_duration_sec"])


if __name__ == "__main__":
    main()
