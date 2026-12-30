"""Evaluation metrics and naive benchmark baseline for nightly price regression."""
import math
from typing import Any, Dict

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.config.ml_config import RAW_TARGET_COL, TARGET_COL


def compute_regression_metrics_numpy(y_true: np.ndarray, y_pred: np.ndarray) -> Dict[str, float]:
    """Compute MAE, MSE, RMSE, and R² on numpy arrays."""
    y_true = np.asarray(y_true, dtype=float)
    y_pred = np.asarray(y_pred, dtype=float)
    err = y_true - y_pred
    mae = float(np.mean(np.abs(err)))
    mse = float(np.mean(err ** 2))
    rmse = float(math.sqrt(mse))
    ss_res = float(np.sum(err ** 2))
    ss_tot = float(np.sum((y_true - np.mean(y_true)) ** 2))
    r2 = float(1.0 - ss_res / ss_tot) if ss_tot > 0 else 0.0
    return {
        "mae": round(mae, 4),
        "mse": round(mse, 4),
        "rmse": round(rmse, 4),
        "r2": round(r2, 4),
    }


def evaluate_predictions_spark(
    preds_df: DataFrame,
    raw_target_col: str = RAW_TARGET_COL,
    log_target_col: str = TARGET_COL,
    pred_col: str = "prediction",
) -> Dict[str, float]:
    """Evaluate Spark regression predictions on BOTH log scale and original currency scale."""
    scored = preds_df.select(
        F.col(raw_target_col).cast("double").alias("y_raw"),
        F.col(log_target_col).cast("double").alias("y_log"),
        F.col(pred_col).cast("double").alias("pred_log"),
    ).withColumn(
        "pred_raw",
        F.greatest(F.expm1(F.col("pred_log")), F.lit(0.0)),
    ).toPandas()

    raw_metrics = compute_regression_metrics_numpy(scored["y_raw"], scored["pred_raw"])
    log_metrics = compute_regression_metrics_numpy(scored["y_log"], scored["pred_log"])

    # Also compute MAPE on valid positive prices
    y_raw = scored["y_raw"].to_numpy()
    p_raw = scored["pred_raw"].to_numpy()
    mape = float(np.mean(np.abs((y_raw - p_raw) / np.maximum(y_raw, 1.0))) * 100.0)

    return {
        "rmse": raw_metrics["rmse"],
        "mae": raw_metrics["mae"],
        "mse": raw_metrics["mse"],
        "r2": raw_metrics["r2"],
        "mape_pct": round(mape, 2),
        "log_rmse": log_metrics["rmse"],
        "log_mae": log_metrics["mae"],
        "log_r2": log_metrics["r2"],
        "n_rows": int(len(scored)),
    }


def evaluate_median_baseline(
    train_df: DataFrame,
    test_df: DataFrame,
    raw_target_col: str = RAW_TARGET_COL,
) -> Dict[str, float]:
    """Evaluate the Neighbourhood x Room-Type median baseline (fit on train only)."""
    global_med = float(
        train_df.select(F.expr(f"percentile_approx(`{raw_target_col}`, 0.5)")).first()[0]
    )
    rt_med = (
        train_df.groupBy("room_type")
        .agg(F.expr(f"percentile_approx(`{raw_target_col}`, 0.5)").alias("rt_med"))
    )
    nb_rt_med = (
        train_df.groupBy("neighbourhood_cleansed", "room_type")
        .agg(F.expr(f"percentile_approx(`{raw_target_col}`, 0.5)").alias("nb_rt_med"))
    )

    joined = (
        test_df.select(raw_target_col, "neighbourhood_cleansed", "room_type")
        .join(nb_rt_med, on=["neighbourhood_cleansed", "room_type"], how="left")
        .join(rt_med, on=["room_type"], how="left")
        .withColumn(
            "pred_raw",
            F.coalesce(F.col("nb_rt_med"), F.col("rt_med"), F.lit(global_med)),
        )
        .toPandas()
    )

    y_raw = joined[raw_target_col].astype(float).to_numpy()
    p_raw = joined["pred_raw"].astype(float).to_numpy()
    y_log = np.log1p(y_raw)
    p_log = np.log1p(np.maximum(p_raw, 0.0))

    raw_metrics = compute_regression_metrics_numpy(y_raw, p_raw)
    log_metrics = compute_regression_metrics_numpy(y_log, p_log)
    mape = float(np.mean(np.abs((y_raw - p_raw) / np.maximum(y_raw, 1.0))) * 100.0)

    return {
        "rmse": raw_metrics["rmse"],
        "mae": raw_metrics["mae"],
        "mse": raw_metrics["mse"],
        "r2": raw_metrics["r2"],
        "mape_pct": round(mape, 2),
        "log_rmse": log_metrics["rmse"],
        "log_mae": log_metrics["mae"],
        "log_r2": log_metrics["r2"],
        "n_rows": int(len(joined)),
    }


def extract_feature_importances(
    model_name: str,
    fitted_pipeline: Any,
    numeric_cols: list[str],
    cat_cols: list[str],
    train_df: DataFrame,
) -> pd.DataFrame:
    """Extract top feature importances (trees) or |coefficients| (linear regression)."""
    last_stage = fitted_pipeline.stages[-1]
    feature_names: list[str] = list(numeric_cols)

    # Reconstruct one-hot expanded feature names from VectorAssembler metadata
    meta_df = fitted_pipeline.transform(train_df.limit(5))
    feat_meta = meta_df.schema["features"].metadata
    if not feat_meta and "raw_features" in meta_df.columns:
        feat_meta = meta_df.schema["raw_features"].metadata

    parsed_names: list[str] = []
    if feat_meta and "ml_attr" in feat_meta and "attrs" in feat_meta["ml_attr"]:
        attrs_by_idx: dict[int, str] = {}
        for attr_group in feat_meta["ml_attr"]["attrs"].values():
            for attr in attr_group:
                attrs_by_idx[int(attr["idx"])] = attr["name"]
        parsed_names = [attrs_by_idx.get(i, f"feature_{i}") for i in range(len(attrs_by_idx))]

    if hasattr(last_stage, "featureImportances"):
        values = last_stage.featureImportances.toArray()
    elif hasattr(last_stage, "coefficients"):
        values = np.abs(last_stage.coefficients.toArray())
    else:
        return pd.DataFrame(columns=["feature", "importance"])

    if len(parsed_names) == len(values):
        names = parsed_names
    else:
        names = [f"f_{i}" for i in range(len(values))]

    fi = pd.DataFrame({"feature": names, "importance": values.astype(float)})
    fi = fi.sort_values("importance", ascending=False).reset_index(drop=True)
    return fi
