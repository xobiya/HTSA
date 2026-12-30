"""Preprocessing helpers for the Week 4 ML pipeline (leakage-safe)."""
import logging
from typing import Dict, List, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.config.ml_config import (
    MIN_CATEGORY_FREQ,
    RAW_TARGET_COL,
    TARGET_COL,
)

logger = logging.getLogger(__name__)


def add_log_target(df: DataFrame, raw_col: str = RAW_TARGET_COL, target_col: str = TARGET_COL) -> DataFrame:
    """Add log1p-transformed target column for right-skewed nightly asking prices."""
    return df.withColumn(target_col, F.log1p(F.col(raw_col).cast("double")))


def cast_booleans_to_int(df: DataFrame, bool_cols: List[str]) -> DataFrame:
    """Convert nullable boolean columns to double (1.0 / 0.0) filling nulls with 0.0."""
    out = df
    for col in bool_cols:
        if col in out.columns:
            out = out.withColumn(
                col,
                F.when(F.col(col) == True, F.lit(1.0)).otherwise(F.lit(0.0)),  # noqa: E712
            )
    return out


def fill_missing_categoricals(df: DataFrame, cat_cols: List[str]) -> DataFrame:
    """Fill missing/blank categorical strings with 'UNKNOWN'."""
    out = df
    for col in cat_cols:
        if col in out.columns:
            out = out.withColumn(
                col,
                F.when(
                    F.col(col).isNull() | (F.trim(F.col(col).cast("string")) == ""),
                    F.lit("UNKNOWN"),
                ).otherwise(F.trim(F.col(col).cast("string"))),
            )
    return out


def fit_rare_category_maps(
    train_df: DataFrame,
    cat_cols: List[str],
    min_freq_map: Dict[str, int] | None = None,
) -> Dict[str, List[str]]:
    """Learn frequent categories from the training split only to avoid leakage."""
    thresholds = min_freq_map or MIN_CATEGORY_FREQ
    kept: Dict[str, List[str]] = {}
    for col in cat_cols:
        if col not in train_df.columns:
            continue
        min_freq = thresholds.get(col, 10)
        rows = (
            train_df.groupBy(col)
            .count()
            .filter(F.col("count") >= min_freq)
            .select(col)
            .collect()
        )
        kept[col] = sorted([r[col] for r in rows if r[col] is not None])
        logger.info("Category '%s': keeping %d values (min_freq=%d)", col, len(kept[col]), min_freq)
    return kept


def apply_rare_category_maps(
    df: DataFrame,
    kept_categories: Dict[str, List[str]],
) -> DataFrame:
    """Map infrequent or unseen categories to 'OTHER' using training-derived lists."""
    out = df
    for col, allowed in kept_categories.items():
        if col in out.columns:
            out = out.withColumn(
                col,
                F.when(F.col(col).isin(allowed), F.col(col)).otherwise(F.lit("OTHER")),
            )
    return out


def fit_numeric_medians(train_df: DataFrame, num_cols: List[str]) -> Dict[str, float]:
    """Compute approximate medians on the training split only."""
    medians: Dict[str, float] = {}
    valid_cols = [c for c in num_cols if c in train_df.columns]
    if not valid_cols:
        return medians
    exprs = [
        F.expr(f"percentile_approx(cast(`{c}` as double), 0.5)").alias(c)
        for c in valid_cols
    ]
    row = train_df.select(*exprs).first()
    for c in valid_cols:
        val = row[c]
        medians[c] = float(val) if val is not None else 0.0
    return medians


def apply_numeric_medians(df: DataFrame, medians: Dict[str, float]) -> DataFrame:
    """Cast numeric columns to double and impute nulls using training medians."""
    out = df
    for col, med in medians.items():
        if col in out.columns:
            out = out.withColumn(
                col,
                F.coalesce(F.col(col).cast("double"), F.lit(med)),
            )
    return out


def fit_numeric_clip_bounds(
    train_df: DataFrame,
    num_cols: List[str],
    lower_q: float = 0.0,
    upper_q: float = 0.995,
) -> Dict[str, Tuple[float, float]]:
    """Compute outlier winsorization bounds on skewed positive features (train only)."""
    bounds: Dict[str, Tuple[float, float]] = {}
    valid_cols = [c for c in num_cols if c in train_df.columns]
    if not valid_cols:
        return bounds
    exprs = []
    for c in valid_cols:
        exprs.append(F.expr(f"percentile_approx(cast(`{c}` as double), {lower_q})").alias(f"{c}__lo"))
        exprs.append(F.expr(f"percentile_approx(cast(`{c}` as double), {upper_q})").alias(f"{c}__hi"))
    row = train_df.select(*exprs).first()
    for c in valid_cols:
        lo = row[f"{c}__lo"]
        hi = row[f"{c}__hi"]
        if lo is not None and hi is not None and hi >= lo:
            bounds[c] = (float(lo), float(hi))
    return bounds


def apply_numeric_clip_bounds(
    df: DataFrame,
    bounds: Dict[str, Tuple[float, float]],
) -> DataFrame:
    """Clip numeric feature values to training-set quantile bounds."""
    out = df
    for col, (lo, hi) in bounds.items():
        if col in out.columns:
            out = out.withColumn(
                col,
                F.when(F.col(col) < lo, F.lit(lo))
                .when(F.col(col) > hi, F.lit(hi))
                .otherwise(F.col(col)),
            )
    return out
