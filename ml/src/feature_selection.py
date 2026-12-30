"""Leakage-safe feature selection using training data only."""
import logging
from typing import Dict, List, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.config.ml_config import (
    MAX_SELECTED_NUMERIC_FEATURES,
    MIN_ABS_CORR_WITH_TARGET,
    TARGET_COL,
)

logger = logging.getLogger(__name__)


def compute_target_correlations(
    train_df: DataFrame,
    numeric_cols: List[str],
    target_col: str = TARGET_COL,
) -> Dict[str, float]:
    """Compute Pearson correlation between each numeric feature and target on train split."""
    correlations: Dict[str, float] = {}
    for col in numeric_cols:
        if col not in train_df.columns:
            continue
        try:
            corr = train_df.stat.corr(col, target_col)
            if corr is not None and corr == corr:  # filter NaN
                correlations[col] = float(corr)
        except Exception as exc:
            logger.warning("Skipping correlation for %s: %s", col, exc)
    return correlations


def select_features_by_correlation(
    train_df: DataFrame,
    candidate_numeric_cols: List[str],
    target_col: str = TARGET_COL,
    min_abs_corr: float = MIN_ABS_CORR_WITH_TARGET,
    max_features: int = MAX_SELECTED_NUMERIC_FEATURES,
) -> Tuple[List[str], Dict[str, float]]:
    """Select top numeric features with |Pearson r| >= min_abs_corr (train split only)."""
    corrs = compute_target_correlations(train_df, candidate_numeric_cols, target_col)
    ranked = sorted(corrs.items(), key=lambda kv: abs(kv[1]), reverse=True)
    selected = [col for col, r in ranked if abs(r) >= min_abs_corr][:max_features]
    logger.info(
        "Feature selection: %d/%d numeric features kept (|r| >= %.3f, cap=%d)",
        len(selected),
        len(candidate_numeric_cols),
        min_abs_corr,
        max_features,
    )
    return selected, dict(ranked)
