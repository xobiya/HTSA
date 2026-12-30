"""Hyperparameter tuning with 5-fold CrossValidator (training split only)."""
import logging
import time
from typing import Any, Dict, List, Tuple

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.tuning import CrossValidator

from ml.config.ml_config import CV_FOLDS, RANDOM_SEED, TARGET_COL

logger = logging.getLogger(__name__)


def format_best_params(fitted_stage: Any, param_grid: List[Dict[Any, Any]]) -> Dict[str, Any]:
    """Extract the winning hyperparameter names and values from a fitted Spark stage."""
    param_names = sorted({p.name for g in param_grid for p in g.keys()})
    best: Dict[str, Any] = {}
    for name in param_names:
        if fitted_stage.hasParam(name):
            best[name] = fitted_stage.getOrDefault(fitted_stage.getParam(name))
    return best


def run_cross_validation_tuning(
    pipeline: Pipeline,
    param_grid: List[Dict[Any, Any]],
    train_df: Any,
    num_folds: int = CV_FOLDS,
    seed: int = RANDOM_SEED,
    parallelism: int = 2,
) -> Tuple[Any, Dict[str, Any]]:
    """Run K-fold CrossValidator over a Spark ML Pipeline on training data only."""
    evaluator = RegressionEvaluator(
        labelCol=TARGET_COL,
        predictionCol="prediction",
        metricName="rmse",
    )
    cv = CrossValidator(
        estimator=pipeline,
        estimatorParamMaps=param_grid,
        evaluator=evaluator,
        numFolds=num_folds,
        seed=seed,
        parallelism=parallelism,
    )
    t0 = time.perf_counter()
    cv_model = cv.fit(train_df)
    elapsed = time.perf_counter() - t0

    avg_metrics = [float(m) for m in cv_model.avgMetrics]
    best_cv_rmse = min(avg_metrics)
    best_stage = cv_model.bestModel.stages[-1]
    best_params = format_best_params(best_stage, param_grid)

    logger.info(
        "CV complete (%d folds, %d configs, %.1fs): best_cv_log_rmse=%.4f, params=%s",
        num_folds,
        len(param_grid),
        elapsed,
        best_cv_rmse,
        best_params,
    )
    return cv_model.bestModel, {
        "best_cv_log_rmse": round(best_cv_rmse, 4),
        "all_cv_log_rmse": [round(m, 4) for m in avg_metrics],
        "best_params": best_params,
        "tuning_time_sec": round(elapsed, 2),
        "num_folds": num_folds,
        "num_param_configs": len(param_grid),
    }
