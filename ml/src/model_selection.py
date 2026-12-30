"""Model definitions, Spark MLlib pipeline builder, and tuning grids."""
from typing import Any, Dict, List, Tuple

from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import (
    DecisionTreeRegressor,
    GBTRegressor,
    LinearRegression,
    RandomForestRegressor,
)
from pyspark.ml.tuning import ParamGridBuilder

from ml.config.ml_config import RANDOM_SEED, TARGET_COL


def build_feature_stages(
    numeric_cols: List[str],
    cat_cols: List[str],
    scale_features: bool = False,
) -> Tuple[List[Any], List[str]]:
    """Build leakage-safe Spark feature stages (indexer -> OHE -> assemble -> optional scale)."""
    stages: List[Any] = []
    ohe_cols: List[str] = []

    for col in cat_cols:
        idx_col = f"{col}__idx"
        ohe_col = f"{col}__ohe"
        stages.append(
            StringIndexer(inputCol=col, outputCol=idx_col, handleInvalid="keep")
        )
        stages.append(
            OneHotEncoder(inputCol=idx_col, outputCol=ohe_col, handleInvalid="keep")
        )
        ohe_cols.append(ohe_col)

    raw_features = list(numeric_cols) + ohe_cols
    assembler_out = "raw_features" if scale_features else "features"
    stages.append(
        VectorAssembler(
            inputCols=raw_features,
            outputCol=assembler_out,
            handleInvalid="keep",
        )
    )
    if scale_features:
        stages.append(
            StandardScaler(
                inputCol="raw_features",
                outputCol="features",
                withStd=True,
                withMean=False,
            )
        )
    return stages, raw_features


def get_candidate_models(seed: int = RANDOM_SEED) -> Dict[str, Dict[str, Any]]:
    """Return the 4 selected regression algorithms with metadata and tuning grids.

    Algorithms chosen to span distinct inductive biases:
      1. Linear Regression (ElasticNet) - interpretable regularized linear baseline
      2. Decision Tree Regressor        - interpretable single non-linear tree
      3. Random Forest Regressor        - bagged ensemble reducing variance
      4. Gradient-Boosted Trees (GBT)   - boosted ensemble for strong tabular accuracy
    """
    lr = LinearRegression(
        featuresCol="features",
        labelCol=TARGET_COL,
        maxIter=100,
    )
    dt = DecisionTreeRegressor(
        featuresCol="features",
        labelCol=TARGET_COL,
        seed=seed,
        maxBins=32,
    )
    rf = RandomForestRegressor(
        featuresCol="features",
        labelCol=TARGET_COL,
        seed=seed,
        maxBins=32,
        numTrees=30,
        maxDepth=8,
    )
    gbt = GBTRegressor(
        featuresCol="features",
        labelCol=TARGET_COL,
        seed=seed,
        maxBins=32,
        maxIter=30,
        maxDepth=5,
        stepSize=0.1,
    )

    return {
        "linear_regression": {
            "display_name": "Linear Regression (ElasticNet)",
            "estimator": lr,
            "scale_features": True,
            "param_grid": (
                ParamGridBuilder()
                .addGrid(lr.regParam, [0.001, 0.01, 0.1])
                .addGrid(lr.elasticNetParam, [0.0, 0.5])
                .build()
            ),
        },
        "decision_tree": {
            "display_name": "Decision Tree Regressor",
            "estimator": dt,
            "scale_features": False,
            "param_grid": (
                ParamGridBuilder()
                .addGrid(dt.maxDepth, [6, 10, 14])
                .addGrid(dt.minInstancesPerNode, [5, 20])
                .build()
            ),
        },
        "random_forest": {
            "display_name": "Random Forest Regressor",
            "estimator": rf,
            "scale_features": False,
            "param_grid": (
                ParamGridBuilder()
                .addGrid(rf.numTrees, [20, 40])
                .addGrid(rf.maxDepth, [8, 10])
                .build()
            ),
        },
        "gbt_regressor": {
            "display_name": "Gradient-Boosted Trees (GBT)",
            "estimator": gbt,
            "scale_features": False,
            "param_grid": (
                ParamGridBuilder()
                .addGrid(gbt.maxIter, [20, 40])
                .addGrid(gbt.maxDepth, [4, 6])
                .build()
            ),
        },
    }


def build_model_pipeline(
    numeric_cols: List[str],
    cat_cols: List[str],
    estimator: Any,
    scale_features: bool = False,
) -> Tuple[Pipeline, List[str]]:
    """Construct a full Spark ML Pipeline combining feature stages and estimator."""
    stages, raw_features = build_feature_stages(
        numeric_cols=numeric_cols,
        cat_cols=cat_cols,
        scale_features=scale_features,
    )
    stages.append(estimator)
    return Pipeline(stages=stages), raw_features
