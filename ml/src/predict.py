"""Prediction module for loading a saved Week 4 Spark ML PipelineModel."""
import json
from pathlib import Path
from typing import Dict

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml.config.ml_config import MODELS_DIR
from ml.src.feature_engineering import add_engineered_features
from ml.src.preprocessing import (
    apply_numeric_clip_bounds,
    apply_numeric_medians,
    apply_rare_category_maps,
    cast_booleans_to_int,
    fill_missing_categoricals,
)


def load_city_model_bundle(city: str, models_dir: Path = MODELS_DIR) -> tuple[PipelineModel, Dict]:
    """Load the saved Spark PipelineModel and preprocessing artifacts for a city."""
    city_dir = models_dir / city.lower()
    model_path = city_dir / "best_model"
    meta_path = city_dir / "preprocessing_artifacts.json"
    if not model_path.exists() or not meta_path.exists():
        raise FileNotFoundError(f"Saved model bundle not found for '{city}' in {city_dir}")
    model = PipelineModel.load(str(model_path))
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    return model, meta


def predict_nightly_price(
    spark: SparkSession,
    df: DataFrame,
    city: str,
    models_dir: Path = MODELS_DIR,
) -> DataFrame:
    """Apply saved preprocessing + model to predict nightly asking price in local currency."""
    model, meta = load_city_model_bundle(city, models_dir=models_dir)
    artifacts = meta["preprocessing_artifacts"]
    cat_cols = meta["categorical_features"]
    num_cols = meta["selected_numeric_features"]
    bool_cols = [c for c in num_cols if c.startswith("has_") or c.startswith("host_is_") or c.startswith("host_identity_") or c.endswith("_imputed") or c.startswith("is_")]

    out = add_engineered_features(df, city=city, include_sentiment=True)
    out = fill_missing_categoricals(cast_booleans_to_int(out, bool_cols), cat_cols)
    out = apply_rare_category_maps(out, artifacts["category_maps"])
    out = apply_numeric_medians(out, artifacts["numeric_medians"])
    clip_bounds = {k: tuple(v) for k, v in artifacts["clip_bounds"].items()}
    out = apply_numeric_clip_bounds(out, clip_bounds)

    scored = model.transform(out)
    return scored.withColumn(
        "predicted_price",
        F.greatest(F.expm1(F.col("prediction").cast("double")), F.lit(0.0)),
    )
