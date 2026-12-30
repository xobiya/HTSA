"""Dataset loading utilities for the Week 4 ML pipeline."""
import logging
from pathlib import Path
from typing import Dict, Tuple

import pandas as pd
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml.config.ml_config import LISTING_MASTER_PATH, PRICE_VALID_COL

logger = logging.getLogger(__name__)


def build_ml_spark_session(app_name: str = "HTSA-Week4-ML-Pipeline") -> SparkSession:
    """Create a reproducible local SparkSession for ML training and evaluation."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )


def load_listing_master_pandas(
    city: str | None = None,
    valid_price_only: bool = False,
    path: Path = LISTING_MASTER_PATH,
) -> pd.DataFrame:
    """Load listing_master Parquet into pandas for fast analysis and testing."""
    if not path.exists():
        raise FileNotFoundError(f"Processed dataset not found: {path}")
    df = pq.read_table(path).to_pandas()
    if city is not None:
        df = df[df["city"] == city.lower()].copy()
    if valid_price_only:
        df = df[df[PRICE_VALID_COL] == True].copy()  # noqa: E712
    return df.reset_index(drop=True)


def load_listing_master_spark(
    spark: SparkSession,
    city: str,
    valid_price_only: bool = True,
    path: Path = LISTING_MASTER_PATH,
) -> DataFrame:
    """Load listing_master Parquet into a Spark DataFrame filtered by city."""
    if not path.exists():
        raise FileNotFoundError(f"Processed dataset not found: {path}")
    df = spark.read.parquet(str(path)).filter(F.col("city") == city.lower())
    if valid_price_only:
        df = df.filter(F.col(PRICE_VALID_COL) == True)  # noqa: E712
    return df


def split_train_test_spark(
    df: DataFrame,
    train_ratio: float = 0.80,
    seed: int = 42,
) -> Tuple[DataFrame, DataFrame]:
    """Perform a reproducible random train/test split on a Spark DataFrame."""
    test_ratio = round(1.0 - train_ratio, 6)
    train_df, test_df = df.randomSplit([train_ratio, test_ratio], seed=seed)
    logger.info(
        "Split complete (seed=%d, ratio=%.2f/%.2f): train=%d, test=%d",
        seed,
        train_ratio,
        test_ratio,
        train_df.count(),
        test_df.count(),
    )
    return train_df, test_df
