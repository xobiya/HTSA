"""Text processing: VADER sentiment scoring on English, non-automated reviews."""
import math
from functools import lru_cache

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from src.config import SENTIMENT_NEG_THRESHOLD, SENTIMENT_POS_THRESHOLD

_ANALYZER = None


def _get_analyzer():
    global _ANALYZER
    if _ANALYZER is None:
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

        _ANALYZER = SentimentIntensityAnalyzer()
    return _ANALYZER


@lru_cache(maxsize=30000)
def _score_text(text: str) -> float:
    return float(_get_analyzer().polarity_scores(text)["compound"])


def _vader_series(texts):
    out = []
    for t in texts:
        if not isinstance(t, str) or not t.strip():
            out.append(None)
        else:
            out.append(_score_text(t))
    return pd.Series(out, index=texts.index, dtype="float64")


def score_sentiment(df: DataFrame) -> DataFrame:
    """Add `sentiment_compound` and `sentiment_label` columns.

    In the current snapshot, reviews have no per-review star rating, so VADER
    compound scores act as silver sentiment labels (positive / neutral / negative).
    Non-English and automated-message rows receive NULL sentiment.
    """
    pandas_vader = F.pandas_udf(_vader_series, DoubleType())

    eligible = (
        (F.coalesce(F.col("is_english_candidate"), F.lit(False)) == True)  # noqa: E712
        & (F.coalesce(F.col("is_automated_message"), F.lit(False)) == False)  # noqa: E712
    )
    text_to_score = F.when(eligible, F.col("comments_clean")).otherwise(F.lit(None).cast("string"))

    out = df.withColumn("sentiment_compound", pandas_vader(text_to_score))
    out = out.withColumn(
        "sentiment_label",
        F.when(F.col("sentiment_compound") >= SENTIMENT_POS_THRESHOLD, F.lit("positive"))
        .when(F.col("sentiment_compound") <= SENTIMENT_NEG_THRESHOLD, F.lit("negative"))
        .when(F.col("sentiment_compound").isNotNull(), F.lit("neutral"))
        .otherwise(F.lit(None).cast("string")),
    )
    return out
