"""Week 3 exploratory analysis, BI exports, figures and Dashboard v1 (HTML).

Reads curated Parquet tables from data/processed/, computes KPIs/visuals and writes:
  - reports/dashboard_exports/*.csv        (dashboard-ready extracts)
  - reports/figures/week3/*.png            (static charts for reports)
  - reports/dashboard_v1.html              (interactive Dashboard v1 preview)
  - reports/week3_eda_stats.json           (key numbers used in the report)
  - reports/week3_eda_report.md            (exploratory BI report)
"""
import json
import math
import os
import re
import sys
from datetime import datetime, timezone
from decimal import Decimal

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

# Plotting
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import plotly.graph_objects as go
import plotly.offline as poff

# Allow running as: python src/eda.py
if __name__ == "__main__" and __package__ is None:
    sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from src.config import (
    CITIES, CITY_LABELS, DASHBOARD_EXPORT_DIR, FIGURES_DIR, PROCESSED_DIR,
    RAW_DIR, REPORTS_DIR, STOPWORDS, THEME_PATTERNS,
)
from src.spark_session import build_spark
from pyspark.sql import functions as F

CURRENCY = {"london": "£", "new_york": "$"}
ROOM_ORDER = ["Entire home/apt", "Private room", "Shared room", "Hotel room"]
CITY_COLORS = {"london": "#1f77b4", "new_york": "#d95f02"}
SENT_COLORS = {"positive": "#2a9d8f", "neutral": "#8d99ae", "negative": "#d62828"}
ROOM_COLORS = {
    "Entire home/apt": "#264653", "Private room": "#2a9d8f",
    "Shared room": "#e9c46a", "Hotel room": "#e76f51", "Unknown": "#999999",
}
PLOTLY_TEMPLATE = "plotly_white"
FONT_FAMILY = "Segoe UI, Arial, sans-serif"
DPI = 150

# Minimum priced listings for a neighbourhood to enter price rankings/maps.
MIN_NB_PRICED = 20
# Minimum negative-review count for neighbourhood sentiment ranking.
MIN_NB_REVIEWS = 100

# Stricter lexical English filter used for text analytics (themes / top terms)
# because the pipeline's ASCII-ratio heuristic keeps Latin-script non-English text.
STRICT_ENGLISH_MARKERS = [
    "the", "and", "was", "were", "with", "this", "that", "very", "our", "we",
    "had", "for", "have", "has", "but", "not", "just", "would", "could", "should",
    "from", "they", "are", "you", "your", "my", "it", "a", "an", "i", "he", "she",
    "his", "her", "their", "there", "here", "what", "when", "where", "why", "how",
    "all", "can", "will", "be", "been", "so", "if", "or",
]
ENGLISH_FUNCTION_WORDS = [
    "the", "a", "an", "and", "or", "but", "if", "of", "to", "in", "on", "at",
    "for", "from", "by", "with", "about", "as", "into", "like", "through",
    "after", "over", "between", "out", "against", "during", "without", "before",
    "under", "around", "among", "is", "are", "was", "were", "be", "been", "being",
    "have", "has", "had", "do", "does", "did", "will", "would", "could", "should",
    "can", "may", "might", "must", "this", "that", "these", "those", "there", "here",
    "what", "which", "who", "when", "where", "why", "how", "not", "no", "nor", "so",
    "than", "then", "they", "them", "their", "we", "our", "you", "your", "i", "me",
    "my", "it", "its", "he", "him", "his", "she", "her",
]
LEXICAL_MIN_MARKERS = 2
LEXICAL_MIN_STOP_SHARE = 0.10
_WORD_RE = re.compile(r"[a-z']+")


def lexical_english_ok(text):
    """Fast high-precision English check for text analytics (validated in EDA)."""
    words = _WORD_RE.findall(str(text).lower())
    if not words:
        return False
    markers = sum(1 for w in words if w in STRICT_ENGLISH_MARKERS)
    stop_share = sum(1 for w in words if w in ENGLISH_FUNCTION_WORDS) / len(words)
    return markers >= LEXICAL_MIN_MARKERS and stop_share >= LEXICAL_MIN_STOP_SHARE


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def ensure_dirs():
    FIGURES_DIR.mkdir(parents=True, exist_ok=True)
    DASHBOARD_EXPORT_DIR.mkdir(parents=True, exist_ok=True)


def read_parquet_dir(name):
    path = PROCESSED_DIR / name
    return pq.read_table(str(path)).to_pandas()


def read_reviews(spark):
    root = PROCESSED_DIR / "reviews_enriched"
    dfs = []
    for city in CITIES:
        sub = root / f"city={city}"
        if sub.exists():
            dfs.append(spark.read.parquet(str(sub)))
    out = dfs[0]
    for df in dfs[1:]:
        out = out.unionByName(df, allowMissingColumns=True)
    return out


# --------------------------------------------------------------------------
# 1. Spark aggregations on the review corpus
# --------------------------------------------------------------------------

def validate_language_heuristic(reviews, sample_per_city=1000):
    """Validate the ASCII-ratio heuristic and the stricter lexical filter vs langdetect."""
    from langdetect import DetectorFactory, detect, LangDetectException

    DetectorFactory.seed = 42
    frames = []
    for city in CITIES:
        sub = reviews.filter(F.col("city") == city).select(
            "city", "comments_clean", "comment_length", "is_english_candidate"
        )
        # reproducible sample of sufficiently long reviews per city
        sub = sub.filter(F.col("comment_length") >= 20).sample(fraction=0.003, seed=42).limit(sample_per_city)
        frames.append(sub.toPandas())
    sample = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if sample.empty:
        return {"sample_size": 0}

    rows = []
    skipped = 0
    for _, r in sample.iterrows():
        text = str(r["comments_clean"])[:600]
        try:
            lang = detect(text)
        except LangDetectException:
            skipped += 1
            continue
        except Exception:
            skipped += 1
            continue
        rows.append((
            bool(r["is_english_candidate"]),
            lang == "en",
            str(r.get("city", "")),
            lexical_english_ok(r["comments_clean"]),
        ))
    res = pd.DataFrame(rows, columns=["heuristic_en", "langdetect_en", "city", "lexical_en"])
    if res.empty:
        return {"sample_size": 0, "skipped": skipped}

    def metrics(pred_col):
        tp = int(((res[pred_col]) & (res["langdetect_en"])).sum())
        fp = int(((res[pred_col]) & (~res["langdetect_en"])).sum())
        fn = int(((~res[pred_col]) & (res["langdetect_en"])).sum())
        tn = int(((~res[pred_col]) & (~res["langdetect_en"])).sum())
        total = len(res)
        precision = tp / (tp + fp) if (tp + fp) else None
        recall = tp / (tp + fn) if (tp + fn) else None
        accuracy = (tp + tn) / total if total else None
        return {
            "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": round(precision, 4) if precision is not None else None,
            "recall": round(recall, 4) if recall is not None else None,
            "accuracy": round(accuracy, 4) if accuracy is not None else None,
        }

    heur = metrics("heuristic_en")
    lex = metrics("lexical_en")
    return {
        "sample_size": len(res),
        "skipped_unclassifiable": skipped,
        "heuristic": heur,
        "lexical_filter": lex,
        "tp": heur["tp"], "fp": heur["fp"], "fn": heur["fn"], "tn": heur["tn"],
        "precision": heur["precision"],
        "recall": heur["recall"],
        "accuracy": heur["accuracy"],
        "heuristic_english_share_in_sample": round(float(res["heuristic_en"].mean()), 4),
        "lexical_english_share_in_sample": round(float(res["lexical_en"].mean()), 4),
        "langdetect_english_share_in_sample": round(float(res["langdetect_en"].mean()), 4),
    }


def aggregate_reviews(spark, reviews):
    """Sentiment distribution, monthly trends and neighbourhood sentiment."""
    eligible = (
        F.col("sentiment_label").isNotNull()
        & (F.coalesce(F.col("is_automated_message"), F.lit(False)) == False)  # noqa: E712
    )
    ev = reviews.filter(eligible)

    # distribution
    dist = (
        ev.groupBy("city", "sentiment_label")
        .agg(F.count("*").alias("review_count"), F.avg("sentiment_compound").alias("avg_compound"))
        .toPandas()
    )

    # monthly sentiment / volume
    monthly = (
        ev.groupBy("city", "review_year", "review_month")
        .agg(
            F.count("*").alias("review_count"),
            F.avg("sentiment_compound").alias("avg_sentiment"),
            F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)).alias("negative_reviews"),
            F.sum(F.when(F.col("sentiment_label") == "positive", 1).otherwise(0)).alias("positive_reviews"),
            F.sum(F.when(F.col("sentiment_label") == "neutral", 1).otherwise(0)).alias("neutral_reviews"),
        )
        .toPandas()
    )
    monthly["share_negative"] = monthly["negative_reviews"] / monthly["review_count"]
    monthly["share_positive"] = monthly["positive_reviews"] / monthly["review_count"]
    monthly["period"] = monthly["review_year"].astype(int).astype(str) + "-" + monthly["review_month"].astype(int).astype(str).str.zfill(2)
    monthly = monthly.sort_values(["city", "review_year", "review_month"])

    # neighbourhood sentiment
    nb = (
        ev.groupBy("city", "neighbourhood_cleansed")
        .agg(
            F.count("*").alias("review_count"),
            F.avg("sentiment_compound").alias("avg_sentiment"),
            F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)).alias("negative_reviews"),
            F.sum(F.when(F.col("sentiment_label") == "positive", 1).otherwise(0)).alias("positive_reviews"),
            F.sum(F.when(F.col("sentiment_label") == "neutral", 1).otherwise(0)).alias("neutral_reviews"),
        )
        .toPandas()
    )
    nb["share_negative"] = nb["negative_reviews"] / nb["review_count"]
    nb["share_positive"] = nb["positive_reviews"] / nb["review_count"]

    def with_lexical_english(df):
        """Add token array + strict lexical English flag (validated against langdetect)."""
        words = F.split(F.regexp_replace(F.lower(F.col("comments_clean")), r"[^a-z' ]", " "), r"\s+")
        out = df.withColumn("_words", words)
        out = out.withColumn("_word_count", F.size(F.col("_words")))
        out = out.withColumn(
            "_marker_hits",
            F.size(F.filter(F.col("_words"), lambda w: w.isin(STRICT_ENGLISH_MARKERS))),
        )
        out = out.withColumn(
            "_stop_hits",
            F.size(F.filter(F.col("_words"), lambda w: w.isin(ENGLISH_FUNCTION_WORDS))),
        )
        out = out.withColumn(
            "_lexical_en",
            (F.col("_marker_hits") >= LEXICAL_MIN_MARKERS)
            & (F.col("_word_count") > 0)
            & (
                F.col("_stop_hits")
                / F.when(F.col("_word_count") > 0, F.col("_word_count")).otherwise(1)
                >= LEXICAL_MIN_STOP_SHARE
            ),
        )
        return out

    # themes on the lexical-English subset (filters out Latin-script non-English reviews)
    ev_eng = with_lexical_english(ev).filter(F.col("_lexical_en"))
    theme_exprs = []
    for theme, pattern in THEME_PATTERNS.items():
        safe = theme.replace(" ", "_").replace("&", "and").replace("-", "_")
        theme_exprs.append(
            F.sum(F.when(F.col("comments_clean").rlike(pattern), 1).otherwise(0)).alias(f"theme__{safe}")
        )
    themes = ev_eng.groupBy("city", "sentiment_label").agg(F.count("*").alias("review_count"), *theme_exprs).toPandas()
    theme_rows = []
    theme_cols = [c for c in themes.columns if c.startswith("theme__")]
    for _, row in themes.iterrows():
        for c in theme_cols:
            theme_rows.append({
                "city": row["city"],
                "sentiment_label": row["sentiment_label"],
                "theme": c.replace("theme__", "").replace("_", " "),
                "review_count": int(row["review_count"]),
                "mentions": int(row[c]),
                "mention_rate": float(row[c]) / float(row["review_count"]) if row["review_count"] else None,
            })
    themes_long = pd.DataFrame(theme_rows)

    # top terms on a reproducible 10% sample, lexically filtered to English
    stop = list(STOPWORDS)
    sampled_base = (
        ev.filter(F.col("sentiment_label").isin("positive", "negative"))
        .sample(withReplacement=False, fraction=0.10, seed=42)
    )
    sampled = (
        with_lexical_english(sampled_base)
        .filter(F.col("_lexical_en"))
        .select("city", "sentiment_label", F.explode("_words").alias("word"))
        .filter((F.length("word") >= 4) & (~F.col("word").isin(stop)))
    )
    term_counts = sampled.groupBy("city", "sentiment_label", "word").count().toPandas()
    term_counts = term_counts.sort_values(["city", "sentiment_label", "count"], ascending=[True, True, False])
    top_terms = term_counts.groupby(["city", "sentiment_label"]).head(25).reset_index(drop=True)

    return dist, monthly, nb, themes_long, top_terms


# --------------------------------------------------------------------------
# 2. Pandas aggregations on curated master tables
# --------------------------------------------------------------------------

def build_curated_exports(master, neighbourhood_summary, month_summary):
    master = master.copy()
    master["room_type"] = master["room_type"].fillna("Unknown")
    # clean booleans
    for c in ["price_is_valid", "is_active_listing", "geo_is_valid"]:
        if c in master.columns:
            master[c] = master[c].fillna(False).astype(bool)

    # ---- KPIs per city ----
    kpi_rows = []
    for city in CITIES:
        m = master[master["city"] == city]
        valid = m[m["price_is_valid"]]
        cal = m[m["calendar_days"].notna()]
        occ = float(cal["unavailable_days"].sum() / cal["calendar_days"].sum()) if len(cal) and cal["calendar_days"].sum() else None
        kpi_rows.append({
            "city": city,
            "city_label": CITY_LABELS[city],
            "total_listings": int(len(m)),
            "active_listings": int((m["is_active_listing"] == True).sum()),  # noqa: E712
            "priced_listings": int(len(valid)),
            "missing_price_share": round(1 - len(valid) / len(m), 4) if len(m) else None,
            "median_price": float(valid["price"].median()) if len(valid) else None,
            "median_price_capped": float(valid["price_capped"].median()) if len(valid) else None,
            "avg_occupancy_proxy": round(occ, 4) if occ is not None else None,
            "avg_availability_rate": round(1 - occ, 4) if occ is not None else None,
            "avg_rating": round(float(m["review_scores_rating"].mean()), 3) if m["review_scores_rating"].notna().any() else None,
            "avg_distance_to_center_km": round(float(m["distance_to_center_km"].mean()), 2) if m["distance_to_center_km"].notna().any() else None,
            "median_amenity_count": float(m["amenity_count"].median()) if m["amenity_count"].notna().any() else None,
        })
    city_kpis = pd.DataFrame(kpi_rows)

    # add review KPIs from column sums (English scored)
    if "review_count_english" in master.columns:
        # weighted average sentiment and share negative using listing aggregates
        w_rows = []
        for city in CITIES:
            m = master[master["city"] == city]
            rc = pd.to_numeric(m["review_count_english"], errors="coerce").fillna(0)
            sent = pd.to_numeric(m["avg_sentiment"], errors="coerce")
            neg = pd.to_numeric(m["share_negative"], errors="coerce")
            mask = sent.notna() & (rc > 0)
            avg_s = float((sent[mask] * rc[mask]).sum() / rc[mask].sum()) if mask.any() and rc[mask].sum() else None
            mask_neg = neg.notna() & (rc > 0)
            avg_neg = float((neg[mask_neg] * rc[mask_neg]).sum() / rc[mask_neg].sum()) if mask_neg.any() and rc[mask_neg].sum() else None
            w_rows.append({"city": city, "scored_reviews": int(rc.sum()), "avg_sentiment": avg_s, "share_negative": avg_neg})
        wk = pd.DataFrame(w_rows)
        city_kpis = city_kpis.merge(wk, on="city", how="left")
        city_kpis["avg_sentiment"] = city_kpis["avg_sentiment"].round(4)
        city_kpis["share_negative"] = city_kpis["share_negative"].round(4)

    # ---- price by room type ----
    price_rt_rows = []
    for (city, rt), g in master[master["price_is_valid"]].groupby(["city", "room_type"]):
        price_rt_rows.append({
            "city": city, "room_type": rt,
            "listing_count": int(len(g)),
            "median_price": float(g["price"].median()),
            "avg_price": float(g["price_capped"].mean()),
            "p25_price": float(g["price"].quantile(0.25)),
            "p75_price": float(g["price"].quantile(0.75)),
        })
    price_by_roomtype = pd.DataFrame(price_rt_rows).sort_values(["city", "median_price"], ascending=[True, False])

    # ---- price distribution bins (for BI histogram) ----
    hist_rows = []
    for city in CITIES:
        g = master[(master["city"] == city) & (master["price_is_valid"])]
        if g.empty:
            continue
        cap = float(g["price"].quantile(0.99))
        edges = [0, 50, 100, 150, 200, 250, 300, 400, 500, 750, 1000, np.inf]
        edges = [e for e in edges if e < cap] + [cap if cap > 0 else 1000, np.inf]
        edges = sorted(set(edges))
        labels = []
        for i in range(len(edges) - 1):
            lo, hi = edges[i], edges[i + 1]
            if math.isinf(hi):
                labels.append(f"{int(lo)}+")
            else:
                labels.append(f"{int(lo)}-{int(hi)}")
        g = g.copy()
        g["price_bin"] = pd.cut(g["price"], bins=edges, labels=labels, right=False, include_lowest=True)
        counts = g.groupby(["room_type", "price_bin"], observed=True).size().reset_index(name="listing_count")
        for _, r in counts.iterrows():
            hist_rows.append({"city": city, "room_type": r["room_type"], "price_bin": str(r["price_bin"]), "listing_count": int(r["listing_count"])})
    price_dist = pd.DataFrame(hist_rows)
    # order bins
    if not price_dist.empty:
        bin_order = {}
        for city in CITIES:
            g = master[(master["city"] == city) & (master["price_is_valid"])]
            if g.empty:
                continue
            cap = float(g["price"].quantile(0.99))
            edges = [0, 50, 100, 150, 200, 250, 300, 400, 500, 750, 1000, np.inf]
            edges = sorted(set([e for e in edges if e < cap] + [cap, np.inf]))
            bin_order[city] = [f"{int(edges[i])}-{int(edges[i+1])}" if not math.isinf(edges[i+1]) else f"{int(edges[i])}+" for i in range(len(edges)-1)]
        price_dist["bin_order"] = price_dist.apply(lambda r: bin_order.get(r["city"], []).index(r["price_bin"]) if r["price_bin"] in bin_order.get(r["city"], []) else 99, axis=1)

    # ---- price / occupancy / sentiment by neighbourhood ----
    nb_rows = []
    for (city, nb), g in master.groupby(["city", "neighbourhood_cleansed"]):
        valid = g[g["price_is_valid"]]
        cal = g[g["calendar_days"].notna()]
        rc = pd.to_numeric(g["review_count_english"], errors="coerce").fillna(0)
        sent = pd.to_numeric(g["avg_sentiment"], errors="coerce")
        neg = pd.to_numeric(g["share_negative"], errors="coerce")
        mask = sent.notna() & (rc > 0)
        mask_neg = neg.notna() & (rc > 0)
        nb_rows.append({
            "city": city,
            "neighbourhood_cleansed": nb,
            "listing_count": int(len(g)),
            "active_listing_count": int((g["is_active_listing"] == True).sum()),  # noqa: E712
            "priced_listing_count": int(len(valid)),
            "median_price": float(valid["price"].median()) if len(valid) else None,
            "avg_occupancy_proxy": round(float(cal["unavailable_days"].sum() / cal["calendar_days"].sum()), 4) if len(cal) and cal["calendar_days"].sum() else None,
            "avg_latitude": float(g["latitude"].mean()),
            "avg_longitude": float(g["longitude"].mean()),
            "avg_rating": round(float(g["review_scores_rating"].mean()), 3) if g["review_scores_rating"].notna().any() else None,
            "scored_reviews": int(rc.sum()),
            "avg_sentiment": round(float((sent[mask] * rc[mask]).sum() / rc[mask].sum()), 4) if mask.any() and rc[mask].sum() else None,
            "share_negative": round(float((neg[mask_neg] * rc[mask_neg]).sum() / rc[mask_neg].sum()), 4) if mask_neg.any() and rc[mask_neg].sum() else None,
        })
    price_by_nb = pd.DataFrame(nb_rows)
    if not price_by_nb.empty:
        price_by_nb["price_rank_eligible"] = price_by_nb["priced_listing_count"] >= MIN_NB_PRICED

    # ---- monthly city / room-type summaries (from neighbourhood_month_summary) ----
    ms = month_summary.copy()
    ms["year"] = ms["year"].astype(int)
    ms["month"] = ms["month"].astype(int)
    ms["period"] = ms["year"].astype(str) + "-" + ms["month"].astype(str).str.zfill(2)

    cm = (
        ms.groupby(["city", "room_type", "year", "month", "period"], as_index=False)
        .agg({
            "calendar_days": "sum", "available_days": "sum", "unavailable_days": "sum",
            "review_count": "sum", "negative_review_count": "sum", "positive_review_count": "sum",
            "neutral_review_count": "sum", "sentiment_sum": "sum",
        })
    )
    cm["occupancy_proxy"] = cm["unavailable_days"] / cm["calendar_days"]
    cm["share_negative"] = np.where(cm["review_count"] > 0, cm["negative_review_count"] / cm["review_count"], np.nan)
    cm["avg_sentiment"] = np.where(cm["review_count"] > 0, cm["sentiment_sum"] / cm["review_count"], np.nan)
    cm = cm.sort_values(["city", "room_type", "year", "month"])

    # overall city-month (weighted across room types)
    cm_all = (
        ms.groupby(["city", "year", "month", "period"], as_index=False)
        .agg({
            "calendar_days": "sum", "available_days": "sum", "unavailable_days": "sum",
            "review_count": "sum", "negative_review_count": "sum", "positive_review_count": "sum",
            "neutral_review_count": "sum", "sentiment_sum": "sum",
        })
    )
    cm_all["occupancy_proxy"] = cm_all["unavailable_days"] / cm_all["calendar_days"]
    cm_all["share_negative"] = np.where(cm_all["review_count"] > 0, cm_all["negative_review_count"] / cm_all["review_count"], np.nan)
    cm_all["avg_sentiment"] = np.where(cm_all["review_count"] > 0, cm_all["sentiment_sum"] / cm_all["review_count"], np.nan)
    cm_all = cm_all.sort_values(["city", "year", "month"])
    cm_all["room_type"] = "All room types"
    city_month = pd.concat([cm_all, cm], ignore_index=True).sort_values(["city", "room_type", "year", "month"])
    # first and last snapshot months are partial calendar coverage per city
    city_month["is_partial_month"] = False
    for city in CITIES:
        periods = sorted(city_month.loc[city_month["city"] == city, "period"].unique())
        if periods:
            partial = {periods[0], periods[-1]}
            mask = (city_month["city"] == city) & (city_month["period"].isin(partial))
            city_month.loc[mask, "is_partial_month"] = True

    # listing snapshot median price by city/room type attached to city_month for page 2 context
    price_lookup = price_by_roomtype.set_index(["city", "room_type"])["median_price"].to_dict()
    # keep as separate lookup file too

    return {
        "city_kpis": city_kpis,
        "price_by_roomtype": price_by_roomtype,
        "price_distribution": price_dist,
        "price_by_neighbourhood": price_by_nb,
        "city_month_summary": city_month,
        "month_summary": ms,
    }


# --------------------------------------------------------------------------
# 3. Static charts (matplotlib)
# --------------------------------------------------------------------------

def style_ax(ax, title, xlabel=None, ylabel=None):
    ax.set_title(title, fontsize=11, fontweight="bold", loc="left")
    if xlabel:
        ax.set_xlabel(xlabel, fontsize=9)
    if ylabel:
        ax.set_ylabel(ylabel, fontsize=9)
    ax.tick_params(labelsize=8)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(axis="y", alpha=0.25)


def save_static_figures(exports, monthly, dist, nb_sent, top_terms, themes):
    figs = {}

    # Fig 1: median price by room type
    p = exports["price_by_roomtype"]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=False)
    for ax, city in zip(axes, CITIES):
        g = p[p["city"] == city].sort_values("median_price")
        ax.barh(g["room_type"], g["median_price"], color=[ROOM_COLORS.get(r, "#777") for r in g["room_type"]])
        for y, v in enumerate(g["median_price"]):
            ax.text(v, y, f" {CURRENCY[city]}{v:.0f}", va="center", fontsize=8)
        style_ax(ax, f"{CITY_LABELS[city]}: median nightly price by room type", ylabel="Room type", xlabel=f"Median asking price ({CURRENCY[city]})")
    fig.tight_layout()
    path = FIGURES_DIR / "fig01_median_price_roomtype.png"
    fig.savefig(path, dpi=DPI, bbox_inches="tight"); plt.close(fig); figs["fig01"] = path

    # Fig 2: occupancy proxy by month (calendar snapshot, future months)
    cm = exports["city_month_summary"]
    order = ["All room types"] + ROOM_ORDER
    fig, axes = plt.subplots(1, 2, figsize=(12, 4), sharey=True)
    for ax, city in zip(axes, CITIES):
        g = cm[cm["city"] == city]
        for rt in order:
            sub = g[g["room_type"] == rt].sort_values(["year", "month"])
            if sub.empty:
                continue
            ax.plot(sub["period"], sub["occupancy_proxy"] * 100.0,
                    label=rt, linewidth=2.2 if rt == "All room types" else 1.3,
                    color="#111111" if rt == "All room types" else ROOM_COLORS.get(rt, "#777"),
                    linestyle="-" if rt == "All room types" else "--")
        style_ax(ax, f"{CITY_LABELS[city]}: occupancy proxy by month (first/last partial)", xlabel="Calendar month", ylabel="Unavailable days (%)")
        ax.tick_params(axis="x", rotation=45)
        ax.legend(fontsize=7, frameon=False)
    fig.tight_layout()
    path = FIGURES_DIR / "fig02_occupancy_by_month.png"
    fig.savefig(path, dpi=DPI, bbox_inches="tight"); plt.close(fig); figs["fig02"] = path

    # Fig 3: sentiment distribution
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.6))
    for ax, city in zip(axes, CITIES):
        g = dist[dist["city"] == city].set_index("sentiment_label")["review_count"]
        labels = ["positive", "neutral", "negative"]
        vals = [g.get(l, 0) for l in labels]
        total = sum(vals) or 1
        left = 0
        for lab, v in zip(labels, vals):
            ax.barh(["Reviews"], [v], left=left, color=SENT_COLORS[lab], label=lab)
            share = v / total * 100
            if share > 4:
                ax.text(left + v / 2, 0, f"{lab}\n{share:.1f}%", ha="center", va="center", color="white", fontsize=7.5)
            left += v
        ax.set_xlim(0, total)
        style_ax(ax, f"{CITY_LABELS[city]}: sentiment distribution (VADER silver labels)", xlabel="English reviews")
        ax.set_yticks([])
        ax.legend(fontsize=7, frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, -0.35))
    fig.tight_layout()
    path = FIGURES_DIR / "fig03_sentiment_distribution.png"
    fig.savefig(path, dpi=DPI, bbox_inches="tight"); plt.close(fig); figs["fig03"] = path

    # Fig 4: sentiment trend + review volume (recent 5 years)
    fig, axes = plt.subplots(2, 2, figsize=(12, 6.5))
    for j, city in enumerate(CITIES):
        g = monthly[monthly["city"] == city].copy()
        max_year = int(g["review_year"].max())
        g = g[g["review_year"] >= max_year - 4].sort_values(["review_year", "review_month"])
        ax = axes[0, j]
        ax.plot(g["period"], g["avg_sentiment"], color=CITY_COLORS[city], linewidth=1.8)
        ax.axhline(0, color="#999", linewidth=0.7)
        style_ax(ax, f"{CITY_LABELS[city]}: average sentiment by review month", xlabel="Month", ylabel="Mean VADER compound")
        ax.tick_params(axis="x", rotation=90, labelbottom=False)
        ax2 = axes[1, j]
        ax2.bar(g["period"], g["review_count"], color=CITY_COLORS[city], alpha=0.8)
        style_ax(ax2, f"{CITY_LABELS[city]}: review volume by month", xlabel="Month", ylabel="English reviews")
        step = max(len(g) // 12, 1)
        ax2.set_xticks(range(0, len(g), step))
        ax2.set_xticklabels(g["period"].iloc[::step], rotation=45, ha="right")
    fig.tight_layout()
    path = FIGURES_DIR / "fig04_sentiment_and_volume_by_month.png"
    fig.savefig(path, dpi=DPI, bbox_inches="tight"); plt.close(fig); figs["fig04"] = path

    # Fig 5: negative share by neighbourhood (top 12, min 100 reviews)
    ns = nb_sent.merge(
        exports["price_by_neighbourhood"][["city", "neighbourhood_cleansed", "avg_latitude", "avg_longitude"]],
        on=["city", "neighbourhood_cleansed"], how="left",
    )
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    for ax, city in zip(axes, CITIES):
        g = ns[(ns["city"] == city) & (ns["review_count"] >= MIN_NB_REVIEWS)].sort_values("share_negative", ascending=False).head(12).sort_values("share_negative")
        ax.barh(g["neighbourhood_cleansed"], g["share_negative"] * 100, color="#d62828", alpha=0.85)
        for y, v in enumerate(g["share_negative"] * 100):
            ax.text(v, y, f" {v:.1f}%", va="center", fontsize=7)
        style_ax(ax, f"{CITY_LABELS[city]}: highest share of negative reviews (min 100 reviews)", xlabel="Negative reviews (%)", ylabel="Neighbourhood")
    fig.tight_layout()
    path = FIGURES_DIR / "fig05_negative_share_neighbourhoods.png"
    fig.savefig(path, dpi=DPI, bbox_inches="tight"); plt.close(fig); figs["fig05"] = path

    # Fig 6: top negative terms
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    for ax, city in zip(axes, CITIES):
        g = top_terms[(top_terms["city"] == city) & (top_terms["sentiment_label"] == "negative")].sort_values("count", ascending=True).tail(15)
        ax.barh(g["word"], g["count"], color="#d62828", alpha=0.85)
        style_ax(ax, f"{CITY_LABELS[city]}: words most associated with negative reviews", xlabel="Frequency (10% English-filtered sample)", ylabel="Term")
    fig.tight_layout()
    path = FIGURES_DIR / "fig06_top_negative_terms.png"
    fig.savefig(path, dpi=DPI, bbox_inches="tight"); plt.close(fig); figs["fig06"] = path

    # Fig 7: complaint theme mention rate in negative reviews
    th = themes[themes["sentiment_label"] == "negative"]
    themes_sorted = th.groupby("theme")["mention_rate"].mean().sort_values(ascending=True).index.tolist()
    fig, ax = plt.subplots(figsize=(9, 4.8))
    width = 0.38
    y = np.arange(len(themes_sorted))
    for i, city in enumerate(CITIES):
        vals = []
        for t in themes_sorted:
            r = th[(th["city"] == city) & (th["theme"] == t)]
            vals.append(float(r["mention_rate"].iloc[0] * 100) if len(r) else 0.0)
        ax.barh(y + (i - 0.5) * width, vals, height=width, color=CITY_COLORS[city], label=CITY_LABELS[city])
    ax.set_yticks(y); ax.set_yticklabels(themes_sorted)
    style_ax(ax, "What guests complain about: theme mention rate in negative reviews (English-filtered)", xlabel="Lexical-English negative reviews mentioning theme (%)", ylabel="Theme")
    ax.legend(fontsize=8, frameon=False)
    fig.tight_layout()
    path = FIGURES_DIR / "fig07_complaint_themes.png"
    fig.savefig(path, dpi=DPI, bbox_inches="tight"); plt.close(fig); figs["fig07"] = path

    # Fig 8: price distribution by room type (valid prices up to p99)
    master = exports["_master"]
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.2), sharey=True)
    for ax, city in zip(axes, CITIES):
        g = master[(master["city"] == city) & (master["price_is_valid"])]
        cap = float(g["price"].quantile(0.99))
        for rt in ROOM_ORDER:
            sub = g[g["room_type"] == rt]["price"].clip(upper=cap)
            if len(sub) < 30:
                continue
            ax.hist(sub, bins=40, histtype="step", linewidth=1.6, label=rt, color=ROOM_COLORS.get(rt, "#777"))
        ax.axvline(float(g["price"].median()), color="#111", linestyle=":", linewidth=1.3)
        style_ax(ax, f"{CITY_LABELS[city]}: price distribution by room type", xlabel=f"Asking price ({CURRENCY[city]}, capped at p99={cap:.0f})", ylabel="Listings")
        ax.legend(fontsize=7, frameon=False)
    fig.tight_layout()
    path = FIGURES_DIR / "fig08_price_distribution.png"
    fig.savefig(path, dpi=DPI, bbox_inches="tight"); plt.close(fig); figs["fig08"] = path

    return figs


# --------------------------------------------------------------------------
# 4. Interactive Dashboard v1 (Plotly HTML)
# --------------------------------------------------------------------------

def _fig_html(fig, div_id, height=380):
    fig.update_layout(template=PLOTLY_TEMPLATE, font=dict(family=FONT_FAMILY, size=12),
                      margin=dict(l=50, r=25, t=15, b=45), height=height,
                      legend=dict(orientation="h", yanchor="bottom", y=-0.28, xanchor="left", x=0),
                      paper_bgcolor="white", plot_bgcolor="white")
    return fig.to_html(full_html=False, include_plotlyjs=False, div_id=div_id,
                       config={"displayModeBar": False, "responsive": True})


def build_dashboard(exports, dist, monthly, nb_sent, top_terms, themes, kpis):
    master = exports["_master"]
    ms = exports["month_summary"]
    cm = exports["city_month_summary"]
    p_rt = exports["price_by_roomtype"]
    p_nb = exports["price_by_neighbourhood"]
    price_dist = exports["price_distribution"]

    # Build figures per city
    figures = {}  # (page, key, city) -> html

    def add(page, key, city, fig, height=380):
        figures[(page, key, city)] = _fig_html(fig, f"fig_{page}_{key}_{city}", height=height)

    for city in CITIES:
        cur = CURRENCY[city]
        m = master[master["city"] == city]
        valid = m[m["price_is_valid"]]
        k = kpis[kpis["city"] == city].iloc[0]

        # ---- Page 1: market overview ----
        g = p_rt[p_rt["city"] == city].sort_values("median_price", ascending=True)
        fig = go.Figure(go.Bar(
            y=g["room_type"], x=g["median_price"], orientation="h",
            marker_color=[ROOM_COLORS.get(r, "#777") for r in g["room_type"]],
            text=[f"{cur}{v:,.0f}" for v in g["median_price"]], textposition="outside",
            hovertemplate=f"%{{y}}<br>Median {cur}%{{x:,.0f}}<extra></extra>",
        ))
        fig.update_layout(xaxis_title=f"Median nightly asking price ({cur})", yaxis_title="")
        add("market", "price_roomtype", city, fig, height=310)

        # histogram from precomputed price_dist
        pd_city = price_dist[price_dist["city"] == city]
        if not pd_city.empty:
            # use max bin order
            pd_city = pd_city[pd_city["bin_order"] < 99].copy()
            bin_labels = pd_city.drop_duplicates("bin_order").sort_values("bin_order")["price_bin"].tolist()
            fig = go.Figure()
            for rt in ROOM_ORDER:
                grt = pd_city[pd_city["room_type"] == rt]
                if grt.empty:
                    continue
                counts = grt.set_index("price_bin")["listing_count"].reindex(bin_labels).fillna(0)
                fig.add_trace(go.Bar(x=bin_labels, y=counts, name=rt, marker_color=ROOM_COLORS.get(rt, "#777")))
            fig.update_layout(barmode="stack", xaxis_title=f"Asking price bin ({cur})", yaxis_title="Listings")
            add("market", "price_dist", city, fig, height=330)

        # neighbourhood map (choropleth; require >= MIN_NB_PRICED priced listings)
        nbc = p_nb[
            (p_nb["city"] == city)
            & p_nb["median_price"].notna()
            & (p_nb["priced_listing_count"] >= MIN_NB_PRICED)
        ].copy()
        geo_path = RAW_DIR / city / "neighbourhoods.geojson"
        if geo_path.exists() and not nbc.empty:
            with open(geo_path, encoding="utf-8") as fh:
                gj = json.load(fh)
            fig = go.Figure(go.Choropleth(
                geojson=gj,
                locations=nbc["neighbourhood_cleansed"],
                z=nbc["median_price"],
                featureidkey="properties.neighbourhood",
                colorscale="YlOrRd", marker_opacity=0.8, marker_line_width=0.4,
                colorbar=dict(title=f"Median {cur}", thickness=12),
                customdata=nbc[["priced_listing_count", "listing_count", "avg_occupancy_proxy"]].values,
                hovertemplate=(f"%{{location}}<br>Median {cur}%{{z:,.0f}}"
                               "<br>Priced listings: %{customdata[0]}"
                               "<br>All listings: %{customdata[1]}"
                               "<br>Occupancy proxy: %{customdata[2]:.2f}<extra></extra>"),
            ))
            fig.update_geos(fitbounds="locations", visible=False)
            fig.update_layout(margin=dict(l=0, r=0, t=0, b=0))
            add("market", "map", city, fig, height=360)

        # top 15 neighbourhoods median price (min priced-listing threshold)
        top_nb = nbc.sort_values("median_price", ascending=True).tail(15)
        fig = go.Figure(go.Bar(
            y=top_nb["neighbourhood_cleansed"], x=top_nb["median_price"], orientation="h",
            marker_color=CITY_COLORS[city], opacity=0.85,
            text=[f"{cur}{v:,.0f}" for v in top_nb["median_price"]], textposition="outside",
        ))
        fig.update_layout(xaxis_title=f"Median asking price ({cur})", yaxis_title="")
        add("market", "top_nb", city, fig, height=340)

        # ---- Page 2: seasonality & demand ----
        gcm = cm[cm["city"] == city]
        fig = go.Figure()
        for rt in ["All room types"] + ROOM_ORDER:
            sub = gcm[gcm["room_type"] == rt].sort_values(["year", "month"])
            if sub.empty:
                continue
            fig.add_trace(go.Scatter(
                x=sub["period"], y=sub["occupancy_proxy"] * 100,
                mode="lines+markers", name=rt,
                line=dict(width=3 if rt == "All room types" else 1.6,
                          color="#111111" if rt == "All room types" else ROOM_COLORS.get(rt, "#777"),
                          dash=None if rt == "All room types" else "dash"),
                marker=dict(size=4),
            ))
        fig.update_layout(xaxis_title="Calendar month (snapshot horizon)", yaxis_title="Unavailable days (%)", height=390)
        add("demand", "occupancy", city, fig, height=390)

        # monthly calendar days availability / active count: use cm_all
        g_all = gcm[gcm["room_type"] == "All room types"].sort_values(["year", "month"])
        fig = go.Figure()
        fig.add_trace(go.Bar(x=g_all["period"], y=g_all["calendar_days"], name="Listing-days in calendar",
                             marker_color="#a8dadc"))
        fig.add_trace(go.Bar(x=g_all["period"], y=g_all["available_days"], name="Available listing-days",
                             marker_color="#457b9d"))
        fig.update_layout(barmode="group", xaxis_title="Calendar month", yaxis_title="Listing-days")
        add("demand", "calendar_days", city, fig, height=340)

        # ---- Page 3: guest sentiment ----
        gd = dist[dist["city"] == city].set_index("sentiment_label")["review_count"]
        labels = ["positive", "neutral", "negative"]
        vals = [int(gd.get(l, 0)) for l in labels]
        total = sum(vals) or 1
        fig = go.Figure(go.Bar(
            x=labels, y=[v / total * 100 for v in vals],
            marker_color=[SENT_COLORS[l] for l in labels],
            text=[f"{v / total * 100:.1f}%<br>({v:,})" for v in vals], textposition="outside",
        ))
        fig.update_layout(yaxis_title="Share of scored English reviews (%)", xaxis_title="")
        add("sentiment", "distribution", city, fig, height=320)

        gm = monthly[monthly["city"] == city].copy()
        max_year = int(gm["review_year"].max())
        gm = gm[gm["review_year"] >= max_year - 4].sort_values(["review_year", "review_month"])
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=gm["period"], y=gm["avg_sentiment"], mode="lines+markers",
                                 name="Mean sentiment (compound)", line=dict(color=CITY_COLORS[city], width=2)))
        fig.update_layout(xaxis_title="Review month", yaxis_title="Mean VADER compound")
        add("sentiment", "trend", city, fig, height=330)

        fig = go.Figure(go.Bar(x=gm["period"], y=gm["review_count"], marker_color=CITY_COLORS[city], opacity=0.85))
        fig.update_layout(xaxis_title="Review month", yaxis_title="Scored English reviews")
        add("sentiment", "volume", city, fig, height=300)

        nb = nb_sent[(nb_sent["city"] == city) & (nb_sent["review_count"] >= MIN_NB_REVIEWS)].sort_values("share_negative", ascending=True).tail(15)
        fig = go.Figure(go.Bar(
            y=nb["neighbourhood_cleansed"], x=nb["share_negative"] * 100, orientation="h",
            marker_color="#d62828", opacity=0.85,
            text=[f"{v * 100:.1f}%" for v in nb["share_negative"]], textposition="outside",
            customdata=nb["review_count"],
            hovertemplate="%{y}<br>Negative share: %{x:.1f}%<br>Scored reviews: %{customdata}<extra></extra>",
        ))
        fig.update_layout(xaxis_title="Negative reviews (%)", yaxis_title="")
        add("sentiment", "nb_negative", city, fig, height=370)

        # ---- Page 4: what guests talk about ----
        neg_terms = top_terms[(top_terms["city"] == city) & (top_terms["sentiment_label"] == "negative")].sort_values("count", ascending=True).tail(15)
        pos_terms = top_terms[(top_terms["city"] == city) & (top_terms["sentiment_label"] == "positive")].sort_values("count", ascending=True).tail(15)
        fig = go.Figure(go.Bar(y=neg_terms["word"], x=neg_terms["count"], orientation="h", marker_color="#d62828", opacity=0.85))
        fig.update_layout(xaxis_title="Frequency (10% English-filtered sample)", yaxis_title="")
        add("themes", "neg_terms", city, fig, height=370)

        fig = go.Figure(go.Bar(y=pos_terms["word"], x=pos_terms["count"], orientation="h", marker_color="#2a9d8f", opacity=0.85))
        fig.update_layout(xaxis_title="Frequency (10% English-filtered sample)", yaxis_title="")
        add("themes", "pos_terms", city, fig, height=370)

        th = themes[(themes["city"] == city) & (themes["sentiment_label"] == "negative")].sort_values("mention_rate", ascending=True)
        fig = go.Figure(go.Bar(
            y=th["theme"], x=th["mention_rate"] * 100, orientation="h", marker_color="#e76f51", opacity=0.9,
            text=[f"{v * 100:.1f}%" for v in th["mention_rate"]], textposition="outside",
            customdata=th["mentions"],
            hovertemplate="%{y}<br>Mention rate in negative reviews: %{x:.1f}%<br>Mentions: %{customdata:,}<extra></extra>",
        ))
        fig.update_layout(xaxis_title="Negative reviews mentioning theme (%)", yaxis_title="")
        add("themes", "theme_rates", city, fig, height=390)

    # ---- insight text (data-driven) ----
    insight = {}
    for city in CITIES:
        cur = CURRENCY[city]
        k = kpis[kpis["city"] == city].iloc[0]
        rtp = p_rt[p_rt["city"] == city].sort_values("median_price", ascending=False)
        top_rt = rtp.iloc[0]
        nb = p_nb[
            (p_nb["city"] == city)
            & p_nb["median_price"].notna()
            & (p_nb["priced_listing_count"] >= MIN_NB_PRICED)
        ].sort_values("median_price", ascending=False)
        top_nb = nb.iloc[0] if len(nb) else None
        cmc_all = cm[(cm["city"] == city) & (cm["room_type"] == "All room types")].copy()
        partial_months = cmc_all.loc[cmc_all["is_partial_month"].astype(bool), "period"].tolist() if "is_partial_month" in cmc_all.columns else []
        cmc = cmc_all[~cmc_all["is_partial_month"].astype(bool)] if "is_partial_month" in cmc_all.columns else cmc_all
        cmc = cmc.sort_values("occupancy_proxy", ascending=False)
        top_month = cmc.iloc[0] if len(cmc) else None
        low_month = cmc.iloc[-1] if len(cmc) else None
        nbs = nb_sent[(nb_sent["city"] == city) & (nb_sent["review_count"] >= MIN_NB_REVIEWS)].sort_values("share_negative", ascending=False)
        worst_nb = nbs.iloc[0] if len(nbs) else None
        th = themes[(themes["city"] == city) & (themes["sentiment_label"] == "negative")].sort_values("mention_rate", ascending=False)
        top_theme = th.iloc[0] if len(th) else None
        partial_note = f" First/last snapshot months ({', '.join(partial_months)}) are partial and excluded from the peak comparison." if partial_months else ""
        insight[city] = {
            "price_roomtype": f"{top_rt['room_type']} listings have the highest median asking price ({cur}{top_rt['median_price']:,.0f}/night); shared/private rooms are cheaper.",
            "map": (f"Among neighbourhoods with at least {MIN_NB_PRICED} priced listings, median price is highest in {top_nb['neighbourhood_cleansed']} ({cur}{top_nb['median_price']:,.0f}/night; {int(top_nb['priced_listing_count']):,} priced listings)."
                    if top_nb is not None else "Median price by neighbourhood."),
            "occupancy": ((f"Among complete calendar months, occupancy proxy (unavailable days) peaks in {top_month['period']} at {top_month['occupancy_proxy'] * 100:.1f}%"
                           + (f" and is lowest in {low_month['period']} at {low_month['occupancy_proxy'] * 100:.1f}%." if low_month is not None else ".")
                           + partial_note
                           + " Treat unavailable days as a demand proxy, not confirmed bookings.")
                          if top_month is not None else "Monthly occupancy proxy."),
            "sentiment_dist": f"Mean VADER compound {k['avg_sentiment']:+.2f}; {k['share_negative'] * 100:.1f}% of scored English reviews are negative.",
            "nb_negative": (f"{worst_nb['neighbourhood_cleansed']} has the highest negative-review share ({worst_nb['share_negative'] * 100:.1f}%, min 100 reviews)."
                            if worst_nb is not None else "Negative review share by neighbourhood."),
            "theme_rates": (f"In negative reviews, '{top_theme['theme']}' is the most mentioned theme ({top_theme['mention_rate'] * 100:.1f}% of negative reviews)."
                            if top_theme is not None else "Complaint theme mention rates."),
            "neg_terms": "Words most associated with negative reviews reveal specific pain points beyond star ratings.",
            "pos_terms": "Words most associated with positive reviews show what guests praise most.",
        }

    # ---- HTML ----
    css = """
    :root { --bg:#f4f6f8; --card:#fff; --ink:#16202a; --muted:#5b6773; --line:#e2e7ec; --accent:#1d4e89; }
    * { box-sizing: border-box; }
    body { margin:0; font-family: 'Segoe UI', Arial, sans-serif; color:var(--ink); background:var(--bg); }
    header { background: linear-gradient(135deg,#14324f,#1d4e89); color:#fff; padding:22px 28px; }
    header h1 { margin:0 0 4px; font-size:22px; }
    header p { margin:0; font-size:13px; opacity:.9; }
    .controls { display:flex; flex-wrap:wrap; gap:10px; align-items:center; padding:14px 28px; background:#fff; border-bottom:1px solid var(--line); position:sticky; top:0; z-index:20; }
    .controls .group { display:flex; gap:6px; align-items:center; }
    .controls span.label { font-size:12px; color:var(--muted); margin-right:2px; }
    button.tab { border:1px solid var(--line); background:#fff; color:var(--ink); padding:7px 13px; border-radius:18px; cursor:pointer; font-size:13px; }
    button.tab:hover { border-color:var(--accent); }
    button.tab.active { background:var(--accent); color:#fff; border-color:var(--accent); }
    main { max-width:1280px; margin:0 auto; padding:20px 24px 40px; }
    section.page { display:none; }
    section.page.active { display:block; }
    .page-head { margin:4px 0 14px; }
    .page-head h2 { margin:0 0 4px; font-size:19px; }
    .page-head p { margin:0; color:var(--muted); font-size:13px; }
    .kpi-grid { display:grid; grid-template-columns:repeat(4,minmax(160px,1fr)); gap:12px; margin:12px 0 18px; }
    .kpi { background:var(--card); border:1px solid var(--line); border-radius:10px; padding:12px 14px; }
    .kpi .v { font-size:22px; font-weight:700; color:var(--accent); }
    .kpi .l { font-size:12px; color:var(--muted); margin-top:2px; }
    .kpi .d { font-size:11px; color:var(--muted); margin-top:4px; }
    .grid-2 { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:14px; }
    .grid-2 .wide { grid-column:1 / -1; }
    .card { background:var(--card); border:1px solid var(--line); border-radius:10px; padding:14px 16px 8px; }
    .card h3 { font-size:14px; margin:0 0 2px; line-height:1.35; }
    .card p.sub { font-size:12px; color:var(--muted); margin:0 0 6px; }
    .city-panel { display:none; }
    .city-panel.active { display:block; }
    .note { background:#fff; border:1px solid var(--line); border-radius:10px; padding:14px 18px; margin-top:18px; font-size:12px; color:#3f4a55; }
    .note h3 { margin:0 0 6px; font-size:13px; }
    .note ul { margin:6px 0 0 18px; padding:0; }
    .note li { margin:3px 0; }
    footer { text-align:center; color:var(--muted); font-size:11px; padding:18px; }
    @media (max-width: 900px) { .kpi-grid { grid-template-columns:repeat(2,1fr); } .grid-2 { grid-template-columns:1fr; } }
    """

    def kpi_cards(city):
        k = kpis[kpis["city"] == city].iloc[0]
        cur = CURRENCY[city]
        cards = [
            (f"{k['total_listings']:,}", "Listings in snapshot", f"{k['active_listings']:,} active (open days in calendar)"),
            (f"{cur}{(k['median_price'] or 0):,.0f}", "Median asking price / night", f"{k['priced_listings']:,} listings with valid price ({(k['missing_price_share'] or 0) * 100:.1f}% missing)"),
            (f"{(k['avg_occupancy_proxy'] or 0) * 100:.1f}%", "Occupancy proxy (unavailable days)", "Snapshot calendar next 365 days; not confirmed bookings"),
            (f"{(k['avg_sentiment'] or 0):+.2f}", "Mean VADER compound (-1 to +1)", f"{(k['share_negative'] or 0) * 100:.1f}% negative | {k['scored_reviews']:,} scored English reviews"),
            (f"{k['avg_rating']:.2f}" if pd.notna(k['avg_rating']) else "n/a", "Average listing rating", "Stars from listings table (compare with text sentiment)"),
            (f"{k['avg_distance_to_center_km']:.1f} km", "Average distance to city centre", "Haversine distance from city centre coordinates"),
            (f"{k['median_amenity_count']:.0f}", "Median amenity count", "Parsed from amenities JSON-like list"),
        ]
        html = "".join(f"<div class='kpi'><div class='v'>{v}</div><div class='l'>{l}</div><div class='d'>{d}</div></div>" for v, l, d in cards)
        return f"<div class='kpi-grid'>{html}</div>"

    def card(title, subtitle, div_id, extra_class=""):
        return (f"<div class='card {extra_class}'><h3>{title}</h3><p class='sub'>{subtitle}</p>"
                f"<div id='{div_id}'></div></div>")

    # sections pages
    pages = [
        ("market", "1. Market overview",
         "How do nightly prices differ by room type and neighbourhood? (RQ1)"),
        ("demand", "2. Seasonality & demand",
         "How does the availability/occupancy proxy vary by month and room type? (RQ1)"),
        ("sentiment", "3. Guest sentiment",
         "How positive are reviews, how does sentiment move over time, and where is it most negative? (RQ2)"),
        ("themes", "4. What guests talk about",
         "Which topics do guests praise and complain about? (RQ3)"),
    ]

    body = []
    for page, title, subtitle in pages:
        body.append(f"<section class='page' id='page-{page}'><div class='page-head'><h2>{title}</h2><p>{subtitle}</p></div>")
        for city in CITIES:
            ins = insight[city]
            if page == "market":
                cards = kpi_cards(city)
                cards += "<div class='grid-2'>"
                cards += card(ins["price_roomtype"], "Median asking price by room type (valid listings)", f"fig_market_price_roomtype_{city}")
                cards += card(ins["map"], f"Choropleth of median asking price by neighbourhood (min {MIN_NB_PRICED} priced listings)", f"fig_market_map_{city}")
                cards += card("Price distribution is right-skewed across room types", "Valid listings, capped at the 99th percentile per city", f"fig_market_price_dist_{city}", "wide")
                cards += card(f"Highest median asking neighbourhoods (min {MIN_NB_PRICED} priced listings)",
                              f"Top 15 neighbourhoods by median asking price (min {MIN_NB_PRICED} priced listings)", f"fig_market_top_nb_{city}")
                cards += "</div>"
                body.append(f"<div class='city-panel' data-city='{city}'>{cards}</div>")
            elif page == "demand":
                cards = "<div class='grid-2'>"
                cards += card(ins["occupancy"], "Monthly unavailable-day share by room type (calendar snapshot horizon; first/last snapshot months are partial)", f"fig_demand_occupancy_{city}", "wide")
                cards += card("Monthly supply and open days in the calendar snapshot", "Listing-days vs available listing-days by month", f"fig_demand_calendar_days_{city}", "wide")
                cards += "</div>"
                body.append(f"<div class='city-panel' data-city='{city}'>{cards}</div>")
            elif page == "sentiment":
                cards = "<div class='grid-2'>"
                cards += card(ins["sentiment_dist"], "Share of positive / neutral / negative VADER silver labels", f"fig_sentiment_distribution_{city}")
                cards += card(ins["nb_negative"], f"Neighbourhoods with the highest negative-review share (min {MIN_NB_REVIEWS} reviews)", f"fig_sentiment_nb_negative_{city}")
                cards += card("Average sentiment over time (last 5 years)", "Mean VADER compound score by review month", f"fig_sentiment_trend_{city}")
                cards += card("Review volume over time (last 5 years)", "Scored English reviews per month", f"fig_sentiment_volume_{city}")
                cards += "</div>"
                body.append(f"<div class='city-panel' data-city='{city}'>{cards}</div>")
            elif page == "themes":
                cards = "<div class='grid-2'>"
                cards += card(ins["theme_rates"], "Share of negative lexical-English reviews mentioning each theme (keyword rules)", f"fig_themes_theme_rates_{city}", "wide")
                cards += card(ins["neg_terms"], "Top 15 terms in negative reviews (10% sample, lexical-English filter, stopwords removed)", f"fig_themes_neg_terms_{city}")
                cards += card(ins["pos_terms"], "Top 15 terms in positive reviews (10% sample, lexical-English filter, stopwords removed)", f"fig_themes_pos_terms_{city}")
                cards += "</div>"
                body.append(f"<div class='city-panel' data-city='{city}'>{cards}</div>")
        body.append("</section>")

    # embed figure HTML + JS initialization
    fig_divs = []
    fig_scripts = []
    for (page, key, city), html in figures.items():
        fig_divs.append(html)
    # Plotly to_html returns div + script; place them inside a hidden container and move? Easier:
    # We put each figure HTML in a template per city? No, we insert figure HTML *inside* card divs.
    # Replace empty <div id='...'></div> placeholders with generated html.
    body_html = "".join(body)
    for (page, key, city), html in figures.items():
        div_id = f"fig_{page}_{key}_{city}"
        placeholder = f"<div id='{div_id}'></div>"
        if placeholder in body_html:
            body_html = body_html.replace(placeholder, f"<div class='plotly-wrap'>{html}</div>", 1)

    notes = """
    <div class="note">
      <h3>KPI definitions, data notes & limitations</h3>
      <ul>
        <li><b>Median nightly price:</b> median listing asking price from the Inside Airbnb listings snapshot (local currency: London GBP, New York USD). Missing prices are excluded; ~35% of listings have no price in this snapshot. Neighbourhood price maps/rankings require at least 20 priced listings to avoid tiny-sample bias.</li>
        <li><b>Occupancy proxy:</b> share of calendar days marked unavailable in the 365-day calendar snapshot. Unavailable includes booked and host-blocked days, so it is a proxy only. The calendar snapshot has no price column and covers the forward 365-day horizon (Sep 2026 - Sep 2027 in this snapshot); the first and last snapshot months are partial and excluded from peak/low comparisons.</li>
        <li><b>Average sentiment:</b> mean VADER compound score of scored English reviews; negative threshold &lt;= -0.05 and positive &gt;= 0.05. Public reviews skew positive and lack per-review star ratings, so VADER scores are silver labels.</li>
        <li><b>Share of negative reviews:</b> percentage of scored English reviews classified negative; more sensitive to problems than the mean. Neighbourhood sentiment rankings require at least 100 scored reviews.</li>
        <li><b>Language filtering:</b> the pipeline&rsquo;s ASCII-ratio heuristic is a high-recall English-candidate filter; on a sample it keeps some Latin-script non-English reviews. Themes and top terms use a stricter validated lexical English filter (see EDA report).</li>
        <li><b>Themes &amp; terms:</b> keyword-rule theme shares are computed on the lexical-English filtered corpus; top terms come from a reproducible 10% sample with English stopwords removed.</li>
        <li><b>Ethics &amp; attribution:</b> data from Inside Airbnb (insideairbnb.com), published under a Creative Commons licence; not endorsed by Airbnb. Only aggregate patterns are presented.</li>
      </ul>
    </div>
    """

    js = """
    const cityButtons = document.querySelectorAll('[data-city-btn]');
    const pageButtons = document.querySelectorAll('[data-page-btn]');
    function showCity(city) {
      cityButtons.forEach(b => b.classList.toggle('active', b.dataset.cityBtn === city));
      document.querySelectorAll('.city-panel').forEach(p => p.classList.toggle('active', p.dataset.city === city));
    }
    function showPage(page) {
      pageButtons.forEach(b => b.classList.toggle('active', b.dataset.pageBtn === page));
      document.querySelectorAll('section.page').forEach(s => s.classList.toggle('active', s.id === 'page-' + page));
      window.dispatchEvent(new Event('resize'));
    }
    cityButtons.forEach(b => b.addEventListener('click', () => showCity(b.dataset.cityBtn)));
    pageButtons.forEach(b => b.addEventListener('click', () => showPage(b.dataset.pageBtn)));
    function applyInitialView() {
      const params = new URLSearchParams(window.location.search);
      const city = params.get('city') === 'new_york' ? 'new_york' : 'london';
      const page = ['market', 'demand', 'sentiment', 'themes'].includes(params.get('page')) ? params.get('page') : 'market';
      showCity(city); showPage(page);
    }
    applyInitialView();
    """

    html = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Group F - Hospitality & Tourism BI Dashboard v1</title>
<style>{css}</style>
<script type="text/javascript">{poff.get_plotlyjs()}</script>
</head>
<body>
<header>
  <h1>Hospitality &amp; Tourism Intelligence - Dashboard v1</h1>
  <p>Group F (Group 6) · Big Data Analytics &amp; Business Intelligence · Inside Airbnb (London &amp; New York) · Week 3 exploratory BI</p>
</header>
<div class="controls">
  <div class="group"><span class="label">City:</span>
    <button class="tab" data-city-btn="london">London</button>
    <button class="tab" data-city-btn="new_york">New York</button>
  </div>
  <div class="group"><span class="label">Page:</span>
    <button class="tab" data-page-btn="market">1 Market overview</button>
    <button class="tab" data-page-btn="demand">2 Seasonality &amp; demand</button>
    <button class="tab" data-page-btn="sentiment">3 Guest sentiment</button>
    <button class="tab" data-page-btn="themes">4 What guests talk about</button>
  </div>
</div>
<main>
{body_html}
{notes}
</main>
<footer>Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} · Source: Inside Airbnb public snapshots (not endorsed by Airbnb) · Group F mini-project</footer>
<script>{js}</script>
</body></html>
"""
    return html


# --------------------------------------------------------------------------
# 5. EDA report markdown
# --------------------------------------------------------------------------

def write_eda_report(stats, exports, dist, monthly, nb_sent, top_terms, themes):
    kpis = exports["city_kpis"]
    prt = exports["price_by_roomtype"]
    pnb = exports["price_by_neighbourhood"]
    cm = exports["city_month_summary"]
    lines = []
    lines.append("# Week 3 - Exploratory BI Report (EDA + Dashboard v1)")
    lines.append("")
    lines.append("**Project:** Group F - Hospitality & Tourism Sentiment Analysis (Inside Airbnb, London & New York)")
    lines.append("**Course:** Big Data Analytics & Business Intelligence (G5SE A, Section A)")
    lines.append("**Deliverable:** Week 3 - Exploratory BI Report + Dashboard v1")
    lines.append("")
    lines.append("## 1. What was completed this week")
    lines.append("")
    lines.append("- Completed the ETL/cleaning/merging stage: listings, calendar and reviews are cleaned, joined and stored as Parquet in `data/processed/`.")
    lines.append("- Added VADER sentiment scoring for English, non-automated reviews and built the curated listing master and neighbourhood-month tables.")
    lines.append("- Completed exploratory data analysis (EDA) for research questions 1-3 and exported dashboard-ready CSV files to `reports/dashboard_exports/`.")
    lines.append("- Built interactive Dashboard v1 (`reports/dashboard_v1.html`) with four pages (Market overview, Seasonality & demand, Guest sentiment, What guests talk about) and city/page tabs.")
    lines.append("- Produced static figures in `reports/figures/week3/` and this report.")
    lines.append("")
    lines.append("## 2. Dataset & pipeline summary")
    lines.append("")
    pj = stats.get("pipeline_report", {})
    for s in pj.get("steps", []):
        if s.get("rows_written") and s.get("city"):
            lines.append(f"- **{s['city']} / {s['dataset']}**: {s['rows_written']:,} rows written")
        elif s.get("rows_written"):
            lines.append(f"- **{s['dataset']}**: {s['rows_written']:,} rows")
    lines.append("")
    lines.append("## 3. KPI snapshot")
    lines.append("")
    lines.append("| City | Listings | Active | Priced listings | Missing price | Median price | Occupancy proxy | Avg rating | Scored English reviews | Avg sentiment (compound) | Share negative |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for _, k in kpis.iterrows():
        lines.append(
            f"| {k['city_label']} | {k['total_listings']:,} | {k['active_listings']:,} | {k['priced_listings']:,} | "
            f"{k['missing_price_share']*100:.1f}% | {CURRENCY[k['city']]}{k['median_price']:,.0f} | {k['avg_occupancy_proxy']*100:.1f}% | "
            f"{k['avg_rating']:.2f} | {k['scored_reviews']:,} | {k['avg_sentiment']:+.2f} | {k['share_negative']*100:.1f}% |"
        )
    lines.append("")
    lines.append("## 4. Data quality & preprocessing findings")
    lines.append("")
    lv = stats.get("language_validation", {})
    lines.append("### 4.1 Language-detection heuristic validation")
    lines.append("")
    lines.append(f"The pipeline uses a fast heuristic (`comment_length >= 10` and ASCII ratio `>= 0.70`). On a {lv.get('sample_size', 0)}-review sample (reviews with length >= 20), `langdetect` was used as a reference:")
    lines.append("")
    lines.append(f"- Precision (heuristic English vs langdetect English): **{lv.get('precision')}**; Recall: **{lv.get('recall')}**; Accuracy: **{lv.get('accuracy')}** (skipped unclassifiable: {lv.get('skipped_unclassifiable')}).")
    lines.append(f"- Heuristic English share in sample: {lv.get('heuristic_english_share_in_sample')}; langdetect English share: {lv.get('langdetect_english_share_in_sample')}.")
    lex = lv.get("lexical_filter", {})
    if lex:
        lines.append(f"- Stricter lexical English filter used for themes/top terms (>=2 common English function words and >=10% English function-word share): Precision **{lex.get('precision')}**, Recall **{lex.get('recall')}**, Accuracy **{lex.get('accuracy')}**; lexical English share in sample: {lv.get('lexical_english_share_in_sample')}.")
    lines.append("- Interpretation: the pipeline heuristic is a high-recall English-*candidate* filter, but it keeps some Latin-script non-English reviews (mostly European languages present in London/New York). Sentiment aggregates include those scored candidates; text/theme/term analytics apply the stricter lexical filter below.")
    lines.append("")
    lines.append("### 4.2 Other data-quality findings")
    lines.append("")
    lines.append("- **Missing prices:** ~35% of listings have an empty price in both cities. These listings are kept for review/occupancy analysis but excluded from all price KPIs and models; the exclusion share is reported.")
    lines.append("- **Calendar price:** the calendar snapshot has no price column (only availability, min/max nights), so all price analysis uses `listings.price` (asking price). Calendar dates cover a forward 365-day horizon per city (London 2026-09-18 to 2027-09-22; New York 2026-09-14 to 2027-09-14 in this snapshot) while reviews are historical, so monthly occupancy (forward window) and monthly review sentiment (history) are visualised separately on the dashboard.")
    lines.append("- **Occupancy proxy:** unavailable days / calendar days is an occupancy proxy only; unavailable days include host-blocked days.")
    lines.append("- **Automated messages:** pattern rules flag automated platform messages; these are excluded from sentiment and BI aggregates (see pipeline quality report).")
    lines.append("- **Outliers:** valid prices above the per-city 99th percentile are flagged and winsorised into `price_capped`; raw `price` is retained.")
    lines.append("- **Missing values:** bedrooms/bathrooms are imputed by the median for the same room type and capacity (flags record imputation); review scores are left null for unreviewed listings.")
    lines.append("- **Neighbourhood names:** standardised against the city GeoJSON and checked with `neighbourhood_in_geojson`.")
    lines.append("- **Reproducibility:** pipeline is deterministic (no run timestamps inside output rows); a second run gives identical logical output.")
    lines.append("")
    lines.append("## 5. Findings - Research Question 1 (price and occupancy)")
    lines.append("")
    for city in CITIES:
        g = prt[prt["city"] == city].sort_values("median_price", ascending=False)
        top = g.iloc[0]
        low = g.iloc[-1]
        lines.append(f"**{CITY_LABELS[city]}:** highest median asking price is {top['room_type']} ({CURRENCY[city]}{top['median_price']:,.0f}/night); lowest is {low['room_type']} ({CURRENCY[city]}{low['median_price']:,.0f}/night).")
        nbg = pnb[
            (pnb["city"] == city)
            & pnb["median_price"].notna()
            & (pnb["priced_listing_count"] >= MIN_NB_PRICED)
        ].sort_values("median_price", ascending=False)
        if not nbg.empty:
            tn = nbg.iloc[0]
            lines.append(f"Highest neighbourhood median price (min {MIN_NB_PRICED} priced listings): **{tn['neighbourhood_cleansed']}** ({CURRENCY[city]}{tn['median_price']:,.0f}/night; {int(tn['priced_listing_count']):,} priced listings).")
        cmall = cm[(cm["city"] == city) & (cm["room_type"] == "All room types")].sort_values(["year", "month"])
        if not cmall.empty:
            partial = cmall.loc[cmall["is_partial_month"].astype(bool), "period"].tolist() if "is_partial_month" in cmall.columns else []
            complete = cmall[~cmall["is_partial_month"].astype(bool)] if "is_partial_month" in cmall.columns else cmall
            if not complete.empty:
                tm = complete.sort_values("occupancy_proxy", ascending=False).iloc[0]
                lm = complete.sort_values("occupancy_proxy", ascending=True).iloc[0]
                lines.append(f"Among complete calendar months, occupancy proxy peaks in **{tm['period']}** at **{tm['occupancy_proxy']*100:.1f}%** unavailable days and is lowest in **{lm['period']}** at **{lm['occupancy_proxy']*100:.1f}%**. First/last snapshot months ({', '.join(partial)}) are partial and excluded from peak/low comparisons; unavailable days include host-blocked days.")
        lines.append("")
    lines.append("## 6. Findings - Research Question 2 (sentiment over time and place)")
    lines.append("")
    for city in CITIES:
        k = kpis[kpis["city"] == city].iloc[0]
        lines.append(f"**{CITY_LABELS[city]}:** {k['scored_reviews']:,} scored English reviews; mean compound sentiment {k['avg_sentiment']:+.2f}; share negative {k['share_negative']*100:.1f}%.")
        nbs = nb_sent[(nb_sent["city"] == city) & (nb_sent["review_count"] >= 100)].sort_values("share_negative", ascending=False)
        if not nbs.empty:
            w = nbs.iloc[0]
            lines.append(f"Highest negative-review share: **{w['neighbourhood_cleansed']}** ({w['share_negative']*100:.1f}%, {w['review_count']:,} reviews).")
        gm = monthly[monthly["city"] == city].sort_values(["review_year", "review_month"])
        if not gm.empty:
            last = gm.iloc[-1]
            lines.append(f"Latest review month in data: {last['period']} with mean compound sentiment {last['avg_sentiment']:+.2f}.")
        lines.append("")
    lines.append("## 7. Findings - Research Question 3 (topics guests praise and complain about)")
    lines.append("")
    for city in CITIES:
        th = themes[(themes["city"] == city) & (themes["sentiment_label"] == "negative")].sort_values("mention_rate", ascending=False)
        if not th.empty:
            lines.append(f"**{CITY_LABELS[city]} - negative-review themes (lexical-English filter):** " + "; ".join(
                f"{r['theme']} ({r['mention_rate']*100:.1f}%)" for _, r in th.head(5).iterrows()
            ) + ".")
        nt = top_terms[(top_terms["city"] == city) & (top_terms["sentiment_label"] == "negative")].sort_values("count", ascending=False).head(10)
        if not nt.empty:
            lines.append(f"**{CITY_LABELS[city]} - top negative terms (10% English-filtered sample):** " + ", ".join(nt["word"].tolist()) + ".")
        pt = top_terms[(top_terms["city"] == city) & (top_terms["sentiment_label"] == "positive")].sort_values("count", ascending=False).head(10)
        if not pt.empty:
            lines.append(f"**{CITY_LABELS[city]} - top positive terms (10% English-filtered sample):** " + ", ".join(pt["word"].tolist()) + ".")
        lines.append("")
    lines.append("## 8. Dashboard v1 & figures")
    lines.append("")
    lines.append("- Interactive HTML dashboard: `reports/dashboard_v1.html` (tabs: city, page; Plotly interactive charts).")
    lines.append("- Dashboard exports (CSV for Power BI/Tableau): `reports/dashboard_exports/`.")
    lines.append("- Build guide for Power BI / Tableau: `reports/dashboard_build_guide.md`.")
    lines.append("- Static figures:")
    for f in sorted(FIGURES_DIR.glob("*.png")):
        lines.append(f"  - `reports/figures/week3/{f.name}`")
    lines.append("")
    lines.append("## 9. Limitations & next steps (Week 4-5)")
    lines.append("")
    lines.append("- Sentiment uses VADER silver labels because review data has no per-review star rating; the gold hand-labelled set in Week 4 will measure true classifier performance.")
    lines.append("- Language filter: the pipeline's ASCII-ratio heuristic is high-recall but not a true language classifier (see section 4.1); sentiment averages/trends therefore include some Latin-script non-English reviews. Text/theme/term analytics use the stricter lexical English filter.")
    lines.append("- Tiny-sample bias: neighbourhood price rankings/maps require at least 20 priced listings; interpretation is descriptive, not causal.")
    lines.append("- Partial months: the first and last calendar snapshot months are partial and excluded from occupancy peak/low comparisons.")
    lines.append("- Occupancy is an availability proxy, not bookings; prices are asking prices, not realised revenue.")
    lines.append("- Next: hand-label stratified gold sample, train TF-IDF classifiers (Logistic Regression / Naive Bayes / Linear SVM), train price regression (v1 vs v2 with sentiment features), evaluate with macro F1 and RMSE/MAE.")
    lines.append("")
    return "\n".join(lines)


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------

def main():
    ensure_dirs()
    t0 = datetime.now(timezone.utc)
    spark = build_spark("GroupF-Week3-EDA")
    try:
        log("loading curated tables")
        master = read_parquet_dir("listing_master")
        master["room_type"] = master["room_type"].fillna("Unknown")
        neighbourhood_summary = read_parquet_dir("neighbourhood_summary")
        month_summary = read_parquet_dir("neighbourhood_month_summary")

        reviews = read_reviews(spark)
        log("validating language heuristic ...")
        lang_stats = validate_language_heuristic(reviews)
        log(f"language validation: {lang_stats}")

        log("aggregating review corpus ...")
        dist, monthly, nb_sent, themes, top_terms = aggregate_reviews(spark, reviews)

        exports = build_curated_exports(master, neighbourhood_summary, month_summary)
        exports["_master"] = master

        kpis = exports["city_kpis"]

        # ---- write dashboard exports ----
        export_map = {
            "city_kpis.csv": kpis,
            "price_by_roomtype.csv": exports["price_by_roomtype"],
            "price_distribution.csv": exports["price_distribution"],
            "price_by_neighbourhood.csv": exports["price_by_neighbourhood"],
            "neighbourhood_summary.csv": neighbourhood_summary,
            "neighbourhood_month_summary.csv": month_summary,
            "city_month_summary.csv": exports["city_month_summary"],
            "sentiment_distribution.csv": dist,
            "sentiment_by_month.csv": monthly,
            "sentiment_by_neighbourhood.csv": nb_sent,
            "top_terms.csv": top_terms,
            "themes_by_city_sentiment.csv": themes,
        }
        for fname, df in export_map.items():
            df.to_csv(DASHBOARD_EXPORT_DIR / fname, index=False)
        log("dashboard exports written")

        log("making static figures ...")
        figs = save_static_figures(exports, monthly, dist, nb_sent, top_terms, themes)
        log(f"figures: {len(figs)}")

        log("building dashboard_v1.html ...")
        html = build_dashboard(exports, dist, monthly, nb_sent, top_terms, themes, kpis)
        (REPORTS_DIR / "dashboard_v1.html").write_text(html, encoding="utf-8")

        # pipeline report copy for EDA report
        pj = {}
        pj_path = REPORTS_DIR / "week2_pipeline_report.json"
        if pj_path.exists():
            pj = json.loads(pj_path.read_text(encoding="utf-8"))

        def json_default(o):
            if isinstance(o, (np.integer,)):
                return int(o)
            if isinstance(o, (np.floating,)):
                return float(o)
            if isinstance(o, (pd.Timestamp, datetime)):
                return o.isoformat()
            if isinstance(o, Decimal):
                return float(o)
            return str(o)

        stats = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "language_validation": lang_stats,
            "kpis": kpis.to_dict(orient="records"),
            "sentiment_distribution": dist.to_dict(orient="records"),
            "pipeline_report": pj,
        }
        (REPORTS_DIR / "week3_eda_stats.json").write_text(json.dumps(stats, indent=2, default=json_default), encoding="utf-8")

        log("writing week3_eda_report.md ...")
        report = write_eda_report(stats, exports, dist, monthly, nb_sent, top_terms, themes)
        (REPORTS_DIR / "week3_eda_report.md").write_text(report, encoding="utf-8")

        log(f"EDA COMPLETE in {(datetime.now(timezone.utc)-t0).total_seconds():.1f}s")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
