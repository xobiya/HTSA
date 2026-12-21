"""Group F - Big Data ETL pipeline (Weeks 2-3).

One-command pipeline:
    python src/pipeline.py [--cities london new_york]

Flow per city:
  raw CSV.GZ -> cleaned Parquet -> VADER sentiment -> enriched reviews ->
  listing master -> curated BI summaries.  Finally writes the pipeline report.
"""
import argparse
import json
import os
import shutil
import sys
from datetime import datetime, timedelta, timezone

from pyspark import StorageLevel
from pyspark.sql import functions as F

# Allow running as: python src/pipeline.py
if __name__ == "__main__" and __package__ is None:
    sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from src.config import (
    RAW_DIR,
    PROCESSED_DIR,
    REPORTS_DIR,
    CITIES,
    RAW_FILES,
    LISTING_COLUMNS,
    CALENDAR_COLUMNS,
    REVIEW_COLUMNS,
)
from src.spark_session import build_spark
from src.cleaning import clean_listings, clean_calendar, clean_reviews
from src.text_processing import score_sentiment
from src.transformation import (
    build_reviews_enriched,
    build_listing_review_summary,
    build_calendar_availability_summary,
    build_calendar_month_occupancy,
    build_price_context,
    build_listing_master,
    build_neighbourhood_summary,
    build_neighbourhood_month_review,
    build_neighbourhood_month_summary,
)
from src.quality_checks import (
    listings_quality,
    calendar_quality,
    reviews_quality,
    sentiment_quality,
    enriched_quality,
    calendar_listing_referential_quality,
)


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def read_raw(spark, city, dataset, selected_columns):
    path = RAW_DIR / city / RAW_FILES[dataset]
    if not path.exists():
        raise FileNotFoundError(f"Missing raw file: {path}")
    df = (
        spark.read.option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("quote", '"')
        .option("mode", "PERMISSIVE")
        .csv(str(path))
    )
    keep = [c for c in selected_columns if c in df.columns]
    missing = [c for c in selected_columns if c not in df.columns]
    return df.select(*keep), keep, missing


def write_parquet(df, path):
    out = PROCESSED_DIR / path
    df.write.mode("overwrite").parquet(str(out))
    return out


def union_all(dfs):
    out = dfs[0]
    for df in dfs[1:]:
        out = out.unionByName(df, allowMissingColumns=True)
    return out


def main():
    parser = argparse.ArgumentParser(description="Group F Week 2/3 ETL pipeline")
    parser.add_argument("--cities", nargs="+", default=CITIES, help="Cities to process (default: london new_york)")
    args = parser.parse_args()
    cities = [c.lower() for c in args.cities]

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    # Start from a clean curated output folder so stale partitions cannot survive
    # between runs on different city subsets.
    enriched_root = PROCESSED_DIR / "reviews_enriched"
    if enriched_root.exists():
        shutil.rmtree(enriched_root)

    spark = build_spark("GroupF-Week2-3-ETL")
    started = datetime.now(timezone.utc)
    report = {
        "project": "Group F - Hospitality & Tourism Sentiment Analysis",
        "pipeline": "Week 2/3 Data Engineering Pipeline",
        "started_at_utc": started.isoformat(),
        "cities": cities,
        "steps": [],
        "quality": [],
        "outputs": {},
        "notes": [],
    }

    cached_to_unpersist = []
    try:
        masters, review_summaries, cal_summaries, occ_months, review_months, month_summaries = [], [], [], [], [], []

        for city in cities:
            city_started = datetime.now(timezone.utc)
            log(f"=== CITY: {city} ===")

            # ---------------- LISTINGS ----------------
            log(f"[{city}] reading listings")
            listings_raw, kept, missing = read_raw(spark, city, "listings", LISTING_COLUMNS)
            listings_raw = listings_raw.persist(StorageLevel.MEMORY_AND_DISK)
            raw_rows = listings_raw.count()
            report["steps"].append({
                "city": city, "dataset": "listings", "raw_rows": raw_rows,
                "selected_columns": kept, "missing_expected_columns": missing,
            })
            listings = clean_listings(listings_raw, city)
            listings = listings.persist(StorageLevel.MEMORY_AND_DISK)
            out = write_parquet(listings, f"listings_clean/city={city}")
            clean_count = listings.count()
            report["outputs"][f"listings_clean/{city}"] = str(out)
            report["steps"].append({"city": city, "dataset": "listings_clean", "rows_written": clean_count})
            report["quality"].append(listings_quality(listings, city))
            log(f"[{city}] listings raw={raw_rows} clean={clean_count}")
            listings_raw.unpersist()

            # ---------------- CALENDAR ----------------
            log(f"[{city}] reading calendar")
            calendar_raw, kept, missing = read_raw(spark, city, "calendar", CALENDAR_COLUMNS)
            raw_rows = calendar_raw.count()
            report["steps"].append({
                "city": city, "dataset": "calendar", "raw_rows": raw_rows,
                "selected_columns": kept, "missing_expected_columns": missing,
            })
            calendar = clean_calendar(calendar_raw, city)
            out = write_parquet(calendar, f"calendar_clean/city={city}")
            cal_clean = spark.read.parquet(str(out))
            clean_count = cal_clean.count()
            report["outputs"][f"calendar_clean/{city}"] = str(out)
            report["steps"].append({"city": city, "dataset": "calendar_clean", "rows_written": clean_count})
            report["quality"].append(calendar_quality(cal_clean, city))
            report["quality"].append(calendar_listing_referential_quality(cal_clean, listings, city))
            log(f"[{city}] calendar raw={raw_rows} clean={clean_count}")

            cal_summary = build_calendar_availability_summary(cal_clean).cache()
            cal_summary.count()
            cal_summaries.append(cal_summary)
            cached_to_unpersist.append(cal_summary)

            occ_month = build_calendar_month_occupancy(cal_clean, listings).cache()
            occ_month.count()
            occ_months.append(occ_month)
            cached_to_unpersist.append(occ_month)
            log(f"[{city}] calendar summaries built")

            # ---------------- REVIEWS ----------------
            log(f"[{city}] reading reviews")
            reviews_raw, kept, missing = read_raw(spark, city, "reviews", REVIEW_COLUMNS)
            raw_rows = reviews_raw.count()
            report["steps"].append({
                "city": city, "dataset": "reviews", "raw_rows": raw_rows,
                "selected_columns": kept, "missing_expected_columns": missing,
            })
            reviews = clean_reviews(reviews_raw, city)
            out = write_parquet(reviews, f"reviews_clean/city={city}")
            rev_clean = spark.read.parquet(str(out))
            clean_count = rev_clean.count()
            report["outputs"][f"reviews_clean/{city}"] = str(out)
            report["steps"].append({"city": city, "dataset": "reviews_clean", "rows_written": clean_count})
            report["quality"].append(reviews_quality(rev_clean, city))
            log(f"[{city}] reviews raw={raw_rows} clean={clean_count}")

            max_review_date = rev_clean.agg(F.max("review_date")).first()[0]
            cutoff = (max_review_date - timedelta(days=365)) if max_review_date else None

            log(f"[{city}] scoring sentiment (VADER) ...")
            scored = score_sentiment(rev_clean)
            enriched = build_reviews_enriched(scored, listings)
            out = write_parquet(enriched, f"reviews_enriched/city={city}")
            enriched_rd = spark.read.parquet(str(out))
            report["outputs"][f"reviews_enriched/{city}"] = str(out)
            report["steps"].append({"city": city, "dataset": "reviews_enriched", "rows_written": enriched_rd.count()})
            report["quality"].append(enriched_quality(enriched_rd, city))
            report["quality"].append(sentiment_quality(enriched_rd, city))
            log(f"[{city}] reviews_enriched written")

            review_summary = build_listing_review_summary(enriched_rd, recent_cutoff=cutoff).cache()
            review_summary.count()
            review_summaries.append(review_summary)
            cached_to_unpersist.append(review_summary)

            review_month = build_neighbourhood_month_review(enriched_rd).cache()
            review_month.count()
            review_months.append(review_month)
            cached_to_unpersist.append(review_month)
            log(f"[{city}] review summaries built")

            # ---------------- LISTING MASTER + MONTHLY CURATED ----------------
            master = build_listing_master(listings, cal_summary, review_summary, city).cache()
            master.count()
            masters.append(master)
            cached_to_unpersist.append(master)

            price_ctx = build_price_context(master)
            month_summary = build_neighbourhood_month_summary(occ_month, review_month, price_ctx).cache()
            month_summary.count()
            month_summaries.append(month_summary)
            cached_to_unpersist.append(month_summary)
            log(f"[{city}] listing master + monthly summary built")

            listings.unpersist()

            elapsed = (datetime.now(timezone.utc) - city_started).total_seconds()
            log(f"[{city}] finished in {elapsed:.1f}s")

        # ---------------- COMBINED CURATED OUTPUTS ----------------
        log("writing combined curated outputs")
        master_all = union_all(masters).cache()
        master_all.count()
        cached_to_unpersist.append(master_all)
        out = write_parquet(master_all, "listing_master")
        report["outputs"]["listing_master"] = str(out)
        report["steps"].append({"dataset": "listing_master", "rows_written": master_all.count()})

        review_summary_all = union_all(review_summaries)
        out = write_parquet(review_summary_all, "listing_review_summary")
        report["outputs"]["listing_review_summary"] = str(out)
        report["steps"].append({"dataset": "listing_review_summary", "rows_written": review_summary_all.count()})

        cal_summary_all = union_all(cal_summaries)
        out = write_parquet(cal_summary_all, "calendar_availability_summary")
        report["outputs"]["calendar_availability_summary"] = str(out)
        report["steps"].append({"dataset": "calendar_availability_summary", "rows_written": cal_summary_all.count()})

        month_all = union_all(month_summaries)
        out = write_parquet(month_all, "neighbourhood_month_summary")
        report["outputs"]["neighbourhood_month_summary"] = str(out)
        report["steps"].append({"dataset": "neighbourhood_month_summary", "rows_written": month_all.count()})

        neighbourhood_summary = build_neighbourhood_summary(master_all)
        out = write_parquet(neighbourhood_summary, "neighbourhood_summary")
        ns_count = spark.read.parquet(str(out)).count()
        report["outputs"]["neighbourhood_summary"] = str(out)
        report["steps"].append({"dataset": "neighbourhood_summary", "rows_written": ns_count})

        report["notes"].extend([
            "Calendar snapshot contains no price column; price analysis uses listings.price (asking price).",
            "Availability is treated as an occupancy proxy (unavailable days / calendar days), not confirmed bookings.",
            "Review language filter is a documented ASCII-ratio + length heuristic; validated against langdetect on a sample in Week 3 EDA.",
            "Automated platform messages are flagged (is_automated_message) and excluded from sentiment and BI aggregates.",
            "Prices above the per-city 99th percentile are flagged and winsorised into price_capped for modelling/aggregation; raw price is retained.",
            "Bedrooms/bathrooms missing values are imputed with the median for the same room type and capacity (flag columns record imputation).",
            "Review scores are left null for unreviewed listings (has_review_score flag), not imputed.",
            "VADER compound scores act as silver sentiment labels because the public review file has no per-review star rating.",
            "Pipeline is deterministic: no timestamp is written into output rows.",
        ])

        finished = datetime.now(timezone.utc)
        report["finished_at_utc"] = finished.isoformat()
        report["duration_seconds"] = round((finished - started).total_seconds(), 2)

        json_path = REPORTS_DIR / "week2_pipeline_report.json"
        json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        md_path = REPORTS_DIR / "week2_pipeline_report.md"
        md_path.write_text(render_markdown(report), encoding="utf-8")

        log(f"Report JSON: {json_path}")
        log(f"Report MD:   {md_path}")
        log(f"PIPELINE COMPLETED in {report['duration_seconds']}s")
        return 0

    finally:
        for df in cached_to_unpersist:
            try:
                df.unpersist()
            except Exception:
                pass
        spark.stop()


def _render_value(v):
    if isinstance(v, dict):
        return None
    if isinstance(v, list):
        return ", ".join(str(x) for x in v) if v else "none"
    if isinstance(v, float):
        return f"{v:.4f}"
    return str(v)


def render_markdown(report):
    lines = []
    lines.append("# Week 2 / Week 3 - Data Engineering Pipeline Report")
    lines.append("")
    lines.append(f"- **Project:** {report['project']}")
    lines.append(f"- **Pipeline:** {report['pipeline']}")
    lines.append(f"- **Started (UTC):** {report['started_at_utc']}")
    lines.append(f"- **Finished (UTC):** {report.get('finished_at_utc', '')}")
    lines.append(f"- **Duration (s):** {report.get('duration_seconds', '')}")
    lines.append(f"- **Cities:** {', '.join(report['cities'])}")
    lines.append("")
    lines.append("## What was done")
    lines.append("")
    lines.append("1. Ingested raw Inside Airbnb CSV.GZ files (listings, calendar, reviews) with schema validation.")
    lines.append("2. Cleaned listings: type casting, price parsing/flags, 99th-percentile cap, bedroom/bathroom median imputation, amenity parsing/flags, GeoJSON neighbourhood validation, geo flags.")
    lines.append("3. Cleaned calendar: typed dates/availability, deduplication, monthly occupancy proxy by neighbourhood and room type.")
    lines.append("4. Cleaned reviews: HTML/whitespace cleanup, language-candidate heuristic, automated-message flag, deduplication.")
    lines.append("5. Scored English non-automated reviews with VADER and built silver sentiment labels.")
    lines.append("6. Merged reviews with listing attributes (`reviews_enriched`), built `listing_master`, `listing_review_summary`, `neighbourhood_summary`, `calendar_availability_summary`, `neighbourhood_month_summary`.")
    lines.append("7. Stored processed/curated outputs as Parquet under `data/processed/` and ran quality checks.")
    lines.append("")
    lines.append("## Outputs")
    lines.append("")
    for k, v in report.get("outputs", {}).items():
        lines.append(f"- `{k}`: `{v}`")
    lines.append("")
    lines.append("## Step summary")
    lines.append("")
    lines.append("| City | Dataset | Raw rows | Rows written | Missing expected cols |")
    lines.append("|---|---|---:|---:|---|")
    raw = {(s.get("city"), s.get("dataset")): s for s in report["steps"] if "raw_rows" in s}
    written = {(s.get("city"), s.get("dataset")): s for s in report["steps"] if "rows_written" in s and s.get("city")}
    for city in report["cities"]:
        for ds in ["listings", "calendar", "reviews"]:
            r = raw.get((city, ds), {})
            w = written.get((city, f"{ds}_clean"), {})
            miss = r.get("missing_expected_columns", [])
            lines.append(
                f"| {city} | {ds} | {r.get('raw_rows', '')} | {w.get('rows_written', '')} | {', '.join(miss) if miss else 'none'} |"
            )
        ew = written.get((city, "reviews_enriched"), {})
        lines.append(f"| {city} | reviews_enriched |  | {ew.get('rows_written', '')} |  |")
    for s in report["steps"]:
        if not s.get("city") and "rows_written" in s:
            lines.append(f"| all | {s['dataset']} |  | {s['rows_written']} |  |")
    lines.append("")
    lines.append("## Quality checks")
    lines.append("")
    for q in report.get("quality", []):
        lines.append(f"### {q.get('city')} - {q.get('dataset')}")
        for k, v in q.items():
            if k in ("city", "dataset"):
                continue
            if isinstance(v, dict):
                lines.append(f"- {k}:")
                for nk, nv in v.items():
                    lines.append(f"  - {nk}: {nv}")
            elif v is None:
                continue
            else:
                lines.append(f"- {k}: {_render_value(v)}")
        lines.append("")
    lines.append("## Notes / limitations")
    lines.append("")
    for n in report.get("notes", []):
        lines.append(f"- {n}")
    lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    raise SystemExit(main())
