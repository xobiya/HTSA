import argparse
import json
import os
import sys
from datetime import datetime, timezone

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
from src.transformation import build_reviews_enriched, build_listing_review_summary, build_neighbourhood_summary
from src.quality_checks import listings_quality, calendar_quality, reviews_quality, enriched_quality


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
    # keep only expected columns that exist (schema can vary by snapshot)
    keep = [c for c in selected_columns if c in df.columns]
    missing = [c for c in selected_columns if c not in df.columns]
    return df.select(*keep), keep, missing


def write_parquet(df, name):
    out = PROCESSED_DIR / name
    df.write.mode("overwrite").parquet(str(out))
    return out


def count_rows(spark, parquet_path):
    return spark.read.parquet(str(parquet_path)).count()


def main():
    parser = argparse.ArgumentParser(description="Group F Week 2 ETL pipeline")
    parser.add_argument("--cities", nargs="+", default=CITIES, help="Cities to process (default: london new_york)")
    args = parser.parse_args()
    cities = [c.lower() for c in args.cities]

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    spark = build_spark()
    started = datetime.now(timezone.utc)
    report = {
        "project": "Group F - Hospitality & Tourism Sentiment Analysis",
        "pipeline": "Week 2 Data Engineering Pipeline",
        "started_at_utc": started.isoformat(),
        "cities": cities,
        "steps": [],
        "quality": [],
        "outputs": {},
        "notes": [],
    }

    try:
        all_listings = []
        all_reviews = []
        all_calendar = []

        for city in cities:
            log(f"=== CITY: {city} ===")

            # LISTINGS
            log(f"[{city}] reading listings")
            listings_raw, kept, missing = read_raw(spark, city, "listings", LISTING_COLUMNS)
            report["steps"].append({"city": city, "dataset": "listings", "selected_columns": kept, "missing_expected_columns": missing})
            listings = clean_listings(listings_raw, city)
            out = write_parquet(listings, f"listings_clean/city={city}")
            listings_clean = spark.read.parquet(str(out))
            clean_count = listings_clean.count()
            report["outputs"][f"listings_clean/{city}"] = str(out)
            report["steps"].append({"city": city, "dataset": "listings_clean", "rows_written": clean_count})
            report["quality"].append(listings_quality(listings_clean, city))
            log(f"[{city}] listings clean rows={clean_count}")
            all_listings.append(listings_clean)

            # CALENDAR
            log(f"[{city}] reading calendar")
            calendar_raw, kept, missing = read_raw(spark, city, "calendar", CALENDAR_COLUMNS)
            report["steps"].append({"city": city, "dataset": "calendar", "selected_columns": kept, "missing_expected_columns": missing})
            calendar = clean_calendar(calendar_raw, city)
            out = write_parquet(calendar, f"calendar_clean/city={city}")
            calendar_clean = spark.read.parquet(str(out))
            clean_count = calendar_clean.count()
            report["outputs"][f"calendar_clean/{city}"] = str(out)
            report["steps"].append({"city": city, "dataset": "calendar_clean", "rows_written": clean_count})
            report["quality"].append(calendar_quality(calendar_clean, city))
            log(f"[{city}] calendar clean rows={clean_count}")
            all_calendar.append(calendar_clean)

            # REVIEWS
            log(f"[{city}] reading reviews")
            reviews_raw, kept, missing = read_raw(spark, city, "reviews", REVIEW_COLUMNS)
            report["steps"].append({"city": city, "dataset": "reviews", "selected_columns": kept, "missing_expected_columns": missing})
            reviews = clean_reviews(reviews_raw, city)
            out = write_parquet(reviews, f"reviews_clean/city={city}")
            reviews_clean = spark.read.parquet(str(out))
            clean_count = reviews_clean.count()
            report["outputs"][f"reviews_clean/{city}"] = str(out)
            report["steps"].append({"city": city, "dataset": "reviews_clean", "rows_written": clean_count})
            report["quality"].append(reviews_quality(reviews_clean, city))
            log(f"[{city}] reviews clean rows={clean_count}")
            all_reviews.append(reviews_clean)

        # MERGE / CURATED (Week 2: started)
        log("Building merged/curated datasets")
        listings_all = all_listings[0]
        for df in all_listings[1:]:
            listings_all = listings_all.unionByName(df, allowMissingColumns=True)
        reviews_all = all_reviews[0]
        for df in all_reviews[1:]:
            reviews_all = reviews_all.unionByName(df, allowMissingColumns=True)
        calendar_all = all_calendar[0]
        for df in all_calendar[1:]:
            calendar_all = calendar_all.unionByName(df, allowMissingColumns=True)

        enriched = build_reviews_enriched(reviews_all, listings_all)
        out = write_parquet(enriched, "reviews_enriched")
        enriched_df = spark.read.parquet(str(out))
        report["outputs"]["reviews_enriched"] = str(out)
        report["steps"].append({"dataset": "reviews_enriched", "rows_written": enriched_df.count()})
        for city in cities:
            report["quality"].append(enriched_quality(enriched_df.filter(F.col("city") == city), city))
        log("reviews_enriched written")

        review_summary = build_listing_review_summary(reviews_all)
        out = write_parquet(review_summary, "listing_review_summary")
        review_summary_df = spark.read.parquet(str(out))
        report["outputs"]["listing_review_summary"] = str(out)
        report["steps"].append({"dataset": "listing_review_summary", "rows_written": review_summary_df.count()})
        log("listing_review_summary written")

        neighbourhood_summary = build_neighbourhood_summary(listings_all)
        out = write_parquet(neighbourhood_summary, "neighbourhood_summary")
        neighbourhood_summary_df = spark.read.parquet(str(out))
        report["outputs"]["neighbourhood_summary"] = str(out)
        report["steps"].append({"dataset": "neighbourhood_summary", "rows_written": neighbourhood_summary_df.count()})
        log("neighbourhood_summary written")

        # Calendar availability summary (calendar has no price in this snapshot)
        cal_summary = calendar_all.groupBy("city", "listing_id").agg(
            F.count("*").alias("calendar_days"),
            F.sum(F.when(F.col("available") == True, 1).otherwise(0)).alias("available_days"),
            F.sum(F.when(F.col("available") == False, 1).otherwise(0)).alias("unavailable_days"),
        ).withColumn(
            "availability_rate",
            F.col("available_days") / F.col("calendar_days"),
        )
        out = write_parquet(cal_summary, "calendar_availability_summary")
        cal_summary_df = spark.read.parquet(str(out))
        report["outputs"]["calendar_availability_summary"] = str(out)
        report["steps"].append({"dataset": "calendar_availability_summary", "rows_written": cal_summary_df.count()})
        log("calendar_availability_summary written")

        report["notes"].append("Calendar snapshot contains no price column; price analysis uses listings.price (asking price).")
        report["notes"].append("Availability is treated as an occupancy proxy (not confirmed bookings).")
        report["notes"].append("Review language detection is a simple ASCII-ratio heuristic (full language detection is a next step).")

        finished = datetime.now(timezone.utc)
        report["finished_at_utc"] = finished.isoformat()
        report["duration_seconds"] = round((finished - started).total_seconds(), 2)

        # write JSON report
        json_path = REPORTS_DIR / "week2_pipeline_report.json"
        json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

        # write Markdown report
        md_path = REPORTS_DIR / "week2_pipeline_report.md"
        md_path.write_text(render_markdown(report), encoding="utf-8")

        log(f"Report JSON: {json_path}")
        log(f"Report MD:   {md_path}")
        log("WEEK 2 PIPELINE COMPLETED")
        return 0

    finally:
        spark.stop()


def render_markdown(report):
    lines = []
    lines.append("# Week 2 - Data Engineering Pipeline Report")
    lines.append("")
    lines.append(f"- **Project:** {report['project']}")
    lines.append(f"- **Pipeline:** {report['pipeline']}")
    lines.append(f"- **Started (UTC):** {report['started_at_utc']}")
    lines.append(f"- **Finished (UTC):** {report.get('finished_at_utc','')}")
    lines.append(f"- **Duration (s):** {report.get('duration_seconds','')}")
    lines.append(f"- **Cities:** {', '.join(report['cities'])}")
    lines.append("")
    lines.append("## What was done")
    lines.append("")
    lines.append("1. Ingested raw Inside Airbnb CSV.GZ files (listings, calendar, reviews) for selected cities.")
    lines.append("2. Applied initial cleaning: type casting, price parsing, boolean/date normalization, deduplication, basic text cleanup.")
    lines.append("3. Started merging: joined reviews with listing attributes to create `reviews_enriched`.")
    lines.append("4. Stored processed/curated outputs as Parquet under `data/processed/`.")
    lines.append("5. Generated quality checks (row counts, duplicates, nulls, join match rate).")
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
    # build quick lookup
    raw = {(s.get('city'), s.get('dataset')): s for s in report['steps'] if 'raw_rows' in s}
    written = {(s.get('city'), s.get('dataset')): s for s in report['steps'] if 'rows_written' in s and s.get('city')}
    for city in report['cities']:
        for ds in ['listings','calendar','reviews']:
            r = raw.get((city, ds), {})
            w = written.get((city, f"{ds}_clean"), {})
            miss = r.get('missing_expected_columns', [])
            lines.append(f"| {city} | {ds} | {r.get('raw_rows','')} | {w.get('rows_written','')} | {', '.join(miss) if miss else 'none'} |")
    # curated
    for s in report['steps']:
        if not s.get('city') and 'rows_written' in s:
            lines.append(f"| all | {s['dataset']} |  | {s['rows_written']} |  |")
    lines.append("")
    lines.append("## Quality checks")
    lines.append("")
    for q in report.get('quality', []):
        lines.append(f"### {q.get('city')} - {q.get('dataset')}")
        for k, v in q.items():
            if k in ('city','dataset'):
                continue
            if isinstance(v, dict):
                lines.append(f"- {k}:")
                for nk, nv in v.items():
                    lines.append(f"  - {nk}: {nv}")
            else:
                lines.append(f"- {k}: {v}")
        lines.append("")
    lines.append("## Notes / limitations")
    lines.append("")
    for n in report.get('notes', []):
        lines.append(f"- {n}")
    lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    raise SystemExit(main())
