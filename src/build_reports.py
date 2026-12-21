"""Build the formal Week 2 and Week 3 Markdown reports from generated results.

Inputs:
  - data/processed/ outputs produced by src/pipeline.py
  - reports/week2_pipeline_report.json
  - reports/week3_eda_stats.json
  - reports/dashboard_exports/*.csv produced by src/eda.py

Outputs:
  - reports/Week2_Submission_Report.md
  - reports/Week3_BI_Report_Draft.md

Then run `python src/build_pdfs.py` to make PDFs.
"""
import json
from pathlib import Path

import pandas as pd

BASE_DIR = Path(r"C:\HTSA")
REPORTS_DIR = BASE_DIR / "reports"
EXPORTS_DIR = REPORTS_DIR / "dashboard_exports"

CITY_LABELS = {"london": "London", "new_york": "New York"}
CURRENCY = {"london": "£", "new_york": "$"}
CITIES = ["london", "new_york"]


def load_json(path):
    if not Path(path).exists():
        return {}
    return json.loads(Path(path).read_text(encoding="utf-8"))


def qlookup(pipeline, city, dataset):
    for q in pipeline.get("quality", []):
        if q.get("city") == city and q.get("dataset") == dataset:
            return q
    return {}


def step_written(pipeline, city, dataset):
    for s in pipeline.get("steps", []):
        if s.get("city") == city and s.get("dataset") == dataset:
            return s.get("rows_written")
    return None


def step_raw(pipeline, city, dataset):
    for s in pipeline.get("steps", []):
        if s.get("city") == city and s.get("dataset") == dataset:
            return s.get("raw_rows")
    return None


def pct(v, digits=1):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "n/a"
    return f"{float(v) * 100:.{digits}f}%"


def money(v, city, digits=0):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "n/a"
    cur = CURRENCY[city]
    return f"{cur}{float(v):,.{digits}f}"


def num(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "n/a"
    return f"{int(v):,}"


def signed(v, digits=2):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "n/a"
    return f"{float(v):+.{digits}f}"


def build_week2_report():
    pj = load_json(REPORTS_DIR / "week2_pipeline_report.json")
    L = []
    L.append("# Week 2 Submission Report - Data Engineering Pipeline")
    L.append("")
    L.append("**Project:** Group F - Hospitality & Tourism Sentiment Analysis (Inside Airbnb: London & New York)  ")
    L.append("**Course:** Big Data Analytics & Business Intelligence (G5SE A, Section A, 2019 E.C.)  ")
    L.append("**Deliverable:** Week 2 - Functional ETL/ELT pipeline code and documentation  ")
    L.append(f"**Pipeline run:** {pj.get('started_at_utc', '')[:10]} (UTC), duration {pj.get('duration_seconds', 'n/a')} seconds  ")
    L.append("**Raw snapshots:** Inside Airbnb London (last scraped 2026-09-19) and New York (last scraped 2026-09-14)")
    L.append("")
    L.append("## 1. Executive summary")
    L.append("")
    L.append("This deliverable implements a one-command PySpark ETL/ELT pipeline (`python src/pipeline.py`) for the Group F mini-project. The pipeline ingests six large compressed CSV files (three datasets x two cities), validates and cleans them, scores English review text with VADER, merges reviews with listing attributes, builds curated BI tables, writes Parquet outputs and generates a machine-readable and human-readable quality report.")
    L.append("")
    L.append("Key results from the verified full run:")
    L.append("")
    total_reviews = 0
    total_scored = 0
    for city in CITIES:
        raw_r = step_raw(pj, city, "reviews")
        sxx = qlookup(pj, city, "reviews_enriched_sentiment")
        if raw_r:
            total_reviews += raw_r
        if sxx.get("scored_count"):
            total_scored += sxx["scored_count"]
    _dur = pj.get("duration_seconds")
    _dur_txt = f"**{_dur:.2f} seconds** (~{_dur/60:.1f} minutes)" if isinstance(_dur, (int, float)) else f"**{_dur} seconds**"
    L.append(f"- The verified full local run completed in {_dur_txt} on both cities.")
    L.append(f"- Cleaned **{num(step_written(pj, 'london', 'listings_clean'))} London** and **{num(step_written(pj, 'new_york', 'listings_clean'))} New York** listings; **{num(step_written(pj, 'london', 'calendar_clean'))} / {num(step_written(pj, 'new_york', 'calendar_clean'))}** calendar rows; **{num(step_written(pj, 'london', 'reviews_clean'))} / {num(step_written(pj, 'new_york', 'reviews_clean'))}** reviews.")
    L.append(f"- Scored **{num(total_scored)}** English, non-automated reviews with VADER silver sentiment labels.")
    L.append("- Wrote nine curated Parquet datasets under `data/processed/` and documented every table in `docs/schema.md`.")
    L.append("- Automated quality checks cover nulls, duplicates, price validity/outliers, imputation counts, GeoJSON neighbourhood matching, calendar-listing referential integrity, review-listing join match rate and sentiment class counts.")
    L.append("")
    L.append("## 2. Pipeline architecture")
    L.append("")
    L.append("```text")
    L.append("data/raw/<city>/*.csv.gz")
    L.append("        |  read_raw() with multiLine/quote/escape handling")
    L.append("        v")
    L.append("clean_listings / clean_calendar / clean_reviews   (src/cleaning.py)")
    L.append("        |")
    L.append("        +--> data/processed/listings_clean/city=<city>")
    L.append("        +--> data/processed/calendar_clean/city=<city>")
    L.append("        +--> data/processed/reviews_clean/city=<city>")
    L.append("        |")
    L.append("        +--> VADER sentiment (src/text_processing.py)")
    L.append("        +--> reviews_enriched/city=<city> (join reviews to listing attributes)")
    L.append("        +--> calendar_availability_summary, calendar monthly occupancy")
    L.append("        +--> listing_review_summary, review sentiment by month/neighbourhood")
    L.append("        v")
    L.append("listing_master -> neighbourhood_summary, neighbourhood_month_summary")
    L.append("        +--> quality checks (src/quality_checks.py) -> reports/week2_pipeline_report.{md,json}")
    L.append("```")
    L.append("")
    L.append("| Module | Responsibility |")
    L.append("|---|---|")
    L.append("| `src/config.py` | Paths, cities, selected columns, city centres, cleaning thresholds, theme keyword rules, stopwords |")
    L.append("| `src/spark_session.py` | Local SparkSession (`local[*]`, UTF-8/UTC) with venv Python worker configuration |")
    L.append("| `src/pipeline.py` | Orchestrates ingestion, cleaning, sentiment, joins, curated outputs and report generation |")
    L.append("| `src/cleaning.py` | Typed cleaning, price parsing/flags, bedroom/bathroom imputation, amenity parsing, GeoJSON validation, text cleanup, language heuristic, automated-message flag |")
    L.append("| `src/text_processing.py` | VADER compound scoring via pandas UDF and positive/neutral/negative silver labels |")
    L.append("| `src/transformation.py` | Broadcast joins and curated tables (`reviews_enriched`, `listing_master`, summaries) |")
    L.append("| `src/quality_checks.py` | Automated data-quality checks per dataset/city |")
    L.append("| `docs/schema.md` | Schema, cleaning rules and known limitations |")
    L.append("")
    L.append("## 3. Ingestion and row counts")
    L.append("")
    L.append("Raw files are read with Spark using explicit `header`, `multiLine`, `quote`, `escape` and `PERMISSIVE` options so quoted newlines inside listing/review text do not split rows. Selected columns are validated against the expected column list; missing expected columns are reported.")
    L.append("")
    L.append("| City | Dataset | Raw rows | Clean/curated rows written | Missing expected columns |")
    L.append("|---|---|---:|---:|---|")
    raw_steps = {(s.get("city"), s.get("dataset")): s for s in pj.get("steps", []) if s.get("raw_rows")}
    for city in CITIES:
        for ds, out_ds in [("listings", "listings_clean"), ("calendar", "calendar_clean"), ("reviews", "reviews_clean")]:
            r = raw_steps.get((city, ds), {})
            miss = r.get("missing_expected_columns") or []
            L.append(f"| {CITY_LABELS[city]} | {ds} | {num(r.get('raw_rows'))} | {num(step_written(pj, city, out_ds))} | {', '.join(miss) if miss else 'none'} |")
        L.append(f"| {CITY_LABELS[city]} | reviews_enriched | - | {num(step_written(pj, city, 'reviews_enriched'))} | none |")
    for s in pj.get("steps", []):
        if not s.get("city") and s.get("rows_written") is not None:
            L.append(f"| Both | {s['dataset']} | - | {num(s['rows_written'])} | - |")
    L.append("")
    L.append("## 4. Cleaning, feature engineering and sentiment rules")
    L.append("")
    L.append("### 4.1 Listings")
    L.append("")
    L.append("- Parsed `id` -> `listing_id` (long), numeric fields and `t`/`f` booleans; removed rows with null `listing_id` and deduplicated on `listing_id`.")
    L.append("- Parsed `price` text (`$`, `£`, commas, spaces) to double; defined `price_is_valid = price > 0 and price <= 10000`; flagged zero/invalid prices; computed a per-city 99th-percentile cap (`price_cap_p99`), flagged `price_is_outlier`, and created `price_capped` for modelling/aggregation while retaining raw `price`.")
    L.append("- Parsed `bathrooms_text` (including 'Half-bath') into numeric bathrooms where missing; imputed missing `bedrooms`/`bathrooms` with the median for the same `room_type` + `accommodates` (fallback city median); flags `bedrooms_imputed`/`bathrooms_imputed` record imputation.")
    L.append("- Parsed the JSON-like `amenities` list into `amenity_count` and key flags: air conditioning, kitchen, wifi, washer, free parking.")
    L.append("- Parsed host response/acceptance rate percentages to 0-1 fractions; kept superhost, identity-verified, instant-bookable and availability fields.")
    L.append("- Standardised `neighbourhood_cleansed` against the city GeoJSON names and flagged `neighbourhood_in_geojson`; flagged `geo_is_valid` for lat/lon ranges; flagged `has_review_score`.")
    L.append("- No ingest timestamp is written into rows, so repeated runs produce identical logical output.")
    L.append("")
    L.append("### 4.2 Calendar")
    L.append("")
    L.append("- Cast `listing_id`, parsed `date`, converted `available` to boolean, cast min/max nights; removed rows with missing `listing_id`/`date`/`available`; deduplicated on `(listing_id, date)`.")
    L.append("- Built per-listing `calendar_availability_summary` (`available_days`, `unavailable_days`, `availability_rate`, `occupancy_proxy = unavailable_days/calendar_days`, `is_active_listing`) and monthly occupancy proxy by neighbourhood and room type.")
    L.append("- The snapshot has **no price column**; price analysis therefore uses listing asking price.")
    L.append("")
    L.append("### 4.3 Reviews and text")
    L.append("")
    L.append("- Cast IDs and parsed `review_date`; removed HTML tags/entities and normalised whitespace; dropped empty comments and null IDs; deduplicated by review `id`.")
    L.append("- Language heuristic: `is_english_candidate = comment_length >= 10 and ascii_ratio >= 0.70` (validated against `langdetect` on a sample in Week 3 EDA).")
    L.append("- Automated platform-message patterns are flagged in `is_automated_message` and excluded from sentiment and BI aggregates.")
    L.append("- VADER compound score is computed for English, non-automated reviews through a Spark pandas UDF; labels: positive >= +0.05, negative <= -0.05, otherwise neutral. Reviews have no per-review star rating, so these are silver labels.")
    L.append("")
    L.append("## 5. Curated outputs and schemas")
    L.append("")
    L.append("| Output (`data/processed/`) | Grain | Description |")
    L.append("|---|---|---|")
    L.append("| `listings_clean/city=<city>` | listing | Cleaned listing attributes, flags, imputation, amenity count/flags, GeoJSON check |")
    L.append("| `calendar_clean/city=<city>` | listing-day | Cleaned calendar availability |")
    L.append("| `reviews_clean/city=<city>` | review | Cleaned review text, length, ASCII ratio, English heuristic, automated flag |")
    L.append("| `reviews_enriched/city=<city>` | review | Scored review joined to listing attributes, review year/month, match flag |")
    L.append("| `listing_review_summary` | listing | Review volume/date/length/sentiment aggregates, recent 365-day sentiment |")
    L.append("| `calendar_availability_summary` | listing | Available/unavailable days, availability rate, occupancy proxy, active flag |")
    L.append("| `listing_master` | listing | Attributes + calendar summary + review summary + distance to city centre |")
    L.append("| `neighbourhood_summary` | neighbourhood x room type | Listings, price, availability, occupancy proxy, rating, sentiment |")
    L.append("| `neighbourhood_month_summary` | neighbourhood x room type x year x month | Calendar occupancy + review sentiment + price context |")
    L.append("")
    L.append("Full column documentation: `docs/schema.md`.")
    L.append("")
    L.append("## 6. Data quality verification (actual run)")
    L.append("")
    L.append("### 6.1 Listings")
    L.append("")
    L.append("| Check | London | New York |")
    L.append("|---|---:|---:|")
    row_specs = [
        ("Rows written", lambda q: num(q.get("row_count"))),
        ("Distinct listing IDs", lambda q: num(q.get("distinct_listing_ids"))),
        ("Duplicate listing_id groups", lambda q: num(q.get("duplicate_listing_id_groups"))),
        ("Missing price count", lambda q: num(q.get("missing_price_count"))),
        ("Zero price count", lambda q: num(q.get("zero_price_count"))),
        ("Not-valid price count (missing/non-positive/>10k)", lambda q: num(q.get("invalid_price_count"))),
        ("Price outlier count (> p99)", lambda q: num(q.get("price_outlier_count"))),
        ("Price cap p99 (local currency)", lambda q: f"{q.get('price_cap_p99'):,.0f}" if q.get("price_cap_p99") is not None else "n/a"),
        ("Bedrooms imputed", lambda q: num(q.get("bedrooms_imputed_count"))),
        ("Bathrooms imputed", lambda q: num(q.get("bathrooms_imputed_count"))),
        ("Unmatched GeoJSON neighbourhoods", lambda q: num(q.get("unmatched_neighbourhood_count"))),
        ("Invalid geo coordinates", lambda q: num(q.get("invalid_geo_count"))),
        ("Nulls in listing_id", lambda q: num((q.get("nulls") or {}).get("listing_id"))),
    ]
    for label, fn in row_specs:
        vals = []
        for city in CITIES:
            q = qlookup(pj, city, "listings_clean")
            vals.append(fn(q))
        L.append(f"| {label} | {vals[0]} | {vals[1]} |")
    L.append("")
    L.append("### 6.2 Calendar")
    L.append("")
    L.append("| Check | London | New York |")
    L.append("|---|---:|---:|")
    for label, key in [("Rows written", "row_count"), ("Distinct listings", "distinct_listings"), ("Date range", "date_range"), ("Duplicate (listing_id, date) groups", "duplicate_listing_date_groups")]:
        vals = []
        for city in CITIES:
            q = qlookup(pj, city, "calendar_clean")
            v = q.get(key)
            if isinstance(v, list):
                v = " to ".join(str(x) for x in v)
            elif isinstance(v, int):
                v = num(v)
            vals.append(v if v is not None else "n/a")
        L.append(f"| {label} | {vals[0]} | {vals[1]} |")
    for city in CITIES:
        rq = qlookup(pj, city, "calendar_listing_referential")
        if rq:
            pass
    vals = [num(qlookup(pj, c, "calendar_listing_referential").get("missing_listing_ids")) for c in CITIES]
    L.append(f"| Calendar listing_ids missing from listings | {vals[0]} | {vals[1]} |")
    L.append("")
    L.append("### 6.3 Reviews, joins and sentiment")
    L.append("")
    L.append("| Check | London | New York |")
    L.append("|---|---:|---:|")
    rq_l = qlookup(pj, "london", "reviews_clean")
    rq_n = qlookup(pj, "new_york", "reviews_clean")
    eq_l = qlookup(pj, "london", "reviews_enriched")
    eq_n = qlookup(pj, "new_york", "reviews_enriched")
    sq_l = qlookup(pj, "london", "reviews_enriched_sentiment")
    sq_n = qlookup(pj, "new_york", "reviews_enriched_sentiment")
    def rowvals(fn):
        return fn(rq_l, eq_l, sq_l), fn(rq_n, eq_n, sq_n)
    for label, fn in [
        ("Cleaned reviews", lambda r, e, s: num(r.get("row_count"))),
        ("Duplicate review id groups", lambda r, e, s: num(r.get("duplicate_review_id_groups"))),
        ("English-candidate reviews (heuristic)", lambda r, e, s: f"{num(r.get('english_candidate_count'))} ({pct((r.get('english_candidate_count') or 0) / (r.get('row_count') or 1))})"),
        ("Automated messages flagged", lambda r, e, s: num(r.get("automated_message_count"))),
        ("Reviews joined to a listing", lambda r, e, s: f"{num(e.get('matched_listing_rows'))} ({pct((e.get('match_rate_pct') or 0) / 100, 2)})"),
        ("Scored English non-automated reviews", lambda r, e, s: num(s.get("scored_count"))),
        ("Positive / neutral / negative", lambda r, e, s: f"{num(s.get('positive_count'))} / {num(s.get('neutral_count'))} / {num(s.get('negative_count'))}"),
        ("Mean VADER compound", lambda r, e, s: signed(s.get("avg_compound"))),
    ]:
        a, b = rowvals(fn)
        L.append(f"| {label} | {a} | {b} |")
    L.append("")
    L.append("Interpretation: all listings and calendar rows have unique keys; review-listings join match rate is 100%; automated-message and language flags make exclusions explicit. Missing prices are retained as a flag rather than silently imputed; bedroom/bathroom imputation is limited to a small number of rows and flagged.")
    L.append("")
    L.append("## 7. Reproducibility, determinism and performance")
    L.append("")
    L.append("- **One command:** `python src/pipeline.py` (optionally `--cities london` or `--cities new_york`).")
    L.append("- **Deterministic rows:** no current timestamp or random sampling in the pipeline outputs; deduplication keys are stable; price cap and group medians are deterministic.")
    L.append("- **Local Spark:** runs in `local[*]` mode on 8 logical cores, 16 GB RAM, Java 17 and Python 3.10; documented as single-machine execution, not a cluster.")
    L.append(f"- **Runtime in this run:** {pj.get('duration_seconds', 'n/a')} s; the dominant cost is VADER scoring of ~3.3 million reviews through a Python pandas UDF.")
    L.append("- **Dependencies:** pinned in `requirements.txt` (PySpark 4.2.1, pandas, pyarrow, numpy, vaderSentiment, matplotlib, plotly, langdetect, markdown).")
    L.append("")
    L.append("## 8. How to run")
    L.append("")
    L.append("```powershell")
    L.append("cd C:\\HTSA")
    L.append(".\\.venv\\Scripts\\Activate.ps1")
    L.append("$env:PYSPARK_PYTHON = \"C:\\HTSA\\.venv\\Scripts\\python.exe\"")
    L.append("$env:PYSPARK_DRIVER_PYTHON = \"C:\\HTSA\\.venv\\Scripts\\python.exe\"")
    L.append("$env:PYTHONIOENCODING = \"utf-8\"")
    L.append("python .\\src\\pipeline.py")
    L.append("```")
    L.append("")
    L.append("Outputs: `data/processed/*` (Parquet), `reports/week2_pipeline_report.md` and `.json`.")
    L.append("")
    L.append("## 9. Limitations and honest caveats")
    L.append("")
    for n in pj.get("notes", []):
        L.append(f"- {n}")
    L.append("- A naive CSV read without `multiLine`/quote options over-counts rows because embedded newlines in quoted text fields are split; the pipeline corrects this and is the authoritative count.")
    L.append("- Review star ratings are not present in the public review file; VADER sentiment is a silver label, not ground truth.")
    L.append("")
    L.append("## 10. Week 2 deliverable checklist")
    L.append("")
    L.append("| Requirement (course guide) | Status | Evidence |")
    L.append("|---|---|---|")
    L.append("| Begin data ingestion | Complete | `read_raw` in `src/pipeline.py` reads six raw Compressed CSVs with explicit CSV options and column validation |")
    L.append("| Build first ETL pipeline | Complete | One-command PySpark pipeline in `src/pipeline.py` with modular config/cleaning/text/transformation/quality modules |")
    L.append("| Data cleaning + merging (start) | Complete | Cleaning rules and flags in `src/cleaning.py`; broadcast joins and curated tables in `src/transformation.py`; VADER scoring in `src/text_processing.py` |")
    L.append("| Store processed data (start) | Complete | Parquet outputs under `data/processed/` (nine tables) |")
    L.append("| Documentation | Complete | This report, `README.md`, `docs/schema.md`, auto-generated `week2_pipeline_report.md/json` |")
    L.append("| Version control | Complete locally | Work committed to the local git repository |")
    L.append("")
    L.append("## 11. Week 3 hand-off")
    L.append("")
    L.append("The curated tables are ready for Week 3 EDA/dashboard (`python src/eda.py`): `listing_master`, `neighbourhood_summary`, `neighbourhood_month_summary`, and scored `reviews_enriched`.")
    L.append("")
    out_path = REPORTS_DIR / "Week2_Submission_Report.md"
    out_path.write_text("\n".join(L), encoding="utf-8")
    return out_path


MIN_NB_PRICED = 20
MIN_NB_REVIEWS = 100


def build_week3_report():
    stats = load_json(REPORTS_DIR / "week3_eda_stats.json")
    pj = load_json(REPORTS_DIR / "week2_pipeline_report.json")
    kpis = pd.read_csv(EXPORTS_DIR / "city_kpis.csv")
    prt = pd.read_csv(EXPORTS_DIR / "price_by_roomtype.csv")
    pnb = pd.read_csv(EXPORTS_DIR / "price_by_neighbourhood.csv")
    dist = pd.read_csv(EXPORTS_DIR / "sentiment_distribution.csv")
    monthly = pd.read_csv(EXPORTS_DIR / "sentiment_by_month.csv")
    nb_sent = pd.read_csv(EXPORTS_DIR / "sentiment_by_neighbourhood.csv")
    themes = pd.read_csv(EXPORTS_DIR / "themes_by_city_sentiment.csv")
    top_terms = pd.read_csv(EXPORTS_DIR / "top_terms.csv")
    cmonth = pd.read_csv(EXPORTS_DIR / "city_month_summary.csv")

    L = []
    L.append("# Week 3 Draft BI Report - Exploratory Analysis & Dashboard v1")
    L.append("")
    L.append("**Project:** Group F - Hospitality & Tourism Sentiment Analysis (Inside Airbnb: London & New York)  ")
    L.append("**Course:** Big Data Analytics & Business Intelligence (G5SE A, Section A, 2019 E.C.)  ")
    L.append("**Deliverable:** Week 3 - Exploratory BI Report + Dashboard v1 / Draft Report  ")
    L.append(f"**Data snapshots:** Inside Airbnb London (last scraped 2026-09-19) and New York (last scraped 2026-09-14)  ")
    L.append(f"**Analysis generated:** {stats.get('generated_at_utc', '')[:10]}")
    L.append("")
    L.append("## 1. Executive summary")
    L.append("")
    kd = {r["city"]: r for _, r in kpis.iterrows()}
    L.append("This report answers the three research questions using the completed Week 2 ETL outputs and the Week 3 exploratory BI analysis. Dashboard v1 is delivered as an interactive HTML dashboard (`reports/dashboard_v1.html`) with the same data exported as CSVs for Power BI/Tableau (`reports/dashboard_exports/`, rebuild guide in `reports/dashboard_build_guide.md`).")
    L.append("")
    L.append("**Headline findings**")
    L.append("")
    for city in CITIES:
        k = kd[city]
        top_rt = prt[prt["city"] == city].sort_values("median_price", ascending=False)
        top_nb = pnb[
            (pnb["city"] == city)
            & pnb["median_price"].notna()
            & (pnb["priced_listing_count"] >= MIN_NB_PRICED)
        ].sort_values("median_price", ascending=False)
        cmc = cmonth[(cmonth["city"] == city) & (cmonth["room_type"] == "All room types")].copy()
        if "is_partial_month" in cmc.columns:
            cmc = cmc[~cmc["is_partial_month"].astype(bool)]
        cmc = cmc.sort_values("occupancy_proxy", ascending=False)
        th = themes[(themes["city"] == city) & (themes["sentiment_label"] == "negative")].sort_values("mention_rate", ascending=False)
        parts = []
        if len(top_rt):
            t = top_rt.iloc[0]
            parts.append(f"highest median asking price is {t['room_type']} ({money(t['median_price'], city)}/night)")
        if len(top_nb):
            n = top_nb.iloc[0]
            parts.append(f"highest neighbourhood median is {n['neighbourhood_cleansed']} ({money(n['median_price'], city)}/night; min {MIN_NB_PRICED} priced listings)")
        if len(cmc):
            m = cmc.iloc[0]
            parts.append(f"occupancy proxy peaks among complete months in {m['period']} ({pct(m['occupancy_proxy'])} unavailable days)")
        if len(th):
            t = th.iloc[0]
            parts.append(f"the top negative-review theme is {t['theme'].replace('_', ' ')} ({pct(t['mention_rate'])} of lexical-English negative reviews)")
        L.append(f"- **{CITY_LABELS[city]}:** {k['total_listings']:,} listings ({k['active_listings']:,} active; {pct(k['missing_price_share'])} missing price); " + "; ".join(parts) + f"; mean sentiment {signed(k['avg_sentiment'])} with {pct(k['share_negative'])} negative reviews across {num(k['scored_reviews'])} scored English reviews.")
    L.append("")
    L.append("**Data caveats (also shown in the dashboard):** ~35% of listings have no price; the calendar snapshot has no price column and covers a forward 365-day window per city (first/last months are partial and excluded from occupancy peak/low comparisons); unavailable calendar days are an occupancy proxy, not confirmed bookings; VADER scores are silver labels because reviews have no per-review star ratings; neighbourhood price rankings require at least 20 priced listings; theme rates and top-term analysis use a stricter lexical English filter (top terms also use a reproducible 10% sample).")
    L.append("")
    L.append("## 2. Background and research questions")
    L.append("")
    L.append("| RQ | Question | Week 3 evidence |")
    L.append("|---|---|---|")
    L.append("| RQ1 | How do nightly prices and availability/occupancy patterns differ by room type, neighbourhood and season? | Market overview KPIs, price by room type/neighbourhood, price distribution, monthly occupancy proxy |")
    L.append("| RQ2 | What is the sentiment of guest reviews and how does it vary over time and across neighbourhoods? | Sentiment distribution, monthly sentiment trend, neighbourhood negative share |")
    L.append("| RQ3 | What do guests praise and complain about most? | Negative-review theme rates and top terms (positive and negative) |")
    L.append("")
    L.append("## 3. Data and methodology")
    L.append("")
    L.append("### 3.1 Data sources and the completed ETL pipeline")
    L.append("")
    L.append("The pipeline (`python src/pipeline.py`) produced cleaned Parquet tables for both cities, documented in `docs/schema.md`. Raw and cleaned counts from the verified run:")
    L.append("")
    L.append("| Dataset | London | New York |")
    L.append("|---|---:|---:|")
    for label, key, ds in [
        ("Listings raw", "raw", "listings"),
    ]:
        pass
    for ds, out in [("listings", "listings_clean"), ("calendar", "calendar_clean"), ("reviews", "reviews_clean")]:
        raw_l = step_raw(pj, "london", ds)
        raw_n = step_raw(pj, "new_york", ds)
        L.append(f"| {ds} (raw) | {num(raw_l)} | {num(raw_n)} |")
        L.append(f"| {ds}_clean | {num(step_written(pj, 'london', out))} | {num(step_written(pj, 'new_york', out))} |")
    L.append(f"| reviews_enriched (scored + listing attrs) | {num(step_written(pj, 'london', 'reviews_enriched'))} | {num(step_written(pj, 'new_york', 'reviews_enriched'))} |")
    L.append("")
    L.append("Additional curated tables: `listing_master`, `listing_review_summary`, `calendar_availability_summary`, `neighbourhood_summary`, `neighbourhood_month_summary`.")
    L.append("")
    L.append("### 3.2 KPI definitions")
    L.append("")
    L.append("| KPI | Definition |")
    L.append("|---|---|")
    L.append("| Median nightly price | Median `price` over listings with `price_is_valid = TRUE` (local currency; asking price, not realised revenue) |")
    L.append("| Occupancy proxy | `SUM(unavailable_days) / SUM(calendar_days)` from the calendar snapshot (unavailable includes host-blocked days; not confirmed bookings) |")
    L.append("| Review volume | Count of scored English non-automated reviews |")
    L.append("| Mean sentiment | Mean VADER compound score (-1 to +1) of scored English reviews |")
    L.append("| Share of negative reviews | Negative scored English reviews / all scored English reviews (VADER threshold <= -0.05) |")
    L.append("| Rating | Mean listing-level `review_scores_rating` from listings |")
    L.append("| Theme mention rate | Share of lexical-English reviews in a sentiment class whose text matches the theme keyword rule (see section 9.1 for language-filter validation) |")
    L.append("")
    L.append("### 3.3 Methods")
    L.append("")
    L.append("- Cleaning/flags as described in Week 2: price validity, per-city 99th-percentile price cap, imputation flags, GeoJSON neighbourhood standardisation, English-candidate heuristic, automated-message flag, VADER silver labels.")
    L.append("- EDA code (`src/eda.py`) uses Spark for review-corpus aggregations (sentiment distribution, monthly trends, neighbourhood sentiment, theme mention rates, 10% term-frequency sample) and pandas for small curated tables. Theme and top-term text analytics use a stricter lexical English filter (at least two common English function words and at least 10% English function-word share) because the pipeline's ASCII-ratio heuristic is only an English-candidate filter.")
    L.append("- Dashboard v1 uses Plotly interactive charts in a self-contained HTML file with city and page tabs, plus static figures in `reports/figures/week3/` for written reports.")
    L.append("")
    L.append("## 4. KPI snapshot")
    L.append("")
    L.append("| KPI | London | New York |")
    L.append("|---|---:|---:|")
    def kv(field, fmt=str):
        vals = []
        for city in CITIES:
            k = kd[city]
            v = k.get(field)
            vals.append(fmt(v, city) if fmt != str else (str(v) if v is not None else "n/a"))
        return vals
    rows = [
        ("Total listings", "total_listings", lambda v, c: num(v)),
        ("Active listings (open days in calendar)", "active_listings", lambda v, c: num(v)),
        ("Listings with valid price", "priced_listings", lambda v, c: num(v)),
        ("Missing price share", "missing_price_share", lambda v, c: pct(v)),
        ("Median asking price / night", "median_price", lambda v, c: money(v, c)),
        ("Median price (winsorised)", "median_price_capped", lambda v, c: money(v, c)),
        ("Occupancy proxy (unavailable days)", "avg_occupancy_proxy", lambda v, c: pct(v)),
        ("Average listing rating", "avg_rating", lambda v, c: f"{v:.2f}" if pd.notna(v) else "n/a"),
        ("Average distance to city centre (km)", "avg_distance_to_center_km", lambda v, c: f"{v:.1f}" if pd.notna(v) else "n/a"),
        ("Median amenity count", "median_amenity_count", lambda v, c: f"{v:.0f}" if pd.notna(v) else "n/a"),
        ("Scored English reviews", "scored_reviews", lambda v, c: num(v)),
        ("Mean VADER compound sentiment", "avg_sentiment", lambda v, c: signed(v)),
        ("Share of negative reviews", "share_negative", lambda v, c: pct(v)),
    ]
    for label, field, fmt in rows:
        a, b = kv(field, fmt)
        L.append(f"| {label} | {a} | {b} |")
    L.append("")
    L.append("## 5. RQ1 - Market overview and pricing")
    L.append("")
    L.append("### 5.1 Price by room type")
    L.append("")
    L.append("| City | Room type | Listings (valid price) | Median price | Average (winsorised) | IQR (p25-p75) |")
    L.append("|---|---|---:|---:|---:|---:|")
    for city in CITIES:
        g = prt[prt["city"] == city].sort_values("median_price", ascending=False)
        for _, r in g.iterrows():
            L.append(f"| {CITY_LABELS[city]} | {r['room_type']} | {int(r['listing_count']):,} | {money(r['median_price'], city)} | {money(r['avg_price'], city)} | {money(r['p25_price'], city)} - {money(r['p75_price'], city)} |")
    L.append("")
    for city in CITIES:
        g = prt[prt["city"] == city].sort_values("median_price", ascending=False)
        if len(g) >= 2:
            L.append(f"- **{CITY_LABELS[city]}:** {g.iloc[0]['room_type']} has the highest median asking price ({money(g.iloc[0]['median_price'], city)}) and {g.iloc[-1]['room_type']} the lowest ({money(g.iloc[-1]['median_price'], city)}); the gap between highest and lowest room type is {money(g.iloc[0]['median_price'] - g.iloc[-1]['median_price'], city)} per night.")
    L.append("")
    L.append("### 5.2 Neighbourhood price extremes")
    L.append("")
    L.append(f"Only neighbourhoods with at least **{MIN_NB_PRICED} priced listings** are ranked, to avoid tiny-sample outliers (e.g., a neighbourhood with 1-2 priced listings). Median asking prices are shown; full counts are in `price_by_neighbourhood.csv` (`price_rank_eligible`).")
    L.append("")
    L.append("| City | Highest median-price neighbourhoods | Lowest median-price neighbourhoods |")
    L.append("|---|---|---|")
    for city in CITIES:
        g = pnb[
            (pnb["city"] == city)
            & pnb["median_price"].notna()
            & (pnb["priced_listing_count"] >= MIN_NB_PRICED)
        ].sort_values("median_price", ascending=False)
        top = "; ".join(f"{r['neighbourhood_cleansed']} ({money(r['median_price'], city)}, n={int(r['priced_listing_count']):,})" for _, r in g.head(5).iterrows())
        low = "; ".join(f"{r['neighbourhood_cleansed']} ({money(r['median_price'], city)}, n={int(r['priced_listing_count']):,})" for _, r in g.tail(5).iterrows())
        L.append(f"| {CITY_LABELS[city]} | {top} | {low} |")
    L.append("")
    L.append("The price distribution is strongly right-skewed (see Figure 1 and the dashboard histogram): most listings cluster at the lower/mid range while a long upper tail is flagged and capped at the per-city 99th percentile for modelling. Missing prices (~35% of listings) are excluded from all price measures and reported as a KPI caveat.")
    L.append("")
    L.append("## 6. RQ1 - Seasonality and demand (occupancy proxy)")
    L.append("")
    for city in CITIES:
        g_all = cmonth[(cmonth["city"] == city) & (cmonth["room_type"] == "All room types")].sort_values(["year", "month"])
        if g_all.empty:
            continue
        partial = g_all.loc[g_all["is_partial_month"].astype(bool), "period"].tolist() if "is_partial_month" in g_all.columns else []
        g = g_all[~g_all["is_partial_month"].astype(bool)] if "is_partial_month" in g_all.columns else g_all
        hi = g.sort_values("occupancy_proxy", ascending=False).iloc[0]
        lo = g.sort_values("occupancy_proxy", ascending=True).iloc[0]
        partial_txt = f" The first/last snapshot months ({', '.join(partial)}) are partial ({int(g_all[g_all['is_partial_month'].astype(bool)]['calendar_days'].sum()):,} listing-days combined) and excluded from the peak/low comparison." if partial else ""
        L.append(f"**{CITY_LABELS[city]}:** across complete months of the forward 365-day calendar snapshot, the occupancy proxy ranges from {pct(lo['occupancy_proxy'])} in {lo['period']} to {pct(hi['occupancy_proxy'])} in {hi['period']}.{partial_txt} Monthly averages by room type:")
        gg = cmonth[cmonth["city"] == city]
        piv = gg.groupby("room_type")["occupancy_proxy"].mean().sort_values(ascending=False)
        L.append("")
        for rt, v in piv.items():
            L.append(f"- {rt}: mean unavailable-day share {pct(v)}")
        L.append("")
    L.append("**Interpretation and caveat:** unavailable days combine confirmed bookings and host-blocking, so the metric is an occupancy proxy. The calendar file has no price column, so monthly price seasonality cannot be computed from this snapshot; price is a listing-snapshot measure. Occupancy seasonality is forward-looking (London 2026-09-18 to 2027-09-22; New York 2026-09-14 to 2027-09-14), while review seasonality below is historical; baseline snapshot months are partial.")
    L.append("")
    L.append("![Figure 1 - Occupancy proxy by month and room type](figures/week3/fig02_occupancy_by_month.png)")
    L.append("")
    L.append("## 7. RQ2 - Guest sentiment")
    L.append("")
    L.append("### 7.1 Sentiment distribution")
    L.append("")
    L.append("| City | Sentiment | Reviews | Share of scored | Mean compound |")
    L.append("|---|---|---:|---:|---:|")
    for city in CITIES:
        g = dist[dist["city"] == city]
        total = g["review_count"].sum() or 1
        order = ["positive", "neutral", "negative"]
        g = g.set_index("sentiment_label").reindex(order).reset_index()
        for _, r in g.iterrows():
            if pd.isna(r["review_count"]):
                continue
            L.append(f"| {CITY_LABELS[city]} | {r['sentiment_label']} | {int(r['review_count']):,} | {pct(r['review_count'] / total)} | {signed(r['avg_compound'])} |")
    L.append("")
    for city in CITIES:
        k = kd[city]
        g = monthly[monthly["city"] == city].sort_values(["review_year", "review_month"])
        if len(g):
            last = g.iloc[-1]
            peak = g.sort_values("review_count", ascending=False).iloc[0]
            hi_s = g.sort_values("avg_sentiment", ascending=False).iloc[0]
            lo_s = g.sort_values("avg_sentiment", ascending=True).iloc[0]
            L.append(f"- **{CITY_LABELS[city]}:** overall mean compound {signed(k['avg_sentiment'])}; negative share {pct(k['share_negative'])}. Highest-volume month is {peak['period']} ({int(peak['review_count']):,} reviews); sentiment is highest in {hi_s['period']} ({signed(hi_s['avg_sentiment'])}) and lowest in {lo_s['period']} ({signed(lo_s['avg_sentiment'])}). Latest month in data: {last['period']}.")
    L.append("")
    L.append("Public Airbnb reviews skew strongly positive (expected from self-selection and platform norms). Because the mean is compressed near the top of the VADER scale, the **share of negative reviews** is the more sensitive KPI for locating problems; it is used in the neighbourhood comparison and dashboard. Note that sentiment aggregates use the pipeline's high-recall English-candidate filter; a minority of Latin-script non-English reviews (mostly European languages) remain scored, which is a documented limitation. The stricter lexical filter is used for topics/terms where foreign words would visibly corrupt word rankings.")
    L.append("")
    L.append("### 7.2 Neighbourhood differences in negative sentiment")
    L.append("")
    L.append(f"| City | Neighbourhoods with highest negative share (min {MIN_NB_REVIEWS} reviews) | Neighbourhoods with lowest negative share |")
    L.append("|---|---|---|")
    for city in CITIES:
        g = nb_sent[(nb_sent["city"] == city) & (nb_sent["review_count"] >= MIN_NB_REVIEWS)].sort_values("share_negative", ascending=False)
        hi = "; ".join(f"{r['neighbourhood_cleansed']} ({pct(r['share_negative'])}, n={int(r['review_count']):,})" for _, r in g.head(5).iterrows())
        lo = "; ".join(f"{r['neighbourhood_cleansed']} ({pct(r['share_negative'])}, n={int(r['review_count']):,})" for _, r in g.tail(5).iterrows())
        L.append(f"| {CITY_LABELS[city]} | {hi} | {lo} |")
    L.append("")
    L.append("![Figure 2 - Sentiment distribution](figures/week3/fig03_sentiment_distribution.png)")
    L.append("")
    L.append("![Figure 3 - Negative review share by neighbourhood](figures/week3/fig05_negative_share_neighbourhoods.png)")
    L.append("")
    L.append("## 8. RQ3 - What guests talk about")
    L.append("")
    L.append("### 8.1 Complaint themes in negative reviews")
    L.append("")
    L.append("| Theme | London mention rate (negative) | New York mention rate (negative) |")
    L.append("|---|---:|---:|")
    neg = themes[themes["sentiment_label"] == "negative"]
    theme_order = neg.groupby("theme")["mention_rate"].mean().sort_values(ascending=False).index.tolist()
    for t in theme_order:
        vals = []
        for city in CITIES:
            r = neg[(neg["city"] == city) & (neg["theme"] == t)]
            vals.append(pct(r.iloc[0]["mention_rate"]) if len(r) else "n/a")
        L.append(f"| {t.replace('_', ' ')} | {vals[0]} | {vals[1]} |")
    L.append("")
    L.append("Theme rates are keyword-rule flags (a review can mention several themes), computed on the lexical-English filtered scored corpus. They show which aspects are most often discussed in negative reviews; they do not measure severity or prove causation.")
    L.append("")
    for city in CITIES:
        g = top_terms[(top_terms["city"] == city)]
        negt = g[g["sentiment_label"] == "negative"].sort_values("count", ascending=False).head(12)
        post = g[g["sentiment_label"] == "positive"].sort_values("count", ascending=False).head(12)
        L.append(f"**{CITY_LABELS[city]} - top negative terms (10% lexically English-filtered sample):** " + ", ".join(f"{r['word']} ({int(r['count']):,})" for _, r in negt.iterrows()) + ".")
        L.append("")
        L.append(f"**{CITY_LABELS[city]} - top positive terms (10% lexically English-filtered sample):** " + ", ".join(f"{r['word']} ({int(r['count']):,})" for _, r in post.iterrows()) + ".")
        L.append("")
    L.append("![Figure 4 - Complaint theme mention rates](figures/week3/fig07_complaint_themes.png)")
    L.append("")
    L.append("![Figure 5 - Words most associated with negative reviews](figures/week3/fig06_top_negative_terms.png)")
    L.append("")
    L.append("## 9. Data quality and validation")
    L.append("")
    lv = stats.get("language_validation", {})
    lex = lv.get("lexical_filter", {})
    L.append("### 9.1 Language heuristic validation")
    L.append("")
    L.append(f"On a {lv.get('sample_size', 0)}-review sample (reviews with length >= 20), the fast pipeline heuristic (length >= 10 and ASCII ratio >= 0.70) was compared with `langdetect`: precision **{lv.get('precision')}**, recall **{lv.get('recall')}**, accuracy **{lv.get('accuracy')}**; unclassifiable skipped: {lv.get('skipped_unclassifiable')}. Heuristic English share in sample: {lv.get('heuristic_english_share_in_sample')}; langdetect English share: {lv.get('langdetect_english_share_in_sample')}.")
    L.append("")
    if lex:
        L.append(f"Because the heuristic is a high-recall candidate filter that keeps Latin-script non-English text, text analytics (themes and top terms) use a stricter lexical filter (>=2 common English function words and >=10% English function-word share). On the same sample: precision **{lex.get('precision')}**, recall **{lex.get('recall')}**, accuracy **{lex.get('accuracy')}**; lexical English share: {lv.get('lexical_english_share_in_sample')}. This demonstrates the trade-off: high precision for word/theme analysis, while sentiment/rating aggregates retain higher recall and therefore some non-English noise.")
        L.append("")
    L.append("")
    L.append("### 9.2 Cleaning flags and known issues")
    L.append("")
    for city in CITIES:
        ql = qlookup(pj, city, "listings_clean")
        qr = qlookup(pj, city, "reviews_clean")
        qe = qlookup(pj, city, "reviews_enriched")
        L.append(f"- **{CITY_LABELS[city]}:** missing prices {num(ql.get('missing_price_count'))} ({pct((ql.get('missing_price_count') or 0) / (ql.get('row_count') or 1))}); price outliers flagged {num(ql.get('price_outlier_count'))} and capped at {money(ql.get('price_cap_p99'), city)}; bedrooms imputed {num(ql.get('bedrooms_imputed_count'))}; bathrooms imputed {num(ql.get('bathrooms_imputed_count'))}; unmatched neighbourhood names {num(ql.get('unmatched_neighbourhood_count'))}; invalid geo rows {num(ql.get('invalid_geo_count'))}; automated review messages flagged {num(qr.get('automated_message_count'))}; review-listing join match {pct((qe.get('match_rate_pct') or 0) / 100, 2)}.")
    L.append("")
    L.append("- **Calendar/price mismatch:** calendar snapshot has no price column and covers a forward 365-day horizon per city (London 2026-09-18 to 2027-09-22; New York 2026-09-14 to 2027-09-14); monthly occupancy and historical review sentiment are shown separately rather than pretending they are the same period.")
    L.append("- **Occupancy proxy:** unavailable days include host-blocked days, so it is not confirmed bookings. First/last snapshot months are partial and excluded from occupancy peak/low comparisons.")
    L.append("- **Tiny-sample neighbourhoods:** price rankings/maps require at least 20 priced listings; negative-sentiment rankings require at least 100 scored reviews.")
    L.append("- **Silver sentiment labels:** VADER scores are heuristic labels; the Week 4 gold hand-labelled set will measure real classifier performance.")
    L.append("- **Term sample:** top terms use a reproducible 10% sample (seed 42) after lexical English filtering; themes use the full lexical-English filtered corpus.")
    L.append("")
    L.append("## 10. Dashboard v1 and deliverables")
    L.append("")
    L.append("**Dashboard v1** (`reports/dashboard_v1.html`) is a self-contained interactive Plotly dashboard with city tabs (London / New York) and four pages matching the proposal:")
    L.append("")
    L.append("1. **Market overview** - KPI cards, median price by room type, neighbourhood median-price choropleth map, price distribution, top neighbourhoods.")
    L.append("2. **Seasonality & demand** - monthly occupancy proxy by room type and monthly calendar listing-days vs available listing-days.")
    L.append("3. **Guest sentiment** - sentiment distribution, sentiment trend and review volume over time, neighbourhood negative-review share.")
    L.append("4. **What guests talk about** - complaint theme mention rates in negative reviews, top negative terms, top positive terms.")
    L.append("")
    L.append("The dashboard embeds KPI definitions and limitations (missing prices, occupancy proxy, forward calendar horizon, silver labels, 10% term sample). Because Power BI/Tableau are not installed on the build laptop, the preview is HTML and the same numbers are exported to CSV for a power-user rebuild; `reports/dashboard_build_guide.md` gives field mappings, page layouts and visual specifications.")
    L.append("")
    L.append("**Exports in `reports/dashboard_exports/`:** `city_kpis.csv`, `price_by_roomtype.csv`, `price_distribution.csv`, `price_by_neighbourhood.csv`, `neighbourhood_summary.csv`, `neighbourhood_month_summary.csv`, `city_month_summary.csv`, `sentiment_distribution.csv`, `sentiment_by_month.csv`, `sentiment_by_neighbourhood.csv`, `top_terms.csv`, `themes_by_city_sentiment.csv`.")
    L.append("")
    L.append("![Figure 6 - Median price by room type](figures/week3/fig01_median_price_roomtype.png)")
    L.append("")
    L.append("## 11. Limitations, ethics and next steps")
    L.append("")
    L.append("- **Limitations:** missing listing prices; asking prices rather than realised revenue; occupancy proxy not confirmed bookings; forward-only calendar snapshot with partial first/last months; high-recall English heuristic (sentiment retains some non-English Latin-script noise; lexical filter for themes/terms); VADER silver labels; keyword theme rules may overlap and miss negation/context; local single-machine Spark execution; top-term sample.")
    L.append("- **Ethics:** only aggregate patterns are reported; no individual hosts or reviewers are identified; Inside Airbnb data is used under its Creative Commons licence and is not endorsed by Airbnb.")
    L.append("- **Week 4-5 plan:** hand-label a stratified gold sample of reviews into positive/neutral/negative (based on the verified EDA class distribution and including hard/negated examples), train TF-IDF + Logistic Regression / Naive Bayes / Linear SVM classifiers and evaluate macro F1 and per-class precision/recall; train price regression v1 (listing/calendar features) vs v2 (adding sentiment and theme features) with RMSE/MAE and residual checks; build the Streamlit prediction/dashboard app and final report.")
    L.append("")
    L.append("## 12. Conclusion")
    L.append("")
    L.append("Week 3 is complete: the ETL/cleaning/merging stage is finished, the three research questions have exploratory answers with transparent caveats, Dashboard v1 is built with four interactive pages for both cities, and all figures/tables are reproducible from `src/pipeline.py` followed by `src/eda.py`. The curated outputs and silver sentiment labels provide a solid foundation for the Week 4-5 modelling and final BI deliverables.")
    L.append("")
    L.append("## Appendix A - Reproduce this report")
    L.append("")
    L.append("```powershell")
    L.append("cd C:\\HTSA")
    L.append(".\\.venv\\Scripts\\Activate.ps1")
    L.append("$env:PYSPARK_PYTHON = \"C:\\HTSA\\.venv\\Scripts\\python.exe\"")
    L.append("$env:PYSPARK_DRIVER_PYTHON = \"C:\\HTSA\\.venv\\Scripts\\python.exe\"")
    L.append("$env:PYTHONIOENCODING = \"utf-8\"")
    L.append("python .\\src\\pipeline.py      # Week 2 + cleaned/curated data")
    L.append("python .\\src\\eda.py           # Week 3 exports, figures, dashboard, EDA report")
    L.append("python .\\src\\build_reports.py # rebuild this report + Week 2 submission markdown")
    L.append("python .\\src\\build_pdfs.py    # markdown -> HTML -> PDF")
    L.append("```")
    L.append("")
    L.append("## Appendix B - References")
    L.append("")
    L.append("- Inside Airbnb (2026). *Get the data* (London and New York snapshots). https://insideairbnb.com/get-the-data/")
    L.append("- Hutto, C. J. and Gilbert, E. (2014). VADER: A Parsimonious Rule-based Model for Sentiment Analysis of Social Media Text. *Proceedings of ICWSM 2014*.")
    L.append("- Group F (2026). *Big Data Analytics & Business Intelligence Mini-Project Proposal* (course documents in `Doc/`).")
    L.append("- Spark documentation: Apache Spark 4.2.1; Python libraries pinned in `requirements.txt`.")
    L.append("")
    out_path = REPORTS_DIR / "Week3_BI_Report_Draft.md"
    out_path.write_text("\n".join(L), encoding="utf-8")
    return out_path


def main():
    p2 = build_week2_report()
    p3 = build_week3_report()
    print(f"Wrote {p2}")
    print(f"Wrote {p3}")


if __name__ == "__main__":
    main()
