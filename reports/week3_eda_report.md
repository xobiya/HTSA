# Week 3 - Exploratory BI Report (EDA + Dashboard v1)

**Project:** Group F - Hospitality & Tourism Sentiment Analysis (Inside Airbnb, London & New York)
**Course:** Big Data Analytics & Business Intelligence (G5SE A, Section A)
**Deliverable:** Week 3 - Exploratory BI Report + Dashboard v1

## 1. What was completed this week

- Completed the ETL/cleaning/merging stage: listings, calendar and reviews are cleaned, joined and stored as Parquet in `data/processed/`.
- Added VADER sentiment scoring for English, non-automated reviews and built the curated listing master and neighbourhood-month tables.
- Completed exploratory data analysis (EDA) for research questions 1-3 and exported dashboard-ready CSV files to `reports/dashboard_exports/`.
- Built interactive Dashboard v1 (`reports/dashboard_v1.html`) with four pages (Market overview, Seasonality & demand, Guest sentiment, What guests talk about) and city/page tabs.
- Produced static figures in `reports/figures/week3/` and this report.

## 2. Dataset & pipeline summary

- **london / listings_clean**: 91,954 rows written
- **london / calendar_clean**: 33,563,890 rows written
- **london / reviews_clean**: 2,313,388 rows written
- **london / reviews_enriched**: 2,313,388 rows written
- **new_york / listings_clean**: 29,918 rows written
- **new_york / calendar_clean**: 10,920,077 rows written
- **new_york / reviews_clean**: 999,097 rows written
- **new_york / reviews_enriched**: 999,097 rows written
- **listing_master**: 121,872 rows
- **listing_review_summary**: 92,863 rows
- **calendar_availability_summary**: 121,872 rows
- **neighbourhood_month_summary**: 8,164 rows
- **neighbourhood_summary**: 628 rows

## 3. KPI snapshot

| City | Listings | Active | Priced listings | Missing price | Median price | Occupancy proxy | Avg rating | Scored English reviews | Avg sentiment (compound) | Share negative |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| London | 91,954 | 63,989 | 59,881 | 34.9% | £175 | 57.7% | 4.69 | 2,229,242 | +0.69 | 5.7% |
| New York | 29,918 | 22,909 | 19,396 | 35.2% | $182 | 48.2% | 4.73 | 973,070 | +0.73 | 4.4% |

## 4. Data quality & preprocessing findings

### 4.1 Language-detection heuristic validation

The pipeline uses a fast heuristic (`comment_length >= 10` and ASCII ratio `>= 0.70`). On a 2000-review sample (reviews with length >= 20), `langdetect` was used as a reference:

- Precision (heuristic English vs langdetect English): **0.8878**; Recall: **1.0**; Accuracy: **0.889** (skipped unclassifiable: 0).
- Heuristic English share in sample: 0.9895; langdetect English share: 0.8785.
- Stricter lexical English filter used for themes/top terms (>=2 common English function words and >=10% English function-word share): Precision **0.9957**, Recall **0.9203**, Accuracy **0.9265**; lexical English share in sample: 0.812.
- Interpretation: the pipeline heuristic is a high-recall English-*candidate* filter, but it keeps some Latin-script non-English reviews (mostly European languages present in London/New York). Sentiment aggregates include those scored candidates; text/theme/term analytics apply the stricter lexical filter below.

### 4.2 Other data-quality findings

- **Missing prices:** ~35% of listings have an empty price in both cities. These listings are kept for review/occupancy analysis but excluded from all price KPIs and models; the exclusion share is reported.
- **Calendar price:** the calendar snapshot has no price column (only availability, min/max nights), so all price analysis uses `listings.price` (asking price). Calendar dates cover a forward 365-day horizon per city (London 2026-09-18 to 2027-09-22; New York 2026-09-14 to 2027-09-14 in this snapshot) while reviews are historical, so monthly occupancy (forward window) and monthly review sentiment (history) are visualised separately on the dashboard.
- **Occupancy proxy:** unavailable days / calendar days is an occupancy proxy only; unavailable days include host-blocked days.
- **Automated messages:** pattern rules flag automated platform messages; these are excluded from sentiment and BI aggregates (see pipeline quality report).
- **Outliers:** valid prices above the per-city 99th percentile are flagged and winsorised into `price_capped`; raw `price` is retained.
- **Missing values:** bedrooms/bathrooms are imputed by the median for the same room type and capacity (flags record imputation); review scores are left null for unreviewed listings.
- **Neighbourhood names:** standardised against the city GeoJSON and checked with `neighbourhood_in_geojson`.
- **Reproducibility:** pipeline is deterministic (no run timestamps inside output rows); a second run gives identical logical output.

## 5. Findings - Research Question 1 (price and occupancy)

**London:** highest median asking price is Entire home/apt (£227/night); lowest is Shared room (£36/night).
Highest neighbourhood median price (min 20 priced listings): **Westminster** (£282/night; 7,950 priced listings).
Among complete calendar months, occupancy proxy peaks in **2027-07** at **63.8%** unavailable days and is lowest in **2027-02** at **50.0%**. First/last snapshot months (2026-09, 2027-09) are partial and excluded from peak/low comparisons; unavailable days include host-blocked days.

**New York:** highest median asking price is Hotel room ($646/night); lowest is Shared room ($91/night).
Highest neighbourhood median price (min 20 priced listings): **Tribeca** ($613/night; 72 priced listings).
Among complete calendar months, occupancy proxy peaks in **2026-10** at **60.7%** unavailable days and is lowest in **2027-02** at **38.9%**. First/last snapshot months (2026-09, 2027-09) are partial and excluded from peak/low comparisons; unavailable days include host-blocked days.

## 6. Findings - Research Question 2 (sentiment over time and place)

**London:** 2,229,242 scored English reviews; mean compound sentiment +0.69; share negative 5.7%.
Highest negative-review share: **Tower Hamlets** (7.3%, 164,429 reviews).
Latest review month in data: 2026-09 with mean compound sentiment +0.66.

**New York:** 973,070 scored English reviews; mean compound sentiment +0.73; share negative 4.4%.
Highest negative-review share: **Port Morris** (12.5%, 522 reviews).
Latest review month in data: 2026-09 with mean compound sentiment +0.71.

## 7. Findings - Research Question 3 (topics guests praise and complain about)

**London - negative-review themes (lexical-English filter):** Comfort and amenities (62.9%); Cleanliness (41.7%); Location (38.1%); Host and communication (36.1%); Check in (33.6%).
**London - top negative terms (10% English-filtered sample):** location, bathroom, check, clean, dirty, shower, door, kitchen, property, water.
**London - top positive terms (10% English-filtered sample):** location, london, clean, recommend, comfortable, lovely, everything, easy, home, close.

**New York - negative-review themes (lexical-English filter):** Comfort and amenities (55.0%); Cleanliness (36.4%); Location (33.5%); Host and communication (31.8%); Check in (30.1%).
**New York - top negative terms (10% English-filtered sample):** bathroom, hotel, location, clean, check, dirty, door, like, kitchen, floor.
**New York - top positive terms (10% English-filtered sample):** clean, location, comfortable, recommend, everything, subway, easy, definitely, close, home.

## 8. Dashboard v1 & figures

- Interactive HTML dashboard: `reports/dashboard_v1.html` (tabs: city, page; Plotly interactive charts).
- Dashboard exports (CSV for Power BI/Tableau): `reports/dashboard_exports/`.
- Build guide for Power BI / Tableau: `reports/dashboard_build_guide.md`.
- Static figures:
  - `reports/figures/week3/fig01_median_price_roomtype.png`
  - `reports/figures/week3/fig02_occupancy_by_month.png`
  - `reports/figures/week3/fig03_sentiment_distribution.png`
  - `reports/figures/week3/fig04_sentiment_and_volume_by_month.png`
  - `reports/figures/week3/fig05_negative_share_neighbourhoods.png`
  - `reports/figures/week3/fig06_top_negative_terms.png`
  - `reports/figures/week3/fig07_complaint_themes.png`
  - `reports/figures/week3/fig08_price_distribution.png`

## 9. Limitations & next steps (Week 4-5)

- Sentiment uses VADER silver labels because review data has no per-review star rating; the gold hand-labelled set in Week 4 will measure true classifier performance.
- Language filter: the pipeline's ASCII-ratio heuristic is high-recall but not a true language classifier (see section 4.1); sentiment averages/trends therefore include some Latin-script non-English reviews. Text/theme/term analytics use the stricter lexical English filter.
- Tiny-sample bias: neighbourhood price rankings/maps require at least 20 priced listings; interpretation is descriptive, not causal.
- Partial months: the first and last calendar snapshot months are partial and excluded from occupancy peak/low comparisons.
- Occupancy is an availability proxy, not bookings; prices are asking prices, not realised revenue.
- Next: hand-label stratified gold sample, train TF-IDF classifiers (Logistic Regression / Naive Bayes / Linear SVM), train price regression (v1 vs v2 with sentiment features), evaluate with macro F1 and RMSE/MAE.
