# Week 3 Draft BI Report - Exploratory Analysis & Dashboard v1

**Project:** Group F - Hospitality & Tourism Sentiment Analysis (Inside Airbnb: London & New York)  
**Course:** Big Data Analytics & Business Intelligence (G5SE A, Section A, 2019 E.C.)  
**Deliverable:** Week 3 - Exploratory BI Report + Dashboard v1 / Draft Report  
**Data snapshots:** Inside Airbnb London (last scraped 2026-09-19) and New York (last scraped 2026-09-14)  
**Analysis generated:** 2026-12-21

## 1. Executive summary

This report answers the three research questions using the completed Week 2 ETL outputs and the Week 3 exploratory BI analysis. Dashboard v1 is delivered as an interactive HTML dashboard (`reports/dashboard_v1.html`) with the same data exported as CSVs for Power BI/Tableau (`reports/dashboard_exports/`, rebuild guide in `reports/dashboard_build_guide.md`).

**Headline findings**

- **London:** 91,954 listings (63,989 active; 34.9% missing price); highest median asking price is Entire home/apt (£227/night); highest neighbourhood median is Westminster (£282/night; min 20 priced listings); occupancy proxy peaks among complete months in 2027-07 (63.8% unavailable days); the top negative-review theme is Comfort and amenities (62.9% of lexical-English negative reviews); mean sentiment +0.69 with 5.7% negative reviews across 2,229,242 scored English reviews.
- **New York:** 29,918 listings (22,909 active; 35.2% missing price); highest median asking price is Hotel room ($646/night); highest neighbourhood median is Tribeca ($613/night; min 20 priced listings); occupancy proxy peaks among complete months in 2026-10 (60.7% unavailable days); the top negative-review theme is Comfort and amenities (55.0% of lexical-English negative reviews); mean sentiment +0.73 with 4.4% negative reviews across 973,070 scored English reviews.

**Data caveats (also shown in the dashboard):** ~35% of listings have no price; the calendar snapshot has no price column and covers a forward 365-day window per city (first/last months are partial and excluded from occupancy peak/low comparisons); unavailable calendar days are an occupancy proxy, not confirmed bookings; VADER scores are silver labels because reviews have no per-review star ratings; neighbourhood price rankings require at least 20 priced listings; theme rates and top-term analysis use a stricter lexical English filter (top terms also use a reproducible 10% sample).

## 2. Background and research questions

| RQ | Question | Week 3 evidence |
|---|---|---|
| RQ1 | How do nightly prices and availability/occupancy patterns differ by room type, neighbourhood and season? | Market overview KPIs, price by room type/neighbourhood, price distribution, monthly occupancy proxy |
| RQ2 | What is the sentiment of guest reviews and how does it vary over time and across neighbourhoods? | Sentiment distribution, monthly sentiment trend, neighbourhood negative share |
| RQ3 | What do guests praise and complain about most? | Negative-review theme rates and top terms (positive and negative) |

## 3. Data and methodology

### 3.1 Data sources and the completed ETL pipeline

The pipeline (`python src/pipeline.py`) produced cleaned Parquet tables for both cities, documented in `docs/schema.md`. Raw and cleaned counts from the verified run:

| Dataset | London | New York |
|---|---:|---:|
| listings (raw) | 91,954 | 29,918 |
| listings_clean | 91,954 | 29,918 |
| calendar (raw) | 33,563,890 | 10,920,077 |
| calendar_clean | 33,563,890 | 10,920,077 |
| reviews (raw) | 2,323,969 | 999,099 |
| reviews_clean | 2,313,388 | 999,097 |
| reviews_enriched (scored + listing attrs) | 2,313,388 | 999,097 |

Additional curated tables: `listing_master`, `listing_review_summary`, `calendar_availability_summary`, `neighbourhood_summary`, `neighbourhood_month_summary`.

### 3.2 KPI definitions

| KPI | Definition |
|---|---|
| Median nightly price | Median `price` over listings with `price_is_valid = TRUE` (local currency; asking price, not realised revenue) |
| Occupancy proxy | `SUM(unavailable_days) / SUM(calendar_days)` from the calendar snapshot (unavailable includes host-blocked days; not confirmed bookings) |
| Review volume | Count of scored English non-automated reviews |
| Mean sentiment | Mean VADER compound score (-1 to +1) of scored English reviews |
| Share of negative reviews | Negative scored English reviews / all scored English reviews (VADER threshold <= -0.05) |
| Rating | Mean listing-level `review_scores_rating` from listings |
| Theme mention rate | Share of lexical-English reviews in a sentiment class whose text matches the theme keyword rule (see section 9.1 for language-filter validation) |

### 3.3 Methods

- Cleaning/flags as described in Week 2: price validity, per-city 99th-percentile price cap, imputation flags, GeoJSON neighbourhood standardisation, English-candidate heuristic, automated-message flag, VADER silver labels.
- EDA code (`src/eda.py`) uses Spark for review-corpus aggregations (sentiment distribution, monthly trends, neighbourhood sentiment, theme mention rates, 10% term-frequency sample) and pandas for small curated tables. Theme and top-term text analytics use a stricter lexical English filter (at least two common English function words and at least 10% English function-word share) because the pipeline's ASCII-ratio heuristic is only an English-candidate filter.
- Dashboard v1 uses Plotly interactive charts in a self-contained HTML file with city and page tabs, plus static figures in `reports/figures/week3/` for written reports.

## 4. KPI snapshot

| KPI | London | New York |
|---|---:|---:|
| Total listings | 91,954 | 29,918 |
| Active listings (open days in calendar) | 63,989 | 22,909 |
| Listings with valid price | 59,881 | 19,396 |
| Missing price share | 34.9% | 35.2% |
| Median asking price / night | £175 | $182 |
| Median price (winsorised) | £175 | $182 |
| Occupancy proxy (unavailable days) | 57.7% | 48.2% |
| Average listing rating | 4.69 | 4.73 |
| Average distance to city centre (km) | 7.5 | 8.1 |
| Median amenity count | 29 | 28 |
| Scored English reviews | 2,229,242 | 973,070 |
| Mean VADER compound sentiment | +0.69 | +0.73 |
| Share of negative reviews | 5.7% | 4.4% |

## 5. RQ1 - Market overview and pricing

### 5.1 Price by room type

| City | Room type | Listings (valid price) | Median price | Average (winsorised) | IQR (p25-p75) |
|---|---|---:|---:|---:|---:|
| London | Entire home/apt | 40,502 | £227 | £287 | £160 - £336 |
| London | Hotel room | 134 | £188 | £260 | £99 - £340 |
| London | Private room | 19,080 | £80 | £106 | £60 - £112 |
| London | Shared room | 165 | £36 | £67 | £23 - £70 |
| New York | Hotel room | 426 | $646 | $797 | $450 - $1,021 |
| New York | Entire home/apt | 10,108 | $218 | $317 | $150 - $362 |
| New York | Private room | 8,707 | $115 | $227 | $69 - $256 |
| New York | Shared room | 155 | $91 | $173 | $44 - $219 |

- **London:** Entire home/apt has the highest median asking price (£227) and Shared room the lowest (£36); the gap between highest and lowest room type is £191 per night.
- **New York:** Hotel room has the highest median asking price ($646) and Shared room the lowest ($91); the gap between highest and lowest room type is $555 per night.

### 5.2 Neighbourhood price extremes

Only neighbourhoods with at least **20 priced listings** are ranked, to avoid tiny-sample outliers (e.g., a neighbourhood with 1-2 priced listings). Median asking prices are shown; full counts are in `price_by_neighbourhood.csv` (`price_rank_eligible`).

| City | Highest median-price neighbourhoods | Lowest median-price neighbourhoods |
|---|---|---|
| London | Westminster (£282, n=7,950); City of London (£278, n=502); Kensington and Chelsea (£273, n=4,651); Camden (£208, n=4,292); Wandsworth (£185, n=2,693) | Redbridge (£99, n=773); Hillingdon (£99, n=753); Croydon (£99, n=1,232); Bexley (£99, n=491); Sutton (£83, n=393) |
| New York | Tribeca ($613, n=72); Financial District ($581, n=327); SoHo ($567, n=142); Theater District ($539, n=273); Flatiron District ($509, n=52) | Morris Park ($67, n=27); Jamaica Estates ($66, n=27); Mount Hope ($64, n=34); Fordham ($63, n=36); Inwood ($61, n=65) |

The price distribution is strongly right-skewed (see Figure 1 and the dashboard histogram): most listings cluster at the lower/mid range while a long upper tail is flagged and capped at the per-city 99th percentile for modelling. Missing prices (~35% of listings) are excluded from all price measures and reported as a KPI caveat.

## 6. RQ1 - Seasonality and demand (occupancy proxy)

**London:** across complete months of the forward 365-day calendar snapshot, the occupancy proxy ranges from 50.0% in 2027-02 to 63.8% in 2027-07. The first/last snapshot months (2026-09, 2027-09) are partial (2,759,300 listing-days combined) and excluded from the peak/low comparison. Monthly averages by room type:

- Private room: mean unavailable-day share 60.2%
- All room types: mean unavailable-day share 58.6%
- Entire home/apt: mean unavailable-day share 58.0%
- Shared room: mean unavailable-day share 40.4%
- Hotel room: mean unavailable-day share 26.6%

**New York:** across complete months of the forward 365-day calendar snapshot, the occupancy proxy ranges from 38.9% in 2027-02 to 60.7% in 2026-10. The first/last snapshot months (2026-09, 2027-09) are partial (897,547 listing-days combined) and excluded from the peak/low comparison. Monthly averages by room type:

- Entire home/apt: mean unavailable-day share 49.8%
- Private room: mean unavailable-day share 49.6%
- All room types: mean unavailable-day share 49.3%
- Shared room: mean unavailable-day share 36.5%
- Hotel room: mean unavailable-day share 25.3%

**Interpretation and caveat:** unavailable days combine confirmed bookings and host-blocking, so the metric is an occupancy proxy. The calendar file has no price column, so monthly price seasonality cannot be computed from this snapshot; price is a listing-snapshot measure. Occupancy seasonality is forward-looking (London 2026-09-18 to 2027-09-22; New York 2026-09-14 to 2027-09-14), while review seasonality below is historical; baseline snapshot months are partial.

![Figure 1 - Occupancy proxy by month and room type](figures/week3/fig02_occupancy_by_month.png)

## 7. RQ2 - Guest sentiment

### 7.1 Sentiment distribution

| City | Sentiment | Reviews | Share of scored | Mean compound |
|---|---|---:|---:|---:|
| London | positive | 1,905,158 | 85.5% | +0.85 |
| London | neutral | 196,402 | 8.8% | +0.00 |
| London | negative | 127,682 | 5.7% | -0.58 |
| New York | positive | 868,820 | 89.3% | +0.84 |
| New York | neutral | 61,596 | 6.3% | +0.00 |
| New York | negative | 42,654 | 4.4% | -0.56 |

- **London:** overall mean compound +0.69; negative share 5.7%. Highest-volume month is 2026-07 (71,176 reviews); sentiment is highest in 2010-08 (+0.99) and lowest in 2026-04 (+0.58). Latest month in data: 2026-09.
- **New York:** overall mean compound +0.73; negative share 4.4%. Highest-volume month is 2023-05 (16,432 reviews); sentiment is highest in 2009-08 (+0.97) and lowest in 2023-10 (+0.64). Latest month in data: 2026-09.

Public Airbnb reviews skew strongly positive (expected from self-selection and platform norms). Because the mean is compressed near the top of the VADER scale, the **share of negative reviews** is the more sensitive KPI for locating problems; it is used in the neighbourhood comparison and dashboard. Note that sentiment aggregates use the pipeline's high-recall English-candidate filter; a minority of Latin-script non-English reviews (mostly European languages) remain scored, which is a documented limitation. The stricter lexical filter is used for topics/terms where foreign words would visibly corrupt word rankings.

### 7.2 Neighbourhood differences in negative sentiment

| City | Neighbourhoods with highest negative share (min 100 reviews) | Neighbourhoods with lowest negative share |
|---|---|---|
| London | Tower Hamlets (7.3%, n=164,429); Southwark (7.2%, n=146,611); Camden (6.8%, n=192,415); Westminster (6.5%, n=312,637); City of London (6.5%, n=20,933) | Merton (3.5%, n=25,294); Hounslow (3.3%, n=31,594); Havering (3.0%, n=5,983); Kingston upon Thames (2.5%, n=15,723); Richmond upon Thames (2.1%, n=38,957) |
| New York | Port Morris (12.5%, n=522); Clifton (8.8%, n=894); Theater District (8.2%, n=11,939); Hunts Point (8.0%, n=398); Dyker Heights (7.3%, n=232) | Riverdale (0.7%, n=273); Tottenville (0.7%, n=278); Graniteville (0.6%, n=180); Fieldston (0.5%, n=222); Gerritsen Beach (0.0%, n=156) |

![Figure 2 - Sentiment distribution](figures/week3/fig03_sentiment_distribution.png)

![Figure 3 - Negative review share by neighbourhood](figures/week3/fig05_negative_share_neighbourhoods.png)

## 8. RQ3 - What guests talk about

### 8.1 Complaint themes in negative reviews

| Theme | London mention rate (negative) | New York mention rate (negative) |
|---|---:|---:|
| Comfort and amenities | 62.9% | 55.0% |
| Cleanliness | 41.7% | 36.4% |
| Location | 38.1% | 33.5% |
| Host and communication | 36.1% | 31.8% |
| Check in | 33.6% | 30.1% |
| Accuracy and listing | 21.9% | 20.2% |
| Transport and access | 19.9% | 20.0% |
| Safety and issues | 20.5% | 17.5% |
| Noise | 19.6% | 17.7% |
| Value and price | 16.8% | 18.7% |

Theme rates are keyword-rule flags (a review can mention several themes), computed on the lexical-English filtered scored corpus. They show which aspects are most often discussed in negative reviews; they do not measure severity or prove causation.

**London - top negative terms (10% lexically English-filtered sample):** location (778), bathroom (686), check (633), clean (566), dirty (548), shower (540), door (533), kitchen (504), property (477), water (455), broken (427), experience (406).

**London - top positive terms (10% lexically English-filtered sample):** location (58,528), london (51,219), clean (50,638), recommend (35,123), comfortable (32,909), lovely (32,306), everything (30,988), easy (29,598), home (24,562), close (24,237), helpful (23,533), definitely (23,454).

**New York - top negative terms (10% lexically English-filtered sample):** bathroom (329), hotel (306), location (281), clean (251), check (247), dirty (238), door (234), like (198), kitchen (192), floor (179), small (178), experience (173).

**New York - top positive terms (10% lexically English-filtered sample):** clean (25,461), location (23,555), comfortable (15,088), recommend (14,685), everything (13,867), subway (12,940), easy (12,853), definitely (12,684), close (11,713), home (10,746), space (9,657), super (9,124).

![Figure 4 - Complaint theme mention rates](figures/week3/fig07_complaint_themes.png)

![Figure 5 - Words most associated with negative reviews](figures/week3/fig06_top_negative_terms.png)

## 9. Data quality and validation

### 9.1 Language heuristic validation

On a 2000-review sample (reviews with length >= 20), the fast pipeline heuristic (length >= 10 and ASCII ratio >= 0.70) was compared with `langdetect`: precision **0.8878**, recall **1.0**, accuracy **0.889**; unclassifiable skipped: 0. Heuristic English share in sample: 0.9895; langdetect English share: 0.8785.

Because the heuristic is a high-recall candidate filter that keeps Latin-script non-English text, text analytics (themes and top terms) use a stricter lexical filter (>=2 common English function words and >=10% English function-word share). On the same sample: precision **0.9957**, recall **0.9203**, accuracy **0.9265**; lexical English share: 0.812. This demonstrates the trade-off: high precision for word/theme analysis, while sentiment/rating aggregates retain higher recall and therefore some non-English noise.


### 9.2 Cleaning flags and known issues

- **London:** missing prices 32,049 (34.9%); price outliers flagged 637 and capped at £1,200; bedrooms imputed 45; bathrooms imputed 789; unmatched neighbourhood names 0; invalid geo rows 0; automated review messages flagged 262; review-listing join match 100.00%.
- **New York:** missing prices 10,512 (35.1%); price outliers flagged 212 and capped at $1,849; bedrooms imputed 39; bathrooms imputed 327; unmatched neighbourhood names 0; invalid geo rows 0; automated review messages flagged 86; review-listing join match 100.00%.

- **Calendar/price mismatch:** calendar snapshot has no price column and covers a forward 365-day horizon per city (London 2026-09-18 to 2027-09-22; New York 2026-09-14 to 2027-09-14); monthly occupancy and historical review sentiment are shown separately rather than pretending they are the same period.
- **Occupancy proxy:** unavailable days include host-blocked days, so it is not confirmed bookings. First/last snapshot months are partial and excluded from occupancy peak/low comparisons.
- **Tiny-sample neighbourhoods:** price rankings/maps require at least 20 priced listings; negative-sentiment rankings require at least 100 scored reviews.
- **Silver sentiment labels:** VADER scores are heuristic labels; the Week 4 gold hand-labelled set will measure real classifier performance.
- **Term sample:** top terms use a reproducible 10% sample (seed 42) after lexical English filtering; themes use the full lexical-English filtered corpus.

## 10. Dashboard v1 and deliverables

**Dashboard v1** (`reports/dashboard_v1.html`) is a self-contained interactive Plotly dashboard with city tabs (London / New York) and four pages matching the proposal:

1. **Market overview** - KPI cards, median price by room type, neighbourhood median-price choropleth map, price distribution, top neighbourhoods.
2. **Seasonality & demand** - monthly occupancy proxy by room type and monthly calendar listing-days vs available listing-days.
3. **Guest sentiment** - sentiment distribution, sentiment trend and review volume over time, neighbourhood negative-review share.
4. **What guests talk about** - complaint theme mention rates in negative reviews, top negative terms, top positive terms.

The dashboard embeds KPI definitions and limitations (missing prices, occupancy proxy, forward calendar horizon, silver labels, 10% term sample). Because Power BI/Tableau are not installed on the build laptop, the preview is HTML and the same numbers are exported to CSV for a power-user rebuild; `reports/dashboard_build_guide.md` gives field mappings, page layouts and visual specifications.

**Exports in `reports/dashboard_exports/`:** `city_kpis.csv`, `price_by_roomtype.csv`, `price_distribution.csv`, `price_by_neighbourhood.csv`, `neighbourhood_summary.csv`, `neighbourhood_month_summary.csv`, `city_month_summary.csv`, `sentiment_distribution.csv`, `sentiment_by_month.csv`, `sentiment_by_neighbourhood.csv`, `top_terms.csv`, `themes_by_city_sentiment.csv`.

![Figure 6 - Median price by room type](figures/week3/fig01_median_price_roomtype.png)

## 11. Limitations, ethics and next steps

- **Limitations:** missing listing prices; asking prices rather than realised revenue; occupancy proxy not confirmed bookings; forward-only calendar snapshot with partial first/last months; high-recall English heuristic (sentiment retains some non-English Latin-script noise; lexical filter for themes/terms); VADER silver labels; keyword theme rules may overlap and miss negation/context; local single-machine Spark execution; top-term sample.
- **Ethics:** only aggregate patterns are reported; no individual hosts or reviewers are identified; Inside Airbnb data is used under its Creative Commons licence and is not endorsed by Airbnb.
- **Week 4-5 plan:** hand-label a stratified gold sample of reviews into positive/neutral/negative (based on the verified EDA class distribution and including hard/negated examples), train TF-IDF + Logistic Regression / Naive Bayes / Linear SVM classifiers and evaluate macro F1 and per-class precision/recall; train price regression v1 (listing/calendar features) vs v2 (adding sentiment and theme features) with RMSE/MAE and residual checks; build the Streamlit prediction/dashboard app and final report.

## 12. Conclusion

Week 3 is complete: the ETL/cleaning/merging stage is finished, the three research questions have exploratory answers with transparent caveats, Dashboard v1 is built with four interactive pages for both cities, and all figures/tables are reproducible from `src/pipeline.py` followed by `src/eda.py`. The curated outputs and silver sentiment labels provide a solid foundation for the Week 4-5 modelling and final BI deliverables.

## Appendix A - Reproduce this report

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"
python .\src\pipeline.py      # Week 2 + cleaned/curated data
python .\src\eda.py           # Week 3 exports, figures, dashboard, EDA report
python .\src\build_reports.py # rebuild this report + Week 2 submission markdown
python .\src\build_pdfs.py    # markdown -> HTML -> PDF
```

## Appendix B - References

- Inside Airbnb (2026). *Get the data* (London and New York snapshots). https://insideairbnb.com/get-the-data/
- Hutto, C. J. and Gilbert, E. (2014). VADER: A Parsimonious Rule-based Model for Sentiment Analysis of Social Media Text. *Proceedings of ICWSM 2014*.
- Group F (2026). *Big Data Analytics & Business Intelligence Mini-Project Proposal* (course documents in `Doc/`).
- Spark documentation: Apache Spark 4.2.1; Python libraries pinned in `requirements.txt`.
