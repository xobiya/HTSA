# Dashboard Build Guide (Power BI / Tableau)

Dashboard v1 is delivered as an interactive HTML preview (`reports/dashboard_v1.html`)
because Power BI/Tableau are not installed on the build laptop. Every number and chart in
the preview is backed by the CSV extracts in `reports/dashboard_exports/`, so the same
dashboard can be recreated in Power BI Desktop or Tableau Public in about 30 minutes.

## 1. Data sources (CSV exports)

Run the analysis to regenerate them:

```powershell
.\.venv\Scripts\python.exe .\src\eda.py
```

| File | Grain | Main fields |
|---|---|---|
| `city_kpis.csv` | city | total/active/priced listings, `median_price`, `avg_occupancy_proxy`, `avg_rating`, `scored_reviews`, `avg_sentiment`, `share_negative` |
| `price_by_roomtype.csv` | city x room_type | `median_price`, `avg_price`, `p25_price`, `p75_price`, `listing_count` |
| `price_distribution.csv` | city x room_type x price bin | `price_bin`, `listing_count`, `bin_order` |
| `price_by_neighbourhood.csv` | city x neighbourhood | `listing_count`, `priced_listing_count`, `price_rank_eligible`, `median_price`, `avg_occupancy_proxy`, `avg_latitude`, `avg_longitude`, `avg_sentiment`, `share_negative` |
| `neighbourhood_summary.csv` | city x neighbourhood x room_type | curated BI summary |
| `neighbourhood_month_summary.csv` | city x neighbourhood x room_type x year-month | occupancy and sentiment |
| `city_month_summary.csv` | city x room_type x year-month | monthly `occupancy_proxy`, `is_partial_month`, review volume, `share_negative`, `avg_sentiment` |
| `sentiment_distribution.csv` | city x sentiment_label | `review_count`, `avg_compound` |
| `sentiment_by_month.csv` | city x review month | volume, `avg_sentiment`, `share_negative` |
| `sentiment_by_neighbourhood.csv` | city x neighbourhood | `review_count`, `avg_sentiment`, `share_negative` |
| `themes_by_city_sentiment.csv` | city x sentiment_label x theme | `review_count` (lexical-English reviews), `mentions`, `mention_rate` |
| `top_terms.csv` | city x sentiment_label x word | `count` (10% reproducible sample, lexically English-filtered) |

For a proper Power BI model, import the CSVs, then create relationships on
`city` and `neighbourhood_cleansed` (and `room_type` where present). A date table can be
built from `year` + `month` in `city_month_summary.csv`.

## 2. Page layout (matches Dashboard v1)

Top-level filters (applied to every page):
- **City** slicer (`city` / `city_label`: London, New York)
- **Room type** slicer (page 1 and 2)
- KPI definitions shown in a notes box / tooltip (see below).

### Page 1 - Market overview (RQ1)
- KPI cards: total listings, active listings, median asking price, occupancy proxy,
  average rating, scored reviews / mean sentiment.
- **Bar chart**: median price by room type (`price_by_roomtype.csv`), sorted descending;
  data labels in local currency (GBP for London, USD for New York).
- **Map / choropleth**: `price_by_neighbourhood.csv` joined to the GeoJSON boundary file
  (`data/raw/<city>/neighbourhoods.geojson`, field `properties.neighbourhood`), coloured by
  `median_price`, filtered to `price_rank_eligible = TRUE` (`priced_listing_count >= 20`).
  In Power BI use the shape map visual; in Tableau use a polygon map from the
  GeoJSON.
- **Histogram**: `price_distribution.csv` (`price_bin`, `listing_count`) stacked by room type.
- **Top 15 neighbourhoods** by `median_price` (bar chart), filtered to `priced_listing_count >= 20`.

### Page 2 - Seasonality and demand (RQ1)
- **Line chart**: monthly `occupancy_proxy` by `room_type` from `city_month_summary.csv`
  (include the `All room types` series as a bold line).
- **Grouped bars**: monthly listing-days vs available listing-days from the same file.
- Note: the first and last snapshot months (`is_partial_month = TRUE`) are partial and should be
  excluded from peak/low comparisons or shown with a clear partial-month marker.
- Note: the calendar snapshot has no price column, so price is a listing-snapshot measure. Calendar
  dates cover the forward 365-day horizon (London 2026-09-18 to 2027-09-22; New York 2026-09-14 to
  2027-09-14 in this snapshot) while reviews
  are historical; monthly occupancy and monthly review sentiment are therefore shown on separate
  pages. `neighbourhood_month_summary.csv` joins the two by year-month and only overlaps at the
  snapshot month, so review columns in that table are sparse; use `sentiment_by_month.csv` for
  historical sentiment trends.

### Page 3 - Guest sentiment (RQ2)
- **Bar / 100% stacked bar**: sentiment distribution (`sentiment_distribution.csv`) with
  share and count labels.
- **Line chart**: `avg_sentiment` by review month (`sentiment_by_month.csv`, last 5 years).
- **Column chart**: review volume by review month.
- **Bar chart**: neighbourhoods with the highest `share_negative`
  (`sentiment_by_neighbourhood.csv`, filter `review_count >= 100`), sorted descending.

### Page 4 - What guests talk about (RQ3)
- **Bar chart**: theme mention rate in negative lexical-English reviews
  (`themes_by_city_sentiment.csv`, filter `sentiment_label = 'negative'`), sorted descending.
- **Two bar charts**: top 15 words in negative reviews and in positive reviews
  (`top_terms.csv`, sorted by `count`; 10% sample, lexically English-filtered).
- Optional word cloud from the same table.
- Note: the pipeline's ASCII-ratio language heuristic is high-recall but keeps some Latin-script
  non-English text; themes and top terms therefore use the stricter lexical English filter. See
  `week3_eda_report.md` section 4.1 for validation against `langdetect`.

### Page 5 - Model results (Week 4-6, not part of Dashboard v1)
- Predicted vs actual price scatter, main drivers, prediction input form.

## 3. KPI definitions (must be shown in the dashboard)

| KPI | Definition |
|---|---|
| Median nightly price | Median `price` over listings with `price_is_valid = TRUE` in the selected city/neighbourhood/room type (local currency) |
| Occupancy proxy | `SUM(unavailable_days) / SUM(calendar_days)` from the calendar snapshot (not confirmed bookings) |
| Review volume | Count of scored English-candidate non-automated reviews (ASCII-ratio heuristic; see EDA report validation) |
| Average sentiment | Mean VADER compound score of scored English reviews |
| Share of negative reviews | Negative scored English reviews / all scored English reviews |
| Rating score | Average listing-level `review_scores_rating` from listings |
| Top complaint themes | Share of lexical-English negative reviews whose text matches each theme keyword rule |
| Neighbourhood price ranking | Neighbourhoods with `priced_listing_count >= 20` (`price_rank_eligible = TRUE`) only; avoids 1-2 listing outliers |
| Partial calendar months | First/last snapshot months (`is_partial_month = TRUE`) are excluded from peak/low occupancy comparisons |

## 4. Design conventions

- One message per chart in the title (state the finding, not just the axes).
- Consistent city colour: London `#1f77b4`, New York `#d95f02`; sentiment colours:
  positive `#2a9d8f`, neutral `#8d99ae`, negative `#d62828`.
- Filters persist across pages; no 3D charts or dual axes; bars start at zero.
- Footer: data source Inside Airbnb, Creative Commons licence, not endorsed by Airbnb;
  limitations about missing prices and occupancy proxy.
- Refresh workflow: `python src/pipeline.py` -> `python src/eda.py` -> refresh Power BI /
  Tableau data source (CSV exports overwritten in place).
