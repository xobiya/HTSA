# Week 3 Report: Exploratory BI Analysis and Dashboard v1

**Arba Minch University**  
**Course:** Big Data Analytics and Business Intelligence (G5SE A, Section A, 2019 E.C.)  
**Project:** Hospitality and Tourism Sentiment Analysis (Group F / Group 6)  
**Deliverable:** Week 3 — Exploratory BI Report + Dashboard v1  
**Cities:** London and New York (Inside Airbnb public snapshots)  
**Snapshots:** London last scraped 2026-09-19; New York last scraped 2026-09-14  
**Report date:** 21 December 2026

**Team**

| No. | Name | ID |
|---:|---|---|
| 1 | Feleke Eshetu | NSR/388/15 |
| 2 | Temesgen Godebo | NSR/903/15 |
| 3 | Bemnet Kassa | NSR/159/15 |
| 4 | Roza Nega | NSR/799/15 |
| 5 | Tewodros Belay | NSR/2033/14 |
| 6 | Semira Bahru | NSR/840/15 |

---

## 1. What Week 3 requires, and what this report delivers

The course brief sets Week 3 as **Exploratory BI Report + Dashboard**. The required activities are:

1. Complete ETL, cleaning, and merging.
2. Run exploratory data analysis.
3. Produce early business-intelligence visuals.
4. Submit Dashboard v1 and a draft written report.

Machine-learning training, evaluation, and the final written report are Weeks 4–6. This document stays inside the Week 3 scope: the finished pipeline, the descriptive findings, the KPI definitions, and Dashboard v1.

| Week 3 requirement | Evidence in this project |
|---|---|
| ETL, cleaning, and merging complete | `python src/pipeline.py` writes cleaned and curated Parquet for both cities |
| Exploratory data analysis | `python src/eda.py` answers RQ1–RQ3 and writes `reports/week3_eda_stats.json` |
| Early BI visuals | Eight static figures in `reports/figures/week3/` |
| Dashboard v1 | Interactive HTML dashboard `reports/dashboard_v1.html`, plus CSV extracts in `reports/dashboard_exports/` and a Power BI / Tableau rebuild guide |

---

## 2. Executive summary

Group 6 combined structured Airbnb listing and calendar data with unstructured guest-review text and neighbourhood boundaries for London and New York. The Week 2 PySpark pipeline is now complete, and Week 3 uses those curated tables to describe price, occupancy, and guest experience.

**London (91,954 listings; 2,229,242 scored English reviews)**

- Median asking price is **£175** per night. Entire home/apt is the highest room type at **£227**; shared rooms are the lowest at **£36**.
- Among neighbourhoods with at least 20 priced listings, **Westminster** has the highest median (**£282**).
- The occupancy proxy on complete calendar months peaks in **July 2027 at 63.8%** and is lowest in **February 2027 at 50.0%**.
- Mean VADER sentiment is **+0.69**. **5.7%** of scored reviews are negative. **Tower Hamlets** has the highest negative share among neighbourhoods with at least 100 reviews (**7.3%**).
- In negative reviews, the most common theme is **comfort and amenities (62.9%)**, then cleanliness (41.7%) and location (38.1%).

**New York (29,918 listings; 973,070 scored English reviews)**

- Median asking price is **$182** per night. Hotel rooms are the highest room type at **$646**; shared rooms are the lowest at **$91**.
- Among neighbourhoods with at least 20 priced listings, **Tribeca** has the highest median (**$613**).
- The occupancy proxy on complete calendar months peaks in **October 2026 at 60.7%** and is lowest in **February 2027 at 38.9%**.
- Mean VADER sentiment is **+0.73**. **4.4%** of scored reviews are negative. **Port Morris** has the highest negative share among neighbourhoods with at least 100 reviews (**12.5%**, on 522 reviews).
- In negative reviews, the most common theme is again **comfort and amenities (55.0%)**, then cleanliness (36.4%) and location (33.5%).

About **35% of listings have no price** in both cities. Those listings stay in occupancy and review analysis and are excluded from every price figure. Calendar “unavailable” days are an occupancy **proxy**, not confirmed bookings. Sentiment scores are VADER silver labels because the review file has no star rating per review.

---

## 3. Business problem and questions answered this week

Hosts, market analysts, and tourism offices can see public listings, but price, availability, and written guest feedback are rarely read together at city scale. A star rating is high for most listings, so it does not show what went wrong. Review text does, but there are millions of reviews.

The project question is: **How can structured listing and pricing information be combined with guest reviews and neighbourhood geography to describe guest sentiment and nightly prices?**

Week 3 answers the first three research questions from the proposal. Questions 4 and 5 (a trained sentiment classifier, and whether sentiment improves price prediction) are the Week 4–5 modelling work.

| ID | Question | Week 3 answer, in one line |
|---|---|---|
| RQ1 | How do nightly prices and availability differ by room type, neighbourhood, and season? | Room type and central neighbourhoods dominate price; summer and early autumn show the highest occupancy proxy |
| RQ2 | What is review sentiment, and how does it vary over time and across neighbourhoods? | Reviews are strongly positive in both cities; the negative share is the useful KPI, and it differs by neighbourhood |
| RQ3 | What do guests praise and complain about? | Negative reviews most often mention comfort/amenities, cleanliness, location, the host, and check-in |

**Who the dashboard is for**

| Stakeholder | Decision the Week 3 evidence supports |
|---|---|
| Hosts and property managers | Where their room type sits on the local price ladder, and which complaint themes damage reputation |
| Market analysts | Where the occupancy proxy is high, and where the share of negative reviews is rising |
| Tourism offices and planners | Which neighbourhoods generate more guest frustration, without identifying individual hosts or guests |

---

## 4. Data used

The brief requires one structured source and one semi-structured or unstructured source. This project uses both, for two cities, so patterns are not an artefact of a single market.

| Source | Kind | London | New York | Role |
|---|---|---:|---:|---|
| `listings.csv.gz` | Structured, plus some text fields | 91,954 rows | 29,918 rows | Price, room type, location, amenities, host attributes, listing-level rating |
| `calendar.csv.gz` | Structured | 33,563,890 rows | 10,920,077 rows | Daily availability over a forward 365-day window. **No price column** |
| `reviews.csv.gz` | Unstructured text | 2,323,969 raw / 2,313,388 cleaned | 999,099 raw / 999,097 cleaned | Guest comments. No per-review star rating |
| `neighbourhoods.geojson` | Semi-structured | 33 polygons | 233 polygons | Neighbourhood names and map boundaries |

Inside Airbnb publishes public snapshots. It is not an official Airbnb data release. The files are used under the Inside Airbnb licence. Results are city-level and neighbourhood-level patterns. No host or guest is identified in this report.

**Why the two files cannot be treated as one timeline.** The calendar covers a forward window (London 18 September 2026 to 22 September 2027; New York 14 September 2026 to 14 September 2027). Reviews are historical, with the latest month in both cities being September 2026. Monthly occupancy and monthly sentiment are therefore shown on separate dashboard pages.

---

## 5. Completed data engineering (ETL, cleaning, merging)

Week 3 starts from a finished pipeline, not from raw files opened in a notebook. One command rebuilds every table:

```powershell
python .\src\pipeline.py
```

The platform is **PySpark (Spark standalone / local mode)** with **Parquet** storage partitioned by city. The verified full run scored about 3.2 million eligible reviews and took 2,165.8 seconds (about 36 minutes) on an 8-core laptop.

### 5.1 Ingestion

Raw `.csv.gz` files in `data/raw/london` and `data/raw/new_york` are read as immutable inputs. Nothing in the pipeline overwrites them.

### 5.2 Cleaning

| Rule | What it does |
|---|---|
| Price parsing | Text prices become numbers. A price is valid when it is greater than 0 and at most 10,000 in local currency |
| Outliers | Valid prices above the **per-city 99th percentile** are flagged. `price_capped` winsorises them. Raw `price` is kept |
| Missing price | Listings with no price are kept and flagged. They are excluded from price KPIs |
| Bedrooms and bathrooms | Missing values are imputed with the median for the same room type and capacity. Imputation is flagged |
| Amenities | The amenities string is parsed into a count and flags (kitchen, wifi, washer, air conditioning, free parking) |
| Neighbourhood names | Standardised against the city GeoJSON. A flag records whether the name matched |
| Geography | Latitude and longitude outside a valid range are flagged |
| Review text | HTML is stripped into `comments_clean`. Empty comments and null ids are dropped. Reviews are deduplicated on review id |
| English candidate | Length at least 10 and ASCII ratio at least 0.70. This is a high-recall filter, not a language model |
| Automated messages | Pattern rules flag platform boilerplate. Those rows are excluded from sentiment and BI aggregates |
| Calendar | Rows with a null id, date, or availability flag are removed. Rows are deduplicated on listing id and date |

**Cleaning counts from the verified run**

| Check | London | New York |
|---|---:|---:|
| Listings with missing price | 32,049 (34.9%) | 10,512 (35.1%) |
| Price outliers flagged and capped | 637 (cap £1,200) | 212 (cap $1,849) |
| Bedrooms imputed | 45 | 39 |
| Bathrooms imputed | 789 | 327 |
| Neighbourhood names not in GeoJSON | 0 | 0 |
| Invalid coordinates | 0 | 0 |
| Automated review messages flagged | 262 | 86 |
| Review-to-listing join match | 100% | 100% |

### 5.3 Merging and curated tables

Reviews are scored with **VADER** (compound score from −1 to +1). A scored English, non-automated review is labelled positive when the compound score is at least 0.05, negative when it is at most −0.05, and neutral otherwise. Each review is then joined to its listing (neighbourhood, room type, coordinates, price, host attributes).

| Table | Grain | Rows |
|---|---|---:|
| `listings_clean` | one row per listing | 91,954 London + 29,918 New York |
| `calendar_clean` | one row per listing-day | 33,563,890 + 10,920,077 |
| `reviews_clean` | one row per review | 2,313,388 + 999,097 |
| `reviews_enriched` | review + listing attributes + sentiment | 2,313,388 + 999,097 |
| `listing_master` | listing + calendar summary + review summary + distance to centre | 121,872 |
| `listing_review_summary` | review aggregates per listing | 92,863 |
| `calendar_availability_summary` | availability and occupancy proxy per listing | 121,872 |
| `neighbourhood_summary` | neighbourhood × room type | 628 |
| `neighbourhood_month_summary` | neighbourhood × room type × month | 8,164 |

Cities are never pooled on raw price. London prices are GBP and New York prices are USD.

Column-level rules are documented in `docs/schema.md`. A second run on the same input produces the same logical output: the pipeline does not write a timestamp into data rows.

---

## 6. KPI definitions

The dashboard uses a short set of KPIs with fixed definitions, rather than a long list of unnamed charts.

| KPI | Definition | Unit |
|---|---|---|
| Median nightly price | Median of `price` where `price_is_valid` is true | Local currency per night. Asking price, not money actually paid |
| Winsorised average price | Mean of `price_capped` (99th percentile cap, per city) | Local currency |
| Active listings | Listings with at least one available day in the calendar snapshot | Count |
| Occupancy proxy | Unavailable days ÷ calendar days | Percent. Includes host-blocked days. Not confirmed bookings |
| Average rating | Mean of the listing-level `review_scores_rating` | Stars, listing level |
| Scored English reviews | English-candidate, non-automated reviews that received a VADER score | Count |
| Mean sentiment | Mean VADER compound score of those reviews | −1 to +1 |
| Share of negative reviews | Negative scored reviews ÷ all scored English reviews | Percent. Threshold: compound ≤ −0.05 |
| Theme mention rate | Share of lexical-English reviews in a sentiment class whose text matches that theme’s keyword rule | Percent. A review can match several themes |

Neighbourhood **price** rankings require at least **20 priced listings**. Neighbourhood **negative-share** rankings require at least **100 scored reviews**. Smaller areas are kept in the data and left out of the “highest / lowest” lists so one or two listings cannot define a neighbourhood.

---

## 7. Exploratory findings

### 7.1 Market snapshot

| KPI | London | New York |
|---|---:|---:|
| Total listings | 91,954 | 29,918 |
| Active listings | 63,989 | 22,909 |
| Listings with a valid price | 59,881 | 19,396 |
| Missing-price share (KPI table) | 34.9% | 35.2% |
| Median asking price | £175 | $182 |
| Median price after winsorising | £175 | $182 |
| Occupancy proxy | 57.7% | 48.2% |
| Average listing rating | 4.69 | 4.73 |
| Average distance to city centre | 7.5 km | 8.1 km |
| Median amenity count | 29 | 28 |
| Scored English reviews | 2,229,242 | 973,070 |
| Mean sentiment | +0.69 | +0.73 |
| Share of negative reviews | 5.7% | 4.4% |

London is the larger market on listings, calendar days, and reviews. New York’s median asking price is slightly higher in its own currency, its occupancy proxy is lower, and its reviews are a little more positive. The two medians are not converted to one currency.

### 7.2 RQ1 — Price by room type

| City | Room type | Priced listings | Median | Winsorised average | IQR (p25–p75) |
|---|---|---:|---:|---:|---|
| London | Entire home/apt | 40,502 | £227 | £287 | £160–£336 |
| London | Hotel room | 134 | £188 | £260 | £99–£340 |
| London | Private room | 19,080 | £80 | £106 | £60–£112 |
| London | Shared room | 165 | £36 | £67 | £23–£70 |
| New York | Hotel room | 426 | $646 | $797 | $450–$1,021 |
| New York | Entire home/apt | 10,108 | $218 | $317 | $150–$362 |
| New York | Private room | 8,707 | $115 | $227 | $69–$256 |
| New York | Shared room | 155 | $91 | $173 | $44–$219 |

In London the price ladder follows privacy: an entire home costs far more than a private room, which costs far more than a shared room. Hotel rooms are a thin slice of the London file (134 priced listings), so that median is less stable than the entire-home median.

In New York the top of the ladder is the hotel room, not the entire home. The gap from the highest room type to the lowest is £191 in London and $555 in New York. Private-room prices in New York are also much more spread out (IQR $69–$256) than in London (£60–£112).

The price distribution is strongly right-skewed. Most priced listings sit in the lower and middle bins, with a long upper tail. That is why the pipeline caps the extreme 1% for any later model, and why this report quotes the **median** as the main price KPI.

![Median asking price by room type](figures/week3/fig01_median_price_roomtype.png)

![Distribution of asking prices](figures/week3/fig08_price_distribution.png)

### 7.3 RQ1 — Price by neighbourhood

Only neighbourhoods with at least 20 priced listings are ranked.

| City | Highest median | Lowest median |
|---|---|---|
| London | Westminster £282 (n = 7,950); City of London £278 (n = 502); Kensington and Chelsea £273 (n = 4,651); Camden £208 (n = 4,292); Wandsworth £185 (n = 2,693) | Redbridge £99 (n = 773); Hillingdon £99 (n = 753); Croydon £99 (n = 1,232); Bexley £99 (n = 491); Sutton £83 (n = 393) |
| New York | Tribeca $613 (n = 72); Financial District $581 (n = 327); SoHo $567 (n = 142); Theater District $539 (n = 273); Flatiron District $509 (n = 52) | Morris Park $67 (n = 27); Jamaica Estates $66 (n = 27); Mount Hope $64 (n = 34); Fordham $63 (n = 36); Inwood $61 (n = 65) |

Central and well-known visitor areas sit at the top in both cities. Outer boroughs and outer London boroughs sit at the bottom. Westminster’s median is estimated on thousands of priced listings. Tribeca’s median is estimated on 72, which clears the threshold of 20 but should be read as a smaller sample than Westminster. The dashboard map uses the same rule (`price_rank_eligible`).

**What this does not say.** A higher neighbourhood median is not evidence that a particular listing is overpriced. It is the middle asking price of the listings that published a price in that area in this snapshot.

### 7.4 RQ1 — Seasonality (occupancy proxy)

The first and last months of each snapshot (September 2026 and September 2027) are partial and are excluded from the peak and low comparison.

**London.** Across complete months the occupancy proxy runs from **50.0% in February 2027** to **63.8% in July 2027**. Mean unavailable-day share by room type: private room 60.2%, all room types 58.6%, entire home 58.0%, shared room 40.4%, hotel room 26.6%.

**New York.** Across complete months the occupancy proxy runs from **38.9% in February 2027** to **60.7% in October 2026**. Mean unavailable-day share by room type: entire home 49.8%, private room 49.6%, all room types 49.3%, shared room 36.5%, hotel room 25.3%.

Both cities show a quieter late-winter window and a busier summer or early-autumn window. Hotel rooms show a much lower unavailable share than entire homes and private rooms. That can mean hotels keep more nights open, or that they manage calendars differently. The file cannot separate those explanations, because an unavailable day may be a booking or a host block.

The calendar has no nightly price, so this report does not claim a seasonal price curve. Price in every chart is the listing’s asking price at snapshot time.

![Occupancy proxy by month and room type](figures/week3/fig02_occupancy_by_month.png)

### 7.5 RQ2 — Sentiment distribution

| City | Sentiment | Reviews | Share | Mean compound |
|---|---|---:|---:|---:|
| London | Positive | 1,905,158 | 85.5% | +0.85 |
| London | Neutral | 196,402 | 8.8% | 0.00 |
| London | Negative | 127,682 | 5.7% | −0.58 |
| New York | Positive | 868,820 | 89.3% | +0.84 |
| New York | Neutral | 61,596 | 6.3% | 0.00 |
| New York | Negative | 42,654 | 4.4% | −0.56 |

Public reviews are expected to skew positive: guests who had an ordinary stay often do not write, and the platform’s visible reviews are not a random sample of stays. Because the mean compound score sits near the top of the scale (+0.69 in London, +0.73 in New York), it moves very little from month to month. The **share of negative reviews** is the KPI used to compare neighbourhoods.

Volume and the extreme months:

- London’s highest-volume month in the file is July 2026 (71,176 reviews). The highest monthly mean in the series is August 2010 (+0.99) and the lowest is April 2026 (+0.58). The latest month, September 2026, has mean compound +0.66.
- New York’s highest-volume month is May 2023 (16,432 reviews). The highest monthly mean is August 2009 (+0.97) and the lowest is October 2023 (+0.64). September 2026 has mean compound +0.71.

Early-year extremes sit on very small review counts from the start of each city’s Airbnb history. They are reported so the range is honest, and they are not treated as a current market signal. The dashboard’s sentiment trend focuses on the recent history where volume is large.

![Sentiment distribution](figures/week3/fig03_sentiment_distribution.png)

![Sentiment and review volume by month](figures/week3/fig04_sentiment_and_volume_by_month.png)

### 7.6 RQ2 — Where negative reviews concentrate

Minimum sample: 100 scored reviews.

| City | Highest negative share | Lowest negative share |
|---|---|---|
| London | Tower Hamlets 7.3% (n = 164,429); Southwark 7.2% (n = 146,611); Camden 6.8% (n = 192,415); Westminster 6.5% (n = 312,637); City of London 6.5% (n = 20,933) | Merton 3.5% (n = 25,294); Hounslow 3.3% (n = 31,594); Havering 3.0% (n = 5,983); Kingston upon Thames 2.5% (n = 15,723); Richmond upon Thames 2.1% (n = 38,957) |
| New York | Port Morris 12.5% (n = 522); Clifton 8.8% (n = 894); Theater District 8.2% (n = 11,939); Hunts Point 8.0% (n = 398); Dyker Heights 7.3% (n = 232) | Riverdale 0.7% (n = 273); Tottenville 0.7% (n = 278); Graniteville 0.6% (n = 180); Fieldston 0.5% (n = 222); Gerritsen Beach 0.0% (n = 156) |

London’s high-negative areas are also high-volume central and inner boroughs. A 7.3% negative share in Tower Hamlets is estimated on 164,429 reviews, so it is a stable descriptive difference from Richmond (2.1% on 38,957 reviews), not a small-sample spike. The gap is about five percentage points. That is large relative to a city-wide negative share of 5.7%, and it is still a minority of reviews.

New York’s highest rate, Port Morris at 12.5%, rests on 522 reviews. That clears the floor of 100, and it is much less stable than Tower Hamlets. Theater District (8.2% on 11,939 reviews) is the clearer high-volume signal in New York: a busy visitor area with a negative share well above the city rate of 4.4%. Very low rates on a few hundred reviews (for example Gerritsen Beach at 0% on 156 reviews) should not be read as “perfect” neighbourhoods.

![Negative review share by neighbourhood](figures/week3/fig05_negative_share_neighbourhoods.png)

### 7.7 RQ3 — What negative reviews talk about

Theme rates are keyword rules applied to **lexical-English** negative reviews. A review can match more than one theme. A high rate means the topic is often present in a complaint. It does not measure how severe the problem was, and it does not prove that the topic caused the negative score. Location, for example, appears in both praise and complaints.

| Theme | London, share of negative reviews | New York, share of negative reviews |
|---|---:|---:|
| Comfort and amenities | 62.9% | 55.0% |
| Cleanliness | 41.7% | 36.4% |
| Location | 38.1% | 33.5% |
| Host and communication | 36.1% | 31.8% |
| Check-in | 33.6% | 30.1% |
| Accuracy of the listing | 21.9% | 20.2% |
| Transport and access | 19.9% | 20.0% |
| Safety and issues | 20.5% | 17.5% |
| Noise | 19.6% | 17.7% |
| Value and price | 16.8% | 18.7% |

The order is almost the same in both cities. Guests who write a negative review most often mention the place itself (bathroom, bed, kitchen, shower, something broken or dirty), then cleanliness, then where the listing is, then the host and the arrival. Price is present, but it is not the leading complaint theme. New York mentions value slightly more often than London (18.7% vs 16.8%). London mentions safety slightly more often (20.5% vs 17.5%).

**Top terms** use a reproducible 10% sample (seed 42) after the lexical English filter. Counts below are sample counts, not full-corpus counts.

London, words most associated with negative reviews: location (778), bathroom (686), check (633), clean (566), dirty (548), shower (540), door (533), kitchen (504), property (477), water (455), broken (427), experience (406).

London, words most associated with positive reviews: location (58,528), london (51,219), clean (50,638), recommend (35,123), comfortable (32,909), lovely (32,306), everything (30,988), easy (29,598), home (24,562), close (24,237), helpful (23,533), definitely (23,454).

New York, negative: bathroom (329), hotel (306), location (281), clean (251), check (247), dirty (238), door (234), like (198), kitchen (192), floor (179), small (178), experience (173).

New York, positive: clean (25,461), location (23,555), comfortable (15,088), recommend (14,685), everything (13,867), subway (12,940), easy (12,853), definitely (12,684), close (11,713), home (10,746), space (9,657), super (9,124).

The same stems appear on both sides (`location`, `clean`) because guests name the topic whether they are pleased or not. The negative list adds the failure words: dirty, broken, shower, door, water. The positive list adds recommendation language: recommend, comfortable, easy, helpful, definitely. New York’s positive list includes `subway`, which is the local access word that London does not use.

![Complaint theme mention rates](figures/week3/fig07_complaint_themes.png)

![Words most associated with negative reviews](figures/week3/fig06_top_negative_terms.png)

---

## 8. Reading the three questions together

**What happened.** Both markets publish a large share of listings with no price, a right-skewed asking-price distribution, and a strong positive skew in public reviews. Central neighbourhoods ask more. Negative reviews are uncommon, and when they appear they cluster on the physical stay (comfort, cleanliness, check-in) more than on the nightly rate.

**Why the pattern looks like this.** Asking prices track room type and location because those are what a guest sees before booking. Review scores sit near the ceiling because of who chooses to write a public review, so the mean sentiment cannot separate neighbourhoods; the negative share can. Inner London boroughs with huge review volumes show a modestly higher negative share than outer boroughs such as Richmond. That is consistent with denser, more transient visitor areas, where noise, access, and wear show up in text. It is a description of the text, not a causal claim about those boroughs.

**What is not yet a prediction.** Week 3 does not forecast occupancy, does not classify new reviews with a trained model, and does not test whether sentiment improves a price model. Those are the next deliverables. The silver labels and the theme flags produced here are the inputs those models will use.

**Actions a stakeholder can take from the description alone**

1. Compare a listing with the median for its **room type and neighbourhood**, not with the citywide median. A private room at £80 is typical in London; an entire home at £80 is not.
2. Treat comfort, cleanliness, and check-in as the first reputation risks. They dominate negative text in both cities, ahead of price.
3. Use the negative-review share, with the sample size beside it, when comparing areas. A 12% rate on 500 reviews is a different kind of evidence from a 7% rate on 160,000 reviews.
4. Do not treat the occupancy proxy as booked nights, and do not treat a missing price as a zero price.

---

## 9. Dashboard v1

Dashboard v1 is an interactive HTML file, `reports/dashboard_v1.html`. It has a city control (London / New York) and four pages that match the proposal:

| Page | Question | What the viewer sees |
|---|---|---|
| 1. Market overview | RQ1 | KPI cards, median price by room type, neighbourhood median-price map, price histogram, top neighbourhoods (minimum 20 priced listings) |
| 2. Seasonality and demand | RQ1 | Monthly occupancy proxy by room type, and listing-days versus available listing-days. Partial first and last months are marked |
| 3. Guest sentiment | RQ2 | Sentiment mix, sentiment and volume over time, neighbourhoods ranked by negative share (minimum 100 reviews) |
| 4. What guests talk about | RQ3 | Theme rates in negative reviews, top negative terms, top positive terms |

KPI definitions and the main caveats (missing prices, occupancy proxy, forward calendar, silver labels, 10% term sample, lexical English filter) are written on the dashboard, not only in this report.

Power BI and Tableau are not installed on the machine that built the project. The HTML file is the viewable Dashboard v1. The same numbers are exported as CSV so the dashboard can be rebuilt in Power BI Desktop or Tableau Public. Field mappings, relationships, and the visual on each page are in `reports/dashboard_build_guide.md`.

**Export files** in `reports/dashboard_exports/`:

`city_kpis.csv`, `price_by_roomtype.csv`, `price_distribution.csv`, `price_by_neighbourhood.csv`, `neighbourhood_summary.csv`, `neighbourhood_month_summary.csv`, `city_month_summary.csv`, `sentiment_distribution.csv`, `sentiment_by_month.csv`, `sentiment_by_neighbourhood.csv`, `top_terms.csv`, `themes_by_city_sentiment.csv`.

A first-time viewer can answer RQ1 and RQ2 from pages 1–3 without reading the pipeline code. That is the success check the proposal set for the dashboard.

---

## 10. Data-quality checks that affect the visuals

### 10.1 Language filter

On a sample of 2,000 reviews with length at least 20, the pipeline’s English-candidate rule (length ≥ 10 and ASCII ratio ≥ 0.70) was compared with `langdetect`:

| Filter | Precision | Recall | Accuracy | Share labelled English in the sample |
|---|---:|---:|---:|---:|
| Pipeline heuristic | 0.888 | 1.00 | 0.889 | 0.990 |
| Lexical English filter (themes and terms) | 0.996 | 0.920 | 0.927 | 0.812 |

`langdetect` marked about 87.9% of the sample as English. The heuristic keeps almost every English review and also keeps some Latin-script reviews in other European languages. Sentiment averages therefore include a minority of non-English text. Theme rates and top-word lists use the stricter lexical filter (at least two common English function words, and at least 10% of tokens being English function words), which is precise enough that foreign words do not take over the rankings.

### 10.2 Other limits that are visible in the dashboard

- **Missing prices.** About one in three listings has an empty price. They remain in occupancy and review views.
- **Asking price versus paid price.** `listings.price` is what the host displayed, not the amount the guest paid, and not a price that changes by night in this file.
- **Occupancy proxy.** Unavailable includes blocked nights. September 2026 and September 2027 are partial snapshot months.
- **Silver labels.** VADER is a lexicon. Week 4 will hand-label a stratified sample and measure a real classifier with macro F1. Until then, sentiment figures are descriptive.
- **Keyword themes.** Rules overlap, and they miss negation and sarcasm. “Not clean” and “very clean” can both hit the cleanliness list; the sentiment split reduces that problem and does not remove it.
- **Term sample.** Top words are a 10% sample. Theme rates use the full lexical-English negative set.
- **Scale.** Spark ran in local mode on one laptop. The pipeline is partitioned by city so the same code can run on more than one machine, but that has not been tested on a cluster.
- **Ethics.** Aggregates only. Inside Airbnb is not Airbnb. The data is not used to identify a person.

---

## 11. Week 3 status against the brief

| Brief item | Status |
|---|---|
| Structured and unstructured sources combined | Done. Listings and calendar, plus review text and GeoJSON |
| Distributed processing | Done. PySpark, Parquet, one-command rebuild |
| ETL, cleaning, merging | Done. Counts and flags in Section 5 |
| EDA on the business questions | Done for RQ1, RQ2, and RQ3 |
| KPIs with definitions | Done. Section 6 |
| Dashboard v1 with early visuals | Done. Four pages, both cities, static figures for this report |
| Trained and evaluated ML model | Not in this deliverable. Planned for Weeks 4 and 5 |
| Final report and live demo | Not in this deliverable. Week 6 |

**Left for Week 4 and Week 5**

- Hand-label a stratified gold set of reviews, including short, negated, and mixed examples, using the class balance measured in Section 7.5.
- Train TF-IDF classifiers (logistic regression, Naive Bayes, linear SVM), compare them with the VADER baseline, and report macro F1.
- Fit a nightly-price regression on listing and calendar features, then a second model that adds sentiment and theme features, and report RMSE and MAE against a neighbourhood-and-room-type median baseline. Cities stay separate.
- Put the descriptive dashboard and the models in one demonstration app.

---

## 12. Conclusion

Week 3 closes the descriptive half of the project. The pipeline that ingests, cleans, scores, and merges London and New York is complete and can be rerun from raw files. Exploratory analysis shows a shared structure in two different markets: missing prices are common, asking prices follow room type and central location, public reviews are strongly positive, and the complaints that do appear are about the stay itself more than about the advertised rate. Neighbourhood differences are real in the negative-review share, and they have to be read with the number of reviews beside them.

Dashboard v1 lets a non-technical reader see those four pages for either city. The CSV extracts and the rebuild guide mean the same dashboard can be opened in Power BI or Tableau. The curated tables and the silver sentiment labels are the base for the models due in the next two weeks.

---

## Appendix A — How to reproduce the numbers in this report

```powershell
cd C:\HTSA
.\.venv\Scripts\Activate.ps1
$env:PYSPARK_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "C:\HTSA\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"
python .\src\pipeline.py
python .\src\eda.py
```

`src/eda.py` refreshes the CSV extracts, the PNG figures, `reports/dashboard_v1.html`, `reports/week3_eda_stats.json`, and `reports/week3_eda_report.md`. Open `reports/dashboard_v1.html` in a browser to use Dashboard v1.

## Appendix B — References

- Inside Airbnb. *Get the Data* (London snapshot scraped 2026-09-19; New York snapshot scraped 2026-09-14). https://insideairbnb.com/get-the-data/
- Hutto, C. J. and Gilbert, E. (2014). VADER: A parsimonious rule-based model for sentiment analysis of social media text. *Proceedings of ICWSM*.
- Apache Spark 4.2.1 documentation. Python packages are pinned in `requirements.txt`.
- Group F (2026). Project proposal, *Hospitality and Tourism Sentiment Analysis*. Course file in `Doc/`.
- Course brief (2026). *Big Data Analytics and Business Intelligence — Mini Project Package, Section A*. Week 3 deliverable: Exploratory BI Report + Dashboard.
