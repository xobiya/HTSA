"""Unified HTSA Web App: Sidebar hub for Week 3 BI Dashboard, EDA, Week 4 ML UI & Reports.

Zero-dependency stdlib HTTP server + PySpark MLlib live inference backend.

Usage:
    python -m ml.app
    Open http://127.0.0.1:8501
"""
import json
import mimetypes
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List

if __name__ == "__main__" and __package__ is None:
    sys.path.append(str(Path(__file__).resolve().parents[1]))

import markdown
import pandas as pd

from src.config import CITY_CENTERS
from ml.config.ml_config import (
    BASE_DIR,
    CITY_CURRENCY,
    CITY_LABELS,
    FIGURES_DIR,
    METRICS_DIR,
    MODELS_DIR,
)
from ml.src.data_loader import build_ml_spark_session
from ml.src.predict import load_city_model_bundle, predict_nightly_price

HOST = "127.0.0.1"
PORT = 8501
WEEK3_FIGURES_DIR = BASE_DIR / "reports" / "figures" / "week3"

REPORT_CATALOG: Dict[str, Dict[str, Any]] = {
    "week4_main": {"title": "Week 4 Detailed Report (ML)", "group": "Week 4 (ML)", "path": BASE_DIR / "reports" / "Week4_ML_Report.md"},
    "week4_impl": {"title": "Week 4 Implementation Report", "group": "Week 4 (ML)", "path": BASE_DIR / "ml" / "reports" / "week_4_implementation_report.md"},
    "week4_eval": {"title": "Model Evaluation & Comparison", "group": "Week 4 (ML)", "path": BASE_DIR / "ml" / "reports" / "model_evaluation.md"},
    "week4_algo": {"title": "Algorithm Selection & Justification", "group": "Week 4 (ML)", "path": BASE_DIR / "ml" / "reports" / "algorithm_selection.md"},
    "week4_data": {"title": "Dataset Analysis Report", "group": "Week 4 (ML)", "path": BASE_DIR / "ml" / "reports" / "dataset_analysis.md"},
    "week3_bi": {"title": "Week 3 Exploratory BI Report", "group": "Week 3 (BI)", "path": BASE_DIR / "reports" / "Week3_Exploratory_BI_Report.md"},
    "week2_deliv": {"title": "Week 2 Delivery Report", "group": "Week 2 (ETL)", "path": BASE_DIR / "reports" / "week2_delivery_report.md"},
}

SPARK = None
MODELS: Dict[str, Any] = {}
META: Dict[str, Dict[str, Any]] = {}
RESULTS: Dict[str, Any] = {}
LOCK = threading.Lock()


def init_backend() -> None:
    """Load Spark session, saved model bundles, and Week 4 evaluation JSON once."""
    global SPARK, RESULTS
    SPARK = build_ml_spark_session("HTSA-Unified-Web-App")
    RESULTS = json.loads((METRICS_DIR / "week4_ml_results.json").read_text(encoding="utf-8"))
    for city in ["london", "new_york"]:
        model, meta = load_city_model_bundle(city, models_dir=MODELS_DIR)
        MODELS[city] = model
        META[city] = meta
    print(f"[UI] Loaded saved Spark MLlib models for: {', '.join(MODELS.keys())}", flush=True)


def list_pngs(folder: Path) -> List[str]:
    if not folder.exists():
        return []
    return sorted([p.name for p in folder.glob("*.png")])


def run_prediction(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Score a single user-entered listing using the real saved Spark model."""
    city = str(payload.get("city", "london")).lower()
    if city not in META:
        raise ValueError(f"Unsupported city: {city}")

    meta = META[city]
    medians = meta["preprocessing_artifacts"]["numeric_medians"]
    lat, lon = CITY_CENTERS[city]

    row: Dict[str, Any] = {
        "listing_id": 999999999,
        "city": city,
        "room_type": payload.get("room_type", "Entire home/apt"),
        "neighbourhood_cleansed": payload.get("neighbourhood_cleansed", "OTHER"),
        "property_type": payload.get("property_type", "Entire rental unit"),
        "accommodates": int(payload.get("accommodates", 2)),
        "bedrooms": float(payload.get("bedrooms", 1.0)),
        "bathrooms": float(payload.get("bathrooms", 1.0)),
        "beds": int(payload.get("beds", 1)),
        "latitude": float(lat),
        "longitude": float(lon),
        "distance_to_center_km": float(payload.get("distance_to_center_km", 4.0)),
        "minimum_nights": int(payload.get("minimum_nights", 2)),
        "maximum_nights": int(medians.get("maximum_nights", 365)),
        "availability_30": int(medians.get("availability_30", 10)),
        "availability_60": int(medians.get("availability_60", 20)),
        "availability_90": int(medians.get("availability_90", 35)),
        "availability_365": int(payload.get("availability_365", 180)),
        "occupancy_proxy": float(medians.get("occupancy_proxy", 0.35)),
        "host_listings_count": int(payload.get("host_listings_count", 1)),
        "calculated_host_listings_count": int(payload.get("host_listings_count", 1)),
        "amenity_count": int(payload.get("amenity_count", 28)),
        "host_is_superhost": bool(payload.get("host_is_superhost", False)),
        "host_identity_verified": True,
        "has_air_conditioning": bool(payload.get("has_air_conditioning", False)),
        "has_kitchen": bool(payload.get("has_kitchen", True)),
        "has_wifi": bool(payload.get("has_wifi", True)),
        "has_washer": bool(payload.get("has_washer", True)),
        "has_free_parking": bool(payload.get("has_free_parking", False)),
        "bedrooms_imputed": False,
        "bathrooms_imputed": False,
        "has_review_score": True,
        "number_of_reviews": int(payload.get("number_of_reviews", 25)),
        "number_of_reviews_ltm": int(min(int(payload.get("number_of_reviews", 25)), 12)),
        "reviews_per_month": float(medians.get("reviews_per_month", 1.0)),
        "review_count_total": int(payload.get("number_of_reviews", 25)),
        "review_count_english": int(payload.get("number_of_reviews", 25)),
        "avg_comment_length": float(medians.get("avg_comment_length", 180.0)),
        "english_share": 0.95,
        "avg_sentiment": float(payload.get("avg_sentiment", 0.70)),
        "share_negative": float(payload.get("share_negative", 0.05)),
        "share_positive": float(max(0.0, 1.0 - float(payload.get("share_negative", 0.05)) - 0.08)),
        "share_neutral": 0.08,
        "recent_review_count": int(min(int(payload.get("number_of_reviews", 25)), 5)),
        "recent_avg_sentiment": float(payload.get("avg_sentiment", 0.70)),
        "review_scores_rating": float(payload.get("review_scores_rating", 4.7)),
        "review_scores_accuracy": float(payload.get("review_scores_rating", 4.7)),
        "review_scores_cleanliness": float(payload.get("review_scores_rating", 4.7)),
        "review_scores_checkin": float(payload.get("review_scores_rating", 4.7)),
        "review_scores_communication": float(payload.get("review_scores_rating", 4.7)),
        "review_scores_location": float(payload.get("review_scores_rating", 4.7)),
        "review_scores_value": float(payload.get("review_scores_rating", 4.7)),
        "last_review_date": None,
    }

    with LOCK:
        sdf = SPARK.createDataFrame(pd.DataFrame([row]))
        scored = predict_nightly_price(SPARK, sdf, city=city, models_dir=MODELS_DIR).first()
        pred_price = float(scored["predicted_price"])
        pred_log = float(scored["prediction"])

    best = RESULTS["cities"][city]["best_model"]
    symbol = "£" if city == "london" else "$"
    return {
        "city": city,
        "city_label": CITY_LABELS[city],
        "currency": CITY_CURRENCY[city],
        "symbol": symbol,
        "predicted_price": round(pred_price, 2),
        "predicted_log_price": round(pred_log, 4),
        "model_name": best["model_name"],
        "model_rmse": best["rmse"],
        "model_mae": best["mae"],
        "model_r2": best["r2"],
    }


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>HTSA — Unified Analytics & ML Hub</title>
<style>
  :root {
    --sidebar: #0f172a;
    --sidebar-hover: #1e293b;
    --sidebar-active: #2563eb;
    --bg: #f1f5f9;
    --card: #ffffff;
    --ink: #0f172a;
    --muted: #64748b;
    --border: #e2e8f0;
    --accent: #2563eb;
    --accent-dark: #1d4ed8;
    --teal: #0d9488;
    --sidebar-w: 264px;
  }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: "Segoe UI", system-ui, -apple-system, Arial, sans-serif; background: var(--bg); color: var(--ink); display: flex; min-height: 100vh; }

  /* Sidebar */
  aside {
    width: var(--sidebar-w); background: var(--sidebar); color: #e2e8f0;
    position: fixed; top: 0; left: 0; bottom: 0; display: flex; flex-direction: column;
    overflow-y: auto; z-index: 50; border-right: 1px solid #1e293b;
  }
  .brand { padding: 20px 18px 16px; border-bottom: 1px solid #1e293b; }
  .brand .tag { font-size: 10.5px; letter-spacing: 0.08em; text-transform: uppercase; color: #60a5fa; font-weight: 700; }
  .brand h1 { margin: 4px 0 2px; font-size: 18px; color: #fff; font-weight: 700; }
  .brand p { margin: 0; font-size: 12px; color: #94a3b8; }

  .nav-section { padding: 14px 12px 6px; font-size: 10.5px; text-transform: uppercase; letter-spacing: 0.08em; color: #64748b; font-weight: 700; }
  .nav-btn {
    width: calc(100% - 16px); margin: 2px 8px; padding: 9px 12px; border: none; border-radius: 8px;
    background: transparent; color: #cbd5e1; font-size: 13.5px; font-weight: 500;
    text-align: left; cursor: pointer; display: flex; align-items: center; gap: 10px;
    transition: background 0.15s, color 0.15s;
  }
  .nav-btn:hover { background: var(--sidebar-hover); color: #fff; }
  .nav-btn.active { background: var(--sidebar-active); color: #fff; font-weight: 600; }
  .nav-icon { width: 18px; text-align: center; font-size: 14px; opacity: 0.9; }
  .sidebar-footer { margin-top: auto; padding: 14px 16px; border-top: 1px solid #1e293b; font-size: 11.5px; color: #94a3b8; }

  /* Main layout */
  .main-wrap { margin-left: var(--sidebar-w); flex: 1; display: flex; flex-direction: column; min-width: 0; }
  .topbar {
    background: #fff; border-bottom: 1px solid var(--border); padding: 14px 26px;
    display: flex; justify-content: space-between; align-items: center; gap: 12px;
    position: sticky; top: 0; z-index: 20;
  }
  .topbar-title { font-size: 17px; font-weight: 700; color: var(--ink); }
  .content { padding: 20px 26px 40px; max-width: 1360px; width: 100%; }

  .view { display: none; }
  .view.active { display: block; }

  /* Cards & Grids */
  .kpi-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin-bottom: 18px; }
  @media(max-width:1050px){ .kpi-grid { grid-template-columns: repeat(2, 1fr); } }
  .kpi { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 16px 18px; box-shadow: 0 1px 2px rgba(15,23,42,0.04); }
  .kpi .lbl { font-size: 12px; color: var(--muted); font-weight: 600; }
  .kpi .val { font-size: 26px; font-weight: 800; color: var(--ink); margin: 4px 0 2px; }
  .kpi .hint { font-size: 11.5px; color: var(--teal); font-weight: 600; }

  .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 20px; box-shadow: 0 1px 2px rgba(15,23,42,0.04); margin-bottom: 18px; }
  .card h2 { margin: 0 0 12px; font-size: 16px; color: #0f172a; }
  .card-sub { margin: -6px 0 14px; font-size: 13px; color: var(--muted); }

  .quick-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }
  @media(max-width:950px){ .quick-grid { grid-template-columns: 1fr; } }
  .quick-card { background: #fff; border: 1px solid var(--border); border-radius: 12px; padding: 18px; cursor: pointer; transition: border-color 0.15s, transform 0.15s; }
  .quick-card:hover { border-color: var(--accent); transform: translateY(-2px); }
  .quick-card h3 { margin: 0 0 6px; font-size: 15px; color: var(--accent-dark); }
  .quick-card p { margin: 0; font-size: 13px; color: var(--muted); line-height: 1.45; }

  /* Predictor */
  .pred-layout { display: grid; grid-template-columns: 1.35fr 0.65fr; gap: 18px; align-items: start; }
  @media(max-width:980px){ .pred-layout { grid-template-columns: 1fr; } }
  .form-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; }
  @media(max-width:720px){ .form-grid { grid-template-columns: repeat(2, 1fr); } }
  label { display: block; font-size: 12px; font-weight: 600; color: #475569; margin-bottom: 4px; }
  input, select { width: 100%; padding: 8px 10px; border: 1px solid #cbd5e1; border-radius: 8px; font-size: 13.5px; background: #fff; }
  input:focus, select:focus { outline: none; border-color: var(--accent); box-shadow: 0 0 0 3px rgba(37,99,235,0.12); }
  .checks { display: flex; flex-wrap: wrap; gap: 14px; margin-top: 14px; font-size: 13px; }
  .checks label { display: flex; align-items: center; gap: 6px; font-weight: 500; color: var(--ink); margin: 0; cursor: pointer; }
  .checks input { width: auto; }
  .btn-primary { margin-top: 16px; width: 100%; padding: 11px; background: var(--accent); color: #fff; border: none; border-radius: 8px; font-size: 14.5px; font-weight: 600; cursor: pointer; }
  .btn-primary:hover { background: var(--accent-dark); }
  .btn-primary:disabled { background: #94a3b8; cursor: wait; }
  .result-box { text-align: center; padding: 26px 16px; background: linear-gradient(135deg, #eff6ff 0%, #f0fdfa 100%); border: 1.5px solid #bfdbfe; border-radius: 12px; }
  .price-out { font-size: 42px; font-weight: 800; color: #1e3a8a; margin: 8px 0; }
  .meta-out { font-size: 13px; color: #475569; line-height: 1.5; }

  /* Tables */
  table { width: 100%; border-collapse: collapse; font-size: 12.8px; }
  th { background: #f8fafc; color: #334155; text-align: left; padding: 8px 10px; border-bottom: 2px solid var(--border); font-weight: 700; }
  td { padding: 7px 10px; border-bottom: 1px solid var(--border); }
  tr.best td { background: #ecfdf5; font-weight: 600; }

  /* Figures */
  .fig-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 16px; }
  @media(max-width:900px){ .fig-grid { grid-template-columns: 1fr; } }
  .fig-card { background: #fff; border: 1px solid var(--border); border-radius: 10px; padding: 12px; }
  .fig-card img { width: 100%; border-radius: 6px; display: block; }
  .fig-card .cap { font-size: 12px; color: var(--muted); margin-top: 8px; font-weight: 600; }

  /* Embedded Dashboard */
  .iframe-wrap { background: #fff; border: 1px solid var(--border); border-radius: 12px; overflow: hidden; height: calc(100vh - 135px); min-height: 680px; }
  .iframe-wrap iframe { width: 100%; height: 100%; border: none; display: block; }

  /* Markdown Reports */
  .report-layout { display: grid; grid-template-columns: 250px 1fr; gap: 18px; align-items: start; }
  @media(max-width:900px){ .report-layout { grid-template-columns: 1fr; } }
  .report-list { background: #fff; border: 1px solid var(--border); border-radius: 10px; padding: 10px; display: flex; flex-direction: column; gap: 4px; position: sticky; top: 72px; }
  .rep-btn { padding: 9px 11px; border: 1px solid transparent; background: transparent; border-radius: 7px; cursor: pointer; font-size: 13px; font-weight: 500; color: #334155; text-align: left; }
  .rep-btn:hover { background: #f1f5f9; }
  .rep-btn.active { background: #eff6ff; color: var(--accent-dark); border-color: #bfdbfe; font-weight: 600; }
  .rep-group { font-size: 10.5px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.06em; color: #94a3b8; padding: 8px 10px 2px; }
  .md-card { background: #fff; border: 1px solid var(--border); border-radius: 10px; padding: 26px 32px; overflow-x: auto; }
  .md-body { line-height: 1.65; font-size: 14px; color: #1e293b; max-width: 920px; }
  .md-body h1 { font-size: 22px; margin: 0 0 12px; color: #0f172a; border-bottom: 2px solid var(--border); padding-bottom: 8px; }
  .md-body h2 { font-size: 17px; margin: 24px 0 10px; color: #0f172a; border-bottom: 1px solid var(--border); padding-bottom: 4px; }
  .md-body h3 { font-size: 14.5px; margin: 18px 0 8px; color: #1e293b; }
  .md-body p { margin: 8px 0; }
  .md-body ul, .md-body ol { margin: 8px 0 12px; padding-left: 22px; }
  .md-body li { margin: 4px 0; }
  .md-body blockquote { margin: 12px 0; padding: 8px 14px; border-left: 3px solid #2563eb; background: #f8fafc; color: #475569; }
  .md-body .tbl-wrap { overflow-x: auto; margin: 12px 0; border: 1px solid var(--border); border-radius: 8px; }
  .md-body table { margin: 0; font-size: 12.8px; width: 100%; border-collapse: collapse; }
  .md-body th { background: #f8fafc; padding: 8px 10px; border-bottom: 1px solid var(--border); white-space: nowrap; }
  .md-body td { padding: 7px 10px; border-bottom: 1px solid var(--border); }
  .md-body tr:last-child td { border-bottom: none; }
  .md-body img { max-width: 100%; height: auto; border: 1px solid var(--border); border-radius: 8px; margin: 10px 0; display: block; }
  .md-body code { background: #f1f5f9; padding: 1px 5px; border-radius: 4px; font-size: 12.5px; color: #0f172a; }
  .md-body pre { background: #0f172a; color: #e2e8f0; padding: 12px 14px; border-radius: 8px; overflow-x: auto; font-size: 12.5px; }
  .md-body pre code { background: transparent; color: inherit; padding: 0; }
</style>
</head>
<body>
<aside>
  <div class="brand">
    <div class="tag">Group F / Group 6</div>
    <h1>HTSA Analytics Hub</h1>
    <p>Inside Airbnb · London &amp; New York</p>
  </div>

  <div class="nav-section">Workspace</div>
  <button class="nav-btn active" onclick="openView('overview', 'Overview', this)">
    <span class="nav-icon">⌂</span> Overview
  </button>

  <div class="nav-section">Dashboards &amp; BI</div>
  <button class="nav-btn" onclick="openView('dashboard', 'BI Dashboard v1', this)">
    <span class="nav-icon">▦</span> BI Dashboard v1
  </button>
  <button class="nav-btn" onclick="openView('eda_figs', 'EDA Figures', this)">
    <span class="nav-icon">◧</span> EDA Figures
  </button>

  <div class="nav-section">Machine Learning</div>
  <button class="nav-btn" onclick="openView('predict', 'Price Predictor', this)">
    <span class="nav-icon">✦</span> Price Predictor
  </button>
  <button class="nav-btn" onclick="openView('ml_results', 'Model Comparison', this)">
    <span class="nav-icon">▤</span> Model Comparison
  </button>
  <button class="nav-btn" onclick="openView('ml_figs', 'ML Charts', this)">
    <span class="nav-icon">◨</span> ML Charts
  </button>

  <div class="nav-section">Documentation</div>
  <button class="nav-btn" onclick="openView('reports', 'Reports & Docs', this)">
    <span class="nav-icon">☰</span> Reports &amp; Docs
  </button>

  <div class="sidebar-footer">
    PySpark 4.2.1 · MLlib<br>
    127.0.0.1:8501
  </div>
</aside>

<div class="main-wrap">
  <div class="topbar">
    <div class="topbar-title" id="topbar-title">Overview</div>
  </div>

  <div class="content">
    <!-- OVERVIEW -->
    <div id="view-overview" class="view active">
      <div class="kpi-grid">
        <div class="kpi"><div class="lbl">Total Listings</div><div class="val">121,872</div><div class="hint">91,954 London · 29,918 NY</div></div>
        <div class="kpi"><div class="lbl">Scored Reviews</div><div class="val">3.2M+</div><div class="hint">VADER sentiment (English)</div></div>
        <div class="kpi"><div class="lbl">Best London Model</div><div class="val" id="kpi-lon">—</div><div class="hint" id="kpi-lon-sub">GBT · GBP (£)</div></div>
        <div class="kpi"><div class="lbl">Best New York Model</div><div class="val" id="kpi-ny">—</div><div class="hint" id="kpi-ny-sub">Random Forest · USD ($)</div></div>
      </div>

      <div class="card">
        <h2>Navigate the Project</h2>
        <p class="card-sub">All dashboards, live machine-learning inference, figures, and reports are unified in the sidebar.</p>
        <div class="quick-grid">
          <div class="quick-card" onclick="jumpTo('dashboard')">
            <h3>BI Dashboard v1 (Week 3)</h3>
            <p>Explore market pricing, seasonality occupancy proxy, guest sentiment trends, and complaint themes for London and New York.</p>
          </div>
          <div class="quick-card" onclick="jumpTo('predict')">
            <h3>Live ML Price Predictor (Week 4)</h3>
            <p>Test our saved PySpark MLlib models interactively by entering listing attributes, location, amenities, and sentiment.</p>
          </div>
          <div class="quick-card" onclick="jumpTo('ml_results')">
            <h3>Model Comparison &amp; RQ5</h3>
            <p>Review actual held-out test metrics across 4 tuned algorithms, the median baseline, and the sentiment ablation test.</p>
          </div>
          <div class="quick-card" onclick="jumpTo('eda_figs')">
            <h3>EDA Static Figures</h3>
            <p>Browse all 8 Week 3 charts saved under <code>reports/figures/week3/</code>.</p>
          </div>
          <div class="quick-card" onclick="jumpTo('ml_figs')">
            <h3>ML Diagnostic Figures</h3>
            <p>Inspect actual-vs-predicted plots, residual distributions, feature importances, and RQ5 ablation charts.</p>
          </div>
          <div class="quick-card" onclick="jumpTo('reports')">
            <h3>Academic Reports</h3>
            <p>Read Week 2, Week 3, and Week 4 Markdown reports right inside the app without switching windows.</p>
          </div>
        </div>
      </div>
    </div>

    <!-- BI DASHBOARD V1 -->
    <div id="view-dashboard" class="view">
      <div class="iframe-wrap">
        <iframe id="dash-iframe" src="/dashboard_v1.html" title="Week 3 Dashboard v1"></iframe>
      </div>
    </div>

    <!-- EDA FIGURES -->
    <div id="view-eda_figs" class="view">
      <div class="card">
        <h2>Week 3 Exploratory BI Figures</h2>
        <p class="card-sub">Generated by <code>python src/eda.py</code> from curated Parquet tables.</p>
        <div class="fig-grid" id="eda-fig-grid"></div>
      </div>
    </div>

    <!-- LIVE PREDICTOR -->
    <div id="view-predict" class="view">
      <div class="pred-layout">
        <div class="card">
          <h2>Enter Listing Details</h2>
          <div class="form-grid">
            <div><label for="city">City</label><select id="city" onchange="populateDropdowns()"><option value="london">London (GBP £)</option><option value="new_york">New York (USD $)</option></select></div>
            <div><label for="room_type">Room Type</label><select id="room_type"></select></div>
            <div><label for="neighbourhood_cleansed">Neighbourhood</label><select id="neighbourhood_cleansed"></select></div>
            <div><label for="property_type">Property Type</label><select id="property_type"></select></div>
            <div><label for="accommodates">Accommodates</label><input id="accommodates" type="number" min="1" max="16" value="4"></div>
            <div><label for="bedrooms">Bedrooms</label><input id="bedrooms" type="number" min="0" max="10" value="2"></div>
            <div><label for="bathrooms">Bathrooms</label><input id="bathrooms" type="number" min="0.5" max="8" step="0.5" value="1"></div>
            <div><label for="beds">Beds</label><input id="beds" type="number" min="1" max="16" value="2"></div>
            <div><label for="distance_to_center_km">Distance to Centre (km)</label><input id="distance_to_center_km" type="number" min="0.1" max="40" step="0.5" value="3.5"></div>
            <div><label for="minimum_nights">Minimum Nights</label><input id="minimum_nights" type="number" min="1" max="365" value="2"></div>
            <div><label for="amenity_count">Amenity Count</label><input id="amenity_count" type="number" min="1" max="100" value="32"></div>
            <div><label for="host_listings_count">Host Listings Count</label><input id="host_listings_count" type="number" min="1" max="200" value="1"></div>
            <div><label for="review_scores_rating">Avg Rating (1–5)</label><input id="review_scores_rating" type="number" min="1" max="5" step="0.1" value="4.8"></div>
            <div><label for="avg_sentiment">VADER Sentiment (−1..1)</label><input id="avg_sentiment" type="number" min="-1" max="1" step="0.05" value="0.72"></div>
            <div><label for="number_of_reviews">Number of Reviews</label><input id="number_of_reviews" type="number" min="0" max="1000" value="25"></div>
          </div>
          <div class="checks">
            <label><input id="host_is_superhost" type="checkbox" checked> Superhost</label>
            <label><input id="has_air_conditioning" type="checkbox" checked> Air Conditioning</label>
            <label><input id="has_kitchen" type="checkbox" checked> Kitchen</label>
            <label><input id="has_wifi" type="checkbox" checked> Wi-Fi</label>
            <label><input id="has_washer" type="checkbox" checked> Washer</label>
            <label><input id="has_free_parking" type="checkbox"> Free Parking</label>
          </div>
          <button id="predict-btn" class="btn-primary" onclick="predictPrice()">Predict Nightly Asking Price</button>
        </div>

        <div class="card">
          <h2>Predicted Nightly Price</h2>
          <div class="result-box">
            <div class="meta-out">Real-time PySpark MLlib inference</div>
            <div class="price-out" id="pred-price">—</div>
            <div class="meta-out" id="pred-meta">Adjust inputs and click Predict</div>
          </div>
          <div id="status-msg" style="margin-top:10px; font-size:12.5px; color:#dc2626;"></div>
        </div>
      </div>
    </div>

    <!-- MODEL RESULTS -->
    <div id="view-ml_results" class="view">
      <div id="results-container"></div>
    </div>

    <!-- ML FIGURES -->
    <div id="view-ml_figs" class="view">
      <div class="card">
        <h2>Week 4 ML Diagnostic Figures</h2>
        <p class="card-sub">Generated by <code>python -m ml.src.visualize</code> from held-out test predictions.</p>
        <div class="fig-grid" id="ml-fig-grid"></div>
      </div>
    </div>

    <!-- REPORTS -->
    <div id="view-reports" class="view">
      <div class="report-layout">
        <div class="report-list" id="report-bar"></div>
        <div class="md-card">
          <div class="md-body" id="report-content">Select a report from the list.</div>
        </div>
      </div>
    </div>
  </div>
</div>

<script>
let appData = null;

function openView(id, title, btn) {
  document.querySelectorAll('.view').forEach(v => v.classList.remove('active'));
  document.querySelectorAll('.nav-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('view-' + id).classList.add('active');
  if (btn) btn.classList.add('active');
  document.getElementById('topbar-title').textContent = title;
}

function jumpTo(id) {
  const btns = Array.from(document.querySelectorAll('.nav-btn'));
  const target = btns.find(b => (b.getAttribute('onclick') || '').includes("'" + id + "'"));
  if (target) target.click();
}

function setOptions(id, items, preferred) {
  const el = document.getElementById(id);
  el.innerHTML = '';
  items.forEach(v => {
    const o = document.createElement('option');
    o.value = v; o.textContent = v;
    if (preferred && v === preferred) o.selected = true;
    el.appendChild(o);
  });
}

function populateDropdowns() {
  const city = document.getElementById('city').value;
  const maps = appData.categories[city];
  setOptions('room_type', maps.room_type, 'Entire home/apt');
  setOptions('neighbourhood_cleansed', maps.neighbourhood_cleansed, city === 'london' ? 'Westminster' : 'Midtown');
  setOptions('property_type', maps.property_type, 'Entire rental unit');
}

function renderResults() {
  const container = document.getElementById('results-container');
  container.innerHTML = '';
  ['london', 'new_york'].forEach(city => {
    const c = appData.results.cities[city];
    if (!c) return;
    const rows = c.models.map(m => {
      const isBest = m.model_key === c.best_model.model_key && m.stage === 'tuned';
      return `<tr class="${isBest ? 'best' : ''}">
        <td>${m.model_name}</td><td>${m.stage}</td>
        <td>${m.cv_log_rmse ?? '—'}</td><td>${m.rmse.toFixed(2)}</td>
        <td>${m.mae.toFixed(2)}</td><td>${m.r2.toFixed(4)}</td>
        <td>${m.log_r2.toFixed(4)}</td><td>${m.mape_pct.toFixed(2)}%</td>
      </tr>`;
    }).join('');
    const abl = c.rq5_sentiment_ablation;
    container.innerHTML += `<div class="card">
      <h2>${city === 'london' ? 'London (GBP £)' : 'New York (USD $)'} — Best: ${c.best_model.model_name}</h2>
      <table>
        <thead><tr><th>Model</th><th>Stage</th><th>CV log RMSE</th><th>Test RMSE</th><th>Test MAE</th><th>Test R²</th><th>Test log R²</th><th>MAPE</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
      <p style="font-size:12.5px; color:#475569; margin-top:10px;">
        <strong>RQ5 Sentiment Ablation (${abl.model_architecture}):</strong>
        Core-Only RMSE = <strong>${abl.core_only_rmse.toFixed(2)}</strong> vs. Core+Sentiment RMSE = <strong>${abl.core_plus_sentiment_rmse.toFixed(2)}</strong>
        (Δ RMSE = ${abl.rmse_change >= 0 ? '+' : ''}${abl.rmse_change.toFixed(2)}, Δ R² = ${abl.r2_change >= 0 ? '+' : ''}${abl.r2_change.toFixed(4)}).
      </p>
    </div>`;
  });

  const lon = appData.results.cities.london.best_model;
  const ny = appData.results.cities.new_york.best_model;
  document.getElementById('kpi-lon').textContent = `£${lon.rmse.toFixed(2)}`;
  document.getElementById('kpi-lon-sub').textContent = `RMSE · R²=${lon.r2.toFixed(3)} · GBT`;
  document.getElementById('kpi-ny').textContent = `$${ny.rmse.toFixed(2)}`;
  document.getElementById('kpi-ny-sub').textContent = `RMSE · R²=${ny.r2.toFixed(3)} · Random Forest`;
}

function renderFigures(gridId, files, prefix) {
  const g = document.getElementById(gridId);
  g.innerHTML = files.map(f => `<div class="fig-card"><img src="${prefix}${f}" alt="${f}"><div class="cap">${f.replace(/\.png$/,'').replace(/_/g,' ')}</div></div>`).join('');
}

async function loadReport(key, btn) {
  document.querySelectorAll('.rep-btn').forEach(b => b.classList.remove('active'));
  if (btn) btn.classList.add('active');
  const box = document.getElementById('report-content');
  box.innerHTML = '<p style="color:#64748b;">Loading report...</p>';
  try {
    const res = await fetch('/api/report/' + key);
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || 'Failed to load report');
    box.innerHTML = data.html || '<p>Report not found.</p>';
    box.querySelectorAll('table').forEach(t => {
      const wrap = document.createElement('div');
      wrap.className = 'tbl-wrap';
      t.parentNode.insertBefore(wrap, t);
      wrap.appendChild(t);
    });
  } catch (err) {
    box.innerHTML = `<p style="color:#dc2626;">Could not load report: ${err.message}</p>`;
  }
}

function renderReportButtons() {
  const bar = document.getElementById('report-bar');
  bar.innerHTML = '';
  let lastGroup = '';
  appData.reports.forEach((r, i) => {
    if (r.group !== lastGroup) {
      const g = document.createElement('div');
      g.className = 'rep-group';
      g.textContent = r.group;
      bar.appendChild(g);
      lastGroup = r.group;
    }
    const btn = document.createElement('button');
    btn.className = 'rep-btn' + (i === 0 ? ' active' : '');
    btn.textContent = r.title;
    btn.onclick = () => loadReport(r.key, btn);
    bar.appendChild(btn);
    if (i === 0) loadReport(r.key, btn);
  });
}

async function predictPrice() {
  const btn = document.getElementById('predict-btn');
  const msg = document.getElementById('status-msg');
  btn.disabled = true; btn.textContent = 'Running PySpark MLlib model...'; msg.textContent = '';
  const payload = {
    city: document.getElementById('city').value,
    room_type: document.getElementById('room_type').value,
    neighbourhood_cleansed: document.getElementById('neighbourhood_cleansed').value,
    property_type: document.getElementById('property_type').value,
    accommodates: document.getElementById('accommodates').value,
    bedrooms: document.getElementById('bedrooms').value,
    bathrooms: document.getElementById('bathrooms').value,
    beds: document.getElementById('beds').value,
    distance_to_center_km: document.getElementById('distance_to_center_km').value,
    minimum_nights: document.getElementById('minimum_nights').value,
    amenity_count: document.getElementById('amenity_count').value,
    host_listings_count: document.getElementById('host_listings_count').value,
    review_scores_rating: document.getElementById('review_scores_rating').value,
    avg_sentiment: document.getElementById('avg_sentiment').value,
    number_of_reviews: document.getElementById('number_of_reviews').value,
    host_is_superhost: document.getElementById('host_is_superhost').checked,
    has_air_conditioning: document.getElementById('has_air_conditioning').checked,
    has_kitchen: document.getElementById('has_kitchen').checked,
    has_wifi: document.getElementById('has_wifi').checked,
    has_washer: document.getElementById('has_washer').checked,
    has_free_parking: document.getElementById('has_free_parking').checked
  };
  try {
    const res = await fetch('/api/predict', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
    const out = await res.json();
    if (!res.ok) throw new Error(out.error || 'Prediction failed');
    document.getElementById('pred-price').textContent = `${out.symbol}${out.predicted_price.toFixed(2)} / night`;
    document.getElementById('pred-meta').innerHTML = `${out.city_label} · <strong>${out.model_name}</strong><br>Test RMSE: ${out.symbol}${out.model_rmse.toFixed(2)} · MAE: ${out.symbol}${out.model_mae.toFixed(2)} · R²: ${out.model_r2.toFixed(3)}`;
  } catch (err) {
    msg.textContent = 'Error: ' + err.message;
  } finally {
    btn.disabled = false; btn.textContent = 'Predict Nightly Asking Price';
  }
}

(async () => {
  const res = await fetch('/api/metadata');
  appData = await res.json();
  populateDropdowns();
  renderResults();
  renderFigures('ml-fig-grid', appData.ml_figures, '/figures/ml/');
  renderFigures('eda-fig-grid', appData.eda_figures, '/figures/eda/');
  renderReportButtons();
})();
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        pass

    def _send_json(self, code: int, data: Any) -> None:
        raw = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _send_file(self, path: Path) -> None:
        if not path.exists() or not path.is_file():
            self.send_error(404, "File not found")
            return
        mime, _ = mimetypes.guess_type(str(path))
        raw = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", mime or "application/octet-stream")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:  # noqa: N802
        if self.path in ("/", "/index.html"):
            raw = HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        elif self.path == "/api/metadata":
            cats = {city: meta["preprocessing_artifacts"]["category_maps"] for city, meta in META.items()}
            reps = [{"key": k, "title": v["title"], "group": v["group"]} for k, v in REPORT_CATALOG.items() if v["path"].exists()]
            self._send_json(200, {
                "categories": cats,
                "results": RESULTS,
                "ml_figures": list_pngs(FIGURES_DIR),
                "eda_figures": list_pngs(WEEK3_FIGURES_DIR),
                "reports": reps,
            })
        elif self.path.startswith("/api/report/"):
            key = self.path.replace("/api/report/", "").strip()
            entry = REPORT_CATALOG.get(key)
            if not entry or not entry["path"].exists():
                self._send_json(404, {"error": "Report not found"})
                return
            md_text = entry["path"].read_text(encoding="utf-8")
            # Fix relative image paths so figures render inside the unified Web App
            md_text = md_text.replace("](figures/week3/", "](/figures/eda/")
            md_text = md_text.replace("](reports/figures/week3/", "](/figures/eda/")
            md_text = md_text.replace("](../ml/outputs/figures/", "](/figures/ml/")
            md_text = md_text.replace("](ml/outputs/figures/", "](/figures/ml/")
            html = markdown.markdown(md_text, extensions=["tables", "fenced_code", "sane_lists"])
            self._send_json(200, {"title": entry["title"], "html": html})
        elif self.path == "/dashboard_v1.html":
            self._send_file(BASE_DIR / "reports" / "dashboard_v1.html")
        elif self.path.startswith("/figures/ml/"):
            self._send_file(FIGURES_DIR / Path(self.path.replace("/figures/ml/", "")).name)
        elif self.path.startswith("/figures/eda/"):
            self._send_file(WEEK3_FIGURES_DIR / Path(self.path.replace("/figures/eda/", "")).name)
        else:
            self.send_error(404, "Not found")

    def do_POST(self) -> None:  # noqa: N802
        if self.path != "/api/predict":
            self.send_error(404, "Not found")
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            self._send_json(200, run_prediction(body))
        except Exception as exc:
            self._send_json(400, {"error": str(exc)})


def main() -> None:
    init_backend()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"[UI] HTSA Unified Analytics & ML Hub running at http://{HOST}:{PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[UI] Shutting down...", flush=True)
    finally:
        server.server_close()
        if SPARK is not None:
            SPARK.stop()


if __name__ == "__main__":
    main()
