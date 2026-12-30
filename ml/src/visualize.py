"""Generate publication-grade diagnostic visualizations from actual Week 4 ML outputs."""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from ml.config.ml_config import CITY_CURRENCY, CITY_LABELS, FIGURES_DIR, METRICS_DIR, PREDICTIONS_DIR, ensure_ml_dirs

plt.rcParams.update(
    {
        "font.size": 9.5,
        "axes.titlesize": 11,
        "axes.titleweight": "bold",
        "axes.grid": True,
        "grid.alpha": 0.25,
        "figure.dpi": 150,
    }
)


def plot_model_comparison(df: pd.DataFrame, out_path: Path) -> None:
    """Bar chart comparing RMSE (currency scale) and R² across tuned models + baseline."""
    fig, axes = plt.subplots(2, 2, figsize=(12, 8))
    for i, city in enumerate(["london", "new_york"]):
        sub = df[
            (df["city"] == city)
            & (df["feature_set"] == "core_plus_sentiment")
            & (df["stage"].isin(["baseline", "tuned"]))
        ].sort_values("rmse", ascending=True)

        labels = [n.replace(" Regressor", "").replace(" (ElasticNet)", "") for n in sub["model_name"]]
        colors = ["#94a3b8" if s == "baseline" else "#1d4ed8" for s in sub["stage"]]

        # RMSE
        ax_r = axes[0, i]
        bars = ax_r.barh(labels, sub["rmse"], color=colors)
        ax_r.invert_yaxis()
        ax_r.set_title(f"{CITY_LABELS[city]} — Test RMSE ({CITY_CURRENCY[city]}, lower is better)")
        ax_r.set_xlabel("RMSE")
        for b, val in zip(bars, sub["rmse"]):
            ax_r.text(val + max(sub["rmse"]) * 0.01, b.get_y() + b.get_height() / 2, f"{val:.1f}", va="center", fontsize=8.5)

        # R2
        ax_r2 = axes[1, i]
        bars2 = ax_r2.barh(labels, sub["r2"], color=colors)
        ax_r2.invert_yaxis()
        ax_r2.set_title(f"{CITY_LABELS[city]} — Test R² (currency scale, higher is better)")
        ax_r2.set_xlabel("R²")
        ax_r2.set_xlim(min(0.0, sub["r2"].min() - 0.05), min(1.0, max(0.5, sub["r2"].max() + 0.12)))
        for b, val in zip(bars2, sub["r2"]):
            ax_r2.text(max(val, 0) + 0.01, b.get_y() + b.get_height() / 2, f"{val:.3f}", va="center", fontsize=8.5)

    plt.suptitle("Week 4 Model Comparison: Tuned Spark MLlib Regressors vs. Median Baseline", fontsize=13, fontweight="bold")
    plt.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)


def plot_actual_vs_predicted(city: str, pred_df: pd.DataFrame, model_name: str, out_path: Path) -> None:
    """Actual vs. predicted price scatter (sampled for readability) with y=x reference."""
    sample = pred_df.sample(n=min(4000, len(pred_df)), random_state=42)
    max_val = float(max(sample["actual_price"].max(), sample["pred_price"].max()))
    fig, ax = plt.subplots(figsize=(6.8, 5.8))
    ax.scatter(sample["actual_price"], sample["pred_price"], alpha=0.22, s=10, color="#1d4ed8", edgecolors="none")
    ax.plot([0, max_val], [0, max_val], color="#dc2626", linestyle="--", linewidth=1.6, label="Ideal (y = x)")
    ax.set_title(f"{CITY_LABELS[city]}: Actual vs. Predicted Price ({model_name})")
    ax.set_xlabel(f"Actual Price ({CITY_CURRENCY[city]})")
    ax.set_ylabel(f"Predicted Price ({CITY_CURRENCY[city]})")
    ax.legend()
    plt.tight_layout()
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)


def plot_residuals(city: str, pred_df: pd.DataFrame, model_name: str, out_path: Path) -> None:
    """Residual vs. predicted and residual distribution histogram."""
    sample = pred_df.sample(n=min(5000, len(pred_df)), random_state=42)
    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.6))

    axes[0].scatter(sample["pred_price"], sample["residual"], alpha=0.2, s=9, color="#0f766e", edgecolors="none")
    axes[0].axhline(0, color="#dc2626", linestyle="--", linewidth=1.4)
    axes[0].set_title(f"{CITY_LABELS[city]} — Residuals vs. Predicted")
    axes[0].set_xlabel(f"Predicted Price ({CITY_CURRENCY[city]})")
    axes[0].set_ylabel(f"Residual: Actual − Predicted ({CITY_CURRENCY[city]})")

    res = pred_df["residual"]
    lo, hi = np.percentile(res, [1, 99])
    clipped = res[(res >= lo) & (res <= hi)]
    axes[1].hist(clipped, bins=50, color="#1d4e89", alpha=0.85, edgecolor="white")
    axes[1].axvline(0, color="#dc2626", linestyle="--", linewidth=1.4)
    axes[1].set_title(f"{CITY_LABELS[city]} — Error Distribution (1st–99th pct)")
    axes[1].set_xlabel(f"Residual ({CITY_CURRENCY[city]})")
    axes[1].set_ylabel("Count")

    plt.suptitle(f"{CITY_LABELS[city]} Residual Diagnostics — {model_name}", fontsize=12, fontweight="bold")
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)


def plot_feature_importance(city: str, fi_df: pd.DataFrame, model_name: str, out_path: Path, top_n: int = 18) -> None:
    """Horizontal bar chart of top N feature importances."""
    top = fi_df.head(top_n).copy()
    fig, ax = plt.subplots(figsize=(8.2, 6.0))
    ax.barh(top["feature"], top["importance"], color="#1d4ed8")
    ax.invert_yaxis()
    ax.set_title(f"{CITY_LABELS[city]} — Top {len(top)} Features ({model_name})")
    ax.set_xlabel("Relative Importance / |Coefficient|")
    plt.tight_layout()
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)


def plot_rq5_ablation(summary: dict, out_path: Path) -> None:
    """Compare Core-Only vs Core+Sentiment RMSE for London and New York."""
    cities = [c for c in ["london", "new_york"] if c in summary["cities"]]
    core_rmse = [summary["cities"][c]["rq5_sentiment_ablation"]["core_only_rmse"] for c in cities]
    sent_rmse = [summary["cities"][c]["rq5_sentiment_ablation"]["core_plus_sentiment_rmse"] for c in cities]
    x = np.arange(len(cities))
    w = 0.34

    fig, ax = plt.subplots(figsize=(7.5, 4.6))
    b1 = ax.bar(x - w / 2, core_rmse, width=w, color="#64748b", label="Core Listing + Calendar Only")
    b2 = ax.bar(x + w / 2, sent_rmse, width=w, color="#0d9488", label="Core + Review & Sentiment")
    ax.set_xticks(x)
    ax.set_xticklabels([f"{CITY_LABELS[c]} ({CITY_CURRENCY[c]})" for c in cities])
    ax.set_ylabel("Test RMSE (local currency, lower is better)")
    ax.set_title("RQ5 Ablation: Does Adding Sentiment Improve Price Prediction?")
    ax.legend()
    for bars in [b1, b2]:
        for b in bars:
            ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 1.5, f"{b.get_height():.2f}", ha="center", va="bottom", fontsize=9)
    plt.tight_layout()
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    ensure_ml_dirs()
    results_path = METRICS_DIR / "week4_ml_results.json"
    comp_path = METRICS_DIR / "model_comparison.csv"
    summary = json.loads(results_path.read_text(encoding="utf-8"))
    comp_df = pd.read_csv(comp_path)

    plot_model_comparison(comp_df, FIGURES_DIR / "fig01_model_comparison.png")
    plot_rq5_ablation(summary, FIGURES_DIR / "fig05_rq5_ablation.png")

    for city in ["london", "new_york"]:
        if city not in summary["cities"]:
            continue
        best_name = summary["cities"][city]["best_model"]["model_name"]
        pred_df = pd.read_csv(PREDICTIONS_DIR / f"{city}_best_model_test_predictions.csv")
        fi_df = pd.read_csv(METRICS_DIR / f"{city}_feature_importance.csv")
        plot_actual_vs_predicted(city, pred_df, best_name, FIGURES_DIR / f"fig02_{city}_actual_vs_pred.png")
        plot_residuals(city, pred_df, best_name, FIGURES_DIR / f"fig03_{city}_residuals.png")
        plot_feature_importance(city, fi_df, best_name, FIGURES_DIR / f"fig04_{city}_feature_importance.png")

    print(f"Generated Week 4 ML figures in {FIGURES_DIR}")


if __name__ == "__main__":
    main()
