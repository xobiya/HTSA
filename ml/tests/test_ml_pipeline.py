"""Automated tests for the Week 4 ML pipeline (stdlib unittest)."""
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from ml.config.ml_config import (
    CITIES,
    LEAKAGE_COLS,
    LISTING_MASTER_PATH,
    METRICS_DIR,
    MODELS_DIR,
)
from ml.src.data_loader import build_ml_spark_session, load_listing_master_pandas
from ml.src.evaluate import compute_regression_metrics_numpy
from ml.src.feature_engineering import add_engineered_features, get_engineered_feature_names
from ml.src.predict import predict_nightly_price
from ml.src.preprocessing import (
    add_log_target,
    apply_numeric_medians,
    apply_rare_category_maps,
    cast_booleans_to_int,
    fill_missing_categoricals,
)


class TestDataAndMetrics(unittest.TestCase):
    def test_listing_master_exists_and_has_no_duplicates(self):
        self.assertTrue(LISTING_MASTER_PATH.exists())
        df = load_listing_master_pandas(valid_price_only=True)
        self.assertGreater(len(df), 50000)
        self.assertEqual(df.duplicated(subset=["city", "listing_id"]).sum(), 0)
        self.assertTrue(set(CITIES).issubset(set(df["city"].unique())))

    def test_regression_metrics_exact_match(self):
        y = np.array([100.0, 200.0, 300.0])
        m = compute_regression_metrics_numpy(y, y)
        self.assertEqual(m["mae"], 0.0)
        self.assertEqual(m["mse"], 0.0)
        self.assertEqual(m["rmse"], 0.0)
        self.assertEqual(m["r2"], 1.0)

    def test_regression_metrics_known_error(self):
        y_true = np.array([100.0, 200.0])
        y_pred = np.array([110.0, 190.0])
        m = compute_regression_metrics_numpy(y_true, y_pred)
        self.assertAlmostEqual(m["mae"], 10.0, places=4)
        self.assertAlmostEqual(m["rmse"], 10.0, places=4)
        self.assertAlmostEqual(m["r2"], 0.96, places=4)

    def test_no_leakage_in_selected_features(self):
        for city in CITIES:
            meta_file = MODELS_DIR / city / "preprocessing_artifacts.json"
            if meta_file.exists():
                import json
                meta = json.loads(meta_file.read_text(encoding="utf-8"))
                selected = set(meta["selected_numeric_features"])
                overlap = selected.intersection(set(LEAKAGE_COLS))
                self.assertEqual(overlap, set(), f"Leakage columns found in {city}: {overlap}")


class TestSparkPreprocessingAndPrediction(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = build_ml_spark_session("HTSA-Week4-ML-Tests")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_preprocessing_and_feature_engineering(self):
        pdf = pd.DataFrame(
            [
                {
                    "listing_id": 1,
                    "room_type": "Entire home/apt",
                    "neighbourhood_cleansed": "Westminster",
                    "property_type": "Entire rental unit",
                    "accommodates": 4,
                    "bedrooms": 2.0,
                    "bathrooms": 1.0,
                    "beds": 2,
                    "minimum_nights": 2,
                    "calculated_host_listings_count": 3,
                    "distance_to_center_km": 2.5,
                    "price_capped": 250.0,
                    "host_is_superhost": True,
                    "review_count_total": 10,
                    "review_count_english": 9,
                    "share_positive": 0.9,
                    "share_negative": 0.1,
                    "last_review_date": None,
                    "review_scores_rating": 4.8,
                },
                {
                    "listing_id": 2,
                    "room_type": None,
                    "neighbourhood_cleansed": "RareArea",
                    "property_type": "Treehouse",
                    "accommodates": 2,
                    "bedrooms": None,
                    "bathrooms": 1.0,
                    "beds": 1,
                    "minimum_nights": 30,
                    "calculated_host_listings_count": 1,
                    "distance_to_center_km": 12.0,
                    "price_capped": 90.0,
                    "host_is_superhost": None,
                    "review_count_total": 0,
                    "review_count_english": 0,
                    "share_positive": None,
                    "share_negative": None,
                    "last_review_date": None,
                    "review_scores_rating": None,
                },
            ]
        )
        sdf = self.spark.createDataFrame(pdf)
        sdf = add_log_target(sdf)
        sdf = add_engineered_features(sdf, city="london", include_sentiment=True)
        sdf = cast_booleans_to_int(sdf, ["host_is_superhost"])
        sdf = fill_missing_categoricals(sdf, ["room_type", "neighbourhood_cleansed"])
        sdf = apply_rare_category_maps(sdf, {"neighbourhood_cleansed": ["Westminster"]})
        sdf = apply_numeric_medians(sdf, {"bedrooms": 1.0})

        rows = {r["listing_id"]: r.asDict() for r in sdf.collect()}
        self.assertAlmostEqual(rows[1]["log_price_capped"], np.log1p(250.0), places=5)
        self.assertEqual(rows[1]["beds_per_guest"], 0.5)
        self.assertEqual(rows[1]["is_multi_listing_host"], 1.0)
        self.assertEqual(rows[1]["short_stay_allowed"], 1.0)
        self.assertAlmostEqual(rows[1]["sentiment_balance"], 0.8, places=5)
        self.assertEqual(rows[2]["room_type"], "UNKNOWN")
        self.assertEqual(rows[2]["neighbourhood_cleansed"], "OTHER")
        self.assertEqual(rows[2]["bedrooms"], 1.0)
        self.assertEqual(rows[2]["host_is_superhost"], 0.0)
        self.assertEqual(rows[2]["short_stay_allowed"], 0.0)
        for col in get_engineered_feature_names(include_sentiment=True):
            self.assertIn(col, rows[1])

    def test_saved_model_prediction_smoke(self):
        for city in CITIES:
            model_dir = MODELS_DIR / city / "best_model"
            if not model_dir.exists():
                self.skipTest(f"Saved model not found for {city}")
            sample = (
                self.spark.read.parquet(str(LISTING_MASTER_PATH))
                .filter(f"city = '{city}' AND price_is_valid = true")
                .limit(10)
            )
            preds = predict_nightly_price(self.spark, sample, city=city).collect()
            self.assertEqual(len(preds), 10)
            for r in preds:
                self.assertGreaterEqual(r["predicted_price"], 0.0)
                self.assertTrue(np.isfinite(r["predicted_price"]))

    def test_metrics_artifacts_present(self):
        self.assertTrue((METRICS_DIR / "week4_ml_results.json").exists())
        self.assertTrue((METRICS_DIR / "model_comparison.csv").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
