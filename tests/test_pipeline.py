"""End-to-end Prefect flow check for ingest -> preprocess -> normalize -> eda."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
from prefect.testing.utilities import prefect_test_harness

import data_prep as prep
import eda as eda_mod
import pipeline


class PipelineEndToEndTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.out_dir = Path(self.temp.name) / "outputs"
        self.eda_dir = self.out_dir / "eda"

        raw = pd.read_csv(prep.DEFAULT_DATA_PATH)
        sample_path = Path(self.temp.name) / "sample_credit_risk.csv"
        sample = pd.concat(
            [raw[raw.loan_status == 0].head(120), raw[raw.loan_status == 1].head(80)],
            ignore_index=True,
        )
        sample.to_csv(sample_path, index=False)
        self.sample_path = sample_path

        for mod, attr, val in [
            (prep, "OUTPUT_DIR", self.out_dir),
            (eda_mod, "OUTPUT_DIR", self.eda_dir),
            (pipeline, "OUTPUT_DIR", self.out_dir),
        ]:
            p = patch.object(mod, attr, val)
            p.start()
            self.addCleanup(p.stop)

    def test_credit_risk_pipeline_end_to_end(self):
        with (
            prefect_test_harness(server_startup_timeout=120),
            patch.dict(os.environ, {"DATA_SOURCE": str(self.sample_path)}),
        ):
            summary = pipeline.credit_risk_pipeline()

        self.assertEqual(summary["status"], "success")
        self.assertEqual(summary["rows_raw"], 200)
        self.assertGreater(summary["rows_clean"], 0)
        self.assertEqual(summary["missing_after_cleaning"], 0)
        self.assertEqual(summary["scaled_features"], 7)
        self.assertIsNotNone(summary["flow_run_id"])

        self.assertTrue((self.out_dir / "credit_risk_clean.csv").is_file())
        self.assertTrue((self.out_dir / "credit_risk_scaled.csv").is_file())
        self.assertTrue((self.eda_dir / "report.html").is_file())
        self.assertTrue((self.eda_dir / "correlation.csv").is_file())
        self.assertTrue((self.eda_dir / "feature_importance.csv").is_file())

        persisted = json.loads((self.out_dir / "pipeline_summary.json").read_text(encoding="utf-8"))
        self.assertEqual(persisted["rows_clean"], summary["rows_clean"])
        self.assertEqual(persisted["flow_name"], "credit-risk-data-pipeline")
        self.assertEqual(persisted["flow_run_id"], summary["flow_run_id"])


if __name__ == "__main__":
    unittest.main()
