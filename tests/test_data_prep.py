"""Regression checks for the preprocessing data contract."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

import data_prep as prep


class DataContractTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        for name, value in [("OUTPUT_DIR", Path(self.temp.name))]:
            patcher = patch.object(prep, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        for name in ["get_run_logger", "create_table_artifact", "create_markdown_artifact"]:
            patcher = patch.object(prep, name)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.raw = pd.read_csv(prep.DEFAULT_DATA_PATH)

    def test_clean_and_scaled_outputs(self):
        original = self.raw.copy(deep=True)
        clean = prep.preprocess.fn(self.raw)
        pd.testing.assert_frame_equal(self.raw, original)
        self.assertEqual(clean.shape, (32416, 12))
        self.assertEqual(int(clean.isna().sum().sum()), 0)
        self.assertTrue(clean.loan_grade.cat.ordered)
        self.assertEqual(list(clean.loan_grade.cat.categories), list("ABCDEFG"))
        before_scaling = clean.copy(deep=True)
        scaled = prep.normalize.fn(clean)
        pd.testing.assert_frame_equal(clean, before_scaling)
        pd.testing.assert_series_equal(clean.loan_status, scaled.loan_status)
        features = [c for c in prep.NUMERIC_COLUMNS if c != prep.TARGET]
        self.assertTrue(((scaled[features] >= -1e-12) & (scaled[features] <= 1 + 1e-12)).all().all())

    def test_already_clean_input_needs_no_imputation(self):
        clean = prep.preprocess.fn(self.raw)
        result = prep.preprocess.fn(clean)
        self.assertEqual(int(result.isna().sum().sum()), 0)
        table = pd.read_csv(prep.OUTPUT_DIR / "missing_value_imputation.csv")
        self.assertTrue(table.empty)

    def test_invalid_target_and_grade_are_rejected(self):
        for column, value in [("loan_status", None), ("loan_status", 2), ("loan_grade", "H")]:
            with self.subTest(column=column, value=value):
                data = self.raw.copy()
                data.loc[0, column] = value
                with self.assertRaises(ValueError):
                    prep.preprocess.fn(data)


if __name__ == "__main__":
    unittest.main()
