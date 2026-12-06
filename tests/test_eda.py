"""Check the boundaries that can change EDA results silently."""

import unittest

import numpy as np
import pandas as pd

from eda import bin_summary, encode_features
from data_prep import TARGET
from eda import FEATURES


class EdaTests(unittest.TestCase):
    def test_encoding_preserves_rows_and_excludes_target(self):
        data = pd.DataFrame({c: [1, 2, 3] for c in FEATURES}, index=[8, 3, 11])
        data["loan_grade"] = ["G", "A", "C"]
        data["cb_person_default_on_file"] = ["Y", "N", "Y"]
        data["person_home_ownership"] = ["RENT", "OWN", "RENT"]
        data["loan_intent"] = ["MEDICAL", "VENTURE", "MEDICAL"]
        data[TARGET] = [1, 0, 1]
        before = data.copy(deep=True)
        encoded, groups = encode_features(data)
        pd.testing.assert_frame_equal(data, before)
        self.assertEqual(encoded.index.tolist(), [8, 3, 11])
        self.assertNotIn(TARGET, encoded.columns)
        self.assertEqual(encoded.loan_grade.tolist(), [6, 0, 2])
        self.assertEqual(encoded.cb_person_default_on_file.tolist(), [1, 0, 1])
        self.assertEqual(encoded.filter(like="person_home_ownership=").sum(axis=1).tolist(), [1, 1, 1])
        self.assertEqual(set(groups), set(encoded.columns))
        data.loc[8, "loan_grade"] = "H"
        with self.assertRaises(ValueError):
            encode_features(data)

    def test_bins_include_boundaries_and_keep_empty_bands(self):
        data = pd.DataFrame({"ratio": [0, .1, .10001, .2, .8], TARGET: [0, 1, 0, 1, 1]})
        result = bin_summary(data, "ratio", [-np.inf, .1, .2, .3, np.inf], ["low", "mid", "empty", "high"])
        self.assertEqual(result["count"].tolist(), [2, 2, 0, 1])
        self.assertEqual(result.defaults.tolist(), [1, 1, 0, 1])
        self.assertTrue(pd.isna(result.loc[2, "default_rate"]))
        self.assertEqual(int(result["count"].sum()), len(data))


if __name__ == "__main__":
    unittest.main()
