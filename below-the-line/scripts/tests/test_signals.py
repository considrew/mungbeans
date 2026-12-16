"""
Offline tests for numbers the site publishes: RSI, 200-week touch episodes and
weekly crossings. Run from below-the-line/: python -m unittest discover -s scripts/tests
"""
import sys
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from update_stocks import calculate_rsi, detect_crossings, find_historical_touches  # noqa: E402


def weekly(prices, wma):
    idx = pd.date_range("2020-01-03", periods=len(prices), freq="W-FRI")
    df = pd.DataFrame({"adjusted_close": prices, "WMA_200": wma}, index=idx)
    df["pct_from_wma"] = (df["adjusted_close"] - df["WMA_200"]) / df["WMA_200"] * 100
    return df


class RsiTest(unittest.TestCase):
    def test_steady_riser_is_100_not_0(self):
        rsi = calculate_rsi(pd.Series(np.arange(1.0, 31.0)))
        self.assertAlmostEqual(rsi.iloc[-1], 100.0)

    def test_steady_faller_is_0(self):
        rsi = calculate_rsi(pd.Series(np.arange(30.0, 0.0, -1.0)))
        self.assertAlmostEqual(rsi.iloc[-1], 0.0)

    def test_flat_is_50_and_warmup_is_nan(self):
        rsi = calculate_rsi(pd.Series([10.0] * 20))
        self.assertTrue(np.isnan(rsi.iloc[5]))
        self.assertAlmostEqual(rsi.iloc[-1], 50.0)

    def test_alternating_moves_are_balanced(self):
        prices = pd.Series([10.0 + (i % 2) for i in range(30)])
        self.assertAlmostEqual(calculate_rsi(prices).iloc[-1], 50.0, delta=4)


class TouchesTest(unittest.TestCase):
    def test_one_week_bounce_does_not_split_an_episode(self):
        # above x3, below x3, above x1 (bounce), below x2, above x5
        prices = [110, 110, 110, 90, 85, 92, 101, 95, 94, 105, 106, 107, 108, 109]
        touches = find_historical_touches(weekly(prices, [100.0] * len(prices)))
        self.assertEqual(len(touches), 1)
        self.assertEqual(touches[0]["weeks_below"], 6)
        self.assertEqual(touches[0]["max_depth"], 15.0)
        self.assertFalse(touches[0]["ongoing"])

    def test_two_separate_episodes_and_an_ongoing_one(self):
        prices = [110, 90, 105, 106, 110, 80, 108, 109, 110, 95, 96]
        touches = find_historical_touches(weekly(prices, [100.0] * len(prices)))
        self.assertEqual(len(touches), 3)
        self.assertTrue(touches[-1]["ongoing"])


class CrossingsTest(unittest.TestCase):
    def test_new_crossings_and_split_hold(self):
        current = [
            {"symbol": "AAA", "below_line": True, "pct_from_wma": -3.0},
            {"symbol": "BBB", "below_line": False, "pct_from_wma": 2.0},
            {"symbol": "CCC", "below_line": True, "pct_from_wma": -60.0, "suspect_split": True},
            {"symbol": "DDD", "below_line": True, "pct_from_wma": -9.0},
            {"symbol": "NEW", "below_line": True, "pct_from_wma": -1.0},
        ]
        previous = {
            "AAA": {"below_line": False},
            "BBB": {"below_line": True},
            "CCC": {"below_line": False},
            "DDD": {"below_line": False},
        }
        out = detect_crossings(current, previous)
        self.assertEqual([s["symbol"] for s in out["newly_below"]], ["DDD", "AAA"])
        self.assertEqual([s["symbol"] for s in out["newly_recovered"]], ["BBB"])
        self.assertEqual(out["held_split_artifacts"], ["CCC"])


if __name__ == "__main__":
    unittest.main()
