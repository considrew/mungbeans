"""
Offline tests for update_deep_dive_performance.py: the yfinance fallback for
tickers outside stocks.json, the "no longer priced" note, and split adjustment.
yfinance is replaced with a fake, so nothing touches the network.
Run from below-the-line/: python -m unittest discover -s scripts/tests
"""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd
from yfinance.exceptions import YFPricesMissingError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import update_deep_dive_performance as dd  # noqa: E402

TZ = "America/New_York"


def closes(*pairs):
    """History frame like yf.Ticker.history: tz-aware index, Close column."""
    idx = pd.DatetimeIndex([pd.Timestamp(d, tz=TZ) for d, _ in pairs])
    return pd.DataFrame({"Close": [c for _, c in pairs]}, index=idx)


def splits(*pairs):
    """Split series like yf.Ticker.splits: ratio 2.0 means 2-for-1."""
    idx = pd.DatetimeIndex([pd.Timestamp(d, tz=TZ) for d, _ in pairs])
    return pd.Series([r for _, r in pairs], index=idx, dtype=float)


class FakeTicker:
    def __init__(self, history=None, split_series=None, error=None):
        self._history = history if history is not None else pd.DataFrame()
        self.splits = split_series if split_series is not None else pd.Series(dtype=float)
        self._error = error
        self.history_calls = 0

    def history(self, period=None, **kwargs):
        self.history_calls += 1
        if self._error:
            raise self._error
        return self._history


class FakeYf:
    def __init__(self, tickers):
        self.tickers = tickers

    def Ticker(self, symbol):
        return self.tickers.get(symbol, FakeTicker())


def frontmatter_of(path):
    fm, _ = dd.extract_frontmatter(path.read_text())
    return fm


class DeepDivePerformanceTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def article(self, frontmatter):
        path = self.dir / "article.md"
        path.write_text(f"---\n{frontmatter.strip()}\n---\nBody text.\n")
        return path

    def run_file(self, path, cache, tickers):
        with mock.patch.object(dd, "yf", FakeYf(tickers)):
            return dd.process_file(path, dd.PriceSource(cache))

    def field(self, path, name):
        return dd.get_field(frontmatter_of(path), name)

    def test_ticker_missing_from_stocks_json_is_priced_from_yfinance(self):
        path = self.article('''
date: 2026-03-14
ticker: "IRDM"
ticker_b: "SATS"
performance_price_at_publish: "$24.86"
performance_price_at_publish_b: "$108.34"
performance_since_b: "-10.1%"
performance_price_current_b: "$97.39"
performance_as_of: "2026-12-12"
''')
        fake_sats = FakeTicker(history=closes(("2026-12-10", 120.0), ("2026-12-11", 119.17)))
        self.run_file(path, {"IRDM": (45.68, "2026-12-12")}, {"SATS": fake_sats})

        self.assertEqual(self.field(path, "performance_since"), "+83.7%")
        self.assertEqual(self.field(path, "performance_as_of"), "2026-12-12")
        self.assertEqual(self.field(path, "performance_since_b"), "+10.0%")
        self.assertEqual(self.field(path, "performance_price_current_b"), "$119.17")
        self.assertEqual(self.field(path, "performance_as_of_b"), "2026-12-11")
        self.assertIsNone(self.field(path, "performance_note_b"))
        self.assertEqual(fake_sats.history_calls, 1)

    def test_unpriceable_ticker_gets_note_and_loses_stale_figures(self):
        path = self.article('''
date: 2026-03-14
ticker: "IRDM"
ticker_b: "SATS"
performance_price_at_publish: "$24.86"
performance_price_at_publish_b: "$108.34"
performance_since_b: "-10.1%"
performance_price_current_b: "$97.39"
performance_as_of_b: "2026-06-06"
performance_as_of: "2026-12-12"
''')
        delisted = FakeTicker(error=YFPricesMissingError("SATS", ""))
        summary = self.run_file(path, {"IRDM": (45.68, "2026-12-12")}, {"SATS": delisted})

        fm = frontmatter_of(path)
        self.assertEqual(dd.get_field(fm, "performance_note_b"), "no longer priced")
        self.assertNotIn("performance_since_b", fm)
        self.assertNotIn("performance_price_current_b", fm)
        self.assertNotIn("performance_as_of_b", fm)
        # The publish price and the primary ticker are untouched.
        self.assertEqual(dd.get_field(fm, "performance_price_at_publish_b"), "$108.34")
        self.assertEqual(dd.get_field(fm, "performance_since"), "+83.7%")
        self.assertEqual(summary["statuses"]["SATS"], "unpriced")

    def test_empty_history_also_counts_as_unpriced_for_primary(self):
        path = self.article('''
date: 2026-05-16
ticker: "CGEN"
performance_price_at_publish: "$2.75"
performance_since: "+5.0%"
performance_as_of: "2026-06-06"
''')
        self.run_file(path, {}, {"CGEN": FakeTicker(history=pd.DataFrame())})

        fm = frontmatter_of(path)
        self.assertEqual(dd.get_field(fm, "performance_note"), "no longer priced")
        self.assertNotIn("performance_since:", fm)
        self.assertNotIn("performance_as_of:", fm)

    def test_note_is_cleared_once_the_ticker_prices_again(self):
        path = self.article('''
date: 2026-05-16
ticker: "CGEN"
performance_price_at_publish: "$2.75"
performance_note: "no longer priced"
''')
        self.run_file(path, {}, {"CGEN": FakeTicker(history=closes(("2026-12-11", 3.30)))})

        self.assertEqual(self.field(path, "performance_since"), "+20.0%")
        self.assertIsNone(self.field(path, "performance_note"))

    def test_request_error_leaves_fields_alone(self):
        path = self.article('''
date: 2026-05-22
ticker: "NVEC"
ticker_b: "MRAM"
performance_price_at_publish: "$89.74"
performance_price_at_publish_b: "$33.68"
performance_since_b: "-3.0%"
performance_as_of_b: "2026-12-05"
''')
        down = FakeTicker(error=ConnectionError("proxy reset"))
        summary = self.run_file(path, {"NVEC": (77.08, "2026-12-12")}, {"MRAM": down})

        self.assertEqual(self.field(path, "performance_since_b"), "-3.0%")
        self.assertEqual(self.field(path, "performance_as_of_b"), "2026-12-05")
        self.assertIsNone(self.field(path, "performance_note_b"))
        self.assertEqual(summary["statuses"]["MRAM"], "failed")

    def test_two_for_one_split_after_publish_is_not_a_50_percent_loss(self):
        path = self.article('''
date: 2026-05-02
ticker: "DPZ"
ticker_b: "LAMR"
performance_price_at_publish: "$200.00"
performance_price_at_publish_b: "$140.00"
''')
        tickers = {
            # Split before publish is already in the publish price; ignore it.
            "DPZ": FakeTicker(split_series=splits(("2020-01-10", 3.0), ("2026-08-11", 2.0))),
            "LAMR": FakeTicker(split_series=splits(("2026-05-02", 2.0))),  # on publish day: ignore
        }
        cache = {"DPZ": (105.0, "2026-12-12"), "LAMR": (147.0, "2026-12-12")}
        self.run_file(path, cache, tickers)

        # 200 / 2 = 100 on today's share basis, so 105 is +5%, not -47.5%.
        self.assertEqual(self.field(path, "performance_since"), "+5.0%")
        self.assertEqual(self.field(path, "performance_price_at_publish"), "$200.00")
        self.assertEqual(self.field(path, "performance_since_b"), "+5.0%")

    def test_split_factor_multiplies_and_skips_absurd_ratios(self):
        published = dd.parse_date("2026-01-05T09:00:00Z")
        ticker = FakeTicker(split_series=splits(
            ("2026-03-01", 2.0), ("2026-06-01", 0.1), ("2026-09-01", 500.0)))
        with mock.patch.object(dd, "yf", FakeYf({"ABC": ticker})):
            factor = dd.PriceSource({}).split_factor("ABC", published)
        self.assertAlmostEqual(factor, 0.2)

    def test_spinoff_adjustment_is_not_treated_as_a_split(self):
        # Yahoo books spinoffs as fractional "splits" (SPGI 1.057, LILA 1.472).
        published = dd.parse_date("2026-03-14")
        ticker = FakeTicker(split_series=splits(("2026-07-01", 1.057), ("2026-08-03", 1.5)))
        with mock.patch.object(dd, "yf", FakeYf({"SPGI": ticker})):
            factor = dd.PriceSource({}).split_factor("SPGI", published)
        self.assertAlmostEqual(factor, 1.5)
        for ratio in (2.0, 3.0, 1.5, 1.25, 0.1, 0.05, 1 / 15):
            self.assertTrue(dd.is_share_split(ratio), ratio)
        for ratio in (1.057, 1.472, 0.93):
            self.assertFalse(dd.is_share_split(ratio), ratio)


if __name__ == "__main__":
    unittest.main()
