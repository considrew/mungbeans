#!/usr/bin/env python3
"""
Below The Line - Deep Dive Performance Updater

Reads all deep-dive markdown files and updates performance frontmatter.

Prices come from the already-generated stocks.json. Tickers outside the stock
universe fall back to yfinance's last 5 days of closes. Each ticker slot gets
its own performance_as_of[_<suffix>]; a ticker with no recent price gets
performance_note[_<suffix>]: "no longer priced" and loses its old return.

Returns are split-adjusted: the nominal publish price is divided by the
product of yfinance split ratios with an ex-date after the article's `date`,
so a 2-for-1 split doesn't read as -50%.

Run weekly as part of the build-deploy workflow (after update_stocks.py).
"""
from __future__ import annotations

import json
import re
import sys
from datetime import date, datetime
from pathlib import Path

import yfinance as yf
from yfinance.exceptions import YFTickerMissingError

# Paths relative to this script's location (below-the-line/scripts/)
SITE_ROOT = Path(__file__).parent.parent
CONTENT_DIR = SITE_ROOT / "content" / "deep-dives"
STOCKS_JSON = SITE_ROOT / "assets" / "data" / "stocks.json"


def load_price_cache() -> dict[str, tuple[float, str]]:
    """
    Build a ticker -> (close_price, last_updated) map from stocks.json.

    This uses the data the main pipeline JUST generated — no API calls needed.
    """
    if not STOCKS_JSON.exists():
        print(f"ERROR: stocks.json not found at {STOCKS_JSON}")
        print("  This script must run AFTER update_stocks.py generates stocks.json.")
        sys.exit(1)

    with open(STOCKS_JSON) as f:
        data = json.load(f)

    as_of = data.get("generated_iso", datetime.now().strftime("%Y-%m-%d"))
    cache = {}
    for stock in data.get("stocks", []):
        symbol = stock.get("symbol")
        close = stock.get("close")
        if symbol and close is not None:
            cache[symbol] = (float(close), as_of)

    print(f"  Loaded {len(cache)} prices from stocks.json (as of {as_of})")
    return cache


def extract_frontmatter(text: str) -> tuple[str, str]:
    """Split a markdown file into frontmatter and body."""
    match = re.match(r"^---\n(.*?\n)---\n(.*)$", text, re.DOTALL)
    if not match:
        raise ValueError("No valid frontmatter found")
    return match.group(1), match.group(2)


def get_field(frontmatter: str, field: str) -> str | None:
    """Extract a single YAML field value (unquoted)."""
    match = re.search(rf'^{field}:\s*"?([^"\n]+)"?\s*$', frontmatter, re.MULTILINE)
    return match.group(1).strip() if match else None


def set_field(frontmatter: str, field: str, value: str) -> str:
    """Set a YAML field value (quoted) — only updates existing fields."""
    pattern = rf'^({field}:\s*).*$'
    return re.sub(pattern, rf'\1"{value}"', frontmatter, count=1, flags=re.MULTILINE)


def upsert_field(frontmatter: str, field: str, value: str) -> str:
    """Set a YAML field (quoted), inserting it at the end if it doesn't exist.

    set_field silently does nothing when the field is absent; upsert_field
    guarantees the field lands in the frontmatter on first write.
    """
    pattern = rf'^({field}:\s*).*$'
    if re.search(pattern, frontmatter, re.MULTILINE):
        return re.sub(pattern, rf'\1"{value}"', frontmatter, count=1, flags=re.MULTILINE)
    return frontmatter.rstrip('\n') + f'\n{field}: "{value}"\n'


def remove_field(frontmatter: str, field: str) -> str:
    """Delete a top-level YAML field line if present."""
    return re.sub(rf'^{field}:.*\n?', '', frontmatter, count=1, flags=re.MULTILINE)


# Suffixes for multi-ticker articles (primary has no suffix)
TICKER_SUFFIXES = ["b", "c", "d", "e"]

UNPRICED_NOTE = "no longer priced"

# Same bounds as splitsSince in netlify/functions/quote.mts: a ratio outside
# them is more likely bad data than a real split, so it's ignored.
MIN_SPLIT_RATIO = 0.01
MAX_SPLIT_RATIO = 100


def is_share_split(ratio: float) -> bool:
    """True for ratios that are whole-share splits: 2, 1.5 (3-for-2), 1.25,
    0.1 (1-for-10), 0.05 (1-for-20).

    Yahoo also books spinoffs as "splits" with a price-adjustment ratio
    (SPGI 1.057 on 2026-07-01, LILA 1.472 on 2026-06-17). Those don't change
    the share count, and applying them would inflate the return shown next
    to the raw publish and current prices, so they're skipped.
    """
    for r in (ratio, 1 / ratio):
        for denom in range(1, 11):
            n = r * denom
            if round(n) >= 1 and abs(n - round(n)) < 1e-3:
                return True
    return False


def key(base: str, suffix: str) -> str:
    """Frontmatter key for a ticker slot: primary has no suffix."""
    return f"{base}_{suffix}" if suffix else base


class PriceSource:
    """Current prices and split factors for deep-dive tickers.

    Prices come from stocks.json first. Tickers outside the universe fall back
    to yfinance. Split factors always come from yfinance. Lookups are memoized
    so a ticker that appears in several articles costs one request.
    """

    def __init__(self, cache: dict[str, tuple[float, str]]):
        self.cache = cache
        self._tickers: dict[str, object] = {}
        self._fallback: dict[str, tuple[float, str] | None] = {}
        self._splits: dict[str, object] = {}

    def _ticker(self, symbol: str):
        if symbol not in self._tickers:
            self._tickers[symbol] = yf.Ticker(symbol)
        return self._tickers[symbol]

    def price(self, symbol: str) -> tuple[float, str, str] | None:
        """Return (close, as_of, source), or None if the ticker can't be priced.

        Raises on a failed request so the caller can keep the old figures
        instead of marking a live ticker as unpriced during an outage. That
        needs yf.config.debug.hide_exceptions = False (set in main): by
        default yfinance logs errors and returns an empty frame.
        """
        if symbol in self.cache:
            close, as_of = self.cache[symbol]
            return close, as_of, "stocks.json"
        if symbol not in self._fallback:
            self._fallback[symbol] = self._fetch_recent_close(symbol)
        hit = self._fallback[symbol]
        return (hit[0], hit[1], "yfinance") if hit else None

    def _fetch_recent_close(self, symbol: str) -> tuple[float, str] | None:
        try:
            hist = self._ticker(symbol).history(period="5d")
        except YFTickerMissingError:
            return None  # Yahoo has no prices or no timezone: delisted or renamed
        if hist is None or hist.empty or "Close" not in hist:
            return None
        closes = hist["Close"].dropna()
        closes = closes[closes > 0]
        if closes.empty:
            return None
        return float(closes.iloc[-1]), closes.index[-1].strftime("%Y-%m-%d")

    def split_factor(self, symbol: str, published: date) -> float:
        """Product of split ratios with an ex-date strictly after `published`.

        A 2-for-1 split gives 2.0, a 1-for-10 reverse split 0.1. Divide the
        nominal publish price by this to put it on today's share basis.
        """
        if symbol not in self._splits:
            try:
                self._splits[symbol] = self._ticker(symbol).splits
            except Exception as e:  # noqa: BLE001 - yfinance raises many types
                print(f"  WARNING: split lookup failed for {symbol} ({e}); assuming no splits")
                self._splits[symbol] = None
        splits = self._splits[symbol]
        if splits is None or len(splits) == 0:
            return 1.0

        factor = 1.0
        for ts, ratio in splits.items():
            ratio = float(ratio)
            if ts.date() <= published:
                continue
            if not (MIN_SPLIT_RATIO <= ratio <= MAX_SPLIT_RATIO):
                print(f"  WARNING: ignoring {symbol} split ratio {ratio} on {ts.date()}")
                continue
            if not is_share_split(ratio):
                print(f"  NOTE: ignoring {symbol} ratio {ratio} on {ts.date()} "
                      "(not a whole-share split; likely a spinoff adjustment)")
                continue
            factor *= ratio
        return factor


def parse_date(value: str | None) -> date | None:
    """Article `date` field: 2026-05-02 or a full ISO timestamp."""
    if not value:
        return None
    try:
        return date.fromisoformat(value.strip()[:10])
    except ValueError:
        return None


def update_slot(frontmatter: str, suffix: str, symbol: str, published: date | None,
                prices: PriceSource, summary: dict) -> tuple[str, str]:
    """Refresh the performance fields of one ticker slot.

    Returns the new frontmatter and a status: "priced", "unpriced", "skipped"
    (no publish price) or "failed" (request error; fields left untouched).
    """
    pub_str = get_field(frontmatter, key("performance_price_at_publish", suffix))
    if not pub_str:
        return frontmatter, "skipped"
    pub_price = float(pub_str.replace("$", "").replace(",", ""))

    try:
        hit = prices.price(symbol)
    except Exception as e:  # noqa: BLE001 - yfinance raises many types
        print(f"  WARNING: price lookup failed for {symbol} ({e}); leaving fields as they are")
        return frontmatter, "failed"

    if hit is None:
        print(f"  NOTE: {symbol} has no recent price; marking {UNPRICED_NOTE}")
        for field in ("performance_since", "performance_price_current", "performance_as_of"):
            frontmatter = remove_field(frontmatter, key(field, suffix))
        frontmatter = upsert_field(frontmatter, key("performance_note", suffix), UNPRICED_NOTE)
        summary["rows"].append({"ticker": symbol, "pub_price": pub_price, "note": UNPRICED_NOTE})
        return frontmatter, "unpriced"

    current, as_of, source = hit
    factor = prices.split_factor(symbol, published) if published else 1.0
    adj_pub = pub_price / factor
    ret_str = f"{(current - adj_pub) / adj_pub * 100:+.1f}%"

    frontmatter = upsert_field(frontmatter, key("performance_since", suffix), ret_str)
    frontmatter = upsert_field(frontmatter, key("performance_price_current", suffix), f"${current:.2f}")
    frontmatter = upsert_field(frontmatter, key("performance_as_of", suffix), as_of)
    frontmatter = remove_field(frontmatter, key("performance_note", suffix))

    summary["rows"].append({
        "ticker": symbol,
        "pub_price": pub_price,
        "split_factor": factor,
        "current_price": current,
        "return": ret_str,
        "as_of": as_of,
        "source": source,
    })
    return frontmatter, "priced"


def process_file(filepath: Path, prices: PriceSource) -> dict | None:
    """
    Process a single deep-dive markdown file.

    Handles single-ticker, faceoff (ticker + ticker_b), and multi-ticker
    (ticker + ticker_b through ticker_e) articles. Returns a summary dict
    for the report, or None if the file should be skipped entirely.
    """
    text = filepath.read_text()
    try:
        frontmatter, body = extract_frontmatter(text)
    except ValueError:
        return None

    ticker = get_field(frontmatter, "ticker")
    if not ticker:
        return None  # No-stock articles (framework posts, how-tos, backtests)

    if not get_field(frontmatter, "performance_price_at_publish"):
        return None  # Publish price not yet seeded — skip

    published = parse_date(get_field(frontmatter, "date"))
    if published is None:
        print(f"  WARNING: {filepath.name} has no readable date; split adjustment skipped")

    summary = {"file": filepath.name, "rows": [], "statuses": {}}

    slots = [("", ticker)]
    for suffix in TICKER_SUFFIXES:
        ticker_x = get_field(frontmatter, f"ticker_{suffix}")
        if not ticker_x:
            break  # No more tickers for this article
        slots.append((suffix, ticker_x))

    for suffix, symbol in slots:
        frontmatter, status = update_slot(frontmatter, suffix, symbol, published, prices, summary)
        summary["statuses"][symbol] = status
        if status == "skipped" and suffix:
            print(f"  NOTE: {symbol} (ticker_{suffix}) has no performance_price_at_publish_{suffix} — skipping")

    filepath.write_text(f"---\n{frontmatter}---\n{body}")
    return summary


def main():
    print("=" * 90)
    print("Deep Dive Performance Updater (stocks.json, yfinance fallback, split-adjusted)")
    print("=" * 90)

    if not CONTENT_DIR.exists():
        print(f"ERROR: Content directory not found: {CONTENT_DIR}")
        sys.exit(1)

    # Make yfinance raise instead of returning an empty frame, so a network
    # error isn't mistaken for a delisting (see PriceSource.price).
    yf.config.debug.hide_exceptions = False
    prices = PriceSource(load_price_cache())

    files = sorted(
        f for f in CONTENT_DIR.glob("*.md") if f.name != "_index.md"
    )

    print(f"Found {len(files)} articles in {CONTENT_DIR}")
    print("-" * 90)

    results = [s for s in (process_file(f, prices) for f in files) if s]

    print(f"\n{'Article':<45} {'Ticker':<8} {'Pub':>10} {'Current':>10} {'Return':>10}  Note")
    print("=" * 90)
    for r in results:
        for i, row in enumerate(r["rows"]):
            name = r["file"] if i == 0 else ""
            if "note" in row:
                print(f"{name:<45} {row['ticker']:<8} ${row['pub_price']:>9.2f} {'':>10} {'':>10}  {row['note']}")
                continue
            notes = []
            if row["split_factor"] != 1:
                notes.append(f"split x{row['split_factor']:g}")
            if row["source"] != "stocks.json":
                notes.append(f"{row['source']} {row['as_of']}")
            print(f"{name:<45} {row['ticker']:<8} ${row['pub_price']:>9.2f} "
                  f"${row['current_price']:>9.2f} {row['return']:>10}  {', '.join(notes)}")
    print("=" * 90)

    statuses = [(t, st) for r in results for t, st in r["statuses"].items()]
    priced = sum(1 for _, st in statuses if st == "priced")
    unpriced = sorted({t for t, st in statuses if st == "unpriced"})
    failed = sorted({t for t, st in statuses if st == "failed"})

    print(f"\nUpdated {len(results)} articles, {priced} ticker returns.")
    if unpriced:
        print(f"Marked {UNPRICED_NOTE}: {', '.join(unpriced)}")
    if failed:
        print(f"WARNING: lookups failed, fields left as they were: {', '.join(failed)}")


if __name__ == "__main__":
    main()
