#!/usr/bin/env python3
"""
Internal Quant Test Bed — Walk-Forward Out-of-Sample Backtest & Ablation (v0.1)

STRICTLY LOCAL / INTERNAL. Reads bean_score_history.json (append-only weekly
snapshots), stocks.json metadata, and data/prices/SPY.json benchmark to test
whether creative mungbeans signals predict excess returns vs. same-window SPY
after realistic execution slippage and entry lag.

Outputs: below-the-line/data/quant/backtest_latest.json (gitignored)

Usage:
  python3 below-the-line/scripts/quant/run_backtest.py
  python3 below-the-line/scripts/quant/run_backtest.py --entry-lag 1 --slippage-bps 20
"""
from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

SITE_ROOT = Path(__file__).resolve().parent.parent.parent
ASSETS_DATA = SITE_ROOT / "assets" / "data"
DATA_DIR = SITE_ROOT / "data"
QUANT_DIR = DATA_DIR / "quant"

STOCKS_FILE = ASSETS_DATA / "stocks.json"
HISTORY_FILE = ASSETS_DATA / "bean_score_history.json"
SPY_FILE = DATA_DIR / "prices" / "SPY.json"
BACKTEST_OUT_FILE = QUANT_DIR / "backtest_latest.json"

HORIZONS = [("1w", 1), ("4w", 4), ("13w", 13)]


def load_json(path: Path, default: Any = None) -> Any:
    if not path.exists():
        return default
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def load_spy_by_date() -> dict[str, float]:
    """Load date -> close map from local SPY.json cache."""
    raw = load_json(SPY_FILE)
    out: dict[str, float] = {}
    if not isinstance(raw, dict):
        return out
    series = raw.get("prices") or raw.get("closes") or raw.get("series")
    if isinstance(series, list):
        for row in series:
            if isinstance(row, dict) and row.get("date") and row.get("close") is not None:
                out[str(row["date"])[:10]] = float(row["close"])
    elif isinstance(series, dict):
        for k, v in series.items():
            if v is not None:
                out[str(k)[:10]] = float(v)
    return out


def nearest_spy_price(spy_map: dict[str, float], target_date: str) -> Optional[float]:
    if not spy_map:
        return None
    if target_date in spy_map:
        return spy_map[target_date]
    # Find closest prior trading date within 5 days
    candidates = [d for d in spy_map.keys() if d <= target_date]
    if not candidates:
        return None
    best = max(candidates)
    return spy_map[best]


def bootstrap_ci_90(vals: list[float], seed: int = 42, n_boot: int = 400) -> Optional[list[float]]:
    if len(vals) < 10:
        return None
    rng = random.Random(seed)
    n = len(vals)
    means = []
    for _ in range(n_boot):
        s = sum(vals[rng.randrange(n)] for _ in range(n)) / n
        means.append(s)
    means.sort()
    lo = means[int(0.05 * n_boot)]
    hi = means[int(0.95 * n_boot)]
    return [round(lo, 2), round(hi, 2)]


def summarize_returns(
    raw_rets: list[float],
    excess_rets: list[float],
    slippage_bps: float,
    direction: int = 1,
    horizon_label: str = "4w",
) -> dict[str, Any]:
    n = len(raw_rets)
    if n == 0:
        return {
            "horizon": horizon_label,
            "sample_n": 0,
            "win_rate": None,
            "mean_return_pct": None,
            "median_return_pct": None,
            "net_mean_return_pct": None,
            "mean_excess_vs_spy_pct": None,
            "cvar_10_pct": None,
            "ci_90": None,
        }

    slip_pct = slippage_bps / 100.0
    dir_rets = [direction * r for r in raw_rets]
    net_rets = [r - slip_pct for r in dir_rets]
    dir_excess = [direction * e for e in excess_rets] if excess_rets else []

    s_net = sorted(net_rets)
    mid = n // 2
    median = s_net[mid] if n % 2 == 1 else (s_net[mid - 1] + s_net[mid]) / 2.0
    tail_k = max(1, int(0.10 * n))
    cvar_10 = sum(s_net[:tail_k]) / tail_k

    return {
        "horizon": horizon_label,
        "sample_n": n,
        "win_rate": round(sum(1 for r in net_rets if r > 0) / n, 4),
        "mean_return_pct": round(sum(dir_rets) / n, 2),
        "median_return_pct": round(median, 2),
        "net_mean_return_pct": round(sum(net_rets) / n, 2),
        "mean_excess_vs_spy_pct": round(sum(dir_excess) / len(dir_excess), 2) if dir_excess else None,
        "cvar_10_pct": round(cvar_10, 2),
        "ci_90": bootstrap_ci_90(net_rets),
    }


def run_backtest(entry_lag: int = 1, slippage_bps: float = 20.0) -> dict[str, Any]:
    history = load_json(HISTORY_FILE, [])
    if not isinstance(history, list) or len(history) < 3:
        raise SystemExit(f"ERROR: Need >= 3 weekly snapshots in {HISTORY_FILE}")

    stocks_doc = load_json(STOCKS_FILE, {}) or {}
    stock_meta = {str(s.get("symbol", "")).upper(): s for s in (stocks_doc.get("stocks") or [])}
    spy_map = load_spy_by_date()

    # Define ablation sleeves (strictly causal on bean_score; metadata filters from current stocks.json)
    sleeve_specs = {
        "base_value_1_5": {
            "label": "1. Base: Bean Score >= +1.5σ",
            "direction": 1,
            "fn": lambda sc, m: sc.get("bean_score") is not None and sc["bean_score"] >= 1.5,
        },
        "deep_value_2_0": {
            "label": "2. Deep Value: Bean Score >= +2.0σ",
            "direction": 1,
            "fn": lambda sc, m: sc.get("bean_score") is not None and sc["bean_score"] >= 2.0,
        },
        "quality_gated_value": {
            "label": "3. + Trap Gate (Bean >= +1.5σ, Clean Accruals, +FCF)",
            "direction": 1,
            "fn": lambda sc, m: (
                sc.get("bean_score") is not None
                and sc["bean_score"] >= 1.5
                and bool(m.get("has_positive_fcf"))
                and ((m.get("dislocation") or {}).get("earnings_quality") != "deteriorating")
                and not bool((m.get("dislocation") or {}).get("quality_warning"))
            ),
        },
        "quality_gated_deep_value": {
            "label": "4. + Quality Anchor (Bean >= +2.0σ, Clean Accruals, Buffett/Moat)",
            "direction": 1,
            "fn": lambda sc, m: (
                sc.get("bean_score") is not None
                and sc["bean_score"] >= 2.0
                and bool(m.get("has_positive_fcf"))
                and ((m.get("dislocation") or {}).get("earnings_quality") != "deteriorating")
                and (bool(m.get("buffett_quality")) or bool(m.get("wide_moat")))
            ),
        },
        "short_deep_expensive": {
            "label": "5. Sell/Avoid Side: Bean Score <= -2.0σ",
            "direction": -1,
            "fn": lambda sc, m: sc.get("bean_score") is not None and sc["bean_score"] <= -2.0,
        },
    }

    sleeves_out: dict[str, Any] = {}
    n_snaps = len(history)

    for key, spec in sleeve_specs.items():
        horizons_out: dict[str, Any] = {}
        for h_label, h_steps in HORIZONS:
            raw_rets: list[float] = []
            excess_rets: list[float] = []

            for i in range(n_snaps):
                entry_idx = i + entry_lag
                exit_idx = entry_idx + h_steps
                if exit_idx >= n_snaps:
                    break

                sig_scores = history[i].get("scores") or {}
                ent_scores = history[entry_idx].get("scores") or {}
                ext_scores = history[exit_idx].get("scores") or {}

                ent_date = history[entry_idx].get("date", "")
                ext_date = history[exit_idx].get("date", "")
                spy_ent = nearest_spy_price(spy_map, ent_date)
                spy_ext = nearest_spy_price(spy_map, ext_date)
                spy_ret = ((spy_ext - spy_ent) / spy_ent) * 100.0 if (spy_ent and spy_ext and spy_ent > 0) else None

                # Previous snapshot for crossing deduplication (avoid counting same stuck signal every week)
                prev_scores = (history[i - 1].get("scores") or {}) if i > 0 else {}

                for sym, sc in sig_scores.items():
                    meta = stock_meta.get(sym, {})
                    if not spec["fn"](sc, meta):
                        continue
                    # Only fire on fresh entry into sleeve (dedupe consecutive weekly holds)
                    prev_sc = prev_scores.get(sym)
                    if prev_sc and spec["fn"](prev_sc, meta):
                        continue

                    p_ent = (ent_scores.get(sym) or {}).get("price")
                    p_ext = (ext_scores.get(sym) or {}).get("price")
                    if not (p_ent and p_ext and p_ent > 0):
                        continue

                    r = ((float(p_ext) - float(p_ent)) / float(p_ent)) * 100.0
                    # Clip extreme data anomalies (>300% or <-95% in a few weeks)
                    if r > 300.0 or r < -95.0:
                        continue
                    raw_rets.append(r)
                    if spy_ret is not None:
                        excess_rets.append(r - spy_ret)

            horizons_out[h_label] = summarize_returns(
                raw_rets=raw_rets,
                excess_rets=excess_rets,
                slippage_bps=slippage_bps,
                direction=spec["direction"],
                horizon_label=h_label,
            )

        sleeves_out[key] = {
            "label": spec["label"],
            "direction": "LONG" if spec["direction"] == 1 else "SHORT_AVOID",
            "horizons": horizons_out,
        }

    result = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "snapshots_used": n_snaps,
        "date_range": [history[0].get("date"), history[-1].get("date")],
        "execution_assumptions": {
            "entry_lag_weeks": entry_lag,
            "roundtrip_slippage_bps": slippage_bps,
            "deduped_fresh_entries_only": True,
            "spy_benchmark_cached": bool(spy_map),
        },
        "caveat": (
            "Static quality/accrual filters use current stocks.json metadata until point-in-time "
            "fundamental snapshots accumulate; Bean Score signals themselves are strictly point-in-time."
        ),
        "sleeves": sleeves_out,
    }

    QUANT_DIR.mkdir(parents=True, exist_ok=True)
    with open(BACKTEST_OUT_FILE, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Walk-forward backtest & ablation on Bean Score history.")
    parser.add_argument("--entry-lag", type=int, default=1, help="Weeks between signal bar and paper fill (default 1)")
    parser.add_argument("--slippage-bps", type=float, default=20.0, help="Roundtrip execution slippage in bps")
    args = parser.parse_args()

    res = run_backtest(entry_lag=args.entry_lag, slippage_bps=args.slippage_bps)
    print(f"Backtest complete ({res['snapshots_used']} snapshots: {res['date_range'][0]} -> {res['date_range'][1]})")
    for k, sl in res["sleeves"].items():
        h4 = sl["horizons"].get("4w", {})
        h13 = sl["horizons"].get("13w", {})
        print(
            f"  {sl['label']:<64} | "
            f"4w: n={h4.get('sample_n',0):<4} win={h4.get('win_rate')} net={h4.get('net_mean_return_pct')}% | "
            f"13w: n={h13.get('sample_n',0):<4} win={h13.get('win_rate')} net={h13.get('net_mean_return_pct')}%"
        )
    print(f"Wrote: {BACKTEST_OUT_FILE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
