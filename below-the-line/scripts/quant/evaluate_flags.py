#!/usr/bin/env python3
"""
Internal Quant Test Bed — Signal Engine & Stop/Start Gating (v0.1)

STRICTLY LOCAL / INTERNAL. Outputs live in below-the-line/data/quant/ (gitignored)
and are never published to mungbeans.io or routed to any brokerage.

Unifies mungbeans' proprietary creative signals:
  - Bean Score (intra-quarter FCF-yield z-score & 0σ reversion target)
  - 200WMA line, zone, touch history & volume/accumulation signals
  - Dislocation Stack & accrual-gap value-trap gate
  - AI Bust Exposure & AI Toll Gate overlays
  - Deep-Dive DCF recognition gap & verdict anchors
  - Macro regime (SPY trend, universe breadth, optional live VIX/HYG/IEF/TNX)
  - Deterministic G1–G5 stop/start gating

Usage:
  python3 below-the-line/scripts/quant/evaluate_flags.py
  python3 below-the-line/scripts/quant/evaluate_flags.py --live-macro
"""
from __future__ import annotations

import argparse
import json
import math
import re
from datetime import datetime, date, timezone
from pathlib import Path
from typing import Any, Optional

try:
    import yaml  # type: ignore
except ImportError:
    yaml = None

ENGINE_VERSION = "0.1.0"

SITE_ROOT = Path(__file__).resolve().parent.parent.parent
REPO_ROOT = SITE_ROOT.parent
ASSETS_DATA = SITE_ROOT / "assets" / "data"
DATA_DIR = SITE_ROOT / "data"
QUANT_DIR = DATA_DIR / "quant"
POSITIONS_DIR = DATA_DIR / "positions"
PRICES_DIR = DATA_DIR / "prices"
DEEP_DIVE_RUNS = REPO_ROOT / "docs" / "deep-dive-runs"

STOCKS_FILE = ASSETS_DATA / "stocks.json"
BEAN_LATEST_FILE = ASSETS_DATA / "bean_score_latest.json"
BEAN_TRACKING_FILE = ASSETS_DATA / "bean_score_tracking.json"
SPLIT_CACHE_FILE = SITE_ROOT / "scripts" / ".split_check_cache.json"
GATE_STATE_FILE = QUANT_DIR / "gate_state.json"
BACKTEST_FILE = QUANT_DIR / "backtest_latest.json"
SIGNALS_OUT_FILE = QUANT_DIR / "signals_latest.json"


def load_json(path: Path, default: Any = None) -> Any:
    if not path.exists():
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def parse_iso_date(s: Optional[str]) -> Optional[date]:
    if not s:
        return None
    try:
        return date.fromisoformat(str(s)[:10])
    except ValueError:
        return None


def load_open_positions() -> dict[str, dict[str, Any]]:
    """Read open positions from The Book (Layer A) read-only."""
    positions: dict[str, dict[str, Any]] = {}
    if not POSITIONS_DIR.exists():
        return positions
    for fp in sorted(POSITIONS_DIR.glob("*.yml")):
        try:
            raw = fp.read_text(encoding="utf-8")
            if yaml is not None:
                doc = yaml.safe_load(raw)
            else:
                doc = {}
                for field in ("id", "asset_type", "ticker", "status", "verdict"):
                    m = re.search(rf"^{field}:\s*[\"']?([^\"'\n]+)[\"']?\s*$", raw, re.MULTILINE)
                    if m:
                        doc[field] = m.group(1).strip()
        except Exception:
            continue
        if not isinstance(doc, dict):
            continue
        if doc.get("status") == "open" and doc.get("ticker"):
            tk = str(doc["ticker"]).upper()
            positions[tk] = {
                "id": doc.get("id", fp.stem),
                "asset_type": doc.get("asset_type"),
                "verdict": doc.get("verdict"),
            }
    return positions


def load_deep_dive_anchors() -> dict[str, dict[str, Any]]:
    """Load DCF & verdict anchors from docs/deep-dive-runs/<TICKER>/meta.json."""
    anchors: dict[str, dict[str, Any]] = {}
    if not DEEP_DIVE_RUNS.exists():
        return anchors
    for run_dir in DEEP_DIVE_RUNS.iterdir():
        if not run_dir.is_dir():
            continue
        meta = load_json(run_dir / "meta.json")
        if isinstance(meta, dict) and meta.get("ticker"):
            tk = str(meta["ticker"]).upper()
            anchors[tk] = {
                "dcf_per_share": meta.get("dcf_per_share"),
                "verdict": meta.get("verdict"),
                "verdict_label": meta.get("verdict_label"),
            }
    return anchors


def load_gate_state() -> dict[str, Any]:
    """Load persisted G5 human-in-the-loop gate state (defaults to PAPER_ONLY)."""
    default_state = {
        "mode": "PAPER_ONLY",  # PAPER_ONLY | PAUSED | ARMED_ALERTS
        "global_buy_pause": False,
        "manual_blocks": [],
        "updated_at": None,
        "note": "Default local test-bed state (paper-only, no live execution).",
    }
    state = load_json(GATE_STATE_FILE)
    if isinstance(state, dict):
        default_state.update(state)
    return default_state


def compute_macro_regime(stocks: list[dict[str, Any]], live_macro: bool = False) -> dict[str, Any]:
    """Compute macro & breadth regime using local data + optional yfinance fetch."""
    total = max(len(stocks), 1)
    below = sum(1 for s in stocks if s.get("below_line"))
    extreme = sum(1 for s in stocks if s.get("zone") == "extreme_value")
    pct_below = round(below / total, 4)
    pct_extreme = round(extreme / total, 4)

    spy_vs_200d_pct: Optional[float] = None
    spy_13w_pct: Optional[float] = None
    vix: Optional[float] = None
    hyg_ief_13w_pct: Optional[float] = None
    tnx_13w_chg_bps: Optional[float] = None
    source = "local_cache"

    # Offline-safe SPY trend from data/prices/SPY.json
    spy_cache = load_json(PRICES_DIR / "SPY.json")
    closes: list[float] = []
    if isinstance(spy_cache, dict):
        series = spy_cache.get("prices") or spy_cache.get("closes") or spy_cache.get("series")
        if isinstance(series, list):
            for row in series:
                if isinstance(row, dict) and row.get("close") is not None:
                    closes.append(float(row["close"]))
        elif isinstance(series, dict):
            for _, v in sorted(series.items()):
                if v is not None:
                    closes.append(float(v))

    if len(closes) >= 200:
        sma200 = sum(closes[-200:]) / 200.0
        if sma200 > 0:
            spy_vs_200d_pct = round(((closes[-1] - sma200) / sma200) * 100.0, 2)
    if len(closes) >= 65 and closes[-65] > 0:
        spy_13w_pct = round(((closes[-1] - closes[-65]) / closes[-65]) * 100.0, 2)

    if live_macro:
        try:
            import yfinance as yf  # type: ignore

            hist = yf.download(["SPY", "^VIX", "HYG", "IEF", "^TNX"], period="1y", progress=False, auto_adjust=True)
            close_df = hist["Close"] if "Close" in hist else hist
            if "SPY" in close_df:
                s = close_df["SPY"].dropna()
                if len(s) >= 200:
                    spy_vs_200d_pct = round(float((s.iloc[-1] / s.iloc[-200:].mean() - 1.0) * 100.0), 2)
                if len(s) >= 65:
                    spy_13w_pct = round(float((s.iloc[-1] / s.iloc[-65] - 1.0) * 100.0), 2)
            if "^VIX" in close_df:
                s = close_df["^VIX"].dropna()
                if len(s) >= 1:
                    vix = round(float(s.iloc[-1]), 2)
            if "HYG" in close_df and "IEF" in close_df:
                ratio = (close_df["HYG"] / close_df["IEF"]).dropna()
                if len(ratio) >= 65:
                    hyg_ief_13w_pct = round(float((ratio.iloc[-1] / ratio.iloc[-65] - 1.0) * 100.0), 2)
            if "^TNX" in close_df:
                s = close_df["^TNX"].dropna()
                if len(s) >= 65:
                    tnx_13w_chg_bps = round(float((s.iloc[-1] - s.iloc[-65]) * 100.0), 1)
            source = "yfinance_live"
        except Exception:
            source = "local_cache_fallback"

    # Determine regime
    risk_off_triggers = []
    if spy_vs_200d_pct is not None and spy_vs_200d_pct < -2.0:
        risk_off_triggers.append(f"SPY {spy_vs_200d_pct:+.1f}% vs 200DMA")
    if vix is not None and vix >= 28.0:
        risk_off_triggers.append(f"VIX {vix:.1f} >= 28")
    if hyg_ief_13w_pct is not None and hyg_ief_13w_pct <= -4.0:
        risk_off_triggers.append(f"HYG/IEF 13w {hyg_ief_13w_pct:+.1f}%")
    if pct_below >= 0.55:
        risk_off_triggers.append(f"Universe breadth {pct_below*100:.0f}% below 200WMA")

    if len(risk_off_triggers) >= 2 or (vix is not None and vix >= 32.0):
        trend = "RISK_OFF"
    elif (spy_vs_200d_pct is not None and spy_vs_200d_pct > 3.0) and pct_below < 0.30 and (vix is None or vix < 18.0):
        trend = "RISK_ON"
    else:
        trend = "NEUTRAL"

    return {
        "trend": trend,
        "source": source,
        "spy_vs_200d_pct": spy_vs_200d_pct,
        "spy_13w_pct": spy_13w_pct,
        "vix": vix,
        "hyg_ief_13w_pct": hyg_ief_13w_pct,
        "tnx_13w_chg_bps": tnx_13w_chg_bps,
        "pct_universe_below_200wma": pct_below,
        "pct_universe_extreme_value": pct_extreme,
        "risk_off_triggers": risk_off_triggers,
    }


def bean_reversion_price(bs: dict[str, Any]) -> Optional[float]:
    """Implied stock price where Bean Score returns to 0.0σ (mean intra-quarter yield)."""
    ttm_fcf = bs.get("ttm_fcf")
    shares = bs.get("shares")
    baseline = bs.get("baseline_fcf_yield")
    mean_dev = bs.get("hist_dev_mean")
    if not (ttm_fcf and shares and baseline is not None and mean_dev is not None):
        return None
    if ttm_fcf <= 0 or shares <= 0:
        return None
    target_yield = float(baseline) + float(mean_dev)
    if target_yield <= 0.25:
        return None
    return round(float(ttm_fcf) / ((target_yield / 100.0) * float(shares)), 2)


def estimate_execution(stock: dict[str, Any], bean_score: Optional[float]) -> dict[str, Any]:
    mcap = stock.get("market_cap") or 0
    rvol = stock.get("rvol_14") or 1.0
    if mcap >= 50e9:
        tier, bps = "mega_cap", 8
    elif mcap >= 10e9:
        tier, bps = "large_cap", 14
    elif mcap >= 2e9:
        tier, bps = "mid_cap", 26
    elif mcap >= 500e6:
        tier, bps = "small_cap", 55
    else:
        tier, bps = "micro_cap", 110

    if rvol and rvol > 2.5:
        bps = int(round(bps * 1.25))

    pct_wma = stock.get("pct_from_wma")
    options_eligible = bool(
        mcap >= 2e9
        and (
            (bean_score is not None and bean_score >= 1.5)
            or (pct_wma is not None and pct_wma <= -5.0)
        )
    )
    return {
        "liquidity_tier": tier,
        "est_roundtrip_slippage_bps": bps,
        "options_leaps_eligible": options_eligible,
    }


def lookup_forecast(
    symbol: str,
    flag_bucket: str,
    tracking: Optional[dict[str, Any]],
    backtest: Optional[dict[str, Any]],
) -> dict[str, Any]:
    """Attach out-of-sample forecast stats from backtest_latest.json or bean_score_tracking.json."""
    if isinstance(backtest, dict):
        sleeves = backtest.get("sleeves") or {}
        sleeve_key = {
            "STRONG_BUY": "quality_gated_deep_value",
            "BUY": "quality_gated_value",
            "SELL": "short_deep_expensive",
            "TRIM": "short_deep_expensive",
        }.get(flag_bucket)
        if sleeve_key and sleeve_key in sleeves:
            h13 = (sleeves[sleeve_key].get("horizons") or {}).get("13w") or (sleeves[sleeve_key].get("horizons") or {}).get("4w")
            if h13:
                return {
                    "source": "walk_forward_backtest",
                    "horizon": h13.get("horizon", "13w"),
                    "expected_excess_vs_spy_pct": h13.get("mean_excess_vs_spy_pct"),
                    "net_return_pct": h13.get("net_mean_return_pct"),
                    "historical_win_rate": h13.get("win_rate"),
                    "sample_n": h13.get("sample_n"),
                    "ci_90": h13.get("ci_90"),
                }

    if isinstance(tracking, dict):
        agg = tracking.get("aggregate_results") or {}
        bucket = "deep_value" if flag_bucket == "STRONG_BUY" else ("value" if flag_bucket == "BUY" else "deep_expensive")
        bdata = agg.get(bucket) or {}
        h = bdata.get("13w") or bdata.get("4w") or bdata.get("1w")
        if isinstance(h, dict):
            return {
                "source": "bean_score_tracking",
                "horizon": "13w" if "13w" in bdata else ("4w" if "4w" in bdata else "1w"),
                "expected_excess_vs_spy_pct": None,
                "net_return_pct": h.get("avg_return_pct") or h.get("mean_return"),
                "historical_win_rate": h.get("win_rate"),
                "sample_n": h.get("n") or h.get("count"),
                "ci_90": None,
            }

    return {"source": "uncalibrated", "horizon": "13w", "expected_excess_vs_spy_pct": None, "historical_win_rate": None, "sample_n": 0, "ci_90": None}


def evaluate_universe(live_macro: bool = False, max_age_days: int = 8) -> dict[str, Any]:
    stocks_doc = load_json(STOCKS_FILE)
    if not isinstance(stocks_doc, dict) or not stocks_doc.get("stocks"):
        raise SystemExit(f"ERROR: Missing or empty {STOCKS_FILE}")

    bean_doc = load_json(BEAN_LATEST_FILE, {}) or {}
    bean_scores = bean_doc.get("scores") or {}
    tracking_doc = load_json(BEAN_TRACKING_FILE)
    backtest_doc = load_json(BACKTEST_FILE)
    split_cache = load_json(SPLIT_CACHE_FILE, {}) or {}
    open_positions = load_open_positions()
    dd_anchors = load_deep_dive_anchors()
    gate_state = load_gate_state()

    as_of_str = str(stocks_doc.get("generated_iso") or bean_doc.get("date") or date.today().isoformat())[:10]
    as_of_date = parse_iso_date(as_of_str) or date.today()
    today = date.today()
    data_age_days = max(0, (today - as_of_date).days)
    global_stale = data_age_days > max_age_days

    stocks = stocks_doc["stocks"]
    macro = compute_macro_regime(stocks, live_macro=live_macro)
    risk_off = macro["trend"] == "RISK_OFF"

    manual_blocks = {str(t).upper() for t in (gate_state.get("manual_blocks") or [])}
    global_buy_pause = bool(gate_state.get("global_buy_pause")) or gate_state.get("mode") == "PAUSED"

    evaluated: list[dict[str, Any]] = []
    counts: dict[str, int] = {
        "STRONG_BUY": 0,
        "BUY": 0,
        "HOLD": 0,
        "TRIM": 0,
        "SELL": 0,
        "WATCH": 0,
        "BLOCKED": 0,
    }

    for s in stocks:
        sym = str(s.get("symbol", "")).upper()
        if not sym:
            continue

        bs = bean_scores.get(sym) or {}
        b_score = bs.get("bean_score")
        cur_fcf_yield = bs.get("current_fcf_yield")
        hist_std = bs.get("hist_dev_std")
        next_earn = parse_iso_date(bs.get("next_earnings_date"))
        fcf_reset_pending = bool(next_earn and abs((next_earn - today).days) <= 4)

        disloc = s.get("dislocation") or {}
        disloc_stack = int(disloc.get("dislocation_stack") or 0)
        earnings_quality = disloc.get("earnings_quality") or "unknown"
        quality_warning = bool(disloc.get("quality_warning"))
        sector_rel_z = disloc.get("sector_relative_z")
        drawdown_z = disloc.get("drawdown_z")
        accrual_gap_pp = disloc.get("accrual_gap_trend_pp")

        close = s.get("close")
        pct_wma = s.get("pct_from_wma")
        vol_sig = s.get("volume_signal") or "neutral"
        buffett = bool(s.get("buffett_quality"))
        wide_moat = bool(s.get("wide_moat"))
        yartseva = bool(s.get("yartseva_candidate"))
        diluting = bool(s.get("is_diluting"))
        pos_fcf = bool(s.get("has_positive_fcf"))
        ai_bust = s.get("ai_bust_score")
        ai_toll = s.get("ai_toll_score")
        in_book = sym in open_positions

        dd = dd_anchors.get(sym) or {}
        dcf = dd.get("dcf_per_share")
        dcf_gap_pct = round(((float(dcf) - float(close)) / float(close)) * 100.0, 1) if (dcf and close and close > 0) else None
        rev_price = bean_reversion_price(bs)
        bean_rev_gap_pct = round(((rev_price - float(close)) / float(close)) * 100.0, 1) if (rev_price and close and close > 0) else None

        # ---- Gates G1–G5 ----
        passed: list[str] = []
        blocked_by: list[str] = []
        warnings: list[str] = []

        # G1: Data freshness, Bean Score sanity & split artifact check
        g1_reasons = []
        if global_stale:
            g1_reasons.append(f"data_stale_{data_age_days}d")
        if cur_fcf_yield is not None and abs(float(cur_fcf_yield)) > 100.0:
            g1_reasons.append("fcf_yield_gt_100pct")
        if hist_std is not None and float(hist_std) > 20.0:
            g1_reasons.append("hist_sigma_gt_20pp")
        split_entry = split_cache.get(sym) if isinstance(split_cache, dict) else None
        if isinstance(split_entry, dict) and split_entry.get("is_artifact"):
            g1_reasons.append("split_artifact")
        if g1_reasons:
            blocked_by.append(f"G1_DATA:{','.join(g1_reasons)}")
        else:
            passed.append("G1_DATA")

        # G2: Event (FCF reset) & Value-Trap Gate (blocks BUY, still allows SELL/TRIM)
        g2_reasons = []
        if fcf_reset_pending:
            g2_reasons.append(f"earnings_window_{next_earn.isoformat()}")
        if earnings_quality == "deteriorating" or quality_warning:
            g2_reasons.append("deteriorating_accruals")
        if diluting and not pos_fcf:
            g2_reasons.append("diluting_negative_fcf")
        if g2_reasons:
            blocked_by.append(f"G2_TRAP:{','.join(g2_reasons)}")
        else:
            passed.append("G2_TRAP")

        # G3: Macro Regime Gate
        if risk_off:
            warnings.append("G3_MACRO_THROTTLE:RISK_OFF")
        passed.append("G3_MACRO")

        # G4: Portfolio & Thematic Concentration Cap
        if ai_bust is not None and float(ai_bust) >= 75.0:
            warnings.append(f"G4_AI_BUST_HIGH:{ai_bust:.0f}")
        if global_buy_pause:
            blocked_by.append("G4_GLOBAL_BUY_PAUSE")
        else:
            passed.append("G4_PORTFOLIO")

        # G5: Manual Arm/Disarm & Symbol Block
        if sym in manual_blocks:
            blocked_by.append("G5_MANUAL_BLOCK")
        else:
            passed.append(f"G5_{gate_state['mode']}")

        # ---- Composite Score ----
        comp = 0.0
        if b_score is not None:
            comp += max(-3.5, min(3.5, float(b_score))) * 0.55
        if pct_wma is not None:
            comp += max(-2.0, min(2.0, -float(pct_wma) / 10.0)) * 0.30
        comp += min(disloc_stack, 5) * 0.18
        if sector_rel_z is not None:
            comp += max(-1.5, min(1.5, float(sector_rel_z))) * 0.12
        if buffett:
            comp += 0.25
        if wide_moat:
            comp += 0.20
        if vol_sig in ("quiet_accumulation", "capitulation"):
            comp += 0.20
        if dcf_gap_pct is not None and dcf_gap_pct >= 20.0:
            comp += 0.35
        if earnings_quality == "deteriorating" or quality_warning:
            comp -= 0.75
        comp = round(comp, 2)

        # ---- Flag Classification ----
        hard_data_block = any(b.startswith("G1_DATA") or b.startswith("G5_MANUAL") for b in blocked_by)
        buy_blocked = hard_data_block or any(b.startswith(("G2_TRAP", "G4_GLOBAL")) for b in blocked_by)

        quality_anchor = buffett or wide_moat or yartseva or (dcf_gap_pct is not None and dcf_gap_pct >= 20.0)
        b_thresh_strong = 2.75 if risk_off else 2.0
        b_thresh_buy = 2.25 if risk_off else 1.5

        flag = "WATCH"
        reasons: list[str] = []

        if hard_data_block:
            flag = "BLOCKED"
            reasons.append(f"Blocked by {', '.join(blocked_by)}")
        elif in_book and (
            (b_score is not None and b_score <= -2.0)
            or earnings_quality == "deteriorating"
            or (dd.get("verdict") == "value-trap")
        ):
            flag = "SELL"
            if b_score is not None and b_score <= -2.0:
                reasons.append(f"Bean Score {b_score:+.2f}σ (deep expensive)")
            if earnings_quality == "deteriorating":
                reasons.append("Accrual gap deteriorating")
            if dd.get("verdict") == "value-trap":
                reasons.append("Deep dive verdict: value-trap")
        elif in_book and (
            (b_score is not None and b_score <= -1.0)
            or (pct_wma is not None and pct_wma >= 25.0)
        ):
            flag = "TRIM"
            if b_score is not None and b_score <= -1.0:
                reasons.append(f"Bean Score {b_score:+.2f}σ")
            if pct_wma is not None and pct_wma >= 25.0:
                reasons.append(f"+{pct_wma:.1f}% above 200WMA")
        elif (
            not buy_blocked
            and b_score is not None
            and b_score >= b_thresh_strong
            and pct_wma is not None
            and pct_wma <= -5.0
            and disloc_stack >= 3
            and quality_anchor
        ):
            flag = "STRONG_BUY"
            reasons.append(f"Bean {b_score:+.2f}σ + {pct_wma:.1f}% vs 200WMA + {disloc_stack}/6 stack + quality anchor")
        elif (
            not buy_blocked
            and (
                (b_score is not None and b_score >= b_thresh_buy and disloc_stack >= 2 and (not risk_off or quality_anchor))
                or (
                    pct_wma is not None
                    and pct_wma <= -10.0
                    and b_score is not None
                    and b_score >= 1.0
                    and vol_sig in ("quiet_accumulation", "capitulation")
                    and (not risk_off or quality_anchor)
                )
            )
        ):
            flag = "BUY"
            if b_score is not None:
                reasons.append(f"Bean {b_score:+.2f}σ")
            if pct_wma is not None:
                reasons.append(f"{pct_wma:+.1f}% vs 200WMA")
            reasons.append(f"{disloc_stack}/6 dislocation stack")
            if vol_sig in ("quiet_accumulation", "capitulation"):
                reasons.append(f"tape: {vol_sig}")
        elif in_book:
            flag = "HOLD"
            reasons.append("Open in The Book; no trim/sell trigger")
        elif buy_blocked and b_score is not None and b_score >= 1.5:
            flag = "BLOCKED"
            reasons.append(f"Cheap (Bean {b_score:+.2f}σ) but gated by {', '.join(blocked_by)}")
        elif b_score is not None and b_score <= -2.0:
            flag = "SELL"
            reasons.append(f"Overextended: Bean {b_score:+.2f}σ (short/avoid candidate)")
        else:
            flag = "WATCH"
            reasons.append("No actionable threshold crossed")

        counts[flag] = counts.get(flag, 0) + 1

        invalidation_price = round(float(close) * 0.85, 2) if (close and flag in ("STRONG_BUY", "BUY")) else None
        exec_info = estimate_execution(s, b_score)
        forecast = lookup_forecast(sym, flag, tracking_doc, backtest_doc)

        evaluated.append({
            "symbol": sym,
            "name": s.get("name") or sym,
            "sector": s.get("sector") or "Unknown",
            "close": close,
            "in_book": in_book,
            "flag": flag,
            "composite_score": comp,
            "components": {
                "bean_score": b_score,
                "pct_from_wma": pct_wma,
                "zone": s.get("zone"),
                "dislocation_stack": disloc_stack,
                "stack_signals": disloc.get("stack_signals") or [],
                "sector_relative_z": sector_rel_z,
                "drawdown_z": drawdown_z,
                "accrual_gap_trend_pp": accrual_gap_pp,
                "earnings_quality": earnings_quality,
                "volume_signal": vol_sig,
                "buffett_quality": buffett,
                "wide_moat": wide_moat,
                "ai_bust_score": ai_bust,
                "ai_toll_score": ai_toll,
            },
            "gaps": {
                "fcf_reset_pending": fcf_reset_pending,
                "next_earnings_date": bs.get("next_earnings_date"),
                "bean_reversion_price": rev_price,
                "bean_reversion_gap_pct": bean_rev_gap_pct,
                "dcf_per_share": dcf,
                "dcf_recognition_gap_pct": dcf_gap_pct,
            },
            "forecast": forecast,
            "execution": exec_info,
            "gates": {
                "passed": passed,
                "blocked_by": blocked_by,
                "warnings": warnings,
                "invalidation_price": invalidation_price,
            },
            "rationale": "; ".join(reasons),
        })

    # Sort actionable buckets for fast UI rendering
    strong_buys = sorted([r for r in evaluated if r["flag"] == "STRONG_BUY"], key=lambda x: -x["composite_score"])
    buys = sorted([r for r in evaluated if r["flag"] == "BUY"], key=lambda x: -x["composite_score"])
    sells = sorted([r for r in evaluated if r["flag"] in ("SELL", "TRIM")], key=lambda x: x["composite_score"])
    blocked = sorted([r for r in evaluated if r["flag"] == "BLOCKED"], key=lambda x: -x["composite_score"])
    book_signals = [r for r in evaluated if r["in_book"]]

    output = {
        "engine_version": ENGINE_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "as_of": as_of_str,
        "data_age_days": data_age_days,
        "global_gate_state": "STALE_BLOCK" if global_stale else ("PAUSED" if global_buy_pause else gate_state["mode"]),
        "gate_config": gate_state,
        "macro_regime": macro,
        "universe_count": len(evaluated),
        "flag_counts": counts,
        "top_strong_buys": strong_buys[:40],
        "top_buys": buys[:60],
        "top_sells_trims": sells[:40],
        "top_blocked_cheap": blocked[:40],
        "book_positions": book_signals,
    }

    QUANT_DIR.mkdir(parents=True, exist_ok=True)
    with open(SIGNALS_OUT_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2)
    return output


def main() -> int:
    parser = argparse.ArgumentParser(description="Evaluate mungbeans internal quant flags with G1–G5 gates.")
    parser.add_argument("--live-macro", action="store_true", help="Fetch live SPY/VIX/HYG/IEF/TNX via yfinance")
    parser.add_argument("--max-age-days", type=int, default=8, help="Max age (days) before G1 staleness stop fires")
    args = parser.parse_args()

    out = evaluate_universe(live_macro=args.live_macro, max_age_days=args.max_age_days)
    print(f"Quant Engine v{out['engine_version']} | as_of={out['as_of']} (age {out['data_age_days']}d) | gate={out['global_gate_state']} | macro={out['macro_regime']['trend']}")
    print("Flag counts:", out["flag_counts"])
    print(f"Wrote: {SIGNALS_OUT_FILE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
