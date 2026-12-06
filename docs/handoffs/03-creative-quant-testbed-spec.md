# 03 — Creative Quant Analysis Structure & Internal Admin Test Bed

> **Scope**: Strictly **local / internal** quant validation & signal-flagging test bed extending `below-the-line/tools/admin/` (`http://localhost:8088`).  
> **Hard Boundary**: Never deploy raw BUY/SELL flags to `mungbeans.io` public pages, never auto-route orders to a brokerage, and never write credentials into the repo.

---

## 1. Signal Inventory — Turning Creative Mungbeans Metrics Into Quant Features

All proprietary signals already built or designed in this repo feed a unified **Feature Store** (`below-the-line/data/quant/features_weekly.parquet` or `.json`, gitignored for heavy artifacts):

| Signal Family | Existing Repo Source | Raw Feature(s) | Role in Decision Engine |
|---|---|---|---|
| **Bean Score (Cash-Yield Dislocation)** | `scripts/bean_score.py`, `bean_score_levels.py`, `bean_score_tracking.py` | `bean_score` (intra-quarter FCF-yield z-score), σ-trigger price levels, `1w/4w/13w/26w` out-of-sample hit rates | **Primary mean-reversion alpha** (+2σ = deep cheap, −2σ = deep expensive) |
| **200WMA Line & Touch Hysteresis** | `scripts/update_stocks.py` | `pct_from_wma`, zone (`extreme_value`…`above`), `find_historical_touches` recovery stats, RSI-14, RVOL, `accum_ratio` (`quiet_accumulation`, `capitulation`, `distribution`) | **Structural valuation anchor & tape confirmation** |
| **Dislocation Stack & Trap Gate** | `scripts/dislocation_scores.py` | True z-scores (`yield_dislocation_z`, `drawdown_z`, `sector_relative_z`), `insider_intensity_pct`, baseline deltas (`buyback_accel_pp`, `fcf_yield_vs_hist_pp`), `dislocation_stack` (0–6), **`earnings_quality` (`accrual_gap_trend_pp`)** | **Multi-factor conviction boost** + **hard value-trap veto** (`deteriorating` accrual gap blocks BUY) |
| **Quality & Capital Allocation Flags** | `scripts/update_stocks.py` | `buffett_quality`, `yartseva_candidate`, `wide_moat`, `is_cannibal`, `is_diluting`, `dividend_aristocrat`, `fcf_consecutive_positive` | **Quality filter & position-sizing multiplier** |
| **Options Dislocation** | `scripts/options_screener.py`, `netlify/functions/options.mts` | Ask-side parity gap (`ask + strike < price − divs`), time value/day, IV vs. own realized vol (Bean Score logic on vol) | **Asymmetric expression selector** (stock vs. deep-ITM LEAPS) |
| **AI Exposure & Toll Gate** | `docs/ai-exposure-methodology.md` | `ai_bust_exposure` (Pillars A–E: depreciation overhang, funding gap, circularity, rev dependence, `ai_beta_shrunk`), `ai_toll_gate` | **Thematic risk overlay & capex-cycle exposure cap** |
| **Micro-Cap Innovation** | `scripts/microcap/microcap_innovation_screener_v2.py` | Patent velocity + fundamental health score | **Satellite Sleeve** (separate liquidity/sizing bucket) |
| **Deep-Dive Fundamental Anchor** | `docs/deep-dive-runs/<TICKER>/meta.json`, `data/deep_dive_log.json` | `dcf_per_share`, recognition gap (`(dcf − price)/price`), net overhang lean, pre-committed invalidations | **High-conviction override / audit reference** |

---

## 2. Four Analytical Pillars Required Before Any Flag Fires

### Pillar 1 — Gap Analysis (Structural, Event & Data Gaps)
Every candidate ticker is decomposed into four distinct gaps before scoring:
1. **Price / Overnight & Earnings Gap**: Track open-vs-prior-close gap (`gap_pct`) and distance to last/next earnings date. **Critical rule from `bean_score_tracking.py`**: an earnings release resets TTM FCF and *invalidates* any pre-earnings Bean Score basis — flag `fcf_reset_pending` within ±3 trading days of earnings.
2. **Data & Corporate-Action Gap**: Run `check_split_artifacts.py` logic on every candidate. Any unadjusted split within `LOOKBACK_DAYS = 45` immediately invalidates 200WMA and Bean Score signals until restated.
3. **Valuation / Recognition Gap**: Compare current price against (a) Bean Score 0σ reversion price (`bean_score_levels.py`), (b) 200WMA, and (c) Deep-Dive `dcf_per_share` when available.
4. **Accrual / Cash-Flow Gap**: Monitor `accrual_gap_trend_pp = (Net Income − FCF) / Revenue` delta. Rising earnings without cash = value trap veto.

### Pillar 2 — Forecast Analysis (Out-of-Sample Validation & Calibration)
No creative metric gets weight in the composite flag until validated out-of-sample:
1. **Walk-Forward / Purged Evaluation**: Evaluate signals strictly chronologically (train weights/thresholds on `[t_0, t_k]`, test on `[t_k + embargo, t_{k+1}]`) using `bean_score_history.json` + historical price series. Zero lookahead.
2. **Multi-Horizon Targets (vs. Same-Window SPY)**: Measure excess return `r_stock(h) − r_SPY(h)` at `h ∈ {1w, 4w, 13w, 26w}` (matching `bean_score_tracking.py` and `build_portfolio.py`'s same-window SPY rule).
3. **Calibration & Uncertainty**: For each composite bucket, log:
   - Sample size `N` (enforce minimum `N >= 30` events before trusting a weight; otherwise shrink toward prior)
   - Excess-return win rate, median return, 10th-percentile tail loss (CVaR), and bootstrap 90% confidence interval
   - Signal decay curve (does Bean Score alpha peak at 4w or 13w? Does `quiet_accumulation` improve 13w hit rate?)
4. **Ablation Ledger**: Test each creative metric *incrementally* (Base 200WMA → +Bean Score → +Dislocation Stack → +Quality/Trap Gate → +Macro Regime) and drop any factor whose out-of-sample Information Ratio is ≤ 0.

### Pillar 3 — Execution Analysis (Paper-Fill Realism)
A signal that only works at Friday's close on an illiquid micro-cap is not a real signal. The test bed simulates realistic execution:
1. **Entry Timing & Delay Penalty**: Default paper entry is **next-session open or VWAP proxy** (never the signal-bar close), plus a configurable delay penalty (reflecting Yahoo's ~15-minute quote delay and weekly Saturday batch cadence).
2. **Liquidity & Spread Model**:
   - Equities: Enforce minimum Average Daily Dollar Volume (e.g., `ADV_20d >= $2M` for core sleeve; separate micro-cap sleeve with higher slippage). Model slippage as `half_spread + k * sqrt(order_size / ADV)`.
   - Options (`options_screener.py` rules): Always fill buys at **ask** and sells at **bid** (never midpoint/last), enforce `OI >= 100`, `volume >= 10`, `spread_pct <= 15%`, monthly expiries only.
3. **Turnover, Holding Period & Tax Drag**: Track annualized turnover, realized short-term vs. long-term capital gains split, and net-of-cost Sharpe/Sortino vs. SPY.

### Pillar 4 — Macro Effects & Regime Conditioning
Individual stock dislocations behave differently in benign pullbacks vs. systemic liquidity crunches:
1. **Market Trend Regime**: SPY vs. its own 200-day / 40-week MA + 13-week momentum (`RISK_ON`, `NEUTRAL`, `RISK_OFF`).
2. **Volatility & Credit Regime**: VIX level & term structure (or SPY realized vol percentile) + high-yield credit proxy (`HYG/IEF` ratio trend) + 10Y Treasury yield (`^TNX`) 13-week rate-of-change (duration sensitivity for long-duration / high-multiple names).
3. **Cross-Sectional Breadth & Dispersion**:
   - Fraction of `STOCK_UNIVERSE` currently below 200WMA (market-wide washout vs. idiosyncratic dip).
   - `sector_relative_z` (from `dislocation_scores.py`): separates idiosyncratic cheapness from a sector-wide structural decline.
4. **AI Capex Cycle Overlay**: Use `ai_beta_shrunk` and `ai_bust_exposure` (`docs/ai-exposure-methodology.md`) to prevent correlated concentration in AI-beta names during an AI capex unwind.

---

## 3. Stop / Start Gating Architecture (Kill-Switches & State Machine)

Every flag passes through a **deterministic gate pipeline** before reaching `BUY` or `SELL`. Any `HARD_STOP` forces the ticker (or entire engine) to `BLOCKED`.

```
[Raw Signals] ──► [Gate 1: Data & Split Integrity] ──► [Gate 2: Event & Trap Veto]
                                                               │
[Final Flag] ◄── [Gate 5: Manual Arm/Disarm] ◄── [Gate 4: Portfolio Risk] ◄── [Gate 3: Macro Regime]
```

| Gate | Trigger Condition | Action | Resume ("Start") Condition |
|---|---|---|---|
| **G1. Data Freshness & Split Guard** | `stocks.json` or `bean_score_latest.json` age > 8 days, OR `check_split_artifacts.py` flags symbol, OR `|FCF yield| > 100%`, OR `hist_sigma > 20pp` | **HARD STOP (`BLOCKED`)** for symbol (or global if pipeline stale) | Fresh pipeline run passes parity & split checks |
| **G2. Earnings / FCF-Reset & Value-Trap Gate** | Within ±3 trading days of earnings, OR `earnings_quality == "deteriorating"` (`accrual_gap_trend_pp` warning), OR `is_diluting` + negative FCF | **HARD STOP on `BUY`** (existing positions still eligible for `TRIM`/`SELL`) | Post-earnings FCF restated + clean accrual trend |
| **G3. Macro Regime Throttle** | `RISK_OFF` (SPY < 200DMA AND VIX > 28 OR `HYG/IEF` breakdown) | **THROTTLE**: Raise `BUY` threshold from `+2.0σ` to `+2.75σ`, halve target size, require `buffett_quality` or `wide_moat` | SPY reclaims 200DMA or VIX < 22 for 2 consecutive weekly closes |
| **G4. Portfolio Concentration & Drawdown Stop** | Paper-book drawdown > −12% from peak, OR single-sector weight > 25%, OR AI-Bust high-exposure weight > 20% | **GLOBAL BUY PAUSE** (exits/trims remain active) | Drawdown recovers above −8% OR explicit founder override logged with rationale |
| **G5. Human-in-the-Loop Arm Switch** | Default state in Admin Test Bed is **`PAPER_ONLY / DISARMED`** | Emits flags, logs paper fills, tracks attribution; zero external actions | Explicit local toggle + reason logged in `data/quant/gate_log.jsonl` |

---

## 4. Automatable Overarching Flag Schema

Each weekly run produces `below-the-line/data/quant/signals_latest.json` with one deterministic record per ticker:

```json
{
  "as_of": "2026-12-05",
  "engine_version": "0.1.0",
  "global_gate_state": "ACTIVE",
  "macro_regime": { "trend": "NEUTRAL", "vix": 18.4, "pct_universe_below_200wma": 0.31 },
  "symbol": "EXAMPLE",
  "flag": "BUY",
  "confidence": 0.74,
  "composite_score": 2.35,
  "components": {
    "bean_score": 2.41,
    "pct_from_wma": -8.2,
    "dislocation_stack": 4,
    "sector_relative_z": 1.65,
    "volume_signal": "quiet_accumulation",
    "earnings_quality": "stable",
    "ai_bust_exposure": 18,
    "dcf_recognition_gap_pct": 24.5
  },
  "forecast": {
    "horizon": "13w",
    "expected_excess_vs_spy_pct": 7.8,
    "historical_win_rate": 0.68,
    "sample_n": 47,
    "ci_90": [2.1, 13.4]
  },
  "execution": {
    "adv_20d_usd": 42000000,
    "est_roundtrip_slippage_bps": 14,
    "options_leaps_eligible": true
  },
  "gates": {
    "passed": ["G1_DATA", "G2_TRAP", "G3_MACRO", "G4_PORTFOLIO", "G5_PAPER"],
    "blocked_by": [],
    "invalidation_price": 41.20
  },
  "rationale": "Bean Score +2.41σ + Deep Value (-8.2% vs 200WMA) + 4/6 Dislocation Stack + Quiet Accumulation; clean accruals."
}
```

### Flag Decision Rules (Initial v0.1 Baseline — Tune Only via Walk-Forward Ablation)
- **`BLOCKED`**: Any hard gate (`G1`–`G4`) failed.
- **`STRONG_BUY`**: All gates pass + `bean_score >= +2.0` + `pct_from_wma <= -5%` + `dislocation_stack >= 3` + (`buffett_quality` OR `wide_moat` OR `dcf_recognition_gap_pct >= 20%`).
- **`BUY`**: All gates pass + (`bean_score >= +1.5` AND `dislocation_stack >= 2`) OR (`pct_from_wma <= -10%` AND `bean_score >= +1.0` AND `volume_signal in {quiet_accumulation, capitulation}`).
- **`HOLD`**: Active position not meeting `TRIM` or `SELL` rules.
- **`TRIM`**: Active position with `bean_score <= -1.0` OR `pct_from_wma >= +25%` OR position weight > 1.5× target.
- **`SELL`**: Active position with `bean_score <= -2.0` OR `earnings_quality == "deteriorating"` OR deep-dive pre-committed invalidation triggered OR trailing stop breached.

---

## 5. Extending the Internal Admin Test Bed (`below-the-line/tools/admin/`)

`below-the-line/tools/admin/` already runs locally at `http://localhost:8088` via `npm run admin` (Node + `js-yaml`, zero external auth, writes local repo/data files). Extend it with a **Quant Test Bed** tab rather than building a separate app:

1. **New Local Scripts** (under `below-the-line/scripts/quant/`):
   - `build_feature_store.py` — joins `stocks.json`, `bean_score_latest.json`, `bean_score_history.json`, `dislocation_scores.py`, `options_screener.py`, `deep_dive_log.json`, and macro series (`SPY`, `^VIX`, `HYG`, `IEF`, `^TNX`).
   - `run_backtest.py` — walk-forward purged evaluation + ablation table + execution slippage simulation.
   - `evaluate_flags.py` — applies Gates `G1`–`G5`, writes `data/quant/signals_latest.json` and appends to `data/quant/paper_ledger.jsonl`.
2. **New Local Admin Endpoints** (in `below-the-line/tools/admin/server.js`, localhost-only):
   - `GET /api/quant/signals` — current flags, gate states, macro regime, and component breakdowns.
   - `GET /api/quant/backtest` — ablation results, calibration curves, and paper-vs-SPY equity curve.
   - `POST /api/quant/gate` — toggle `G5` arm/disarm or log a manual gate override (writes to `data/quant/gate_log.jsonl`).
   - `POST /api/quant/paper-fill` — record a simulated fill into `data/quant/paper_ledger.jsonl` (strictly separate from `data/positions/*.yml` real Book!).
3. **Gitignore Protection**: Add `below-the-line/data/quant/` to `.gitignore` so internal test-bed flags and paper ledgers are **never** accidentally published to GitHub or Netlify.

---

## 6. Copy-Paste Agent Handoff Prompt (To Build v0.1 of the Quant Test Bed)

```markdown
## Build Task — Internal Quant Test Bed v0.1 (Local Only)

Read `docs/handoffs/03-creative-quant-testbed-spec.md`, `below-the-line/tools/admin/README.md`, `below-the-line/scripts/bean_score_tracking.py`, `below-the-line/scripts/dislocation_scores.py`, and `below-the-line/scripts/check_split_artifacts.py`.

Build v0.1 on a new branch `feat/internal-quant-testbed`:
1. Add `below-the-line/data/quant/` to `.gitignore` first so no internal test-bed outputs can leak to public builds.
2. Create `below-the-line/scripts/quant/evaluate_flags.py` implementing Gates G1–G5, macro regime fetch (`SPY`, `^VIX`, `HYG`, `IEF`, `^TNX`), gap checks (earnings/FCF reset + split guard), and `signals_latest.json` output using existing `stocks.json` + `bean_score_*.json`.
3. Create `below-the-line/scripts/quant/run_backtest.py` running walk-forward out-of-sample evaluation on `bean_score_history.json` with next-bar execution slippage and same-window SPY benchmark.
4. Add a read-only "Quant Test Bed" tab to `below-the-line/tools/admin/index.html` and `server.js` showing active flags, gate status, macro regime, and backtest ablation metrics.
5. Verify `cd below-the-line && hugo --minify` is completely unaffected and no files under `public/` change.
```
