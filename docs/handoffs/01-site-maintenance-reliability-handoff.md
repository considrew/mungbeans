# 01 — Site Maintenance, Reliability & Data Quality: Agentic Chat Handoff

> **Scope**: `mungbeans.io` (`below-the-line/` Hugo 0.139.0 + Python weekly pipeline + GitHub Actions + Netlify Functions/Forms/Blobs + ZeptoMail)  
> **Purpose**: Standard operating structure for handing maintenance, reliability, and data-quality work to any AI coding agent without context drift or silent regressions.

---

## 1. Source-of-Truth Map (Read Before Acting)

Never rely on legacy root files (`content/`, `layouts/`, `scripts/update_stocks.py`) or the outdated May 2026 `below-the-line/CLAUDE.md` alone. Always ground against:

| Domain | Authoritative Files |
|---|---|
| **Weekly CI Orchestration** | `.github/workflows/build-deploy.yml` (Saturday 06:00 UTC: `update-stocks` → `bean-score` → `microcap-screener` → `build-and-deploy` → `send-weekly-email`) |
| **Manual / Deep-Dive CI** | `.github/workflows/{bean-score,microcap-screener,weekly-email,weekly-deep-dive}.yml` |
| **Core Data Pipeline** | `below-the-line/scripts/update_stocks.py`, `bean_score.py`, `bean_score_levels.py`, `bean_score_tracking.py`, `dislocation_scores.py`, `check_split_artifacts.py`, `options_screener.py`, `build_portfolio.py`, `send_weekly_email.py`, plus root `scripts/update_deep_dive_performance.py` |
| **Serverless Endpoints** | `below-the-line/netlify/functions/{quote,options,submission-created,unsubscribe}.mts` |
| **Build & Deploy** | Root `netlify.toml` (`base = "below-the-line"`), `below-the-line/netlify.toml` (`HUGO_VERSION = "0.139.0"`), `below-the-line/hugo.toml` |
| **Repo Hygiene** | `docs/repo-hygiene-audit.md` |

---

## 2. Reliability & Data-Quality Invariants (Deterministic Checks)

Every maintenance agent must enforce these hard invariants before any merge or deploy:

### A. Data Integrity Gates
1. **Universe Parity**: `stocks.json` count must not drop >5% week-over-week; `companies.json` must have `name`, `sector`, and `ir_url` for every ticker in `STOCK_UNIVERSE`.
2. **Split-Artifact Guard**: Run `below-the-line/scripts/check_split_artifacts.py` on `crossings.json` before email/blog publication so stock splits (like MNST 2-for-1) never publish false 200WMA crossings. Live mid-week comparisons in `netlify/functions/quote.mts` must divide stored levels by `splitFactor`.
3. **Bean Score Cycle Alignment**: `bean_score_latest.json` → `bean_score_levels.py` → merge into `stocks.json` must run in the same cycle, syncing `assets/data/bean_score_*.json` to `static/data/bean_score_*.json`. Reject merge if `<50%` of display records match or if `stocks.json` count changes.
4. **Bean Score Quality Filters**: Preserve hard gates (`|FCF yield| > 100%` or `hist_sigma > 20pp` excluded) and never mislabel baseline deltas (`buyback_accel_pp`, `accrual_gap_trend_pp`, `fcf_yield_vs_hist_pp`) as statistical z-scores.
5. **The Book & Deep-Dive Honesty**:
   - `build_portfolio.py` must fail loud on missing SPY benchmark and surface stale option marks.
   - Deep-dive `01 Thesis` tabs are **immutable** post-publish; fixes go in dated `.note` correction blocks only.
   - Per-share metrics always use **fully diluted** share counts.

### B. Build, Template & Runtime Gates
1. **Hugo Pin**: Local and CI builds must both use Hugo `0.139.0` extended (`hugo --minify`).
2. **8-Template Sync Rule**: Because `index.html`, `stocks/{list,single}.html`, `blog/{list,single}.html`, `deep-dives/{list,single}.html`, and `_default/baseof.html` carry standalone `<head>`/nav markup, any nav, GA4 (`G-KMCNBWBVVE`), `referral-events.js`, or footer change must be verified across all standalone templates (or refactored cleanly into shared partials in a dedicated PR).
3. **Options & Quote Delay Honesty**: `options.mts` must preserve `delayed: true`, ask-side pricing (never bid/last), `MIN_OPEN_INTEREST = 100`, `MAX_SPREAD_PCT = 0.15`, and monthly-only filter.
4. **Email Safety**: Manual CI runs (`workflow_dispatch`) must keep `SKIP_BLOG=true` and `send_email=false` by default. Never bypass Netlify Blobs `unsubscribes` filtering in `send_weekly_email.py`.

---

## 3. Agentic Automation Cadence (What Runs Automatically vs. Human-Gated)

| Tier | Autonomy Level | Examples |
|---|---|---|
| **Tier 0 — Read-Only Audit** | Fully autonomous | Weekly health check of GitHub Actions logs, `check_split_artifacts.py`, stale option marks, broken links, GA4 `referral_click` checks (via read-only `analytics-mcp`), `stocks.json` freshness/null-rate audit. |
| **Tier 1 — Deterministic PR** | Agent opens PR, CI validates, human merges | Adding missing `companies.json` metadata, fixing yfinance field-name fallbacks, updating `CLAUDE.md`, pinning dependencies, cleaning legacy files (`docs/repo-hygiene-audit.md`), adding unit tests. |
| **Tier 2 — Human-Approved Only** | Proposal + diff only; never auto-merge | Changes to `STOCK_UNIVERSE` weights/selection, `validate.py` deep-dive floors, email templates/sending logic, `disclaimer.md` / `privacy.md`, `data/tools.yml` referral links, Netlify env vars/secrets, or `git push` to `main`. |

---

## 4. Recommended Automation Additions (Priority Order)

1. **Automated Pre-Deploy Data Quality Gate (`scripts/audit_pipeline_health.py`)**: Add a fast step between `microcap-screener` and `build-and-deploy` in `build-deploy.yml` that checks:
   - `stocks.json` ticker count, null-rate thresholds, and `updated_at` timestamp freshness
   - `check_split_artifacts.py` exit status on `crossings.json`
   - `bean_score_latest.json` vs `static/data/bean_score_latest.json` SHA parity
   - `deep_dive_log.json` vs `content/deep-dives/` stub parity
   - Opens a GitHub Issue on failure (matching `weekly-deep-dive.yml`'s "no silent failure" pattern).
2. **Sync `below-the-line/CLAUDE.md`**: Update once after repo hygiene cleanup so every future agent starts with accurate architecture context.
3. **Shared `<head>` / Nav Partials Refactor**: Eliminate the 8-template drift hazard by extracting `layouts/partials/nav.html` and `layouts/partials/footer.html` and verifying with a Hugo build diff.
4. **External Uptime & Function Canary**: Monitor `https://mungbeans.io/`, `/.netlify/functions/quote?symbol=SPY`, and `/.netlify/functions/options?symbol=NVDA&expiries=1` weekly; alert on HTTP != 200 or missing `delayed: true`.

---

## 5. Copy-Paste Chat Handoff Template (Start Every Maintenance Session With This)

```markdown
## Maintenance Handoff — mungbeans.io

**Repo root**: `/Users/considrew/Projects/Mungbeans/mungbeans`
**Active site**: `below-the-line/` (ignore root legacy Hugo files; see `docs/repo-hygiene-audit.md`)
**Branch**: Pull `origin/main` first; work on a feature/fix branch (`chore/...` or `fix/...`). Never push directly to `main`.

### Current State
- Last Saturday pipeline run: [PASS / FAIL — link or date]
- Last deep dive published: [TICKER — date]
- Known open issues / anomalies: [e.g., split artifact on X, stale option mark in The Book, yfinance 429s]

### Task Scope (This Session)
- Goal: [Single bounded maintenance/reliability objective]
- Files in scope: [list exact paths under `below-the-line/` or `.github/workflows/`]
- Out of scope: [e.g., do not trigger weekly email, do not edit published deep-dive Thesis tabs]

### Mandatory Verification Before Handoff
1. Run relevant Python script or dry-run (`SKIP_BLOG=true SKIP_EMAIL=true`).
2. Run `cd below-the-line && hugo --minify` (Hugo 0.139.0 extended) with zero errors.
3. Verify no unintended diff in `stocks.json`, `hugo_stats.json`, or `public/`.
4. Report: (a) what changed, (b) exact checks run and outputs, (c) rollback command, (d) next concrete action.
```
