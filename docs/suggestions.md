# mungbeans.io: running suggestion list

This list is maintained by repeated audit passes. Each pass adds new items, re-checks old ones, and moves finished work to the log at the bottom. The order is by priority: things that can break or mislead readers come first, then reliability, then additions.

Effort: S is under an hour, M is half a day, L is more.

---

## P1: reliability

### 1. Retry the weekly deep-dive push
- **Evidence:** `.github/workflows/weekly-deep-dive.yml:117-118` does one `git pull --rebase` and one `git push`, without the retry loop the other workflows use (`build-deploy.yml:94`, `bean-score.yml:133`). The 2026-11-15 failure was the step "publish: Commit and push to main". The Saturday workflows all push to `main` within minutes of each other.
- **Do:** Copy the 3-attempt `pull --rebase && push` loop from `build-deploy.yml`. Effort S.

### 2. Find the cause of the 2026-11-28 commit failure
- **Evidence:** "Weekly Stock Data Update and Deploy", step "Commit and push updated stock data", failed even with the retry loop. The next run (12-01) succeeded, so that week's data was late.
- **Do:** Pull the job log (`gh api repos/considrew/mungbeans/actions/runs/<id>/logs`). If it's a race, put all Saturday writers in one `concurrency: group: main-writer` so they queue instead of colliding. Effort S.

### 3. The Gemini model IDs in the microcap analyzer are retired
- **Evidence:** `below-the-line/scripts/microcap/management_analyzer.py:48-49` uses `gemini-2.0-flash` and `gemini-2.5-pro-preview-06-05`. Google's deprecations page lists 2.0 Flash as shut down in 2026, and the dated 2.5 Pro preview was retired in 2025. CI doesn't run this script, so nothing has failed yet. The next manual run will.
- **Do:** Check https://ai.google.dev/gemini-api/docs/deprecations for current IDs, and read the model from an env var with a sane default. Effort S.

### 4. Unsubscribe links fire on GET
- **Evidence:** `below-the-line/netlify/functions/unsubscribe.mts` unsubscribes on any GET of `?email=…`, with no signature.
- **Why:** Corporate mail scanners (Microsoft Safe Links, Mimecast) fetch every link in an email, which silently unsubscribes those readers. Anyone can also unsubscribe any address.
- **Do:**
  - GET shows a "Confirm unsubscribe" button that POSTs.
  - Add an HMAC `sig` parameter (secret in Netlify env, signed in `send_weekly_email.py`).
  - Send `List-Unsubscribe` and `List-Unsubscribe-Post: List-Unsubscribe=One-Click` headers so Gmail and Yahoo show their native button, which POSTs (RFC 8058).
- Effort S–M.

### 5. The weekly email has no schedule
- **Evidence:** `.github/workflows/weekly-email.yml` is `workflow_dispatch` only. The last run was 2026-11-14 (runs were weekly from October to mid-November).
- **Do:** If the pause is deliberate, note why in the workflow file. If not, restore the `workflow_run` trigger after "Weekly Stock Data Update and Deploy". Effort S.

### 6. The root README describes the retired v1 site
- **Evidence:** `README.md` still documents Alpha Vantage, `scripts/update_stocks.py` at the root, and Cloudflare Pages. The live pipeline is yfinance under `below-the-line/`, deployed by Netlify. `docs/repo-hygiene-audit.md` §4 already recommends this, and the rest of that audit's cleanup has been done.
- **Do:** Replace the README with a short map: what each workflow does and when, where the data lands, how to run the site locally, and where the docs live. Effort S.

---

## P2: quality and additions

7. **Tests for the scoring code.** Only `scripts/test_touches.py` exists. Bean Score, the dislocation stack and AI exposure scores are published numbers. Small pytest fixtures (a frozen price series in, an expected score out), run in `pr-hugo-check.yml`, would catch silent formula drift. Effort M.
8. **Pin Python dependencies.** `below-the-line/requirements.txt` uses `>=` ranges, and `yfinance` changes its behavior often. Add a `requirements.lock` (`pip-compile`) used by CI, and let Dependabot bump it. Effort S.
9. **Data freshness banner.** If `stocks.json`'s `as_of` is more than 8 days old (a missed Saturday), show a quiet "data last updated <date>" note on `/stocks/` and the homepage instead of presenting stale signals as current. Effort S.
10. **Deep-dive scorecard.** Deep dives already record an immutable publish price and live performance. A `/deep-dives/scorecard/` page listing every call with return since publish, compared with SPY over the same window, all-time and including losers, would be a strong trust signal and good llms.txt material. Effort M.
11. **Quote and options proxies: cache and restrict.** `netlify/functions/quote.mts` and `options.mts` return `Access-Control-Allow-Origin: *` and call Yahoo on every request. Add `Cache-Control: public, s-maxage=60` (Netlify CDN caches it), and limit CORS to `https://mungbeans.io` so other sites can't use your function quota. Effort S.
12. **Per-deep-dive RSS item with the verdict in the summary.** Hugo already emits section RSS. Put the verdict line and publish price in `<description>` so feed readers see the call without clicking through. Effort S.

---

## Added 2026-12-16, pass 5 (00:18 UTC)

### 13. Deep-dive returns for 4 tickers are never updated, and one is shown as current
- **Evidence:**
  - `below-the-line/scripts/update_deep_dive_performance.py:106-109` (primary ticker) and `:139-153` (`ticker_b` to `ticker_e`) price tickers only from `stocks.json` and skip anything missing.
  - Four deep-dive tickers aren't in the 2026-12-12 `stocks.json`: LILA (`berkshire-hidden-holdings-lila-lamr-dpz.md`), CGEN (`introducing-the-microcap-screener-cgen.md`), SATS (`irdm-vs-sats-stock-faceoff.md`) and MRAM (`mram-vs-nvec-spintronics-thesis.md`).
  - SATS keeps `performance_since_b: "-10.1%"` and `performance_price_current_b: "$97.39"` from whenever it was last priced. The file's single `performance_as_of: "2026-12-12"` makes that stale figure read as this week's.
  - CGEN, the lead ticker of its piece, has never had a return written, so `/scorecard/` shows "—" for it.
- **Do:**
  - In the updater, fall back to `yf.Ticker(t).history(period="5d")` for tickers missing from `stocks.json`.
  - Write a per-ticker `performance_as_of_<suffix>` so a stale secondary can't borrow the primary's date.
  - If a ticker can't be priced (delisted or acquired), write `performance_note_<suffix>: "no longer priced"` rather than leaving the old number.
- Effort S.

### 14. Stored returns ignore stock splits
- **Evidence:**
  - `update_deep_dive_performance.py:104-111` divides today's close by the nominal `performance_price_at_publish`, with no split factor.
  - The live price widget already handles this: `netlify/functions/quote.mts:29-40` (`splitsSince`) returns a `splitFactor` for splits after the publish date. But the stored `performance_since` that the list page, RSS and `/scorecard/` read doesn't use it.
  - A 2-for-1 split after publish would show as -50%.
- **Do:** in the updater, read `yf.Ticker(t).splits` after the article `date`, multiply the publish price's share basis by the product, and add a unit test with a synthetic split alongside `scripts/tests/test_signals.py`. Effort S.

## Status (2026-12-15, PR from `claude/sleepy-heisenberg-w8srbk`)
- Done in the PR: items 1, 3, 4, 6, 7, 8, 9, 10 (scorecard without the SPY comparison, which needs SPY prices at each publish date), 11 (CORS only; caching was already in place), 12.
- Resolved without code:
  - item 2: the 11-28 failure was "cannot pull with rebase: You have unstaged changes" in an older version of the step, which later commits already fixed.
  - item 5 was wrong: the scheduled send is the last job of `build-deploy.yml`, and `weekly-email.yml` is for manual retries.
- Found while writing tests: `calculate_rsi` returned 0 instead of 100 when a stock had no down weeks in the window, which listed steady risers as oversold. AES has RSI 0 in the current data. Fixed and tested.
- Also: every workflow moved off Node 20 actions (`checkout@v5`, `setup-python@v6`); Dependabot added for pip and Actions.

## Pass log
- **2026-12-15 pass 1.** Reviewed workflows and the last 60 Actions runs (9 failures since May; the recent ones are push races), the Netlify Functions, the requirements file, and model IDs. The hygiene cleanup from `docs/repo-hygiene-audit.md` is done, apart from the README. Items 1–12 added.
- **2026-12-15 fix pass.** The PR fixes items 1, 3, 4, 6–12, plus an RSI bug. 7 new offline tests (run by `pipeline-tests.yml`). Hugo 0.139.0 build passes and the deep-dive feed parses as valid XML.
- **2026-12-15 pass 3 (16:18 UTC).** `main` hasn't moved and PR #13 is still open, so no item changed. This pass went to desirepath.
- **2026-12-15 pass 4 (20:17 UTC).** `main` hasn't moved and PR #13 is still open, so no item changed. This pass went to tvparty-live.
- **2026-12-16 pass 5 (00:18 UTC).** `main` hasn't moved and PR #13 is still open; its CI (Pipeline Tests, Hugo build) is green. Read the deep-dive performance updater and cross-checked every deep-dive ticker against `stocks.json`. Added items 13 and 14.
- **2026-12-16 pass 6 (04:18 UTC).** PR #13 is on `main` and live (`/scorecard/` returns 200). Not on `main` yet: `48ba4bf` (deep-dive pricing for LILA, CGEN, SATS and MRAM, plus split adjustment), so items 13 and 14 are still open on the live site.
