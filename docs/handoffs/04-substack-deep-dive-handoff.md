# 04 — Agent Handoff: Substack Release Tie-In with Deep Dives

> **Goal**: Connect `mungbeans.io`'s automated & manual Deep Dives to a repeatable, voice-consistent Substack release workflow without diluting SEO, duplicating editorial effort, or breaking the site's record-of-reasoning trust model.

---

## 1. Existing Deep-Dive Architecture (Exact Inputs Available)

Every published deep dive already produces deterministic, structured artifacts on `main` via `.github/workflows/weekly-deep-dive.yml` and `below-the-line/scripts/deep_dive/finalize.py`:

| Artifact | Path | What It Gives the Substack Generator |
|---|---|---|
| **Full 5-Tab HTML Article** | `below-the-line/static/deep-dives/<ticker>/index.html` | `01 Thesis`, `02 Verdict`, `03 Overhangs`, `04 Numbers`, `05 Bear case` |
| **Run Metadata** | `docs/deep-dive-runs/<TICKER>/meta.json` | `ticker`, `company`, `title`, `description`, `tags`, `verdict`, `verdict_label`, `peer_ticker`, `selection_rationale`, `dcf_per_share`, `diluted_shares`, `sources` |
| **Numbers Dossier** | `docs/deep-dive-runs/<TICKER>/dossier-<TICKER>.json` | Exact `publish.price`, `publish.price_date`, valuation multiples, financials |
| **Selection Log** | `below-the-line/data/deep_dive_log.json` | Append-only history of all published deep dives (`url`, `published`, `price_at_publish`, `verdict`) |
| **Hugo Markdown Stub** | `below-the-line/content/deep-dives/<slug>.md` | Live `performance_since`, `performance_price_current`, `performance_as_of` |
| **Referral Single Source of Truth** | `below-the-line/data/tools.yml` | Live affiliate disclosures & links (`godel`, `simplywallst`) |
| **Voice & Style Standard** | `docs/deep-dive-framework.md` & `scripts/deep_dive/validate.py` | First-person singular voice, banned tics, em-dash budget, mandatory bear case & pre-committed invalidations |

---

## 2. Strategic Design Decisions (Confirm Before Coding)

Because **Substack has no official public write/publish API** (unofficial cookie-based wrappers break frequently and create account-ban risk), design around a **deterministic export bundle + optional RSS/email bridge**:

1. **Distribution Split (Recommended: Teaser + Verdict on Substack → Canonical Full 5-Tab Page on `mungbeans.io`)**:
   - **Substack Post** gets: Headline, publish-price/date stamp, executive thesis summary (or full `01 Thesis` prose), the one-sentence `02 Verdict` + DCF vs. price anchor, top 2–3 overhang cards, the core bear-case steelman + invalidations, and a prominent CTA to the interactive 5-tab page (`https://mungbeans.io/deep-dives/<ticker>/`) where live performance tracking and future dated `.note` corrections live.
   - **SEO Protection**: Always set Substack's "Canonical URL" setting (Post Settings → SEO → Canonical URL) to `https://mungbeans.io/deep-dives/<ticker>/` so Google attributes search authority to `mungbeans.io`, not Substack.
   - **Paid Tier Option (Phase 2)**: Keep the weekly site deep dive + Substack teaser free, OR put the full overhang ledger / early Friday-night drop / "The Book" trade-reasoning commentary behind Substack's paid paywall (see `02-monetization-risk-guidance.md` for legal/LLC gates first).
2. **Email Overlap Rule (ZeptoMail vs. Substack)**:
   - Keep `send_weekly_email.py` (ZeptoMail) for the **Saturday 200WMA + Bean Score signal digest** (which teases the new deep dive).
   - Use **Substack** for the **long-form deep-dive release & community discussion** (e.g., Sunday morning or Saturday afternoon after `build-deploy.yml` finishes).
   - **Never bulk-import** Netlify Forms `notify` / `deepdive-notify` emails into Substack without explicit opt-in consent (CAN-SPAM/GDPR). Instead, add a clean Substack link/embed option on `/deep-dives/` and `/thanks/`.

---

## 3. Technical Specification — What the Implementing Agent Should Build

### A. Deterministic Substack Bundle Generator (`below-the-line/scripts/deep_dive/export_substack.py`)
Given `--ticker <TICKER>` (or auto-detecting the latest entry in `below-the-line/data/deep_dive_log.json`):
1. Read `docs/deep-dive-runs/<TICKER>/meta.json`, `dossier-<TICKER>.json`, `below-the-line/static/deep-dives/<ticker>/index.html`, and `below-the-line/data/tools.yml`.
2. Parse the 5-tab HTML deterministically (stdlib `html.parser` or BeautifulSoup) to extract:
   - Tab 01 Thesis prose (cleanly converted to Substack-safe Markdown/HTML — no custom dark-theme CSS classes, clean tables/bullets)
   - Tab 02 Verdict callout + DCF anchor + publish price/date
   - Tab 03 Top overhang items (▲ / ▼ / ○)
   - Tab 05 Bear-case summary + pre-committed invalidation table
3. Run the **same banned-tic check** from `scripts/deep_dive/validate.py` on any generated wrapper copy so Substack text never drifts from the `mungbeans.io` voice.
4. Append the standardized footer:
   - Canonical link: `https://mungbeans.io/deep-dives/<ticker>/` ("Live performance tracking and any future dated corrections live on the site.")
   - Live `tools.yml` referral block (only `live: true` tools with `deep-dives` placement) + mandatory FTC disclosure line
   - Standard "educational/informational only, not investment advice" disclaimer.
5. Output a ready-to-publish bundle in `docs/deep-dive-runs/<TICKER>/substack/`:
   - `post.md` (clean Markdown ready to paste into Substack editor)
   - `post.html` (clean semantic HTML for rich paste with intact formatting/tables)
   - `notes.txt` (3 short Substack Notes promos: launch note, bear-case note, 1-week follow-up note)
   - `publish_checklist.json` (`title`, `subtitle`, `canonical_url`, `tags`, `publish_price`, `publish_date`, `email_subject_options`).

### B. CI & Admin Integration
1. **GitHub Actions Hook** (`.github/workflows/weekly-deep-dive.yml`):
   - Run `python $DD/export_substack.py --ticker ${{ steps.gate.outputs.ticker }}` right after `finalize.py` (with `continue-on-error: true` initially so it never blocks site publishing).
   - Attach `docs/deep-dive-runs/<TICKER>/substack/` as a GitHub Actions workflow artifact (and optionally commit `post.md` / `publish_checklist.json`) + print a copy-ready summary in `$GITHUB_STEP_SUMMARY`.
2. **Local Admin Preview** (optional extension in `below-the-line/tools/admin/`):
   - Add a "Substack Ready" view with 1-click **Copy HTML**, **Copy Markdown**, **Copy Canonical URL**, and **Copy Substack Notes** buttons so publishing on Substack takes `<2 minutes` with zero formatting cleanup.
3. **Site Cross-Linking**:
   - Add a `substack_url` field to `meta.json` / deep-dive frontmatter (optional) and a clean "Discuss on Substack" link on `layouts/deep-dives/` once the Substack publication URL is live.

---

## 4. Non-Negotiable Acceptance Criteria

1. **Zero Voice Drift**: Generated Substack copy passes `validate.py`'s banned-tic checks and preserves first-person singular voice.
2. **Exact Numbers Parity**: `publish.price`, `publish.price_date`, `dcf_per_share`, and `diluted_shares` come strictly from `dossier-<TICKER>.json` and `meta.json` — never re-scraped or rounded differently.
3. **Zero Unofficial Substack API Hacks**: No hardcoded session cookies, no Playwright auto-login, no scraping Substack auth endpoints.
4. **FTC & Disclaimer Integrity**: Every exported post with a `tools.yml` link includes proximate affiliate disclosure + not-investment-advice disclaimer.
5. **Non-Blocking CI**: Site deploy on `mungbeans.io` must never fail if the Substack export step encounters an edge case.
6. **Tested on Real Runs**: Verify output against existing `docs/deep-dive-runs/HIMS/` and `docs/deep-dive-runs/NVDA/` (and `AMBA` after `git pull`).

---

## 5. Copy-Paste Agent Handoff Prompt (Kick Off Implementation)

```markdown
## Build Task — Substack Deep-Dive Release Tie-In

**Repo root**: `/Users/considrew/Projects/Mungbeans/mungbeans`
**Branch**: Pull `origin/main` first, then cut `feat/substack-deep-dive-export`.

### Read First (Source of Truth)
1. `docs/handoffs/04-substack-deep-dive-handoff.md`
2. `docs/deep-dive-framework.md`
3. `below-the-line/scripts/deep_dive/finalize.py` and `validate.py`
4. `below-the-line/data/tools.yml`
5. Sample run: `docs/deep-dive-runs/NVDA/meta.json` and `below-the-line/static/deep-dives/nvda/index.html`

### Deliverables
1. Build `below-the-line/scripts/deep_dive/export_substack.py` generating `post.md`, `post.html`, `notes.txt`, and `publish_checklist.json` from any completed deep dive run (auto-detecting latest or accepting `--ticker`).
2. Add unit/smoke tests verifying output on `HIMS` and `NVDA` (numbers parity with `meta.json`/`dossier`, banned-tic check clean, `tools.yml` FTC disclosure present, canonical URL exact).
3. Wire a non-blocking step into `.github/workflows/weekly-deep-dive.yml` that runs `export_substack.py` and uploads the Substack bundle as a workflow artifact + prints the publish checklist to `$GITHUB_STEP_SUMMARY`.
4. Do NOT add unofficial Substack login/cookie scripts, do NOT bulk-export subscriber emails, and verify `cd below-the-line && hugo --minify` passes cleanly.
```
