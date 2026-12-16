# mungbeans.io

Independent, ad-free equity research: about 2,000 US stocks tracked against their 200-week moving average, the Bean Score (FCF-yield dislocation), an AI-exposure map, a micro-cap innovation screen, and weekly single-stock deep dives.

The Hugo site lives in `below-the-line/`. Netlify builds from there (`netlify.toml` sets `base = "below-the-line"`).

## Run it locally

```bash
cd below-the-line
pip install -r requirements.txt     # pandas, yfinance, requests, PyYAML
npm install                         # Netlify Functions dependencies
hugo server                         # http://localhost:1313 (Hugo 0.139.0, extended)
```

The data files in `below-the-line/assets/data/` are committed, so the site builds without running the pipeline. To refresh them: `python scripts/update_stocks.py` (slow; about 2,000 yfinance calls). Set `SKIP_EMAIL=true SKIP_BLOG=true` when running it by hand.

## What runs when

| Workflow | Trigger | What it does |
| --- | --- | --- |
| `build-deploy.yml` | Saturdays 06:00 UTC, or manual | Pulls prices and fundamentals with yfinance, recomputes signals, Bean Score and AI exposure, writes the weekly blog post, commits, builds, deploys to Netlify, then sends the weekly email |
| `weekly-deep-dive.yml` | Push of a run under `docs/deep-dive-runs/` on a `claude/**` branch, or manual | Validates a deep dive written by the scheduled Claude task, merges it to `main`, builds and deploys |
| `pr-hugo-check.yml` | Pull requests to `main` | Builds the site with the pinned Hugo version |
| `ai-exposure.yml`, `bean-score.yml`, `microcap-screener.yml`, `weekly-email.yml` | Manual | One-off re-runs of a single stage |

Every workflow that commits to `main` rebases and retries its push up to 3 times, because the Saturday jobs land within minutes of each other.

## Where things are

- `below-the-line/scripts/`: the data pipeline (`update_stocks.py`, `bean_score.py`, `ai_exposure.py`, `dislocation_scores.py`, `send_weekly_email.py`, `deep_dive/`, `microcap/`).
- `below-the-line/assets/data/`: pipeline output read by Hugo at build time.
- `below-the-line/content/`: deep dives, weekly reports, screens and methodology pages. Stock pages are generated from `stocks.json` by `content/stocks/_content.gotmpl`.
- `below-the-line/netlify/functions/`: quote and options proxies, the subscribe welcome email, and unsubscribe.
- `below-the-line/CLAUDE.md`: a detailed architecture reference (schema, templates, gotchas).
- `docs/`: methodology, the deep-dive framework, handoffs, and `docs/suggestions.md` (open work).

## Secrets

GitHub Actions: `NETLIFY_AUTH_TOKEN`, `NETLIFY_SITE_ID`, `ZOHO_EMAIL`, `ZEPTOMAIL_API_TOKEN`, `UNSUBSCRIBE_SECRET`.
Netlify (Functions): `ZOHO_EMAIL`, `ZEPTOMAIL_API_TOKEN`, `UNSUBSCRIBE_SECRET` (same value as in GitHub; it signs unsubscribe links).

## Legal

Educational research, not financial advice. See `/disclaimer/`.
