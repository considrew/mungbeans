# 02 — Monetization Planning, Autonomous Dev Boundaries & Risk Guidance

> **Scope**: `mungbeans.io` monetization roadmap grounded in live integrations, autonomous-agent guardrails, and site + personal legal/transactional risk controls.  
> **Not Legal/Tax Advice**: Operational risk checklist for founder review with a qualified CPA and securities/business attorney before launching paid tiers or transactional flows.

---

## 1. Current Live Monetization & Audience Stack

| Layer | Current Implementation | Status |
|---|---|---|
| **Referrals (Single Source of Truth)** | `below-the-line/data/tools.yml` → rendered across `/tools/`, deep dives, stock pages, and weekly email | **Live**: Godel Terminal (`?via=mungbeans`, 30% off month 1), Simply Wall St. **Pending**: TipRanks (`live: false`). |
| **Attribution** | `static/js/referral-events.js` (`rel="sponsored"` → GA4 `referral_click` with `tool`, `placement`, `link_style`) + read-only `analytics-mcp` | **Live** (requires one-time GA4 custom-dimension setup per `docs/analytics-setup.md`; vendor conversion reconciliation is manual). |
| **Email Capture & Delivery** | Netlify Forms (`notify`, `deepdive-notify`) → `submission-created.mts` welcome email → ZeptoMail weekly signal email → Netlify Blobs `unsubscribes` | **Live** (0 cost at current scale; owned email list). |
| **Advertising** | **Explicitly none.** `below-the-line/content/disclaimer.md` states: *"mungbeans.io carries no advertising."* | **Policy** (do not re-enable AdSense without updating `disclaimer.md` & `privacy.md`). |
| **Payments / Checkout** | None integrated in repo (no Stripe, Lemon Squeezy, or Substack paywall wired yet). | **Pre-revenue transactional** |

---

## 2. Phased Monetization Roadmap (Low-Friction → Recurring)

| Phase | Channel | Integration Lift | Revenue Model | Primary Dependency |
|---|---|---|---|---|
| **Phase 1 (Now)** | **Referral Conversion Optimization** | Low (already built) | Affiliate commissions (`tools.yml`) | Complete GA4 custom dimensions (`docs/analytics-setup.md`), reconcile vendor conversions vs. `placement`, activate TipRanks when approved, prune non-converting placements. |
| **Phase 2 (Next)** | **Substack Deep-Dive Tie-In** (Free + Paid Supporter/Pro Tier) | Low–Medium (see `04-substack-deep-dive-handoff.md`) | Substack recurring subscriptions (Substack acts as Merchant of Record/payment processor via Stripe) | Consistent weekly deep dives + clear free-vs-paid boundary (e.g., full archive/timely alerts/overhang ledger or supporter model). |
| **Phase 3 (Validated)** | **Pro Screener / Custom Alerts** (Bean Score + Dislocation Stack + AI Exposure) | Medium–High | Stripe Checkout / Lemon Squeezy / Paddle + Netlify Identity or Supabase Auth | **Mandatory commercial market-data license** (cannot paywall raw `yfinance` data — see §4). |
| **Phase 4 (Optional)** | **Curated Sponsor Slot** (1 tool/week in email & deep-dive footer) | Low | Direct flat-fee sponsorship | Consistent open-rate/click data + strict FTC disclosure + editorial independence rule. |

---

## 3. Autonomous Development Boundaries for Monetization

Agents can build and optimize revenue infrastructure **only inside explicit guardrails**:

### Agents MAY Do Autonomously (via PR)
- Add/refine `referral-events.js` tracking attributes and GA4 reporting queries (`analytics-mcp` read-only).
- Build A/B-ready layout variants for referral callout boxes (respecting `tools.yml` as the single source of truth).
- Draft Substack export scripts, RSS/email tie-in tooling, and conversion-funnel dashboards.
- Maintain `rel="sponsored noopener noreferrer"` on every affiliate anchor automatically.

### Agents MUST NOT Do Without Explicit Human Approval
- Flip `live: true` or edit referral URLs/codes in `data/tools.yml`.
- Add payment SDKs, API keys, webhook secrets, pricing tiers, or checkout endpoints.
- Modify `content/disclaimer.md`, `content/privacy.md`, refund policies, or FTC disclosures.
- Re-introduce display ads (violates current editorial promise in `disclaimer.md`).
- Gate or resell Yahoo Finance (`yfinance`) raw quotes, option chains, or historical OHLCV behind a paywall.

---

## 4. Site & Personal Risk Matrix (Transactional, Regulatory & Operational)

| Risk Area | Specific Threat to Site & Founder Personally | Required Mitigation Before Transacting |
|---|---|---|
| **1. Investment Advice / SEC Publisher's Exclusion** | Selling "buy/sell signals," personalized trade alerts, or tailored portfolio advice can trigger SEC/state Investment Adviser registration requirements and personal liability. | Keep all public/paid content **impersonal, general-circulation, regular-schedule research** (Publisher's Exclusion under Advisers Act §202(a)(11)(D)). Never offer 1-on-1 portfolio advice or automated trade execution for readers. Keep the **Quant Test Bed (`03`) strictly local/internal** — never expose raw buy/sell flags publicly as recommendations. |
| **2. Market-Data Licensing (`yfinance` / Yahoo ToS)** | `yfinance` scrapes unofficial Yahoo Finance endpoints intended for personal/non-commercial use. Paywalling Yahoo-derived data risks IP blocks, cease-and-desist, or breach-of-ToS claims. | **Phase 1–2**: Monetize original written research & editorial analysis (Deep Dives / Substack), not raw Yahoo data feeds. **Phase 3 (Paid Screener)**: Migrate to a commercially licensed provider (e.g., Polygon.io, Financial Modeling Prep commercial tier, Tiingo commercial, or SEC EDGAR direct XBRL for fundamentals) before charging for data/screeners. |
| **3. Personal vs. Business Liability & Tax** | Collecting subscription/affiliate revenue in a personal name exposes personal assets to lawsuits, chargebacks, and commingled tax accounting. | Form a single-member **LLC** (with separate business bank account + EIN) before launching paid subscriptions or high-volume sponsorships. Track 1099-NEC/1099-K affiliate & Substack payouts; reserve ~25–35% for quarterly estimated taxes. |
| **4. Payment Processing, PCI & Sales Tax** | Handling raw card data creates PCI-DSS liability; SaaS/digital newsletter subscriptions trigger multi-state/VAT economic nexus tax rules. | **Never touch card numbers.** Use a **Merchant of Record** (Paddle / Lemon Squeezy) for software/screener tiers, or **Substack/Stripe Tax** for newsletter tiers so VAT/state sales tax calculation and remittance are automated. |
| **5. FTC Endorsement & Affiliate Compliance** | Undisclosed affiliate links (on site, in emails, or on Substack) violate FTC Endorsement Guides (civil penalties). | Keep clear, proximate disclosures ("contains referral links; I earn a commission at no extra cost") at the top of `/tools/`, in weekly email footers, and in Substack posts containing `tools.yml` links. Enforce `rel="sponsored"` in CI. |
| **6. Email & Privacy Compliance (CAN-SPAM / GDPR)** | Broken unsubscribe links, re-adding opted-out emails, or syncing Netlify Forms subscribers to Substack without explicit consent violates CAN-SPAM / GDPR. | Keep Netlify Blobs `unsubscribes` check mandatory before every send. **Never bulk-import** existing `notify` subscribers into a paid or third-party platform without clear disclosure/opt-in and an instant 1-click unsubscribe. Update `privacy.md` whenever a new processor (Substack, Stripe) is added. |
| **7. Delayed Options Data & Split Artifacts** | A reader trading off a 15-minute delayed Yahoo option quote or a pre-split 200WMA artifact suffers losses and disputes/claims misrepresentation. | Keep `delayed: true` badges prominent on all option UIs, run `check_split_artifacts.py` as a hard CI gate, and retain prominent "educational/informational only — not execution data" notices. |

---

## 5. Pre-Launch Transactional Gate Checklist

Before turning on **any** paid product or new revenue integration, verify all 5 boxes:
1. **Entity & Accounting**: LLC + dedicated business bank account + tax reserve plan active.
2. **Data Rights**: Paid offering sells *original editorial analysis* (Phase 2) or runs on *commercially licensed market data* (Phase 3), never paywalled raw `yfinance`.
3. **Legal Copy**: `disclaimer.md`, `privacy.md`, Terms of Service, and refund/cancellation policy reviewed and updated.
4. **Processor & Tax**: Payment handled exclusively by Stripe/Substack/MoR with automated tax handling and zero local credential/card storage.
5. **Kill-Switch**: Single config flag (`tools.yml` `live: false` or feature flag) can disable any referral or checkout CTA in one commit.
