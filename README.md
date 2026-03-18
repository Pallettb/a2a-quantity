# Amazon Deal Pipeline (SP-API + Keepa + Discord)

This package is designed to sit **after your existing scraper** (which you said is already working and should not be changed).

It adds:
- SP-API offers scanning (seller count, seller IDs, Amazon/3P, buybox, quantity discounts)
- Keepa enrichment (90-day avg, sales rank, cached for 30 days)
- Deal evaluation (A2A / 3rd party / business qty-discount)
- Discord posting with embed style similar to your screenshots
- Recheck scheduler (hot/warm/cold) and non-idle SP-API offers scanner fallback to rechecks

## Important notes
- **SP-API credentials are NOT included.** Add your own in `.env`.
- Fees worker is currently wired with a **runnable stub** (`15% referral + £3.50 FBA`) so the pipeline runs immediately.
  - Replace `upsert_fee_stub()` in `core/repos.py` with your real SP-API Fees endpoint call when ready.
- The scheduler continuously seeds from `amazon_faceout` / `asins_ingest` **if they exist**.

## Quick start

```bash
cd deal_pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# edit .env and add PG_DSN, Keepa, Discord webhooks, SP-API profile creds A..J
python workers/bootstrap.py
python workers/seed_once.py
```

### Run with PM2
```bash
pm2 start ecosystem.config.js --only deal-bootstrap
pm2 start ecosystem.config.js --only recheck-scheduler,spapi-offers-scanner,spapi-fees-scanner,keepa-enricher,deal-evaluator,discord-publisher
pm2 logs
```

## SP-API profile handling
Add profiles as suffixes `A..J` in `.env`:
- `lwa_app_id_A`
- `lwa_client_secret_A`
- `refresh_token_A`
- `aws_access_key_A`
- `aws_secret_key_A`
- `role_arn_A`

The offers scanner rotates across loaded profiles.

## No-idle behavior (your requirement)
`spapi_offers_scanner.py` does:
1. claim `spapi_offers_scan` (new ASINs) first
2. if none available, automatically claim `spapi_offers_recheck`

So your SP-API offers apps keep working even when no new ASINs arrive.

## Channel rules implemented
- `a2a`: Amazon offer present + min sellers >= 1 + ROI >= 20%
- `3rd_party`: non-Amazon + min sellers >= 3 + ROI >= 20%
- `business_leads`: Amazon-only quantity discount + ROI >= 20% using **effective unit price** (`tier_total / qty`)

## Embed style
The `discord_publisher` produces embeds in the same structure as your screenshots:
- Product info
- Pricing info
- Profit & ROI
- Links
- Keepa graph
And quantity-discount deals use a separate `Deal / Deal Requirement / per-unit ROI` layout.

## DB integration with your scraper
This package **does not modify your scraper**.
The scheduler seeds from scraper tables using best-effort SQL for:
- `amazon_faceout`
- `asins_ingest`

If your column names differ, adjust the SQL in `core/repos.py` (`seed_from_existing_scraper_tables`).

## File map
- `workers/spapi_offers_scanner.py`
- `workers/spapi_fees_scanner.py`
- `workers/keepa_enricher.py`
- `workers/deal_evaluator.py`
- `workers/discord_publisher.py`
- `workers/recheck_scheduler.py`
- `sql/001_pipeline_schema.sql`
- `ecosystem.config.js`

