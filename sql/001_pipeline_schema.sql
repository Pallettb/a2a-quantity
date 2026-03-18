CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS scan_jobs (
  id BIGSERIAL PRIMARY KEY,
  job_type TEXT NOT NULL,
  asin TEXT,
  priority INT NOT NULL DEFAULT 100,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  status TEXT NOT NULL DEFAULT 'queued',
  attempts INT NOT NULL DEFAULT 0,
  max_attempts INT NOT NULL DEFAULT 10,
  available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  locked_by TEXT,
  locked_at TIMESTAMPTZ,
  error_last TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_scan_jobs_claim ON scan_jobs(status, available_at, priority, id);
CREATE INDEX IF NOT EXISTS ix_scan_jobs_asin ON scan_jobs(asin, job_type, status);

CREATE TABLE IF NOT EXISTS asin_state (
  asin TEXT PRIMARY KEY,
  title TEXT,
  image_url TEXT,
  buy_price_gbp NUMERIC(10,2),
  rrp_gbp NUMERIC(10,2),
  bought_past_month_min INT,
  qty_discount_hint TEXT,
  source_seen_at TIMESTAMPTZ,
  last_scraper_seen_at TIMESTAMPTZ,
  bucket TEXT NOT NULL DEFAULT 'warm',
  next_spapi_check_at TIMESTAMPTZ,
  next_keepa_check_at TIMESTAMPTZ,
  status TEXT NOT NULL DEFAULT 'new',
  last_eval_reason TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS spapi_offers_latest (
  asin TEXT PRIMARY KEY REFERENCES asin_state(asin) ON DELETE CASCADE,
  marketplace TEXT NOT NULL,
  total_offer_count INT,
  unique_sellers_count INT,
  amazon_offer_present BOOLEAN,
  amazon_buybox BOOLEAN,
  buybox_seller_id TEXT,
  lowest_consumer_total_gbp NUMERIC(10,2),
  lowest_business_total_gbp NUMERIC(10,2),
  raw JSONB NOT NULL DEFAULT '{}'::jsonb,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS spapi_offer_sellers_latest (
  asin TEXT NOT NULL REFERENCES asin_state(asin) ON DELETE CASCADE,
  seller_id TEXT NOT NULL,
  consumer_total_gbp NUMERIC(10,2),
  business_total_gbp NUMERIC(10,2),
  is_fba BOOLEAN,
  is_buybox BOOLEAN,
  is_amazon BOOLEAN,
  has_business_base_price BOOLEAN,
  raw JSONB NOT NULL DEFAULT '{}'::jsonb,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (asin, seller_id)
);

CREATE TABLE IF NOT EXISTS spapi_qty_tiers_latest (
  asin TEXT NOT NULL REFERENCES asin_state(asin) ON DELETE CASCADE,
  seller_id TEXT NOT NULL,
  quantity_tier INT NOT NULL,
  tier_total_gbp NUMERIC(10,2),
  effective_unit_gbp NUMERIC(10,2),
  raw JSONB NOT NULL DEFAULT '{}'::jsonb,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (asin, seller_id, quantity_tier)
);

CREATE TABLE IF NOT EXISTS spapi_fees_latest (
  asin TEXT PRIMARY KEY REFERENCES asin_state(asin) ON DELETE CASCADE,
  estimated_sell_price_gbp NUMERIC(10,2),
  referral_fee_gbp NUMERIC(10,2),
  fba_fee_gbp NUMERIC(10,2),
  total_fees_gbp NUMERIC(10,2),
  raw JSONB NOT NULL DEFAULT '{}'::jsonb,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS keepa_cache (
  asin TEXT PRIMARY KEY REFERENCES asin_state(asin) ON DELETE CASCADE,
  avg90_gbp NUMERIC(10,2),
  referral_fee_pct NUMERIC(10,4),
  sales_rank INT,
  keepa_spm INT,
  graph_image_url TEXT,
  buy_box_current_gbp NUMERIC(10,2),
  buy_box_avg7_gbp NUMERIC(10,2),
  buy_box_avg30_gbp NUMERIC(10,2),
  buy_box_avg90_gbp NUMERIC(10,2),
  buy_box_avg180_gbp NUMERIC(10,2),
  buy_box_avg365_gbp NUMERIC(10,2),
  buy_box_pct_time_near_current_30d NUMERIC(8,4),
  raw JSONB NOT NULL DEFAULT '{}'::jsonb,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_keepa_cache_expires ON keepa_cache(expires_at);

-- Backward compatible upgrade (existing DBs): add missing columns safely
ALTER TABLE keepa_cache ADD COLUMN IF NOT EXISTS referral_fee_pct NUMERIC(10,4);

CREATE TABLE IF NOT EXISTS deal_eval_latest (
  asin TEXT PRIMARY KEY REFERENCES asin_state(asin) ON DELETE CASCADE,
  profitable BOOLEAN NOT NULL DEFAULT FALSE,
  channel TEXT,
  deal_type TEXT NOT NULL DEFAULT 'normal',
  seller_id TEXT,
  is_amazon_buy_price BOOLEAN,
  unique_sellers_count INT,
  buy_price_gbp NUMERIC(10,2),
  effective_unit_buy_price_gbp NUMERIC(10,2),
  keepa_avg90_gbp NUMERIC(10,2),
  keepa_buy_box_current_gbp NUMERIC(10,2),
  keepa_buy_box_avg7_gbp NUMERIC(10,2),
  keepa_buy_box_avg30_gbp NUMERIC(10,2),
  keepa_buy_box_avg90_gbp NUMERIC(10,2),
  keepa_buy_box_avg180_gbp NUMERIC(10,2),
  keepa_stale_near_current_pct_30d NUMERIC(8,4),
  keepa_is_dip BOOLEAN,
  keepa_trend_ok BOOLEAN,
  keepa_fresh_drop BOOLEAN,
  keepa_stale_low BOOLEAN,
  sales_rank INT,
  est_sales_pm INT,
  fees_total_gbp NUMERIC(10,2),
  profit_vat_gbp NUMERIC(10,2),
  roi_vat_pct NUMERIC(10,2),
  profit_nonvat_gbp NUMERIC(10,2),
  roi_nonvat_pct NUMERIC(10,2),
  qty_required INT,
  qty_tier_label TEXT,
  deal_fingerprint TEXT,
  reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
  evaluated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS deal_posts (
  id BIGSERIAL PRIMARY KEY,
  asin TEXT NOT NULL,
  channel TEXT NOT NULL,
  deal_type TEXT NOT NULL,
  deal_fingerprint TEXT NOT NULL,
  discord_message_id TEXT,
  webhook_url_hash TEXT,
  posted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  payload JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS ix_deal_posts_lookup ON deal_posts(asin, channel, deal_type, posted_at DESC);
CREATE INDEX IF NOT EXISTS ix_deal_posts_fingerprint_recent ON deal_posts(channel, deal_type, deal_fingerprint, posted_at DESC);

CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
  NEW.updated_at = now();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_scan_jobs_updated_at ON scan_jobs;
CREATE TRIGGER trg_scan_jobs_updated_at BEFORE UPDATE ON scan_jobs FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_asin_state_updated_at ON asin_state;
CREATE TRIGGER trg_asin_state_updated_at BEFORE UPDATE ON asin_state FOR EACH ROW EXECUTE FUNCTION set_updated_at();
