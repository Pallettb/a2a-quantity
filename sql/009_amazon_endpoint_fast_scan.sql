
ALTER TABLE asin_state ADD COLUMN IF NOT EXISTS last_price_check_at TIMESTAMPTZ;
ALTER TABLE asin_state ADD COLUMN IF NOT EXISTS last_price_status TEXT;
ALTER TABLE asin_state ADD COLUMN IF NOT EXISTS last_price_error TEXT;

CREATE TABLE IF NOT EXISTS amazon_endpoint_prices_latest (
  asin TEXT NOT NULL REFERENCES asin_state(asin) ON DELETE CASCADE,
  min_quantity INT NOT NULL,
  price_inc_vat NUMERIC(10,2),
  price_ex_vat NUMERIC(10,2),
  savings TEXT,
  raw JSONB NOT NULL DEFAULT '{}'::jsonb,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (asin, min_quantity)
);
CREATE INDEX IF NOT EXISTS ix_amazon_endpoint_prices_latest_asin_fetched ON amazon_endpoint_prices_latest(asin, fetched_at DESC);

CREATE TABLE IF NOT EXISTS deal_eval_qty_tiers_latest (
  asin TEXT NOT NULL REFERENCES asin_state(asin) ON DELETE CASCADE,
  qty_required INT NOT NULL,
  unit_buy_gbp NUMERIC(10,2),
  total_buy_gbp NUMERIC(10,2),
  profit_vat_gbp NUMERIC(10,2),
  roi_vat_pct NUMERIC(10,2),
  savings_text TEXT,
  raw JSONB NOT NULL DEFAULT '{}'::jsonb,
  evaluated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (asin, qty_required)
);
CREATE INDEX IF NOT EXISTS ix_deal_eval_qty_tiers_latest_asin ON deal_eval_qty_tiers_latest(asin, qty_required);
