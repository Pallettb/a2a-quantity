-- Safer queue priority and eval-readiness helpers

CREATE INDEX IF NOT EXISTS ix_spapi_offers_latest_asin_fetched ON spapi_offers_latest(asin, fetched_at DESC);
CREATE INDEX IF NOT EXISTS ix_spapi_fees_latest_asin_fetched ON spapi_fees_latest(asin, fetched_at DESC);
CREATE INDEX IF NOT EXISTS ix_deal_posts_channel_asin_posted_desc_3d ON deal_posts(channel, asin, posted_at DESC);

CREATE OR REPLACE FUNCTION asin_state_assign_scan_bucket()
RETURNS trigger AS $$
DECLARE
  discount_pct numeric;
BEGIN
  IF NEW.buy_price_gbp IS NOT NULL AND NEW.rrp_gbp IS NOT NULL AND NEW.rrp_gbp > 0 THEN
    discount_pct := (1 - (NEW.buy_price_gbp / NEW.rrp_gbp)) * 100.0;
  END IF;

  IF COALESCE(NEW.qty_discount_hint, '') <> '' OR COALESCE(discount_pct, 0) >= 50 THEN
    NEW.bucket := 'hot';
  ELSIF COALESCE(discount_pct, 0) >= 30 OR COALESCE(NEW.bought_past_month_min, 0) >= 50 THEN
    NEW.bucket := 'warm';
  ELSE
    NEW.bucket := 'cold';
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION scan_jobs_assign_spapi_scan_priority()
RETURNS trigger AS $$
DECLARE
  v_bucket text;
  v_discount numeric;
  v_qty_hint text;
BEGIN
  IF NEW.job_type <> 'spapi_offers_scan' THEN
    RETURN NEW;
  END IF;

  SELECT a.bucket,
         CASE
           WHEN a.buy_price_gbp IS NOT NULL AND a.rrp_gbp IS NOT NULL AND a.rrp_gbp > 0
           THEN (1 - (a.buy_price_gbp / a.rrp_gbp)) * 100.0
           ELSE NULL
         END,
         a.qty_discount_hint
    INTO v_bucket, v_discount, v_qty_hint
  FROM asin_state a
  WHERE a.asin = NEW.asin;

  IF v_bucket = 'hot' THEN
    NEW.priority := LEAST(COALESCE(NEW.priority, 100), 8);
  ELSIF v_bucket = 'warm' THEN
    NEW.priority := LEAST(COALESCE(NEW.priority, 100), 15);
  ELSE
    NEW.priority := LEAST(COALESCE(NEW.priority, 100), 25);
  END IF;

  IF COALESCE(v_discount, 0) >= 50 THEN
    NEW.priority := LEAST(NEW.priority, 6);
  ELSIF COALESCE(v_discount, 0) >= 40 THEN
    NEW.priority := LEAST(NEW.priority, 10);
  END IF;

  IF COALESCE(v_qty_hint, '') <> '' THEN
    NEW.priority := LEAST(NEW.priority, 10);
  END IF;

  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION scan_jobs_assign_spapi_recheck_priority()
RETURNS trigger AS $$
DECLARE
  v_bucket text;
BEGIN
  IF NEW.job_type <> 'spapi_offers_recheck' THEN
    RETURN NEW;
  END IF;

  SELECT a.bucket INTO v_bucket
  FROM asin_state a
  WHERE a.asin = NEW.asin;

  IF v_bucket = 'hot' THEN
    NEW.priority := LEAST(COALESCE(NEW.priority, 100), 10);
  ELSIF v_bucket = 'warm' THEN
    NEW.priority := LEAST(COALESCE(NEW.priority, 100), 18);
  ELSE
    NEW.priority := LEAST(COALESCE(NEW.priority, 100), 28);
  END IF;

  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_asin_state_assign_scan_bucket ON asin_state;
CREATE TRIGGER trg_asin_state_assign_scan_bucket
BEFORE INSERT OR UPDATE OF buy_price_gbp, rrp_gbp, bought_past_month_min, qty_discount_hint
ON asin_state
FOR EACH ROW
EXECUTE FUNCTION asin_state_assign_scan_bucket();

DROP TRIGGER IF EXISTS trg_scan_jobs_assign_spapi_scan_priority ON scan_jobs;
CREATE TRIGGER trg_scan_jobs_assign_spapi_scan_priority
BEFORE INSERT ON scan_jobs
FOR EACH ROW
EXECUTE FUNCTION scan_jobs_assign_spapi_scan_priority();

DROP TRIGGER IF EXISTS trg_scan_jobs_assign_spapi_recheck_priority ON scan_jobs;
CREATE TRIGGER trg_scan_jobs_assign_spapi_recheck_priority
BEFORE INSERT ON scan_jobs
FOR EACH ROW
EXECUTE FUNCTION scan_jobs_assign_spapi_recheck_priority();
