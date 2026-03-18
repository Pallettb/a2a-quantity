ALTER TABLE keepa_cache ADD COLUMN IF NOT EXISTS buy_box_current_gbp NUMERIC(10,2);
ALTER TABLE keepa_cache ADD COLUMN IF NOT EXISTS buy_box_avg7_gbp NUMERIC(10,2);
ALTER TABLE keepa_cache ADD COLUMN IF NOT EXISTS buy_box_avg30_gbp NUMERIC(10,2);
ALTER TABLE keepa_cache ADD COLUMN IF NOT EXISTS buy_box_avg90_gbp NUMERIC(10,2);
ALTER TABLE keepa_cache ADD COLUMN IF NOT EXISTS buy_box_avg180_gbp NUMERIC(10,2);
ALTER TABLE keepa_cache ADD COLUMN IF NOT EXISTS buy_box_avg365_gbp NUMERIC(10,2);
ALTER TABLE keepa_cache ADD COLUMN IF NOT EXISTS buy_box_pct_time_near_current_30d NUMERIC(8,4);

ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_buy_box_current_gbp NUMERIC(10,2);
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_buy_box_avg7_gbp NUMERIC(10,2);
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_buy_box_avg30_gbp NUMERIC(10,2);
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_buy_box_avg90_gbp NUMERIC(10,2);
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_buy_box_avg180_gbp NUMERIC(10,2);
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_stale_near_current_pct_30d NUMERIC(8,4);
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_is_dip BOOLEAN;
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_trend_ok BOOLEAN;
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_fresh_drop BOOLEAN;
ALTER TABLE deal_eval_latest ADD COLUMN IF NOT EXISTS keepa_stale_low BOOLEAN;
