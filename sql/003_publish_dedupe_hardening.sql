CREATE INDEX IF NOT EXISTS idx_deal_posts_asin_channel_buyprice_posted
ON deal_posts (asin, channel, ((payload->>'buy_price_gbp')), posted_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS ux_scan_jobs_open_publish
ON scan_jobs (job_type, asin)
WHERE job_type = 'discord_publish'
  AND status IN ('queued', 'processing')
  AND asin IS NOT NULL;
