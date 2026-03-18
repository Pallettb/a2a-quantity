-- 24h ASIN ping guard support + optional lookup speedups

-- No new columns required because we read last posted buy price from deal_posts.payload->>buy_price_gbp.
-- This index speeds up the latest-post lookup used by should_post_asin_24h_same_buy(channel, asin, ...).
CREATE INDEX IF NOT EXISTS ix_deal_posts_channel_asin_posted_desc
  ON deal_posts(channel, asin, posted_at DESC);

-- Optional: if you want to query by buy price often later, uncomment this expression index.
-- CREATE INDEX IF NOT EXISTS ix_deal_posts_channel_asin_buyprice
--   ON deal_posts(channel, asin, ((payload->>'buy_price_gbp')));
