BEGIN;

DROP INDEX IF EXISTS ux_deal_posts_fingerprint_recent;
CREATE INDEX IF NOT EXISTS ix_deal_posts_fingerprint_recent ON deal_posts(channel, deal_type, deal_fingerprint, posted_at DESC);

COMMIT;
