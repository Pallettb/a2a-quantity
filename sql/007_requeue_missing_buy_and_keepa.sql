-- Requeue ASINs that need another offers/buy-price pass.
-- Safe to run inside psql.

-- 1) Requeue fresh ASINs whose latest evaluation failed because buy price was missing.
INSERT INTO scan_jobs(job_type, asin, priority, payload)
SELECT 'spapi_offers_scan', d.asin, 8, '{}'::jsonb
FROM deal_eval_latest d
WHERE d.profitable = false
  AND d.reasons ? 'missing_buy_price'
  AND d.evaluated_at >= now() - interval '7 days'
  AND NOT EXISTS (
    SELECT 1
    FROM scan_jobs q
    WHERE q.asin = d.asin
      AND q.job_type = 'spapi_offers_scan'
      AND q.status IN ('queued','processing')
  );

-- 2) Requeue Keepa only for ASINs that currently have no usable reference price at all.
INSERT INTO scan_jobs(job_type, asin, priority, payload)
SELECT 'keepa_enrich', d.asin, 12, '{}'::jsonb
FROM deal_eval_latest d
LEFT JOIN keepa_cache k ON k.asin = d.asin
WHERE d.profitable = false
  AND d.reasons ? 'missing_reference_price'
  AND d.evaluated_at >= now() - interval '7 days'
  AND COALESCE(k.avg90_gbp, k.buy_box_avg90_gbp, k.buy_box_avg30_gbp, k.buy_box_avg7_gbp, k.buy_box_current_gbp) IS NULL
  AND NOT EXISTS (
    SELECT 1
    FROM scan_jobs q
    WHERE q.asin = d.asin
      AND q.job_type = 'keepa_enrich'
      AND q.status IN ('queued','processing')
  );

-- 3) Optional: requeue fees if you also want to refresh costings for the same buy-missing set.
INSERT INTO scan_jobs(job_type, asin, priority, payload)
SELECT 'spapi_fees_scan', d.asin, 15, '{}'::jsonb
FROM deal_eval_latest d
WHERE d.profitable = false
  AND d.reasons ? 'missing_buy_price'
  AND d.evaluated_at >= now() - interval '7 days'
  AND NOT EXISTS (
    SELECT 1
    FROM scan_jobs q
    WHERE q.asin = d.asin
      AND q.job_type = 'spapi_fees_scan'
      AND q.status IN ('queued','processing')
  );
