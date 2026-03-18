INSERT INTO scan_jobs(job_type, asin, priority, payload)
SELECT 'keepa_enrich', a.asin, 20, '{}'::jsonb
FROM asin_state a
WHERE NOT EXISTS (
  SELECT 1
  FROM scan_jobs j
  WHERE j.asin = a.asin
    AND j.job_type = 'keepa_enrich'
    AND j.status IN ('queued','processing')
);

INSERT INTO scan_jobs(job_type, asin, priority, payload)
SELECT 'deal_evaluate', a.asin, 30, '{}'::jsonb
FROM asin_state a
WHERE NOT EXISTS (
  SELECT 1
  FROM scan_jobs j
  WHERE j.asin = a.asin
    AND j.job_type = 'deal_evaluate'
    AND j.status IN ('queued','processing')
);
