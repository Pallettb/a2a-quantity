#!/usr/bin/env python3
from pathlib import Path
import sys
import time

sys.path.append(str(Path(__file__).resolve().parents[1]))

from core.logging_utils import configure_logging
from core.db import get_conn

log = configure_logging('recheck_scheduler')


def schedule_rechecks():
    with get_conn() as conn:
        with conn.cursor() as cur:
            # Expired / missing Keepa cache
            cur.execute("""
                INSERT INTO scan_jobs(job_type, asin, priority, payload)
                SELECT 'keepa_enrich', a.asin, 50, '{}'::jsonb
                FROM asin_state a
                LEFT JOIN keepa_cache k ON k.asin = a.asin
                WHERE k.asin IS NULL OR k.expires_at <= now()
                ON CONFLICT DO NOTHING
            """)

            # SP-API rechecks ONLY for ASINs that have explicitly been given a next_spapi_check_at
            cur.execute("""
                INSERT INTO scan_jobs(job_type, asin, priority, payload)
                SELECT 'spapi_offers_recheck', a.asin,
                    CASE a.bucket WHEN 'hot' THEN 20 WHEN 'warm' THEN 60 ELSE 90 END,
                    '{}'::jsonb
                FROM asin_state a
                WHERE a.next_spapi_check_at IS NOT NULL
                  AND a.next_spapi_check_at <= now()
                  AND NOT EXISTS (
                    SELECT 1
                    FROM scan_jobs j
                    WHERE j.asin = a.asin
                      AND j.job_type IN ('spapi_offers_scan', 'spapi_offers_recheck')
                      AND j.status IN ('queued', 'processing')
                  )
            """)


def main():
    while True:
        try:
            schedule_rechecks()
        except Exception as e:
            log.exception('scheduler error: %s', e)
        time.sleep(20)


if __name__ == '__main__':
    main()