#!/usr/bin/env python3
from pathlib import Path
import os
import sys
import time

sys.path.append(str(Path(__file__).resolve().parents[1]))

from core.logging_utils import configure_logging
from core.settings import SETTINGS
from core.queue import claim_jobs, mark_done_many, mark_retry
from core.keepa_client import (
    get_keepa_client,
    fetch_keepa_metrics,
    fetch_keepa_token_status,
)
from core.repos import bulk_upsert_keepa
from core.db import fetchall

log = configure_logging('keepa_enricher')


def _int_or_default(v, default: int) -> int:
    try:
        return int(v)
    except Exception:
        return default


TOKEN_STOP_THRESHOLD = _int_or_default(
    os.getenv("KEEPA_MIN_TOKENS", getattr(SETTINGS, "keepa_min_tokens", 800)),
    800,
)

PM2_RESTART_DELAY_SECONDS = _int_or_default(
    os.getenv("PM2_RESTART_DELAY_SECONDS", 900),
    900,
)

TOKEN_STATUS_UNKNOWN_SLEEP_SECONDS = _int_or_default(
    os.getenv("KEEPA_TOKEN_STATUS_UNKNOWN_SLEEP_SECONDS", 60),
    60,
)


def main():
    worker_id = f"keepa-{int(time.time())}"
    api = get_keepa_client()

    log.info(
        "keepa worker starting id=%s token_stop_threshold=%s claim_limit=%s",
        worker_id,
        TOKEN_STOP_THRESHOLD,
        SETTINGS.claim_limit,
    )

    while True:
        loop_started = time.time()
        jobs = []

        try:
            t_tokens = time.time()
            try:
                tokens_left, refill_in_ms = fetch_keepa_token_status(
                    SETTINGS.keepa_key,
                    api=api,
                )
            except Exception as e:
                tokens_left, refill_in_ms = None, None
                log.warning("could not read keepa tokens from /token: %s", e)
            log.info("keepa token check took %.2fs", time.time() - t_tokens)

            if tokens_left is None:
                log.warning(
                    "keepa token status unknown; sleeping %ss and retrying (not exiting)",
                    TOKEN_STATUS_UNKNOWN_SLEEP_SECONDS,
                )
                time.sleep(TOKEN_STATUS_UNKNOWN_SLEEP_SECONDS)
                continue

            if tokens_left < TOKEN_STOP_THRESHOLD:
                log.warning(
                    "keepa tokens low (%s < %s); refill_in_ms=%s; exiting so PM2 can restart in ~%s min",
                    tokens_left,
                    TOKEN_STOP_THRESHOLD,
                    refill_in_ms,
                    int(PM2_RESTART_DELAY_SECONDS / 60),
                )
                return

            t_claim = time.time()
            jobs = claim_jobs(worker_id, ['keepa_enrich'], SETTINGS.claim_limit)
            claim_secs = time.time() - t_claim

            if not jobs:
                log.info("keepa no jobs available; claim took %.2fs", claim_secs)
                time.sleep(2)
                continue

            asins = [j['asin'] for j in jobs if j.get('asin')]
            if not asins:
                for j in jobs:
                    mark_retry(j['id'], 'missing_asin', 300)
                time.sleep(1)
                continue

            log.info(
                "keepa batch claimed jobs=%s asins=%s claim_secs=%.2f",
                len(jobs),
                len(asins),
                claim_secs,
            )

            t_fetch = time.time()
            metrics = fetch_keepa_metrics(asins, api=api)
            fetch_secs = time.time() - t_fetch
            log.info(
                "keepa fetch_keepa_metrics took %.2fs for %s asins",
                fetch_secs,
                len(asins),
            )

            try:
                meta = metrics.get('_meta') if isinstance(metrics, dict) else None
                if isinstance(meta, dict):
                    ts = meta.get('token_status') or {}
                    before = (ts.get('before') or {}).get('tokens_left')
                    after = (ts.get('after') or {}).get('tokens_left')
                    if before is not None or after is not None:
                        log.info(
                            "keepa batch token_status before=%s after=%s",
                            before,
                            after,
                        )
            except Exception:
                pass

            t_seen = time.time()
            seen_rows = fetchall(
                """
                SELECT asin, last_scraper_seen_at, bought_past_month_min
                FROM asin_state
                WHERE asin = ANY(%s)
                """,
                (asins,),
            )
            seen_secs = time.time() - t_seen
            log.info(
                "keepa seen_rows fetch took %.2fs for %s asins",
                seen_secs,
                len(asins),
            )

            seen_map = {r['asin']: r for r in seen_rows}

            t_prepare = time.time()
            good_rows = []
            done_ids = []
            retry_count = 0

            for j in jobs:
                asin = j['asin']
                d = metrics.get(asin)

                if d:
                    state_row = seen_map.get(asin) or {}
                    last_seen = state_row.get('last_scraper_seen_at')
                    scraped_spm = state_row.get('bought_past_month_min')

                    if last_seen is not None:
                        try:
                            age_days = (d['fetched_at'] - last_seen).total_seconds() / 86400.0
                        except Exception:
                            age_days = 0
                    else:
                        age_days = None

                    # IMPORTANT:
                    # Do NOT blank out keepa_spm just because the ASIN was seen recently.
                    # We want Keepa to backfill SPM whenever scraper SPM is missing.
                    if scraped_spm is None and d.get('keepa_spm') is not None:
                        log.info(
                            "keepa spm fallback asin=%s scraped_spm=%s keepa_spm=%s age_days=%s",
                            asin,
                            scraped_spm,
                            d.get('keepa_spm'),
                            f"{age_days:.2f}" if age_days is not None else None,
                        )

                    good_rows.append({
                        "asin": asin,
                        "data": d,
                        "job_id": j["id"],
                    })
                    done_ids.append(j["id"])
                else:
                    retry_count += 1
                    mark_retry(j['id'], 'keepa_no_data', 3600)

            prepare_secs = time.time() - t_prepare
            log.info(
                "keepa batch prepared good=%s retry=%s prepare_secs=%.2f",
                len(good_rows),
                retry_count,
                prepare_secs,
            )

            if good_rows:
                t_upsert = time.time()
                bulk_upsert_keepa(good_rows)
                upsert_secs = time.time() - t_upsert
                log.info(
                    "keepa bulk_upsert_keepa took %.2fs for %s rows",
                    upsert_secs,
                    len(good_rows),
                )

                t_done = time.time()
                mark_done_many(done_ids)
                done_secs = time.time() - t_done
                log.info(
                    "keepa mark_done_many took %.2fs for %s jobs",
                    done_secs,
                    len(done_ids),
                )

                for item in good_rows:
                    asin = item["asin"]
                    d = item["data"]

                    raw = d.get('raw') if isinstance(d, dict) else {}
                    raw_has_csv = isinstance((raw or {}).get('csv'), list) and len((raw or {}).get('csv') or []) > 0
                    raw_has_current = isinstance((raw or {}).get('current'), list) and len((raw or {}).get('current') or []) > 0
                    raw_has_stats = isinstance((raw or {}).get('stats'), dict)

                    if d.get('avg90_gbp') is not None and d.get('sales_rank') is not None:
                        log.info(
                            'keepa ok asin=%s avg90=%s rank=%s spm=%s title=%s image=%s csv=%s current=%s stats=%s',
                            asin,
                            d.get('avg90_gbp'),
                            d.get('sales_rank'),
                            d.get('keepa_spm'),
                            bool(d.get('title')),
                            bool(d.get('image_url')),
                            raw_has_csv,
                            raw_has_current,
                            raw_has_stats,
                        )
                    else:
                        log.warning(
                            'keepa partial asin=%s avg90=%s rank=%s spm=%s title=%s image=%s csv=%s current=%s stats=%s',
                            asin,
                            d.get('avg90_gbp'),
                            d.get('sales_rank'),
                            d.get('keepa_spm'),
                            bool(d.get('title')),
                            bool(d.get('image_url')),
                            raw_has_csv,
                            raw_has_current,
                            raw_has_stats,
                        )

            log.info(
                "keepa batch complete total_secs=%.2f jobs=%s good=%s retries=%s",
                time.time() - loop_started,
                len(jobs),
                len(good_rows),
                retry_count,
            )

        except Exception as e:
            for j in jobs:
                mark_retry(j['id'], str(e), 600)
            log.exception('keepa batch fail: %s', e)


if __name__ == '__main__':
    main()