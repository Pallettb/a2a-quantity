#!/usr/bin/env python3
from pathlib import Path
import sys
import time

sys.path.append(str(Path(__file__).resolve().parents[1]))

from core.logging_utils import configure_logging
from core.settings import SETTINGS
from core.queue import claim_jobs, mark_done, mark_retry, enqueue
from core.evaluator import evaluate_asin, eval_readiness, min_roi_vat_pct_for_buy
from core.db import execute, fetchall

log = configure_logging('deal_evaluator')


def _safe_int(v, default=0):
    try:
        if v is None:
            return default
        return int(v)
    except Exception:
        return default


def _safe_float(v, default=0.0):
    try:
        if v is None:
            return default
        return float(v)
    except Exception:
        return default


def _asin_scraper_context(asin):
    rows = fetchall(
        """
        SELECT buy_price_gbp, rrp_gbp, qty_discount_hint, bought_past_month_min
        FROM asin_state
        WHERE asin=%s
        LIMIT 1
        """,
        (asin,),
    )
    if not rows:
        return {
            'buy_price_gbp': None,
            'rrp_gbp': None,
            'qty_discount_hint': None,
            'bought_past_month_min': None,
            'discount_pct': None,
        }

    row = rows[0]
    buy_price = row.get('buy_price_gbp')
    rrp = row.get('rrp_gbp')
    discount_pct = None
    try:
        if buy_price is not None and rrp is not None and float(rrp) > 0:
            discount_pct = (1 - (float(buy_price) / float(rrp))) * 100.0
    except Exception:
        discount_pct = None

    return {
        'buy_price_gbp': buy_price,
        'rrp_gbp': rrp,
        'qty_discount_hint': row.get('qty_discount_hint'),
        'bought_past_month_min': row.get('bought_past_month_min'),
        'discount_pct': discount_pct,
    }


def _assign_bucket_and_recheck(eval_row):
    if not eval_row:
        return

    asin = eval_row['asin']
    profitable = bool(eval_row.get('profitable'))
    reasons = eval_row.get('reasons') or []

    est_sales_pm = _safe_int(eval_row.get('est_sales_pm'), 0)
    profit_per_unit = _safe_float(
        eval_row.get('profit_vat_gbp')
        if eval_row.get('profit_vat_gbp') is not None
        else eval_row.get('profit_nonvat_gbp'),
        0.0,
    )
    roi_pct = _safe_float(
        eval_row.get('roi_vat_pct')
        if eval_row.get('roi_vat_pct') is not None
        else eval_row.get('roi_nonvat_pct'),
        0.0,
    )
    seller_count = _safe_int(eval_row.get('unique_sellers_count'), 0)
    channel = eval_row.get('channel')
    is_amazon_buy_price = bool(eval_row.get('is_amazon_buy_price'))

    ctx = _asin_scraper_context(asin)
    discount_pct = ctx.get('discount_pct')
    qty_discount_hint = ctx.get('qty_discount_hint')

    a2a_gap_gbp = _safe_float(eval_row.get('a2a_gap_gbp'), 0.0)
    business_discount_gbp = _safe_float(eval_row.get('business_discount_gbp'), 0.0)

    # Existing score backbone.
    score = est_sales_pm * max(profit_per_unit, 0.0)

    if profitable:
        score += 25

    roi_gate_buy = eval_row.get('effective_unit_buy_price_gbp') if eval_row.get('effective_unit_buy_price_gbp') is not None else eval_row.get('buy_price_gbp')
    min_roi = min_roi_vat_pct_for_buy(_safe_float(roi_gate_buy, 0.0))
    if roi_pct >= (min_roi * 1.5) and min_roi > 0:
        score += 15
    elif roi_pct >= min_roi and min_roi > 0:
        score += 8

    if seller_count >= 5:
        score += 15
    elif seller_count >= 3:
        score += 10
    elif seller_count == 2:
        score += 3
    elif seller_count == 1:
        score -= 10
    else:
        score -= 20

    if eval_row.get('deal_type') == 'business_qty':
        score += 20

    if channel == 'a2a':
        score += 5
    elif channel == 'business_leads':
        score += 8

    score += a2a_gap_gbp * 5
    score += business_discount_gbp * 6

    # New scan-ordering friendly boosts: discount + Amazon signal.
    if discount_pct is not None:
        if discount_pct >= 50:
            score += 120
        elif discount_pct >= 40:
            score += 45
        elif discount_pct >= 30:
            score += 12
        elif discount_pct < 20:
            score -= 10

    if is_amazon_buy_price:
        score += 80
    else:
        score -= 8

    if qty_discount_hint:
        score += 10

    if 'seller_count_below_min' in reasons:
        score -= 50

    if 'roi_below_min' in reasons:
        score -= 20

    if 'spread_below_trigger' in reasons:
        score -= 15

    if 'missing_buy_price' in reasons or 'missing_reference_price' in reasons:
        score -= 100

    if 'missing_or_invalid_fees' in reasons:
        score -= 100

    # Bucket policy tuned for scan priority, not rule changes.
    if profitable:
        bucket = 'hot'
        next_sec = SETTINGS.hot_interval_sec
    elif is_amazon_buy_price and discount_pct is not None and discount_pct >= 50:
        bucket = 'hot'
        next_sec = SETTINGS.hot_interval_sec
    elif is_amazon_buy_price and discount_pct is not None and discount_pct >= 40 and (profit_per_unit > 0 or roi_pct > 0):
        bucket = 'hot'
        next_sec = SETTINGS.hot_interval_sec
    elif score >= 220:
        bucket = 'hot'
        next_sec = SETTINGS.hot_interval_sec
    elif (
        (discount_pct is not None and discount_pct >= 50)
        or (is_amazon_buy_price and discount_pct is not None and discount_pct >= 30)
        or score >= 70
    ):
        bucket = 'warm'
        next_sec = SETTINGS.warm_interval_sec
    else:
        bucket = 'cold'
        next_sec = SETTINGS.cold_interval_sec

    # Keep low-seller items cool unless they are exactly the kind of thing likely to flip.
    if 'seller_count_below_min' in reasons and not profitable:
        if is_amazon_buy_price and discount_pct is not None and discount_pct >= 50:
            bucket = 'warm'
            next_sec = SETTINGS.warm_interval_sec
        else:
            bucket = 'cold'
            next_sec = SETTINGS.low_sellers_cooldown_days * 86400

    execute(
        """
        UPDATE asin_state
        SET bucket=%s,
            next_spapi_check_at=now() + (%s || ' seconds')::interval
        WHERE asin=%s
        """,
        (bucket, next_sec, asin),
    )

    log.info(
        'bucket assign asin=%s bucket=%s next_sec=%s score=%.2f sales_pm=%s profit=%.2f roi=%.2f sellers=%s amazon=%s discount_pct=%s qty_hint=%s a2a_gap=%.2f biz_disc=%.2f channel=%s profitable=%s reasons=%s',
        asin,
        bucket,
        next_sec,
        score,
        est_sales_pm,
        profit_per_unit,
        roi_pct,
        seller_count,
        is_amazon_buy_price,
        None if discount_pct is None else round(discount_pct, 1),
        bool(qty_discount_hint),
        a2a_gap_gbp,
        business_discount_gbp,
        channel,
        profitable,
        ','.join(reasons) if reasons else '',
    )

    if profitable:
        enqueue('discord_publish', asin, priority=10, payload={}, dedupe_open=True)


def main():
    worker_id = f"eval-{int(time.time())}"
    while True:
        jobs = claim_jobs(worker_id, ['deal_evaluate', 'evaluate'], SETTINGS.claim_limit)
        if not jobs:
            time.sleep(2)
            continue

        for job in jobs:
            try:
                ready, missing = eval_readiness(job['asin'])
                if not ready:
                    mark_done(job['id'])
                    log.info('eval skip asin=%s not_ready=%s', job['asin'], ','.join(missing))
                    continue

                out = evaluate_asin(job['asin'])
                if out and 'awaiting_keepa_final_check' in (out.get('reasons') or []):
                    enqueue('keepa_enrich', job['asin'], priority=12, payload={'source': 'deal_evaluator', 'reason': 'awaiting_keepa_final_check'}, dedupe_open=True)
                _assign_bucket_and_recheck(out)
                mark_done(job['id'])
                log.info(
                    'eval done asin=%s profitable=%s',
                    job['asin'],
                    None if not out else out.get('profitable')
                )
            except Exception as e:
                mark_retry(job['id'], str(e), 120)
                log.exception('eval fail asin=%s err=%s', job['asin'], e)


if __name__ == '__main__':
    main()
