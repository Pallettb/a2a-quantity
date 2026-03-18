from datetime import datetime, timezone, timedelta
import hashlib
import json
from datetime import timedelta
from typing import Dict, Any, Iterable, List

import psycopg2.extras

from .db import get_conn, execute, fetchall
from .settings import SETTINGS
from .queue import enqueue
from .evaluator import _manual_referral_fee_gbp, resolve_reference_sale_price


def _asin_eval_signals(asin: str) -> Dict[str, Any]:
    rows = fetchall(
        """
        SELECT a.buy_price_gbp, a.rrp_gbp, a.qty_discount_hint, a.bought_past_month_min,
               o.amazon_offer_present, o.amazon_buybox, o.unique_sellers_count, o.fetched_at AS offers_fetched_at,
               k.avg90_gbp, k.buy_box_current_gbp, k.buy_box_avg7_gbp, k.buy_box_avg30_gbp, k.buy_box_avg90_gbp,
               k.keepa_spm, k.fetched_at AS keepa_fetched_at,
               f.total_fees_gbp, f.fetched_at AS fees_fetched_at
        FROM asin_state a
        LEFT JOIN spapi_offers_latest o ON o.asin=a.asin
        LEFT JOIN keepa_cache k ON k.asin=a.asin
        LEFT JOIN spapi_fees_latest f ON f.asin=a.asin
        WHERE a.asin=%s
        LIMIT 1
        """,
        (asin,),
    )
    return rows[0] if rows else {}


def _has_reference_price(sig: Dict[str, Any]) -> bool:
    for key in ("avg90_gbp", "buy_box_avg90_gbp", "buy_box_avg30_gbp", "buy_box_avg7_gbp", "buy_box_current_gbp"):
        val = sig.get(key)
        if val is None:
            continue
        try:
            if float(val) > 0:
                return True
        except Exception:
            pass
    return False


def _priority_for_eval_signals(sig: Dict[str, Any]) -> int:
    priority = 30
    try:
        buy = float(sig.get('buy_price_gbp')) if sig.get('buy_price_gbp') is not None else None
        rrp = float(sig.get('rrp_gbp')) if sig.get('rrp_gbp') is not None else None
        discount_pct = ((1.0 - (buy / rrp)) * 100.0) if buy is not None and rrp and rrp > 0 else None
    except Exception:
        discount_pct = None

    if sig.get('amazon_buybox'):
        priority = min(priority, 8)
    elif sig.get('amazon_offer_present'):
        priority = min(priority, 10)

    if sig.get('qty_discount_hint'):
        priority = min(priority, 10)

    try:
        sellers = int(sig.get('unique_sellers_count') or 0)
        if sellers >= 3:
            priority = min(priority, 14)
    except Exception:
        pass

    if discount_pct is not None:
        if discount_pct >= 50:
            priority = min(priority, 6)
        elif discount_pct >= 40:
            priority = min(priority, 10)
        elif discount_pct >= 30:
            priority = min(priority, 14)

    if _has_reference_price(sig) and (sig.get('keepa_spm') is not None or sig.get('bought_past_month_min') is not None):
        priority = max(5, priority - 2)

    return int(priority)


def _ready_for_eval_signals(sig: Dict[str, Any]) -> bool:
    if not sig:
        return False
    if sig.get('buy_price_gbp') is None:
        return False
    if sig.get('offers_fetched_at') is None:
        return False
    if not _has_reference_price(sig):
        return False
    if (sig.get('keepa_spm') is None) and (sig.get('bought_past_month_min') is None):
        return False
    return True


def _ensure_eval_pipeline(asin: str, prefer_priority: int = None):
    sig = _asin_eval_signals(asin)
    base_priority = _priority_for_eval_signals(sig)
    if prefer_priority is not None:
        base_priority = min(base_priority, int(prefer_priority))

    if _ready_for_eval_signals(sig):
        enqueue('deal_evaluate', asin, priority=base_priority, payload={}, dedupe_open=True)


def seed_from_existing_scraper_tables():
    """Best-effort seeding from user's existing tables if present. Adjusted to common names.
    It pushes ASINs into asin_state and scan_jobs.
    """
    candidate_sqls = [
        """
        INSERT INTO asin_state(asin, title, image_url, buy_price_gbp, rrp_gbp, bought_past_month_min, qty_discount_hint,
                               source_seen_at, last_scraper_seen_at)
        SELECT af.asin, af.title, af.image_url,
               af.buy_price::numeric, af.rrp::numeric, af.bought_past_month_min,
               af.qty_discount_label, now(), now()
        FROM amazon_faceout af
        ON CONFLICT (asin) DO UPDATE SET
          title = COALESCE(EXCLUDED.title, asin_state.title),
          image_url = COALESCE(EXCLUDED.image_url, asin_state.image_url),
          buy_price_gbp = COALESCE(EXCLUDED.buy_price_gbp, asin_state.buy_price_gbp),
          rrp_gbp = COALESCE(EXCLUDED.rrp_gbp, asin_state.rrp_gbp),
          bought_past_month_min = COALESCE(EXCLUDED.bought_past_month_min, asin_state.bought_past_month_min),
          qty_discount_hint = COALESCE(EXCLUDED.qty_discount_hint, asin_state.qty_discount_hint),
          source_seen_at = now(),
          last_scraper_seen_at = now();
        """,
        """
        INSERT INTO asin_state(asin, source_seen_at, last_scraper_seen_at)
        SELECT ai.asin, now(), now() FROM asins_ingest ai
        ON CONFLICT (asin) DO UPDATE SET source_seen_at = now(), last_scraper_seen_at = now();
        """,
    ]
    with get_conn() as conn:
        with conn.cursor() as cur:
            for sql in candidate_sqls:
                try:
                    cur.execute(sql)
                except Exception:
                    conn.rollback()
                    continue
                else:
                    conn.commit()


def enqueue_new_asins_for_scans(limit: int = 500):
    """
    Queue first SP-API checks using the strongest pre-offers signals we already have.

    Priority order:
      1) 50%+ discount
      2) 40-49% discount
      3) qty-discount hint present
      4) most recent scraper sightings

    Lower queue priority value = checked sooner.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH candidates AS (
                    SELECT
                        a.asin,
                        a.last_scraper_seen_at,
                        a.buy_price_gbp,
                        a.rrp_gbp,
                        a.qty_discount_hint,
                        CASE
                            WHEN a.buy_price_gbp IS NOT NULL
                             AND a.rrp_gbp IS NOT NULL
                             AND a.rrp_gbp > 0
                            THEN (1 - (a.buy_price_gbp / a.rrp_gbp)) * 100.0
                            ELSE NULL
                        END AS discount_pct,
                        CASE
                            WHEN a.buy_price_gbp IS NOT NULL
                             AND a.rrp_gbp IS NOT NULL
                             AND a.rrp_gbp > 0
                             AND (1 - (a.buy_price_gbp / a.rrp_gbp)) >= 0.50
                                THEN 5
                            WHEN a.buy_price_gbp IS NOT NULL
                             AND a.rrp_gbp IS NOT NULL
                             AND a.rrp_gbp > 0
                             AND (1 - (a.buy_price_gbp / a.rrp_gbp)) >= 0.40
                                THEN 8
                            WHEN COALESCE(NULLIF(a.qty_discount_hint, ''), '') <> ''
                                THEN 12
                            WHEN a.buy_price_gbp IS NOT NULL
                             AND a.rrp_gbp IS NOT NULL
                             AND a.rrp_gbp > 0
                             AND (1 - (a.buy_price_gbp / a.rrp_gbp)) >= 0.30
                                THEN 15
                            ELSE 25
                        END AS first_scan_priority
                    FROM asin_state a
                    LEFT JOIN spapi_offers_latest o ON o.asin = a.asin
                    WHERE o.asin IS NULL
                )
                SELECT asin, first_scan_priority
                FROM candidates
                ORDER BY
                    first_scan_priority ASC,
                    discount_pct DESC NULLS LAST,
                    last_scraper_seen_at DESC NULLS LAST,
                    asin ASC
                LIMIT %s
                """,
                (limit,),
            )
            rows = cur.fetchall()
            for asin, first_scan_priority in rows:
                cur.execute(
                    """INSERT INTO scan_jobs(job_type, asin, priority, payload)
                       SELECT 'spapi_offers_scan', %s, %s, '{}'::jsonb
                       WHERE NOT EXISTS (
                         SELECT 1 FROM scan_jobs
                         WHERE asin=%s AND job_type='spapi_offers_scan' AND status IN ('queued','processing')
                       )""",
                    (asin, first_scan_priority, asin),
                )


def upsert_spapi_snapshot(asin: str, parsed: Dict[str, Any], marketplace: str):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO spapi_offers_latest(asin, marketplace, total_offer_count, unique_sellers_count,
                  amazon_offer_present, amazon_buybox, buybox_seller_id,
                  lowest_consumer_total_gbp, lowest_business_total_gbp, raw, fetched_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb, now())
                ON CONFLICT (asin) DO UPDATE SET
                  marketplace=EXCLUDED.marketplace,
                  total_offer_count=EXCLUDED.total_offer_count,
                  unique_sellers_count=EXCLUDED.unique_sellers_count,
                  amazon_offer_present=EXCLUDED.amazon_offer_present,
                  amazon_buybox=EXCLUDED.amazon_buybox,
                  buybox_seller_id=EXCLUDED.buybox_seller_id,
                  lowest_consumer_total_gbp=EXCLUDED.lowest_consumer_total_gbp,
                  lowest_business_total_gbp=EXCLUDED.lowest_business_total_gbp,
                  raw=EXCLUDED.raw,
                  fetched_at=EXCLUDED.fetched_at
                """,
                (
                    asin,
                    marketplace,
                    parsed['total_offers'],
                    parsed['unique_sellers_count'],
                    parsed['amazon_offer_present'],
                    parsed['amazon_buybox'],
                    parsed['buybox_seller_id'],
                    parsed['lowest_consumer_total'],
                    parsed['lowest_business_total'],
                    json.dumps(parsed['raw']),
                )
            )
            cur.execute("DELETE FROM spapi_offer_sellers_latest WHERE asin=%s", (asin,))
            cur.execute("DELETE FROM spapi_qty_tiers_latest WHERE asin=%s", (asin,))
            for s in parsed['sellers']:
                cur.execute(
                    """INSERT INTO spapi_offer_sellers_latest
                    (asin, seller_id, consumer_total_gbp, business_total_gbp, is_fba, is_buybox, is_amazon, has_business_base_price, raw, fetched_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb, now())""",
                    (
                        asin,
                        s.get('seller_id') or 'UNKNOWN',
                        s.get('consumer_total'),
                        s.get('business_total'),
                        s.get('is_fba'),
                        s.get('is_buybox'),
                        s.get('is_amazon'),
                        s.get('has_business_base_price'),
                        json.dumps(s.get('raw') or {}),
                    )
                )
                for t in s.get('quantity_discounts') or []:
                    cur.execute(
                        """INSERT INTO spapi_qty_tiers_latest
                        (asin, seller_id, quantity_tier, tier_total_gbp, effective_unit_gbp, raw, fetched_at)
                        VALUES (%s,%s,%s,%s,%s,%s::jsonb, now())""",
                        (
                            asin,
                            s.get('seller_id') or 'UNKNOWN',
                            t['quantity'],
                            t['tier_total'],
                            t['effective_unit'],
                            json.dumps(t),
                        )
                    )
            cur.execute(
                """UPDATE asin_state SET status='spapi_done', next_spapi_check_at = now() + interval '30 minutes' WHERE asin=%s""",
                (asin,),
            )

    _ensure_eval_pipeline(asin)



def upsert_keepa(asin: str, d: Dict[str, Any]):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO keepa_cache(
                    asin, avg90_gbp, sales_rank, keepa_spm, graph_image_url,
                    buy_box_current_gbp, buy_box_avg7_gbp, buy_box_avg30_gbp, buy_box_avg90_gbp,
                    buy_box_avg180_gbp, buy_box_avg365_gbp, buy_box_pct_time_near_current_30d,
                    raw, fetched_at, expires_at
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s)
                ON CONFLICT (asin) DO UPDATE SET
                  avg90_gbp=COALESCE(EXCLUDED.avg90_gbp, keepa_cache.avg90_gbp),
                  sales_rank=COALESCE(EXCLUDED.sales_rank, keepa_cache.sales_rank),
                  keepa_spm=COALESCE(EXCLUDED.keepa_spm, keepa_cache.keepa_spm),
                  graph_image_url=COALESCE(EXCLUDED.graph_image_url, keepa_cache.graph_image_url),
                  buy_box_current_gbp=COALESCE(EXCLUDED.buy_box_current_gbp, keepa_cache.buy_box_current_gbp),
                  buy_box_avg7_gbp=COALESCE(EXCLUDED.buy_box_avg7_gbp, keepa_cache.buy_box_avg7_gbp),
                  buy_box_avg30_gbp=COALESCE(EXCLUDED.buy_box_avg30_gbp, keepa_cache.buy_box_avg30_gbp),
                  buy_box_avg90_gbp=COALESCE(EXCLUDED.buy_box_avg90_gbp, keepa_cache.buy_box_avg90_gbp),
                  buy_box_avg180_gbp=COALESCE(EXCLUDED.buy_box_avg180_gbp, keepa_cache.buy_box_avg180_gbp),
                  buy_box_avg365_gbp=COALESCE(EXCLUDED.buy_box_avg365_gbp, keepa_cache.buy_box_avg365_gbp),
                  buy_box_pct_time_near_current_30d=COALESCE(EXCLUDED.buy_box_pct_time_near_current_30d, keepa_cache.buy_box_pct_time_near_current_30d),
                  raw=CASE
                        WHEN jsonb_typeof(EXCLUDED.raw->'csv') = 'array'
                             AND jsonb_array_length(EXCLUDED.raw->'csv') > 0
                        THEN EXCLUDED.raw
                        ELSE keepa_cache.raw
                      END,
                  fetched_at=EXCLUDED.fetched_at,
                  expires_at=EXCLUDED.expires_at""",
                (
                    asin,
                    d.get('avg90_gbp'),
                    d.get('sales_rank'),
                    d.get('keepa_spm'),
                    d.get('graph_image_url'),
                    d.get('buy_box_current_gbp'),
                    d.get('buy_box_avg7_gbp'),
                    d.get('buy_box_avg30_gbp'),
                    d.get('buy_box_avg90_gbp'),
                    d.get('buy_box_avg180_gbp'),
                    d.get('buy_box_avg365_gbp'),
                    d.get('buy_box_pct_time_near_current_30d'),
                    json.dumps(d.get('raw') or {}, default=str),
                    d['fetched_at'],
                    d['expires_at'],
                )
            )
            cur.execute(
                """UPDATE asin_state
                   SET next_keepa_check_at=%s,
                       title = COALESCE(NULLIF(%s,''), title),
                       image_url = COALESCE(NULLIF(%s,''), image_url)
                   WHERE asin=%s""",
                (d['expires_at'], d.get('title'), d.get('image_url'), asin),
            )


    _ensure_eval_pipeline(asin)


def _keepa_fee_payload_from_data(d: Dict[str, Any]) -> Dict[str, Any] | None:
    if not isinstance(d, dict):
        return None

    sale_price = resolve_reference_sale_price(d)
    try:
        sale_price = round(float(sale_price), 2) if sale_price is not None else None
    except Exception:
        sale_price = None

    try:
        fba_fee = round(float(d.get("fba_fee_gbp")), 2) if d.get("fba_fee_gbp") is not None else None
    except Exception:
        fba_fee = None

    category_name = d.get("root_category")
    if sale_price is None or sale_price <= 0 or fba_fee is None or fba_fee <= 0:
        return None

    referral_fee = _manual_referral_fee_gbp(category_name, sale_price, is_fba=True)
    if referral_fee is None:
        return None

    referral_fee = round(float(referral_fee), 2)
    total_fees = round(referral_fee + fba_fee, 2)
    if total_fees <= 0:
        return None

    raw = {
        "source": "keepa_manual",
        "root_category": category_name,
        "estimated_sell_price_gbp": sale_price,
        "referral_fee_gbp": referral_fee,
        "fba_fee_gbp": fba_fee,
        "total_fees_gbp": total_fees,
    }

    return {
        "estimated_sell_price_gbp": sale_price,
        "referral_fee_gbp": referral_fee,
        "fba_fee_gbp": fba_fee,
        "total_fees_gbp": total_fees,
        "raw": raw,
    }


def bulk_upsert_keepa(rows: List[Dict[str, Any]]):
    """
    rows format:
    [
      {
        "asin": "B0...",
        "data": {...keepa metrics dict...},
        "job_id": 123
      },
      ...
    ]
    """
    if not rows:
        return

    keepa_values = []
    asin_state_values = []
    fee_values = []
    ready_asins = []

    for item in rows:
        asin = item["asin"]
        d = item["data"]

        raw_obj = d.get("raw") if isinstance(d.get("raw"), dict) else {}
        raw_has_csv = isinstance(raw_obj.get("csv"), list) and len(raw_obj.get("csv") or []) > 0

        keepa_values.append(
            (
                asin,
                d.get("avg90_gbp"),
                d.get("sales_rank"),
                d.get("keepa_spm"),
                d.get("graph_image_url"),
                d.get("buy_box_current_gbp"),
                d.get("buy_box_avg7_gbp"),
                d.get("buy_box_avg30_gbp"),
                d.get("buy_box_avg90_gbp"),
                d.get("buy_box_avg180_gbp"),
                d.get("buy_box_avg365_gbp"),
                d.get("buy_box_pct_time_near_current_30d"),
                json.dumps(d.get("raw") if isinstance(d.get("raw"), dict) and isinstance(d.get("raw", {}).get("csv"), list) and len(d.get("raw", {}).get("csv") or []) > 0 else {}, default=str),
                d["fetched_at"],
                d["expires_at"],
            )
        )

        asin_state_values.append(
            (
                d["expires_at"],
                d.get("title"),
                d.get("image_url"),
                asin,
            )
        )

        fee_payload = _keepa_fee_payload_from_data(d)
        if fee_payload:
            fee_values.append((
                asin,
                fee_payload["estimated_sell_price_gbp"],
                fee_payload["referral_fee_gbp"],
                fee_payload["fba_fee_gbp"],
                fee_payload["total_fees_gbp"],
                json.dumps(fee_payload.get("raw") or {}, default=str),
            ))
            ready_asins.append(asin)

    with get_conn() as conn:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO keepa_cache(
                    asin, avg90_gbp, sales_rank, keepa_spm, graph_image_url,
                    buy_box_current_gbp, buy_box_avg7_gbp, buy_box_avg30_gbp, buy_box_avg90_gbp,
                    buy_box_avg180_gbp, buy_box_avg365_gbp, buy_box_pct_time_near_current_30d,
                    raw, fetched_at, expires_at
                )
                VALUES %s
                ON CONFLICT (asin) DO UPDATE SET
                  avg90_gbp = COALESCE(EXCLUDED.avg90_gbp, keepa_cache.avg90_gbp),
                  sales_rank = COALESCE(EXCLUDED.sales_rank, keepa_cache.sales_rank),
                  keepa_spm = COALESCE(EXCLUDED.keepa_spm, keepa_cache.keepa_spm),
                  graph_image_url = COALESCE(EXCLUDED.graph_image_url, keepa_cache.graph_image_url),
                  buy_box_current_gbp = COALESCE(EXCLUDED.buy_box_current_gbp, keepa_cache.buy_box_current_gbp),
                  buy_box_avg7_gbp = COALESCE(EXCLUDED.buy_box_avg7_gbp, keepa_cache.buy_box_avg7_gbp),
                  buy_box_avg30_gbp = COALESCE(EXCLUDED.buy_box_avg30_gbp, keepa_cache.buy_box_avg30_gbp),
                  buy_box_avg90_gbp = COALESCE(EXCLUDED.buy_box_avg90_gbp, keepa_cache.buy_box_avg90_gbp),
                  buy_box_avg180_gbp = COALESCE(EXCLUDED.buy_box_avg180_gbp, keepa_cache.buy_box_avg180_gbp),
                  buy_box_avg365_gbp = COALESCE(EXCLUDED.buy_box_avg365_gbp, keepa_cache.buy_box_avg365_gbp),
                  buy_box_pct_time_near_current_30d = COALESCE(EXCLUDED.buy_box_pct_time_near_current_30d, keepa_cache.buy_box_pct_time_near_current_30d),
                  raw = CASE
                        WHEN jsonb_typeof(EXCLUDED.raw->'csv') = 'array'
                             AND jsonb_array_length(EXCLUDED.raw->'csv') > 0
                        THEN EXCLUDED.raw
                        ELSE keepa_cache.raw
                      END,
                  fetched_at = EXCLUDED.fetched_at,
                  expires_at = EXCLUDED.expires_at
                """,
                keepa_values,
                page_size=100,
            )

            psycopg2.extras.execute_batch(
                cur,
                """
                UPDATE asin_state
                   SET next_keepa_check_at=%s,
                       title = COALESCE(NULLIF(%s,''), title),
                       image_url = COALESCE(NULLIF(%s,''), image_url)
                 WHERE asin=%s
                """,
                asin_state_values,
                page_size=100,
            )

            if fee_values:
                psycopg2.extras.execute_values(
                    cur,
                    """
                    INSERT INTO spapi_fees_latest(
                        asin, estimated_sell_price_gbp, referral_fee_gbp, fba_fee_gbp, total_fees_gbp, raw, fetched_at
                    )
                    VALUES %s
                    ON CONFLICT (asin) DO UPDATE SET
                      estimated_sell_price_gbp = EXCLUDED.estimated_sell_price_gbp,
                      referral_fee_gbp = EXCLUDED.referral_fee_gbp,
                      fba_fee_gbp = EXCLUDED.fba_fee_gbp,
                      total_fees_gbp = EXCLUDED.total_fees_gbp,
                      raw = EXCLUDED.raw,
                      fetched_at = now()
                    """,
                    fee_values,
                    template="(%s,%s,%s,%s,%s,%s::jsonb,now())",
                    page_size=100,
                )

    for asin in ready_asins:
        _ensure_eval_pipeline(asin)


def upsert_fee_stub(asin: str, estimated_sell_price: float):
    referral = round(estimated_sell_price * 0.15, 2)
    fba = 3.50
    total = round(referral + fba, 2)
    execute(
        """INSERT INTO spapi_fees_latest(asin, estimated_sell_price_gbp, referral_fee_gbp, fba_fee_gbp, total_fees_gbp, raw, fetched_at)
           VALUES (%s,%s,%s,%s,%s,'{"stub":true}'::jsonb, now())
           ON CONFLICT (asin) DO UPDATE SET estimated_sell_price_gbp=EXCLUDED.estimated_sell_price_gbp,
             referral_fee_gbp=EXCLUDED.referral_fee_gbp, fba_fee_gbp=EXCLUDED.fba_fee_gbp,
             total_fees_gbp=EXCLUDED.total_fees_gbp, raw=EXCLUDED.raw, fetched_at=EXCLUDED.fetched_at""",
        (asin, estimated_sell_price, referral, fba, total),
    )


def upsert_spapi_fees(asin: str, estimated_sell_price: float, parsed: Dict[str, Any]):
    execute(
        """INSERT INTO spapi_fees_latest(asin, estimated_sell_price_gbp, referral_fee_gbp, fba_fee_gbp, total_fees_gbp, raw, fetched_at)
           VALUES (%s,%s,%s,%s,%s,%s::jsonb, now())
           ON CONFLICT (asin) DO UPDATE SET
             estimated_sell_price_gbp=EXCLUDED.estimated_sell_price_gbp,
             referral_fee_gbp=EXCLUDED.referral_fee_gbp,
             fba_fee_gbp=EXCLUDED.fba_fee_gbp,
             total_fees_gbp=EXCLUDED.total_fees_gbp,
             raw=EXCLUDED.raw,
             fetched_at=EXCLUDED.fetched_at""",
        (
            asin,
            estimated_sell_price,
            parsed.get('referral_fee_gbp'),
            parsed.get('fba_fee_gbp'),
            parsed.get('total_fees_gbp'),
            json.dumps(parsed.get('raw') or {}, default=str),
        ),
    )
    _ensure_eval_pipeline(asin)


def claim_for_publish(limit: int = 25, channels: Iterable[str] = ('a2a', 'a2a_slow', '3rd_party', 'business_leads')) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT d.asin, d.channel, d.deal_type, d.deal_fingerprint,
                       d.buy_price_gbp, d.effective_unit_buy_price_gbp, d.keepa_avg90_gbp,
                       d.keepa_buy_box_current_gbp, d.keepa_buy_box_avg7_gbp, d.keepa_buy_box_avg30_gbp,
                       d.keepa_buy_box_avg90_gbp, d.keepa_buy_box_avg180_gbp, d.keepa_stale_near_current_pct_30d,
                       d.keepa_is_dip, d.keepa_trend_ok, d.keepa_fresh_drop, d.keepa_stale_low,
                       d.sales_rank, d.est_sales_pm, d.fees_total_gbp,
                       d.profit_vat_gbp, d.roi_vat_pct, d.profit_nonvat_gbp, d.roi_nonvat_pct,
                       d.qty_required, d.qty_tier_label, d.reasons,
                       a.title, a.image_url, a.rrp_gbp, a.qty_discount_hint,
                       k.graph_image_url
                FROM deal_eval_latest d
                JOIN asin_state a ON a.asin=d.asin
                LEFT JOIN keepa_cache k ON k.asin=d.asin
                WHERE d.profitable=true
                  AND d.channel = ANY(%s)
                  AND NOT EXISTS (
                    SELECT 1 FROM deal_posts p
                    WHERE p.asin=d.asin AND p.channel=d.channel AND p.deal_fingerprint=d.deal_fingerprint
                  )
                ORDER BY d.roi_vat_pct DESC NULLS LAST
                LIMIT %s
                """,
                (list(channels), limit),
            )
            cols = [c.name for c in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]


def recent_duplicate_exists(asin: str, channel: str, buy_price_gbp: float) -> bool:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT MAX(posted_at) AS posted_at, MAX((payload->>'buy_price_gbp')::numeric) AS last_buy
                FROM deal_posts
                WHERE asin=%s AND channel=%s
                """,
                (asin, channel),
            )
            row = cur.fetchone()
            if not row:
                return True
            posted_at, last_buy = row
            if posted_at is None:
                return True
            cur.execute("SELECT %s > now() - interval '24 hours'", (posted_at,))
            within_24h = bool(cur.fetchone()[0])
            if within_24h:
                return False
            try:
                if buy_price_gbp is None or last_buy is None:
                    return False
                return round(float(buy_price_gbp), 2) == round(float(last_buy), 2)
            except Exception:
                return False


def should_post(asin: str, channel: str, fingerprint: str) -> bool:
    rows = fetchall(
        """
        SELECT 1
        FROM deal_posts
        WHERE asin=%s AND channel=%s AND deal_fingerprint=%s
          AND posted_at > now() - interval '6 hours'
        LIMIT 1
        """,
        (asin, channel, fingerprint),
    )
    return not bool(rows)


def should_post_asin_24h_same_buy(asin: str, channel: str, buy_price_gbp: float) -> bool:
    rows = fetchall(
        """
        SELECT payload->>'buy_price_gbp' AS last_buy_price,
               posted_at
        FROM deal_posts
        WHERE asin=%s AND channel=%s
        ORDER BY posted_at DESC
        LIMIT 1
        """,
        (asin, channel),
    )

    if not rows:
        return True

    last_buy = rows[0].get("last_buy_price")
    posted_at = rows[0].get("posted_at")

    if last_buy is None or buy_price_gbp is None or posted_at is None:
        return True

    try:
        if posted_at.tzinfo is None:
            posted_at = posted_at.replace(tzinfo=timezone.utc)

        same_buy = round(float(last_buy), 2) == round(float(buy_price_gbp), 2)
        within_24h = posted_at > datetime.now(timezone.utc) - timedelta(hours=24)

        if same_buy and within_24h:
            return False

        return True
    except Exception:
        return True


def record_post(channel: str, deal_type: str, fingerprint: str, asin: str, payload: Dict[str, Any]):
    execute(
        """INSERT INTO deal_posts(asin, channel, deal_type, deal_fingerprint, payload)
           VALUES (%s,%s,%s,%s,%s::jsonb)
           ON CONFLICT DO NOTHING""",
        (asin, channel, deal_type, fingerprint, json.dumps(payload, default=str)),
    )