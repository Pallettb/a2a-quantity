#!/usr/bin/env python3
from pathlib import Path
import sys
import time
import itertools
import os
from typing import Any, Dict, List, Tuple

sys.path.append(str(Path(__file__).resolve().parents[1]))

from core.logging_utils import configure_logging
from core.settings import SETTINGS
from core.queue import claim_jobs, mark_done, mark_retry
from core.spapi_client import load_profiles
from core.repos import upsert_spapi_snapshot
from core.db import get_conn

log = configure_logging('spapi_offers_scanner')


def _is_endpoint_gate_job(job_payload: Dict[str, Any]) -> bool:
    if not isinstance(job_payload, dict):
        return False
    if job_payload.get('source') != 'amazon_endpoint':
        return False
    reason = str(job_payload.get('reason') or '').strip()
    return reason in {'price_drop', 'rough_profitable_price_drop'}


def _has_amazon_qty_discount(parsed: Dict[str, Any], amazon_seller_ids: List[str]) -> bool:
    amazon_ids = set(amazon_seller_ids or [])
    for seller in parsed.get("sellers") or []:
        sid = str(seller.get("seller_id") or "")
        if not sid:
            continue
        if not (bool(seller.get("is_amazon")) or sid in amazon_ids):
            continue
        if seller.get("quantity_discounts"):
            return True
    return False


def _keepa_sales_rank_drops_from_raw(raw: Any) -> Tuple[int, int]:
    if not isinstance(raw, dict):
        return 0, 0
    stats = raw.get("stats") if isinstance(raw.get("stats"), dict) else {}

    def _to_int(v: Any) -> int:
        try:
            return max(0, int(v))
        except Exception:
            return 0

    d30 = _to_int(stats.get("salesRankDrops30") or raw.get("salesRankDrops30"))
    d90 = _to_int(stats.get("salesRankDrops90") or raw.get("salesRankDrops90"))
    return d30, d90


def _keepa_state(asin: str) -> Tuple[bool, str]:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    k.expires_at,
                    k.avg90_gbp,
                    k.buy_box_avg90_gbp,
                    k.buy_box_avg30_gbp,
                    k.buy_box_avg7_gbp,
                    k.buy_box_current_gbp,
                    k.keepa_spm,
                    a.bought_past_month_min,
                    k.raw,
                    CASE
                      WHEN jsonb_typeof(k.raw->'csv') = 'array' AND jsonb_array_length(k.raw->'csv') > 0
                      THEN TRUE
                      ELSE FALSE
                    END AS has_graph_csv
                FROM asin_state a
                LEFT JOIN keepa_cache k ON k.asin = a.asin
                WHERE a.asin = %s
                LIMIT 1
                """,
                (asin,),
            )
            row = cur.fetchone()

    if not row:
        return True, 'missing_keepa_row'

    (
        expires_at, avg90_gbp, buy_box_avg90_gbp, buy_box_avg30_gbp, buy_box_avg7_gbp,
        buy_box_current_gbp, keepa_spm, bought_past_month_min, keepa_raw, has_graph_csv
    ) = row

    if expires_at is None:
        return True, 'missing_keepa_expiry'

    reference_price = any(v is not None for v in (avg90_gbp, buy_box_avg90_gbp, buy_box_avg30_gbp, buy_box_avg7_gbp, buy_box_current_gbp))
    if not reference_price:
        return True, 'missing_reference_price'

    if keepa_spm is None and bought_past_month_min is None:
        drops30, drops90 = _keepa_sales_rank_drops_from_raw(keepa_raw)
        if drops30 <= 0 and drops90 <= 0:
            return True, 'missing_sales_velocity'

    if not has_graph_csv:
        return True, 'missing_graph_csv'

    return False, 'fresh'


def _queue_keepa_if_needed(asin: str, priority: int = 25) -> Tuple[bool, str]:
    needed, reason = _keepa_state(asin)
    if needed:
        from core.queue import enqueue
        enqueue('keepa_enrich', asin, priority=priority, payload={'source': 'spapi_gate', 'reason': reason}, dedupe_open=True)
    return needed, reason


def ensure_asin_state_exists(asin: str) -> None:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO asin_state (asin, created_at, updated_at)
                VALUES (%s, NOW(), NOW())
                ON CONFLICT (asin) DO UPDATE
                  SET updated_at = EXCLUDED.updated_at
                """,
                (asin,),
            )


def _env_int(name: str):
    try:
        v = os.getenv(name)
        return int(v) if v not in (None, '') else None
    except Exception:
        return None


def _claim_batch(
    worker_id: str,
    queue_mode: str,
    primary_types,
    fallback_types,
    batch_limit: int,
    scan_shard_index,
    scan_shard_total,
    recheck_shard_index,
    recheck_shard_total,
):
    jobs = []
    if queue_mode in {'mixed', 'scan_only'}:
        jobs = claim_jobs(
            worker_id,
            primary_types,
            batch_limit,
            shard_index=scan_shard_index,
            shard_total=scan_shard_total,
        )
    if (not jobs) and queue_mode in {'mixed', 'recheck_only'}:
        jobs = claim_jobs(
            worker_id,
            fallback_types,
            batch_limit,
            shard_index=recheck_shard_index,
            shard_total=recheck_shard_total,
        )
    return jobs


def _money(v: Any) -> float | None:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        try:
            return float(v)
        except Exception:
            return None
    if isinstance(v, dict):
        amt = v.get("Amount")
        if amt is None:
            amt = v.get("amount")
        if amt is not None:
            try:
                return float(amt)
            except Exception:
                return None
    return None


def _offer_total(offer: Dict[str, Any]) -> float | None:
    bp = offer.get("BuyingPrice") or {}
    landed = _money(bp.get("LandedPrice"))
    if landed is not None:
        return round(landed, 2)
    listing = _money(bp.get("ListingPrice"))
    shipping = _money(bp.get("Shipping")) or 0.0
    if listing is not None:
        return round(listing + shipping, 2)
    return None


def _seller_id(offer: Dict[str, Any]) -> str | None:
    seller = offer.get("SellerId")
    if seller:
        return str(seller)
    seller = (offer.get("Seller") or {}).get("SellerId")
    if seller:
        return str(seller)
    seller = ((offer.get("Seller") or {}).get("Id"))
    if seller:
        return str(seller)
    return None


def _is_buybox_offer(offer: Dict[str, Any], buybox_seller_id: str | None) -> bool:
    if buybox_seller_id:
        sid = _seller_id(offer)
        if sid and sid == buybox_seller_id:
            return True
    sub = offer.get("SubCondition")
    if isinstance(sub, str) and "buybox" in sub.lower():
        return True
    if offer.get("IsBuyBoxWinner") is True:
        return True
    if offer.get("IsFeaturedMerchant") is True:
        return True
    return False


def _extract_buybox_seller_id(payload: Dict[str, Any]) -> str | None:
    summary = payload.get("Summary") or {}

    for row in summary.get("BuyBoxPrices") or []:
        sid = row.get("sellerId") or row.get("SellerId")
        if sid:
            return str(sid)

    offers = payload.get("Offers") or []
    for offer in offers:
        if offer.get("IsBuyBoxWinner") is True:
            sid = _seller_id(offer)
            if sid:
                return sid

    return None


def _extract_qty_discounts(offer: Dict[str, Any]) -> List[Dict[str, Any]]:
    out = []

    cand_lists = [
        offer.get("QuantityDiscountPrices"),
        offer.get("quantityDiscountPrices"),
        (offer.get("BuyingPrice") or {}).get("QuantityDiscountPrices"),
        (offer.get("BuyingPrice") or {}).get("quantityDiscountPrices"),
    ]

    for lst in cand_lists:
        if not isinstance(lst, list):
            continue
        for row in lst:
            if not isinstance(row, dict):
                continue

            qty = (
                row.get("QuantityTier")
                or row.get("quantityTier")
                or row.get("quantity")
                or row.get("Quantity")
            )
            try:
                qty = int(qty)
            except Exception:
                continue

            tier_total = (
                _money(row.get("Price"))
                or _money(row.get("LandedPrice"))
                or _money(row.get("ListingPrice"))
                or _money(row.get("price"))
            )

            if tier_total is None:
                bp = row.get("BuyingPrice") or {}
                tier_total = _money(bp.get("LandedPrice")) or _money(bp.get("ListingPrice"))

            if tier_total is None:
                continue

            effective = round(float(tier_total) / qty, 2) if qty > 0 else None
            out.append(
                {
                    "quantity": qty,
                    "tier_total": round(float(tier_total), 2),
                    "effective_unit": effective,
                    "raw": row,
                }
            )

    dedup = {}
    for row in out:
        dedup[row["quantity"]] = row
    return [dedup[q] for q in sorted(dedup)]


def parse_offers_payload(payloads: Dict[str, Any], amazon_seller_ids: List[str]) -> Dict[str, Any]:
    consumer = payloads.get("consumer") or {}
    business = payloads.get("business") or {}

    consumer_offers = consumer.get("Offers") or []
    business_offers = business.get("Offers") or []

    amazon_ids = {str(x).strip() for x in (amazon_seller_ids or []) if str(x).strip()}
    buybox_seller_id = _extract_buybox_seller_id(consumer)

    sellers: Dict[str, Dict[str, Any]] = {}

    def _ensure_seller(sid: str) -> Dict[str, Any]:
        sid = str(sid).strip()
        if sid not in sellers:
            sellers[sid] = {
                "seller_id": sid,
                "consumer_total": None,
                "business_total": None,
                "is_fba": False,
                "is_buybox": False,
                "is_amazon": bool(sid in amazon_ids),
                "has_business_base_price": False,
                "quantity_discounts": [],
                "raw": {"consumer_offer": None, "business_offer": None},
            }
        else:
            if sid in amazon_ids:
                sellers[sid]["is_amazon"] = True
        return sellers[sid]

    total_offers = 0
    lowest_consumer_total = None
    amazon_offer_present = False
    amazon_buybox = False

    for offer in consumer_offers:
        sid = _seller_id(offer) or "UNKNOWN"
        row = _ensure_seller(sid)
        total = _offer_total(offer)

        if total is not None and (row["consumer_total"] is None or total < row["consumer_total"]):
            row["consumer_total"] = total

        row["is_fba"] = row["is_fba"] or bool(
            (offer.get("IsFulfilledByAmazon") is True)
            or ((offer.get("FulfillmentChannel") or "").upper() == "AMAZON")
        )
        row["is_buybox"] = row["is_buybox"] or _is_buybox_offer(offer, buybox_seller_id)
        row["raw"]["consumer_offer"] = offer

        if sid in amazon_ids:
            row["is_amazon"] = True

        if row["is_amazon"]:
            amazon_offer_present = True

        if row["is_amazon"] and row["is_buybox"]:
            amazon_buybox = True

        if total is not None:
            if lowest_consumer_total is None or total < lowest_consumer_total:
                lowest_consumer_total = total

        total_offers += 1

    lowest_business_total = None

    for offer in business_offers:
        sid = _seller_id(offer) or "UNKNOWN"
        row = _ensure_seller(sid)
        total = _offer_total(offer)

        if total is not None and (row["business_total"] is None or total < row["business_total"]):
            row["business_total"] = total

        row["has_business_base_price"] = row["has_business_base_price"] or (total is not None)
        row["quantity_discounts"] = _extract_qty_discounts(offer)
        row["raw"]["business_offer"] = offer

        if sid in amazon_ids:
            row["is_amazon"] = True

        if total is not None:
            if lowest_business_total is None or total < lowest_business_total:
                lowest_business_total = total

    return {
        "total_offers": total_offers,
        "unique_sellers_count": len(sellers),
        "amazon_offer_present": amazon_offer_present,
        "amazon_buybox": amazon_buybox,
        "buybox_seller_id": buybox_seller_id,
        "lowest_consumer_total": lowest_consumer_total,
        "lowest_business_total": lowest_business_total,
        "sellers": list(sellers.values()),
        "raw": {
            "consumer": consumer,
            "business": business,
        },
    }


def _batch_to_map(batch_payload: Dict[str, Any], asins: List[str]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}

    responses = (batch_payload or {}).get("responses") or []
    for i, row in enumerate(responses):
        asin = row.get("asin")
        if not asin and i < len(asins):
            asin = asins[i]

        if not asin:
            continue

        status = int(row.get("status") or 0)
        body = row.get("body") or {}

        if 200 <= status < 300:
            out[asin] = body if isinstance(body, dict) else {}
        else:
            out[asin] = {"__error__": f"status={status}", "__raw__": row}

    for asin in asins:
        out.setdefault(asin, {"__error__": "missing batch response"})

    return out


def main():
    worker_id = f"offers-{os.getpid()}-{int(time.time())}"
    profiles = load_profiles()
    if not profiles:
        raise RuntimeError("No SP-API profiles loaded. Check your .env profile credentials/suffix mapping.")

    profile_cycle = itertools.cycle(profiles)
    primary_types = ['spapi_offers_scan']
    fallback_types = ['spapi_offers_recheck']

    queue_mode = (os.getenv('OFFERS_QUEUE_MODE') or 'mixed').strip().lower()
    if queue_mode not in {'mixed', 'scan_only', 'recheck_only'}:
        queue_mode = 'mixed'

    batch_limit = max(1, min(int(SETTINGS.claim_limit), int(SETTINGS.spapi_batch_size)))

    log.info(
        'Loaded %s SP-API profiles queue_mode=%s batch_size=%s profiles=%s',
        len(profiles),
        queue_mode,
        batch_limit,
        ','.join([p.name for p in profiles]),
    )

    scan_shard_index = _env_int('SPAPI_SCAN_SHARD_INDEX')
    scan_shard_total = _env_int('SPAPI_SCAN_SHARD_TOTAL')
    recheck_shard_index = _env_int('SPAPI_RECHECK_SHARD_INDEX')
    recheck_shard_total = _env_int('SPAPI_RECHECK_SHARD_TOTAL')

    log.info(
        'offers sharding scan=%s/%s recheck=%s/%s',
        scan_shard_index,
        scan_shard_total,
        recheck_shard_index,
        recheck_shard_total,
    )

    while True:
        jobs = _claim_batch(
            worker_id,
            queue_mode,
            primary_types,
            fallback_types,
            batch_limit,
            scan_shard_index,
            scan_shard_total,
            recheck_shard_index,
            recheck_shard_total,
        )
        if not jobs:
            time.sleep(2)
            continue

        profile = next(profile_cycle)
        asins = [job['asin'] for job in jobs if job.get('asin')]

        try:
            for asin in asins:
                ensure_asin_state_exists(asin)

            consumer_batch = profile.get_item_offers_batch(asins, customer_type="Consumer")
            consumer_map = _batch_to_map(consumer_batch, asins)
        except Exception as e:
            for job in jobs:
                mark_retry(job['id'], str(e), 60)
            log.warning('offers batch fail count=%s via=%s err=%s', len(asins), profile.name, e)
            continue

        prelim_parsed = {}
        business_needed = []

        for job in jobs:
            asin = job['asin']
            consumer = consumer_map.get(asin) or {}
            if consumer.get('__error__'):
                prelim_parsed[asin] = {'__error__': consumer['__error__']}
                continue

            parsed = parse_offers_payload({'consumer': consumer}, SETTINGS.amazon_seller_ids)
            prelim_parsed[asin] = parsed

            if parsed.get('amazon_offer_present'):
                business_needed.append(asin)

        business_map = {}
        if business_needed:
            try:
                business_batch = profile.get_item_offers_batch(business_needed, customer_type="Business")
                business_map = _batch_to_map(business_batch, business_needed)
            except Exception as e:
                log.warning('business batch fail count=%s via=%s err=%s', len(business_needed), profile.name, e)
                business_map = {asin: {'__error__': str(e)} for asin in business_needed}

        for job in jobs:
            asin = job['asin']
            job_payload = job.get('payload') or {}
            try:
                prelim = prelim_parsed.get(asin) or {}
                if prelim.get('__error__'):
                    raise RuntimeError(f"consumer batch item failed: {prelim['__error__']}")

                parsed = prelim
                did_business = False

                if asin in business_needed:
                    business = business_map.get(asin) or {}
                    if business.get('__error__'):
                        log.warning(
                            'business item fail asin=%s via=%s err=%s; saving consumer snapshot only',
                            asin,
                            profile.name,
                            business['__error__'],
                        )
                    else:
                        parsed = parse_offers_payload(
                            {
                                'consumer': consumer_map.get(asin) or {},
                                'business': business,
                            },
                            SETTINGS.amazon_seller_ids,
                        )
                        did_business = True

                upsert_spapi_snapshot(asin, parsed, SETTINGS.marketplace)

                if _is_endpoint_gate_job(job_payload):
                    base_drop = bool(job_payload.get('base_price_drop'))
                    qty_drop = bool(job_payload.get('qty_price_drop'))
                    base_profitable = bool(job_payload.get('base_profitable'))
                    qty_profitable = bool(job_payload.get('qty_profitable'))

                    normal_gate_ok = False
                    if base_drop and base_profitable:
                        amazon_present = bool(parsed.get('amazon_offer_present'))
                        normal_gate_ok = amazon_present or int(parsed.get('unique_sellers_count') or 0) >= int(getattr(SETTINGS, 'min_sellers_3p', 3))

                    qty_gate_ok = False
                    if qty_drop and qty_profitable:
                        qty_gate_ok = _has_amazon_qty_discount(parsed, SETTINGS.amazon_seller_ids)

                    keepa_enqueued = False
                    keepa_reason = 'not_needed'
                    if normal_gate_ok or qty_gate_ok:
                        keepa_enqueued, keepa_reason = _queue_keepa_if_needed(asin, priority=25)

                    log.info(
                        'endpoint spapi gate asin=%s reason=%s base_drop=%s qty_drop=%s base_profitable=%s qty_profitable=%s normal_gate_ok=%s qty_gate_ok=%s keepa_enqueued=%s keepa_reason=%s',
                        asin,
                        job_payload.get('reason'),
                        base_drop,
                        qty_drop,
                        base_profitable,
                        qty_profitable,
                        normal_gate_ok,
                        qty_gate_ok,
                        keepa_enqueued,
                        keepa_reason,
                    )

                mark_done(job['id'])
                log.info(
                    'offers ok asin=%s via=%s sellers=%s buybox=%s amazon_buybox=%s business_call=%s batch_count=%s',
                    asin,
                    profile.name,
                    parsed['unique_sellers_count'],
                    parsed.get('buybox_seller_id'),
                    parsed.get('amazon_buybox'),
                    did_business,
                    len(asins),
                )
            except Exception as e:
                mark_retry(job['id'], str(e), 60)
                log.warning('offers item fail asin=%s via=%s err=%s', asin, profile.name, e)


if __name__ == '__main__':
    main()