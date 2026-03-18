from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List

import requests

from .settings import SETTINGS

MARKETPLACE_ID = "A1F83G8C2ARO7P"


def _build_session() -> requests.Session:
    if not SETTINGS.amazon_endpoint_csrf_token or not SETTINGS.amazon_endpoint_cookie_string:
        raise RuntimeError("AMAZON_ENDPOINT_CSRF_TOKEN / AMAZON_ENDPOINT_COOKIE_STRING missing")

    headers = {
        "accept": 'application/vnd.com.amazon.api+json; type="product/v2"; expand="buyingOptions[].price(product.price/v1),buyingOptions[].taxExclusivePrice(product.tax-exclusive-price/v2),buyingOptions[].quantityPricingTable(product.quantity-pricing-table/v1)"; experiments="enableQuantityPricingTablePaginationField_dn2f4w34"',
        "accept-encoding": "gzip, deflate, br, zstd",
        "accept-language": "en-GB",
        "cookie": SETTINGS.amazon_endpoint_cookie_string,
        "x-api-csrf-token": SETTINGS.amazon_endpoint_csrf_token,
        "x-amzn-encrypted-slate-token": getattr(SETTINGS, "amazon_endpoint_encrypted_slate_token", "") or "",
        "x-cc-currency-of-preference": "GBP",
        "origin": "https://www.amazon.co.uk",
        "referer": "https://www.amazon.co.uk/",
        "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36 Edg/146.0.0.0",
    }
    s = requests.Session()
    s.headers.update(headers)
    for cookie in SETTINGS.amazon_endpoint_cookie_string.split("; "):
        if "=" in cookie:
            k, v = cookie.split("=", 1)
            s.cookies.set(k, v)
    return s


def _to_float(v: Any) -> float | None:
    if v in (None, ""):
        return None
    try:
        return round(float(v), 2)
    except Exception:
        return None


def _extract_money_amount(node: Any) -> float | None:
    if not isinstance(node, dict):
        return None

    direct = _to_float(node.get("amount"))
    if direct is not None:
        return direct

    converted = node.get("convertedFrom") or {}
    direct = _to_float(converted.get("amount"))
    if direct is not None:
        return direct

    mvr = node.get("moneyValueOrRange") or {}
    value = mvr.get("value") or {}

    direct = _to_float(value.get("amount"))
    if direct is not None:
        return direct

    converted = value.get("convertedFrom") or {}
    direct = _to_float(converted.get("amount"))
    if direct is not None:
        return direct

    return None


def _extract_price_to_pay_inc(option: Dict[str, Any]) -> float | None:
    price_entity = ((option.get("price") or {}).get("entity") or {})
    return _extract_money_amount(price_entity.get("priceToPay") or {})


def _extract_tax_excl(option: Dict[str, Any]) -> float | None:
    tax_exc_entity = ((option.get("taxExclusivePrice") or {}).get("entity") or {})

    price = tax_exc_entity.get("price")
    if isinstance(price, dict):
        amt = _extract_money_amount(price)
        if amt is not None:
            return amt

    price_to_pay = tax_exc_entity.get("priceToPay")
    if isinstance(price_to_pay, dict):
        amt = _extract_money_amount(price_to_pay)
        if amt is not None:
            return amt

    return None


def _extract_savings_text_from_option(option: Dict[str, Any]) -> str:
    price_entity = ((option.get("price") or {}).get("entity") or {})
    savings = price_entity.get("savings") or {}

    pct = ((savings.get("percentage") or {}).get("displayString") or "").strip()
    money = _extract_money_amount(savings.get("money") or {})
    msg = ((savings.get("message") or {}).get("text") or "").strip()
    short_text = ((price_entity.get("priceMessage") or {}).get("shortText") or "").strip()

    parts: List[str] = []
    if pct:
        parts.append(pct)
    if money is not None:
        parts.append(f"£{money:.2f}")
    if msg:
        parts.append(msg)
    if short_text and short_text not in parts:
        parts.append(short_text)

    return " | ".join(parts)


def _extract_savings_text_from_tier(tier: Dict[str, Any]) -> str:
    msg = ((tier.get("savingsMessage") or {}).get("text") or "").strip()
    if msg:
        return msg

    savings = tier.get("savings") or {}
    pct = ((savings.get("percentage") or {}).get("displayString") or "").strip()
    money = _extract_money_amount(savings.get("money") or {})

    parts: List[str] = []
    if pct:
        parts.append(pct)
    if money is not None:
        parts.append(f"£{money:.2f}")

    return " | ".join(parts)


def _option_metric_ids(option: Dict[str, Any]) -> str:
    metric_bits: List[str] = []

    for section_name in (
        "price",
        "availability",
        "taxExclusivePrice",
        "quantityDiscountsAvailability",
        "amazonBusinessCuration",
        "quantityPricingTable",
    ):
        meta = ((option.get(section_name) or {}).get("metadata") or {})
        if not isinstance(meta, dict):
            continue

        metric_id = meta.get("x-amzn-metrics-id")
        if metric_id:
            metric_bits.append(str(metric_id))

    return " | ".join(metric_bits)


def _detect_option_type(option: Dict[str, Any]) -> str:
    explicit = str(option.get("type") or "").strip().upper()
    if explicit:
        return explicit

    metrics = _option_metric_ids(option).upper()

    if "B2B_RD:" in metrics or "B2B_RD_BOF_" in metrics:
        return "B2B_RD"
    if "B2B_NEW:" in metrics:
        return "B2B_NEW"
    if "SNS" in metrics:
        return "SNS"
    if "NEW" in metrics:
        return "NEW"

    return "UNKNOWN"


def _candidate_tier_lists_from_option(option: Dict[str, Any]) -> List[List[Dict[str, Any]]]:
    candidates: List[List[Dict[str, Any]]] = []

    def add_if_list(value: Any) -> None:
        if isinstance(value, list) and value and all(isinstance(x, dict) for x in value):
            candidates.append(value)

    qpt = option.get("quantityPricingTable") or {}
    qpt_entity = qpt.get("entity") or {}

    add_if_list(qpt_entity.get("pricingTiers"))
    add_if_list(qpt_entity.get("tiers"))
    add_if_list((qpt_entity.get("quantityPricingTable") or {}).get("pricingTiers"))
    add_if_list((qpt_entity.get("quantityPricingTable") or {}).get("tiers"))
    add_if_list(qpt.get("pricingTiers"))
    add_if_list(qpt.get("tiers"))

    def walk(obj: Any) -> None:
        if isinstance(obj, dict):
            for k, v in obj.items():
                if k in ("pricingTiers", "tiers") and isinstance(v, list) and v and all(isinstance(x, dict) for x in v):
                    candidates.append(v)
                else:
                    walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(qpt)

    unique: List[List[Dict[str, Any]]] = []
    seen_ids = set()

    for lst in candidates:
        ident = id(lst)
        if ident in seen_ids:
            continue
        seen_ids.add(ident)
        unique.append(lst)

    return unique


def _extract_min_quantity_from_tier(tier: Dict[str, Any]) -> int:
    candidates = [
        tier.get("minimumQuantity"),
        tier.get("minQuantity"),
        tier.get("quantity"),
        ((tier.get("quantityRange") or {}).get("minimumQuantity")),
        ((tier.get("quantityRange") or {}).get("minQuantity")),
        ((tier.get("quantityThreshold") or {}).get("minimumQuantity")),
        ((tier.get("threshold") or {}).get("minimumQuantity")),
    ]

    for cand in candidates:
        try:
            if cand is not None and str(cand).strip() != "":
                return int(cand)
        except Exception:
            continue

    return 1


def _extract_tier_inc_price(tier: Dict[str, Any]) -> float | None:
    candidates = [
        tier.get("price"),
        tier.get("priceToPay"),
        tier.get("unitPrice"),
        tier.get("discountedPrice"),
        (tier.get("priceToPay") or {}).get("value") if isinstance(tier.get("priceToPay"), dict) else None,
        (tier.get("price") or {}).get("value") if isinstance(tier.get("price"), dict) else None,
    ]

    for cand in candidates:
        amt = _extract_money_amount(cand or {})
        if amt is not None:
            return amt

    return None


def _extract_tier_exc_price(tier: Dict[str, Any]) -> float | None:
    candidates = [
        tier.get("taxExclusivePrice"),
        tier.get("priceExcludingTax"),
        tier.get("priceExVat"),
        (tier.get("taxExclusivePrice") or {}).get("value") if isinstance(tier.get("taxExclusivePrice"), dict) else None,
    ]

    for cand in candidates:
        amt = _extract_money_amount(cand or {})
        if amt is not None:
            return amt

    return None


def parse_product_response(product_data: Dict[str, Any], fallback_asin: str) -> List[Dict[str, Any]]:
    asin = product_data.get("entity", {}).get("asin") or fallback_asin
    buying_options = product_data.get("entity", {}).get("buyingOptions", []) or []
    if not buying_options:
        return []

    rows: List[Dict[str, Any]] = []

    for option_index, option in enumerate(buying_options):
        option = option or {}
        option_type = _detect_option_type(option)

        price_entity = ((option.get("price") or {}).get("entity") or {})
        tax_exc_entity = ((option.get("taxExclusivePrice") or {}).get("entity") or {})

        base_inc = _extract_price_to_pay_inc(option)
        base_exc = _extract_tax_excl(option)

        if base_inc is not None:
            rows.append({
                "asin": asin,
                "min_quantity": 1,
                "price_inc_vat": base_inc,
                "price_ex_vat": base_exc,
                "savings": _extract_savings_text_from_option(option),
                "option_type": option_type,
                "raw": {"base": option, "option_index": option_index, "price_entity": price_entity, "tax_exc_entity": tax_exc_entity},
            })

        tier_lists = _candidate_tier_lists_from_option(option)
        for tier_list_index, tiers in enumerate(tier_lists):
            for tier in tiers:
                qty = _extract_min_quantity_from_tier(tier)
                if qty <= 1:
                    continue

                tier_inc = _extract_tier_inc_price(tier)
                tier_exc = _extract_tier_exc_price(tier)

                if tier_inc is None:
                    continue

                if base_inc is not None and tier_inc >= base_inc:
                    continue

                rows.append({
                    "asin": asin,
                    "min_quantity": qty,
                    "price_inc_vat": tier_inc,
                    "price_ex_vat": tier_exc,
                    "savings": _extract_savings_text_from_tier(tier),
                    "option_type": option_type,
                    "raw": {
                        "tier": tier,
                        "option": option,
                        "option_index": option_index,
                        "tier_list_index": tier_list_index,
                    },
                })

    dedup: Dict[int, Dict[str, Any]] = {}

    def _priority(row: Dict[str, Any]) -> int:
        option_type = str(row.get("option_type") or "")
        if option_type == "B2B_RD":
            return 5
        if option_type == "B2B_NEW":
            return 4
        if option_type == "NEW":
            return 3
        if option_type == "UNKNOWN":
            return 2
        if option_type == "SNS":
            return 1
        return 0

    for row in rows:
        mq = int(row["min_quantity"] or 1)
        prev = dedup.get(mq)

        if prev is None:
            dedup[mq] = row
            continue

        prev_price = prev.get("price_inc_vat")
        row_price = row.get("price_inc_vat")

        if prev_price is None and row_price is not None:
            dedup[mq] = row
            continue

        if row_price is None:
            continue

        if prev_price is None or float(row_price) < float(prev_price):
            dedup[mq] = row
            continue

        if float(row_price) == float(prev_price) and _priority(row) > _priority(prev):
            dedup[mq] = row

    out = [dedup[k] for k in sorted(dedup)]
    return out


def _fetch_one(session: requests.Session, asin: str) -> Dict[str, Any]:
    url = f"https://data.amazon.co.uk/api/marketplaces/{MARKETPLACE_ID}/products/{asin}?enableQuantityPricingTablePagination=true"
    try:
        response = session.get(url, timeout=SETTINGS.amazon_endpoint_timeout_sec)
        if response.status_code == 200:
            data = response.json()
            return {"asin": asin, "status": 200, "rows": parse_product_response(data, asin), "raw": data}
        return {"asin": asin, "status": response.status_code, "rows": [], "raw": None}
    except Exception as e:
        return {"asin": asin, "status": str(e), "rows": [], "raw": None}


def fetch_many(asins: List[str]) -> List[Dict[str, Any]]:
    if not asins:
        return []
    session = _build_session()
    max_workers = max(1, int(SETTINGS.amazon_endpoint_threads))
    out: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = {ex.submit(_fetch_one, session, asin): asin for asin in asins}
        for fut in as_completed(futures):
            out.append(fut.result())
    return out