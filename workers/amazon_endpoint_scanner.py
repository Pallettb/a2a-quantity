#!/usr/bin/env python3
from __future__ import annotations

import concurrent.futures
import hashlib
import json
import os
import re
import sys
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env"))
except Exception:
    pass

import requests
from bs4 import BeautifulSoup
from psycopg2.extras import execute_values
from requests.adapters import HTTPAdapter

from core.db import fetchall, get_conn
from core.evaluator import (
    calc_profit_roi_vat_logic,
    min_roi_vat_pct_for_buy,
    resolve_reference_sale_price,
)
from core.logging_utils import configure_logging
from core.queue import enqueue
from core.settings import SETTINGS

log = configure_logging("amazon_endpoint_scanner")

MARKETPLACE_ID = "A1F83G8C2ARO7P"

BATCH_URL = f"https://data.amazon.co.uk/api/marketplaces/{MARKETPLACE_ID}/products/-?_method=GETBATCH"
SINGLE_URL = (
    f"https://data.amazon.co.uk/api/marketplaces/{MARKETPLACE_ID}/products/{{asin}}"
    "?enableQuantityPricingTablePagination=true"
)

BATCH_ACCEPT = (
    'application/vnd.com.amazon.api+json; type="collection(product/v2)/v1"; '
    'expand="buyingOptions[].price(product.price/v1),'
    'buyingOptions[].availability(product.availability/v2),'
    'buyingOptions[].amazonBusinessCuration(product.offer.amazon-business-curation/v2),'
    'buyingOptions[].quantityDiscountsAvailability(product.quantity-discounts-availability/v1),'
    'buyingOptions[].taxExclusivePrice(product.tax-exclusive-price/v2),'
    'buyingOptions[].quantityPricingTable(product.quantity-pricing-table/v1)"'
)

SINGLE_ACCEPT = (
    'application/vnd.com.amazon.api+json; type="product/v2"; '
    'expand="buyingOptions[].price(product.price/v1),'
    'buyingOptions[].taxExclusivePrice(product.tax-exclusive-price/v2),'
    'buyingOptions[].quantityPricingTable(product.quantity-pricing-table/v1)"'
)

_auth_lock = threading.Lock()
_runtime_endpoint_auth: Dict[str, str] = {}
_LAST_BATCH_CURSOR: Optional[str] = None


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _safe_text(v: Any, limit: int = 300) -> str:
    if v is None:
        return ""
    s = str(v).replace("\n", " ").replace("\r", " ").strip()
    return s[:limit]


def _mask_token(value: str, keep_start: int = 6, keep_end: int = 4) -> str:
    if not value:
        return ""
    if len(value) <= (keep_start + keep_end):
        return "*" * len(value)
    return f"{value[:keep_start]}...{value[-keep_end:]}"


def _fingerprint(value: str) -> str:
    if not value:
        return ""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]


def _project_env_path() -> str:
    return os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env")


def _read_env_value_raw(key: str, env_path: str) -> str:
    p = Path(env_path)
    if not p.exists():
        return ""

    try:
        for raw_line in p.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() != key.strip():
                continue
            v = v.strip()
            if len(v) >= 2 and ((v[0] == v[-1] == '"') or (v[0] == v[-1] == "'")):
                v = v[1:-1]
            return v
    except Exception:
        return ""

    return ""


def _get_endpoint_csrf_token() -> str:
    env_path = _project_env_path()
    return (
        _runtime_endpoint_auth.get("AMAZON_ENDPOINT_CSRF_TOKEN", "").strip()
        or os.getenv("AMAZON_ENDPOINT_CSRF_TOKEN", "").strip()
        or _read_env_value_raw("AMAZON_ENDPOINT_CSRF_TOKEN", env_path).strip()
        or (getattr(SETTINGS, "amazon_endpoint_csrf_token", "") or "").strip()
    )


def _get_endpoint_cookie_string() -> str:
    env_path = _project_env_path()
    return (
        _runtime_endpoint_auth.get("AMAZON_ENDPOINT_COOKIE_STRING", "").strip()
        or os.getenv("AMAZON_ENDPOINT_COOKIE_STRING", "").strip()
        or _read_env_value_raw("AMAZON_ENDPOINT_COOKIE_STRING", env_path).strip()
        or (getattr(SETTINGS, "amazon_endpoint_cookie_string", "") or "").strip()
    )


def _get_endpoint_slate_token() -> str:
    env_path = _project_env_path()
    return (
        _runtime_endpoint_auth.get("AMAZON_ENDPOINT_ENCRYPTED_SLATE_TOKEN", "").strip()
        or os.getenv("AMAZON_ENDPOINT_ENCRYPTED_SLATE_TOKEN", "").strip()
        or _read_env_value_raw("AMAZON_ENDPOINT_ENCRYPTED_SLATE_TOKEN", env_path).strip()
        or (getattr(SETTINGS, "amazon_endpoint_encrypted_slate_token", "") or "").strip()
    )


def _get_endpoint_user_agent() -> str:
    env_path = _project_env_path()
    return (
        os.getenv("AMAZON_ENDPOINT_USER_AGENT", "").strip()
        or _read_env_value_raw("AMAZON_ENDPOINT_USER_AGENT", env_path).strip()
        or getattr(
            SETTINGS,
            "amazon_endpoint_user_agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36 Edg/146.0.0.0",
        )
    )


def _current_endpoint_auth() -> Dict[str, str]:
    return {
        "csrf_token": _get_endpoint_csrf_token(),
        "cookie_string": _get_endpoint_cookie_string(),
        "slate_token": _get_endpoint_slate_token(),
        "user_agent": _get_endpoint_user_agent(),
    }


def _json_log_dir() -> Path:
    log_dir = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))) / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    return log_dir


def _record_json_response(
    asin: str,
    url: str,
    status: Any,
    response_text: Optional[str] = None,
    response_json: Optional[Dict[str, Any]] = None,
    error: Optional[str] = None,
    stage: str = "base",
) -> None:
    try:
        enabled = str(os.getenv("AMAZON_ENDPOINT_SAVE_JSON", "1")).strip().lower()
        if enabled not in ("1", "true", "yes", "y", "on"):
            return

        path = _json_log_dir() / "amazon_endpoint_responses.jsonl"

        record: Dict[str, Any] = {
            "ts": _utc_now_iso(),
            "stage": stage,
            "asin": asin,
            "url": url,
            "status": status,
        }
        if error:
            record["error"] = error

        if response_json is not None:
            record["response_json"] = response_json
        elif response_text is not None:
            record["response_text"] = response_text[:50000]

        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception as e:
        log.warning(
            "endpoint json record failed asin=%s stage=%s err=%s",
            asin,
            stage,
            _safe_text(str(e), 200),
        )


def _record_qty_only_json(
    asin: str,
    rows: List[Dict[str, Any]],
    payload: Optional[Dict[str, Any]] = None,
) -> None:
    try:
        enabled = str(os.getenv("AMAZON_ENDPOINT_SAVE_QTY_JSON", "1")).strip().lower()
        if enabled not in ("1", "true", "yes", "y", "on"):
            return

        qty_rows = [r for r in (rows or []) if int(r.get("min_quantity") or 1) > 1]
        if not qty_rows:
            return

        path = _json_log_dir() / "amazon_endpoint_quantity_only.jsonl"

        record: Dict[str, Any] = {
            "ts": _utc_now_iso(),
            "asin": asin,
            "qty_rows": [
                {
                    "min_quantity": int(r.get("min_quantity") or 1),
                    "price_inc_vat": r.get("price_inc_vat"),
                    "price_ex_vat": r.get("price_ex_vat"),
                    "savings": r.get("savings"),
                    "option_type": r.get("option_type"),
                    "source": ((r.get("raw") or {}).get("source") or ""),
                }
                for r in qty_rows
            ],
        }

        if payload is not None:
            record["response_json"] = payload

        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception as e:
        log.warning(
            "endpoint qty-only json record failed asin=%s err=%s",
            asin,
            _safe_text(str(e), 200),
        )


def _refresh_endpoint_auth_package(seed_asin: str) -> Dict[str, str]:
    with _auth_lock:
        existing_csrf = _get_endpoint_csrf_token()
        existing_cookie = _get_endpoint_cookie_string()
        existing_slate = _get_endpoint_slate_token()

        session = requests.Session()

        headers = {
            "authority": "www.amazon.co.uk",
            "user-agent": _get_endpoint_user_agent(),
            "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
            "accept-language": "en-US,en;q=0.9,en-GB;q=0.8",
            "upgrade-insecure-requests": "1",
        }

        home = session.get("https://www.amazon.co.uk/", headers=headers, timeout=10)
        home.raise_for_status()

        pdp_url = f"https://www.amazon.co.uk/dp/{seed_asin}"
        r1 = session.get(pdp_url, headers=headers, timeout=15)
        r1.raise_for_status()

        soup = BeautifulSoup(r1.text, "html.parser")
        slate_tag = soup.find("meta", {"name": "encrypted-slate-token"})
        slate_token = (slate_tag.get("content", "") if slate_tag else "").strip()

        ajax_url = (
            "https://www.amazon.co.uk/gp/product/ajax/absMultiSelection"
            f"?asin={seed_asin}&showFeatures=msxPrimaryWidget"
        )
        ajax_headers = headers.copy()
        ajax_headers.update(
            {
                "x-requested-with": "XMLHttpRequest",
                "referer": pdp_url,
            }
        )

        r2 = session.get(ajax_url, headers=ajax_headers, timeout=15)
        r2.raise_for_status()

        csrf_match = re.search(r"1@[a-zA-Z0-9\/\+\=]+@[A-Z_]+", r2.text)
        csrf_token = csrf_match.group(0).strip() if csrf_match else ""

        cookie_dict = session.cookies.get_dict()
        cookie_string = "; ".join(f"{k}={v}" for k, v in cookie_dict.items())

        if not csrf_token:
            raise RuntimeError("endpoint auth refresh failed: csrf token not found")
        if not cookie_string:
            raise RuntimeError("endpoint auth refresh failed: cookie string empty")
        if not slate_token:
            raise RuntimeError("endpoint auth refresh failed: slate token not found")

        _runtime_endpoint_auth["AMAZON_ENDPOINT_CSRF_TOKEN"] = csrf_token
        _runtime_endpoint_auth["AMAZON_ENDPOINT_COOKIE_STRING"] = cookie_string
        _runtime_endpoint_auth["AMAZON_ENDPOINT_ENCRYPTED_SLATE_TOKEN"] = slate_token

        log.warning(
            "endpoint auth refreshed seed_asin=%s old_csrf_fp=%s new_csrf_fp=%s old_cookie_fp=%s new_cookie_fp=%s old_slate_fp=%s new_slate_fp=%s",
            seed_asin,
            _fingerprint(existing_csrf),
            _fingerprint(csrf_token),
            _fingerprint(existing_cookie),
            _fingerprint(cookie_string),
            _fingerprint(existing_slate),
            _fingerprint(slate_token),
        )

        return {
            "csrf_token": csrf_token,
            "cookie_string": cookie_string,
            "slate_token": slate_token,
        }


def _build_session() -> requests.Session:
    s = requests.Session()

    auth = _current_endpoint_auth()
    csrf_token = auth["csrf_token"]
    cookie_string = auth["cookie_string"]
    slate_token = auth["slate_token"]
    user_agent = auth["user_agent"]

    batch_workers = max(int(getattr(SETTINGS, "amazon_endpoint_batch_workers", 4) or 4), 1)
    qty_threads = max(int(getattr(SETTINGS, "amazon_endpoint_threads", 40) or 40), 1)
    pool_size = max(batch_workers + qty_threads + 20, 100)

    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    s.mount("https://", adapter)
    s.mount("http://", adapter)

    s.headers.update(
        {
            "accept-encoding": "gzip, deflate, br, zstd",
            "accept-language": "en-GB",
            "cookie": cookie_string,
            "x-api-csrf-token": csrf_token,
            "x-amzn-encrypted-slate-token": slate_token,
            "x-cc-currency-of-preference": "GBP",
            "origin": "https://www.amazon.co.uk",
            "referer": "https://www.amazon.co.uk/",
            "user-agent": user_agent,
        }
    )

    cookie_pairs = 0
    for cookie in cookie_string.split("; "):
        if "=" in cookie:
            k, v = cookie.split("=", 1)
            s.cookies.set(k, v)
            cookie_pairs += 1

    log.info(
        "endpoint session built csrf_present=%s csrf_masked=%s csrf_fp=%s slate_present=%s slate_fp=%s slate_masked=%s cookie_present=%s cookie_pairs=%s cookie_fp=%s ua=%s pool_size=%s batch_workers=%s qty_threads=%s",
        bool(csrf_token),
        _mask_token(csrf_token),
        _fingerprint(csrf_token),
        bool(slate_token),
        _fingerprint(slate_token),
        _mask_token(slate_token),
        bool(cookie_string),
        cookie_pairs,
        _fingerprint(cookie_string),
        user_agent,
        pool_size,
        batch_workers,
        qty_threads,
    )

    return s


def _amt(v: Any) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        return round(float(v), 2)
    except Exception:
        return None


def _extract_money_amount(node: Any) -> Optional[float]:
    if not isinstance(node, dict):
        return None

    direct = _amt(node.get("amount"))
    if direct is not None:
        return direct

    converted = node.get("convertedFrom") or {}
    direct = _amt(converted.get("amount"))
    if direct is not None:
        return direct

    direct = _amt((((node.get("moneyValueOrRange") or {}).get("value") or {}).get("amount")))
    if direct is not None:
        return direct

    mv = ((node.get("moneyValueOrRange") or {}).get("value") or {})
    direct = _amt(mv.get("amount"))
    if direct is not None:
        return direct

    converted = mv.get("convertedFrom") or {}
    direct = _amt(converted.get("amount"))
    if direct is not None:
        return direct

    price = node.get("price") or {}
    direct = _amt(price.get("amount"))
    if direct is not None:
        return direct

    converted = price.get("convertedFrom") or {}
    direct = _amt(converted.get("amount"))
    if direct is not None:
        return direct

    return None


def _extract_price_to_pay_inc(option: Dict[str, Any]) -> Optional[float]:
    price_entity = ((option.get("price") or {}).get("entity") or {})
    return _extract_money_amount(price_entity.get("priceToPay") or {})


def _extract_tax_excl(option: Dict[str, Any]) -> Optional[float]:
    tax_exc_entity = ((option.get("taxExclusivePrice") or {}).get("entity") or {})
    if isinstance(tax_exc_entity.get("price"), dict):
        return _extract_money_amount(tax_exc_entity.get("price") or {})
    return _extract_money_amount(tax_exc_entity.get("priceToPay") or {})


def _extract_savings_text_from_option(option: Dict[str, Any]) -> str:
    price_entity = ((option.get("price") or {}).get("entity") or {})
    savings = price_entity.get("savings") or {}
    pct = ((savings.get("percentage") or {}).get("displayString") or "").strip()
    money = _extract_money_amount(savings.get("money") or {})
    msg = (((savings.get("message") or {}).get("text") or "")).strip()

    parts = []
    if pct:
        parts.append(pct)
    if money is not None:
        parts.append(f"£{money:.2f}")
    if msg:
        parts.append(msg)

    price_msg = (((price_entity.get("priceMessage") or {}).get("shortText") or "")).strip()
    if price_msg and price_msg not in parts:
        parts.append(price_msg)

    return " | ".join(parts)


def _extract_savings_text_from_tier(tier: Dict[str, Any]) -> str:
    msg = (((tier.get("savingsMessage") or {}).get("text") or "")).strip()
    if msg:
        return msg

    pct = _safe_text((((tier.get("savings") or {}).get("percentage") or {}).get("displayString") or ""), 100)
    money = _extract_money_amount(((tier.get("savings") or {}).get("money") or {}))

    parts = []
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
        for k, v in meta.items():
            if k == "x-amzn-metrics-id" and v:
                metric_bits.append(str(v))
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


def _option_has_real_qty_discount(option: Dict[str, Any]) -> bool:
    qda_entity = ((option.get("quantityDiscountsAvailability") or {}).get("entity") or {})
    qpt_entity = ((option.get("quantityPricingTable") or {}).get("entity") or {})
    pricing_tiers = qpt_entity.get("pricingTiers") or []

    if isinstance(pricing_tiers, list) and pricing_tiers:
        return True

    if isinstance(qda_entity, dict) and qda_entity:
        return True

    return False


def _dedup_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    dedup: Dict[int, Dict[str, Any]] = {}

    def _priority(row: Dict[str, Any]) -> int:
        option_type = str(row.get("option_type") or "")
        if option_type == "B2B_RD":
            return 4
        if option_type == "B2B_NEW":
            return 3
        if option_type == "NEW":
            return 2
        if option_type == "SNS":
            return 1
        return 0

    for row in rows:
        qty = int(row.get("min_quantity") or 1)
        key = qty

        if key not in dedup:
            dedup[key] = row
            continue

        old_price = dedup[key].get("price_inc_vat")
        new_price = row.get("price_inc_vat")
        if old_price is None or (new_price is not None and float(new_price) < float(old_price)):
            dedup[key] = row
            continue

        if new_price == old_price and _priority(row) > _priority(dedup[key]):
            dedup[key] = row

    out = list(dedup.values())
    out.sort(
        key=lambda r: (
            int(r.get("min_quantity") or 1),
            float(r.get("price_inc_vat") or 0.0),
        )
    )
    return out


def _sig_from_rows(rows: List[Dict[str, Any]]) -> List[Tuple[int, Optional[float], Optional[float], str]]:
    out: List[Tuple[int, Optional[float], Optional[float], str]] = []
    for r in rows or []:
        out.append(
            (
                int(r.get("min_quantity") or 1),
                float(r.get("price_inc_vat")) if r.get("price_inc_vat") is not None else None,
                float(r.get("price_ex_vat")) if r.get("price_ex_vat") is not None else None,
                (r.get("savings") or ""),
            )
        )
    return out


def _chunks(seq: List[str], size: int) -> List[List[str]]:
    return [seq[i:i + size] for i in range(0, len(seq), size)]


def _price_map_from_rows(rows: List[Any]) -> Dict[int, Optional[float]]:
    out: Dict[int, Optional[float]] = {}
    for row in rows or []:
        try:
            if isinstance(row, dict):
                qty = int(row.get("min_quantity") or 1)
                raw_price = row.get("price_inc_vat")
            else:
                qty = int(row[0])
                raw_price = row[1]
            price = float(raw_price) if raw_price is not None else None
            out[qty] = price
        except Exception:
            continue
    return out


def _detect_price_drop(old_rows: List[Any], new_rows: List[Dict[str, Any]]) -> Tuple[bool, bool]:
    old_map = _price_map_from_rows(old_rows)
    new_map = _price_map_from_rows(new_rows)

    base_drop = False
    qty_drop = False

    old_base = old_map.get(1)
    new_base = new_map.get(1)
    if old_base is not None and new_base is not None and new_base < old_base:
        base_drop = True

    for qty, new_price in new_map.items():
        if qty <= 1 or new_price is None:
            continue
        old_price = old_map.get(qty)
        if old_price is not None:
            if new_price < old_price:
                qty_drop = True
                break
            continue

        compare_base = new_base if new_base is not None else old_base
        if compare_base is not None and new_price < compare_base:
            qty_drop = True
            break

    return base_drop, qty_drop


def _looks_like_expired_endpoint_auth(
    status_counts: Counter[str],
    processed: int,
) -> bool:
    if processed < 10:
        return False

    bad = (
        int(status_counts.get("401", 0))
        + int(status_counts.get("403", 0))
        + int(status_counts.get("404", 0))
        + int(status_counts.get("429", 0))
        + int(status_counts.get("500", 0))
        + int(status_counts.get("502", 0))
        + int(status_counts.get("503", 0))
    )

    bad_ratio = bad / max(processed, 1)
    return bad_ratio >= 0.60


def _env_int(name: str) -> Optional[int]:
    raw = os.getenv(name)
    if raw is None:
        return None
    raw = str(raw).strip()
    if not raw:
        return None
    try:
        return int(raw)
    except Exception:
        return None


def _load_batch(limit: int) -> List[str]:
    global _LAST_BATCH_CURSOR

    shard_index = _env_int("ENDPOINT_SHARD_INDEX")
    shard_total = _env_int("ENDPOINT_SHARD_TOTAL")

    where_parts = []
    params = []

    if shard_index is not None and shard_total == 2:
        where_parts.append("endpoint_shard = %s")
        params.append(shard_index)

    if _LAST_BATCH_CURSOR:
        where_parts.append("asin > %s")
        params.append(_LAST_BATCH_CURSOR)

    where_sql = ("WHERE " + " AND ".join(where_parts)) if where_parts else ""

    rows = fetchall(
        f"""
        SELECT asin
        FROM asin_state
        {where_sql}
        ORDER BY asin ASC
        LIMIT %s
        """,
        tuple(params + [limit]),
    )

    if not rows and _LAST_BATCH_CURSOR:
        wrap_parts = []
        wrap_params = []
        if shard_index is not None and shard_total == 2:
            wrap_parts.append("endpoint_shard = %s")
            wrap_params.append(shard_index)
        wrap_where_sql = ("WHERE " + " AND ".join(wrap_parts)) if wrap_parts else ""
        rows = fetchall(
            f"""
            SELECT asin
            FROM asin_state
            {wrap_where_sql}
            ORDER BY asin ASC
            LIMIT %s
            """,
            tuple(wrap_params + [limit]),
        )

    asins = [r["asin"] for r in rows]
    if asins:
        _LAST_BATCH_CURSOR = asins[-1]
        log.info(
            "endpoint batch loaded size=%s shard=%s/%s first_asin=%s last_asin=%s mode=rolling_sweep",
            len(asins),
            shard_index if shard_index is not None else "-",
            shard_total if shard_total is not None else "-",
            asins[0],
            asins[-1],
        )
    else:
        _LAST_BATCH_CURSOR = None
        log.info(
            "endpoint batch loaded size=0 shard=%s/%s mode=rolling_sweep",
            shard_index if shard_index is not None else "-",
            shard_total if shard_total is not None else "-",
        )
    return asins


def _load_profit_contexts(asins: List[str]) -> Dict[str, Dict[str, Any]]:
    if not asins:
        return {}

    rows = fetchall(
        """
        SELECT
            a.asin,
            a.title,
            a.buy_price_gbp AS asin_buy_price_gbp,
            a.bought_past_month_min,
            k.avg90_gbp,
            k.buy_box_current_gbp,
            k.buy_box_avg7_gbp,
            k.buy_box_avg30_gbp,
            k.buy_box_avg90_gbp,
            k.keepa_spm,
            k.raw AS keepa_raw,
            f.referral_fee_gbp,
            f.fba_fee_gbp,
            f.total_fees_gbp,
            f.raw AS fee_raw
        FROM asin_state a
        LEFT JOIN keepa_cache k ON k.asin = a.asin
        LEFT JOIN spapi_fees_latest f ON f.asin = a.asin
        WHERE a.asin = ANY(%s)
        """,
        (asins,),
    )
    return {r["asin"]: r for r in rows}


def _load_old_endpoint_rows(asins: List[str]) -> Dict[str, List[Tuple[int, Optional[float], Optional[float], str]]]:
    out: Dict[str, List[Tuple[int, Optional[float], Optional[float], str]]] = defaultdict(list)
    if not asins:
        return out

    rows = fetchall(
        """
        SELECT asin, min_quantity, price_inc_vat_gbp, price_ex_vat_gbp, savings
        FROM amazon_endpoint_prices_latest
        WHERE asin = ANY(%s)
        ORDER BY asin ASC, min_quantity ASC
        """,
        (asins,),
    )

    for r in rows:
        out[r["asin"]].append(
            (
                int(r["min_quantity"]),
                float(r["price_inc_vat_gbp"]) if r["price_inc_vat_gbp"] is not None else None,
                float(r["price_ex_vat_gbp"]) if r["price_ex_vat_gbp"] is not None else None,
                r["savings"] or "",
            )
        )

    return out


def _split_fee_parts(ctx: Dict[str, Any], sale_price_gbp: float) -> Tuple[Optional[float], Optional[float], Optional[float]]:
    referral_fee = ctx.get("referral_fee_gbp")
    fba_fee = ctx.get("fba_fee_gbp")
    total_fees = ctx.get("total_fees_gbp")

    try:
        referral_fee = round(float(referral_fee), 2) if referral_fee is not None else None
    except Exception:
        referral_fee = None

    try:
        fba_fee = round(float(fba_fee), 2) if fba_fee is not None else None
    except Exception:
        fba_fee = None

    try:
        total_fees = round(float(total_fees), 2) if total_fees is not None else None
    except Exception:
        total_fees = None

    if referral_fee is None and total_fees is not None and fba_fee is not None:
        referral_fee = round(max(total_fees - fba_fee, 0.0), 2)

    if fba_fee is None and total_fees is not None and referral_fee is not None:
        fba_fee = round(max(total_fees - referral_fee, 0.0), 2)

    if referral_fee is None or fba_fee is None:
        return None, None, total_fees

    return referral_fee, fba_fee, total_fees


def _rough_profitable(unit_buy_gbp: float, sale_price_gbp: float, referral_fee_gbp: float, fba_fee_gbp: float) -> Tuple[bool, float, float]:
    p_v, r_v, _, _ = calc_profit_roi_vat_logic(
        buy_price_incl_vat=unit_buy_gbp,
        sale_price=sale_price_gbp,
        fba_fee=fba_fee_gbp,
        referral_fee=referral_fee_gbp,
        shipping_incl_vat=0.0,
        vat_registered=True,
        closing_fee=0.0,
    )
    min_roi = min_roi_vat_pct_for_buy(unit_buy_gbp)
    ok = (p_v >= 1.0) and (r_v >= min_roi)
    return ok, p_v, r_v


def _rough_profit_screen_from_ctx(ctx: Optional[Dict[str, Any]], rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not ctx:
        return {
            "base_profitable": False,
            "qty_profitable": False,
            "profitable_qtys": [],
            "reason": "missing_context",
        }

    ref_price = resolve_reference_sale_price(ctx)
    try:
        ref_price = round(float(ref_price), 2) if ref_price is not None else None
    except Exception:
        ref_price = None

    if ref_price is None or ref_price <= 0:
        return {
            "base_profitable": False,
            "qty_profitable": False,
            "profitable_qtys": [],
            "reason": "missing_reference_price",
        }

    referral_fee, fba_fee, total_fees = _split_fee_parts(ctx, ref_price)
    if referral_fee is None or fba_fee is None:
        return {
            "base_profitable": False,
            "qty_profitable": False,
            "profitable_qtys": [],
            "reason": "missing_or_invalid_fees",
        }

    base_profitable = False
    profitable_qtys: List[int] = []

    for row in rows or []:
        qty = int(row.get("min_quantity") or 1)
        tier_price = row.get("price_inc_vat")
        if tier_price is None:
            continue

        try:
            tier_price = round(float(tier_price), 2)
        except Exception:
            continue

        ok, _, _ = _rough_profitable(
            unit_buy_gbp=tier_price,
            sale_price_gbp=ref_price,
            referral_fee_gbp=referral_fee,
            fba_fee_gbp=fba_fee,
        )

        if qty <= 1:
            if ok:
                base_profitable = True
        else:
            if ok:
                profitable_qtys.append(qty)

    profitable_qtys = sorted(set(profitable_qtys))

    return {
        "base_profitable": base_profitable,
        "qty_profitable": bool(profitable_qtys),
        "profitable_qtys": profitable_qtys,
        "reason": "ok",
        "reference_price_gbp": ref_price,
        "referral_fee_gbp": referral_fee,
        "fba_fee_gbp": fba_fee,
        "total_fees_gbp": total_fees,
    }


def _batch_payload_for_asins(asins: List[str]) -> List[str]:
    return [f"/marketplaces/{MARKETPLACE_ID}/products/{asin}" for asin in asins]


def _parse_batch_entity(entity: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], bool, List[str]]:
    asin = entity.get("asin")
    buying_options = entity.get("buyingOptions") or []
    include_sns = bool(getattr(SETTINGS, "amazon_endpoint_include_sns_rows", False))

    rows: List[Dict[str, Any]] = []
    option_summaries: List[str] = []
    needs_qty_fetch = False

    for idx, option in enumerate(buying_options):
        option = option or {}
        option_type = _detect_option_type(option)
        price_inc = _extract_price_to_pay_inc(option)
        price_exc = _extract_tax_excl(option)

        qda = option.get("quantityDiscountsAvailability") or {}
        qpt = option.get("quantityPricingTable") or {}
        has_real_qty = _option_has_real_qty_discount(option)

        option_summaries.append(
            f"{idx}:{option_type}:inc={price_inc}:exc={price_exc}:"
            f"real_qty={has_real_qty}:"
            f"qda_type={qda.get('type')}:"
            f"qda_entity={bool(qda.get('entity'))}:"
            f"qpt_type={qpt.get('type')}:"
            f"qpt_entity={bool(qpt.get('entity'))}:"
            f"qpt_tiers={len(((qpt.get('entity') or {}).get('pricingTiers') or []))}"
        )

        if has_real_qty:
            needs_qty_fetch = True

        if option_type == "SNS" and not include_sns:
            continue

        if price_inc is None:
            continue

        if option_type not in ("B2B_NEW", "B2B_RD"):
            rows.append(
                {
                    "asin": asin,
                    "min_quantity": 1,
                    "price_inc_vat": price_inc,
                    "price_ex_vat": price_exc,
                    "savings": _extract_savings_text_from_option(option),
                    "option_type": option_type,
                    "raw": {
                        "source": "batch_buying_option_base",
                        "option_type": option_type,
                        "option_index": idx,
                        "quantity_discount_available": has_real_qty,
                        "quantity_discount_type": (qda.get("type") or ""),
                        "quantity_discount_resource_url": ((qda.get("resource") or {}).get("url") or ""),
                        "option": option,
                    },
                }
            )

    return _dedup_rows(rows), needs_qty_fetch, option_summaries


def _fetch_batch_chunk(
    session: requests.Session,
    asins: List[str],
) -> Tuple[List[Dict[str, Any]], Counter[str], List[str]]:
    timeout = int(getattr(SETTINGS, "amazon_endpoint_timeout_sec", 10) or 10)
    status_counts: Counter[str] = Counter()
    error_samples: List[str] = []
    results: List[Dict[str, Any]] = []

    headers = {
        "accept": BATCH_ACCEPT,
        "content-type": 'application/vnd.com.amazon.api+json; type="batch.request/v1"',
    }
    payload = _batch_payload_for_asins(asins)

    try:
        resp = session.post(BATCH_URL, headers=headers, data=json.dumps(payload), timeout=timeout)
    except Exception as e:
        for asin in asins:
            status_counts["error"] += 1
            results.append({"asin": asin, "status": "error", "error": str(e), "rows": []})
        error_samples.append(f"batch_request:error:{_safe_text(str(e), 160)}")
        return results, status_counts, error_samples

    if resp.status_code != 200:
        body = _safe_text(resp.text, 500)
        for asin in asins:
            status_counts[str(resp.status_code)] += 1
            results.append({"asin": asin, "status": resp.status_code, "error": body, "rows": []})
        error_samples.append(f"batch_request:{resp.status_code}:{body[:120]}")
        _record_json_response(
            asin=",".join(asins[:5]),
            url=BATCH_URL,
            status=resp.status_code,
            response_text=resp.text,
            error=body,
            stage="batch",
        )
        return results, status_counts, error_samples

    try:
        payload_json = resp.json()
    except Exception as e:
        for asin in asins:
            status_counts["error"] += 1
            results.append({"asin": asin, "status": "error", "error": f"invalid_json:{e}", "rows": []})
        error_samples.append(f"batch_json:error:{_safe_text(str(e), 160)}")
        _record_json_response(
            asin=",".join(asins[:5]),
            url=BATCH_URL,
            status="error",
            response_text=resp.text,
            error=f"invalid_json:{e}",
            stage="batch",
        )
        return results, status_counts, error_samples

    _record_json_response(
        asin=",".join(asins[:5]),
        url=BATCH_URL,
        status=200,
        response_json=payload_json,
        stage="batch",
    )

    entities = payload_json.get("entities") or []
    by_asin: Dict[str, Dict[str, Any]] = {}
    for item in entities:
        entity = item.get("entity") or {}
        asin = entity.get("asin")
        if asin:
            by_asin[asin] = entity

    for asin in asins:
        entity = by_asin.get(asin)
        if not entity:
            status_counts["404"] += 1
            results.append({"asin": asin, "status": 404, "error": "missing_in_batch_entities", "rows": []})
            continue

        rows, needs_qty_fetch, option_summaries = _parse_batch_entity(entity)
        status_counts["200"] += 1
        results.append(
            {
                "asin": asin,
                "status": 200,
                "rows": rows,
                "needs_qty_fetch": needs_qty_fetch,
                "option_summaries": option_summaries,
                "raw": entity,
            }
        )

    return results, status_counts, error_samples


def _fetch_qty_table_payload(session: requests.Session, asin: str) -> Optional[Dict[str, Any]]:
    timeout = int(getattr(SETTINGS, "amazon_endpoint_timeout_sec", 10) or 10)
    url = SINGLE_URL.format(asin=asin)

    headers = {
        "accept": SINGLE_ACCEPT,
        "accept-encoding": "gzip, deflate, br, zstd",
        "accept-language": "en-GB",
        "cookie": _get_endpoint_cookie_string(),
        "origin": "https://www.amazon.co.uk",
        "referer": "https://www.amazon.co.uk/",
        "user-agent": _get_endpoint_user_agent(),
        "x-amzn-encrypted-slate-token": _get_endpoint_slate_token(),
        "x-api-csrf-token": _get_endpoint_csrf_token(),
        "x-cc-currency-of-preference": "GBP",
    }

    try:
        log.info("endpoint qty request asin=%s url=%s", asin, url)
        resp = session.get(url, headers=headers, timeout=timeout)
        log.info("endpoint qty response asin=%s status=%s", asin, resp.status_code)

        if resp.status_code != 200:
            _record_json_response(
                asin=asin,
                url=url,
                status=resp.status_code,
                response_text=resp.text,
                error=_safe_text(resp.text, 500),
                stage="qty_table",
            )
            log.warning(
                "endpoint qty non200 asin=%s status=%s body=%s",
                asin,
                resp.status_code,
                _safe_text(resp.text, 250),
            )
            return None

        payload = resp.json()
        log.info("endpoint qty json asin=%s top_keys=%s", asin, list(payload.keys())[:20])

        _record_json_response(
            asin=asin,
            url=url,
            status=200,
            response_json=payload,
            stage="qty_table",
        )
        return payload
    except Exception as e:
        _record_json_response(
            asin=asin,
            url=url,
            status="error",
            error=str(e),
            stage="qty_table",
        )
        log.warning("endpoint qty fetch exception asin=%s err=%s", asin, _safe_text(str(e), 250))
        return None


def _find_buying_options_nodes(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    nodes: List[Dict[str, Any]] = []

    def walk(obj: Any) -> None:
        if isinstance(obj, dict):
            bo = obj.get("buyingOptions")
            if isinstance(bo, list):
                for item in bo:
                    if isinstance(item, dict):
                        nodes.append(item)
            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(payload)
    return nodes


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


def _extract_tier_inc_price(tier: Dict[str, Any]) -> Optional[float]:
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


def _extract_tier_exc_price(tier: Dict[str, Any]) -> Optional[float]:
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


def _tier_program_allows_save(tier: Dict[str, Any]) -> bool:
    program = str(
        tier.get("program")
        or tier.get("pricingProgram")
        or tier.get("offerProgram")
        or ""
    ).strip()
    if program in ("", "BUSINESS_QUANTITY_PRICING"):
        return True

    upper = program.upper()
    if "BUSINESS" in upper and "QUANTITY" in upper:
        return True
    return False


def _rows_from_tier_list(
    asin: str,
    option: Dict[str, Any],
    option_type: str,
    option_index: int,
    tier_list_index: int,
    tiers: List[Dict[str, Any]],
    source: str,
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []

    for tier in tiers:
        if not isinstance(tier, dict):
            continue

        min_qty = _extract_min_quantity_from_tier(tier)
        if min_qty <= 1:
            continue

        if not _tier_program_allows_save(tier):
            log.info(
                "endpoint qty tier skipped program asin=%s option_index=%s min_qty=%s program=%s source=%s",
                asin,
                option_index,
                min_qty,
                tier.get("program") or tier.get("pricingProgram") or tier.get("offerProgram"),
                source,
            )
            continue

        price_inc = _extract_tier_inc_price(tier)
        price_exc = _extract_tier_exc_price(tier)

        if price_inc is None:
            log.info(
                "endpoint qty tier skipped no_price asin=%s option_index=%s min_qty=%s tier_keys=%s source=%s",
                asin,
                option_index,
                min_qty,
                list(tier.keys())[:20],
                source,
            )
            continue

        rows.append(
            {
                "asin": asin,
                "min_quantity": min_qty,
                "price_inc_vat": price_inc,
                "price_ex_vat": price_exc,
                "savings": _extract_savings_text_from_tier(tier),
                "option_type": option_type,
                "raw": {
                    "source": source,
                    "option_type": option_type,
                    "option_index": option_index,
                    "tier_list_index": tier_list_index,
                    "tier": tier,
                    "option": option,
                },
            }
        )

    return rows


def _collect_tier_rows_from_payload(
    session: requests.Session,
    asin: str,
    payload: Dict[str, Any],
) -> List[Dict[str, Any]]:
    buying_options = _find_buying_options_nodes(payload)
    rows: List[Dict[str, Any]] = []

    log.info(
        "endpoint qty payload inspect asin=%s buying_options=%s top_keys=%s",
        asin,
        len(buying_options),
        list(payload.keys())[:20] if isinstance(payload, dict) else [],
    )

    for idx, option in enumerate(buying_options):
        option = option or {}
        option_type = _detect_option_type(option)
        tier_lists = _candidate_tier_lists_from_option(option)

        qpt = option.get("quantityPricingTable") or {}
        qpt_entity = qpt.get("entity") or {}
        qpt_resource = (qpt.get("resource") or {}).get("url") or ""

        log.info(
            "endpoint qty qpt shape asin=%s option_index=%s option_type=%s qpt_keys=%s qpt_entity_keys=%s qpt_resource=%s pricing_tiers_type=%s pricing_tiers_len=%s",
            asin,
            idx,
            option_type,
            list(qpt.keys())[:20] if isinstance(qpt, dict) else [],
            list(qpt_entity.keys())[:20] if isinstance(qpt_entity, dict) else [],
            qpt_resource,
            type(qpt_entity.get("pricingTiers")).__name__ if isinstance(qpt_entity, dict) else "n/a",
            len(qpt_entity.get("pricingTiers") or []) if isinstance(qpt_entity.get("pricingTiers"), list) else -1,
        )

        log.info(
            "endpoint qty option inspect asin=%s option_index=%s option_type=%s tier_lists=%s option_keys=%s",
            asin,
            idx,
            option_type,
            len(tier_lists),
            list(option.keys())[:20] if isinstance(option, dict) else [],
        )

        if tier_lists:
            for tier_list_index, tiers in enumerate(tier_lists):
                log.info(
                    "endpoint qty tierlist inspect asin=%s option_index=%s tier_list_index=%s tiers_count=%s source=inline",
                    asin,
                    idx,
                    tier_list_index,
                    len(tiers),
                )
                rows.extend(
                    _rows_from_tier_list(
                        asin=asin,
                        option=option,
                        option_type=option_type,
                        option_index=idx,
                        tier_list_index=tier_list_index,
                        tiers=tiers,
                        source="quantity_pricing_table_inline",
                    )
                )
            continue

        if qpt_resource:
            log.info(
                "endpoint qty resource skipped asin=%s option_index=%s option_type=%s reason=no_inline_tiers resource_url=%s",
                asin,
                idx,
                option_type,
                qpt_resource,
            )

    out = _dedup_rows(rows)
    log.info(
        "endpoint qty rows built asin=%s raw_rows=%s dedup_rows=%s qty_breaks=%s",
        asin,
        len(rows),
        len(out),
        [(r.get("min_quantity"), r.get("price_inc_vat"), r.get("option_type")) for r in out],
    )
    return out


def _fetch_one_qty(
    session: requests.Session,
    asin: str,
) -> Dict[str, Any]:
    payload = _fetch_qty_table_payload(session, asin)
    if not payload:
        log.warning("endpoint qty fetch failed asin=%s payload_missing=true", asin)
        return {"asin": asin, "status": "error", "rows": []}

    rows = _collect_tier_rows_from_payload(session, asin, payload)
    _record_qty_only_json(asin=asin, rows=rows, payload=payload)
    log.info("endpoint qty fetch result asin=%s rows=%s", asin, len(rows))
    return {"asin": asin, "status": 200, "rows": rows, "raw": payload}


def _execute_batch(
    asins: List[str],
    session: requests.Session,
    threads: int,
    old_endpoint_rows: Optional[Dict[str, List[Tuple[int, Optional[float], Optional[float], str]]]] = None,
) -> Tuple[List[Dict[str, Any]], Counter[str], List[str]]:
    processed = 0
    status_counts: Counter[str] = Counter()
    error_samples: List[str] = []
    results_by_asin: Dict[str, Dict[str, Any]] = {}

    started = time.time()

    batch_chunks = _chunks(asins, 30)
    batch_workers = max(int(getattr(SETTINGS, "amazon_endpoint_batch_workers", 4) or 4), 1)

    with concurrent.futures.ThreadPoolExecutor(max_workers=batch_workers) as executor:
        future_to_chunk = {
            executor.submit(_fetch_batch_chunk, session, chunk): chunk
            for chunk in batch_chunks
        }

        for future in concurrent.futures.as_completed(future_to_chunk):
            try:
                chunk_results, chunk_status_counts, chunk_error_samples = future.result()
            except Exception as e:
                chunk = future_to_chunk[future]
                chunk_results = [{"asin": asin, "status": "error", "error": str(e), "rows": []} for asin in chunk]
                chunk_status_counts = Counter({"error": len(chunk)})
                chunk_error_samples = [f"batch_future:error:{_safe_text(str(e), 160)}"]

            status_counts.update(chunk_status_counts)
            error_samples.extend(chunk_error_samples[: max(0, 10 - len(error_samples))])

            for res in chunk_results:
                results_by_asin[res["asin"]] = res
                processed += 1

            if processed % 120 == 0 or processed == len(asins):
                elapsed = round(time.time() - started, 2)
                log.info(
                    "endpoint batch phase processed=%s/%s elapsed=%ss statuses=%s batch_workers=%s",
                    processed,
                    len(asins),
                    elapsed,
                    dict(status_counts),
                    batch_workers,
                )

    qty_asins = [
        asin
        for asin, res in results_by_asin.items()
        if res.get("status") == 200 and res.get("needs_qty_fetch")
    ]

    qty_results_by_asin: Dict[str, Dict[str, Any]] = {}
    if qty_asins:
        with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as executor:
            futures = [executor.submit(_fetch_one_qty, session, asin) for asin in qty_asins]
            qty_processed = 0
            for future in concurrent.futures.as_completed(futures):
                qres = future.result()
                qty_results_by_asin[qres["asin"]] = qres
                qty_processed += 1
                if qty_processed % 25 == 0 or qty_processed == len(qty_asins):
                    elapsed = round(time.time() - started, 2)
                    log.info(
                        "endpoint qty phase processed=%s/%s elapsed=%ss",
                        qty_processed,
                        len(qty_asins),
                        elapsed,
                    )

    final_results: List[Dict[str, Any]] = []
    for asin in asins:
        res = results_by_asin.get(asin) or {"asin": asin, "status": "error", "rows": [], "error": "missing_result"}
        if res.get("status") == 200:
            base_rows = list(res.get("rows") or [])
            qty_rows = list((qty_results_by_asin.get(asin) or {}).get("rows") or [])

            existing_keys = {int(r["min_quantity"]) for r in base_rows}
            for qrow in qty_rows:
                key = int(qrow["min_quantity"])
                if key in existing_keys:
                    continue
                base_rows.append(qrow)
                existing_keys.add(key)

            merged_rows = _dedup_rows(base_rows)
            old_rows_sig = (old_endpoint_rows or {}).get(asin, [])
            new_sig = _sig_from_rows(merged_rows)
            base_drop, qty_drop = _detect_price_drop(old_rows_sig, merged_rows)

            qty_only = [r for r in merged_rows if int(r.get("min_quantity") or 1) > 1]

            log.info(
                "endpoint parse asin=%s batch_rows=%s qty_rows=%s qty_breaks=%s needs_qty_fetch=%s changed=%s base_drop=%s qty_drop=%s summaries=%s returning_rows=%s",
                asin,
                len(res.get("rows") or []),
                len(qty_rows),
                [(r.get("min_quantity"), r.get("price_inc_vat"), r.get("option_type")) for r in qty_only],
                bool(res.get("needs_qty_fetch")),
                old_rows_sig != new_sig,
                base_drop,
                qty_drop,
                " || ".join(res.get("option_summaries") or []),
                len(merged_rows),
            )

            final_results.append(
                {
                    "asin": asin,
                    "status": 200,
                    "rows": merged_rows,
                    "raw": {
                        "batch": res.get("raw"),
                        "qty": (qty_results_by_asin.get(asin) or {}).get("raw"),
                    },
                }
            )
        else:
            if len(error_samples) < 10:
                error_samples.append(
                    f"{asin}:{res.get('status')}:{_safe_text(res.get('error'), 120)}"
                )
            final_results.append(
                {
                    "asin": asin,
                    "status": res.get("status"),
                    "error": res.get("error"),
                    "rows": [],
                }
            )

    return final_results, status_counts, error_samples[:10]


def _process_results(
    results: List[Dict[str, Any]],
    old_endpoint_rows: Dict[str, List[Tuple[int, Optional[float], Optional[float], str]]],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], Dict[str, int]]:
    saves: List[Dict[str, Any]] = []
    queue_payloads: List[Dict[str, Any]] = []
    stats = {
        "status_200": 0,
        "status_non200": 0,
        "changed": 0,
        "unchanged": 0,
        "queued": 0,
    }

    staged: List[Dict[str, Any]] = []
    candidate_asins: List[str] = []

    for res in results:
        asin = res["asin"]
        status = res.get("status")
        rows = res.get("rows") or []
        old_rows = old_endpoint_rows.get(asin, [])

        if status == 200:
            stats["status_200"] += 1
        else:
            stats["status_non200"] += 1

        changed = False
        base_drop = False
        qty_drop = False
        has_qty_rows = any(int(r.get("min_quantity") or 1) > 1 for r in rows)

        if status == 200:
            new_sig = _sig_from_rows(rows)
            changed = old_rows != new_sig
            base_drop, qty_drop = _detect_price_drop(old_rows, rows)

            if changed:
                stats["changed"] += 1
            else:
                stats["unchanged"] += 1

            if changed or base_drop or qty_drop or has_qty_rows:
                candidate_asins.append(asin)

        staged.append(
            {
                "asin": asin,
                "status": status,
                "error": res.get("error"),
                "rows": rows,
                "old_rows": old_rows,
                "changed": changed,
                "base_drop": base_drop,
                "qty_drop": qty_drop,
                "has_qty_rows": has_qty_rows,
            }
        )

    profit_contexts = _load_profit_contexts(sorted(set(candidate_asins)))

    for item in staged:
        screen = {
            "base_profitable": False,
            "qty_profitable": False,
            "profitable_qtys": [],
            "reason": "not_run",
        }

        if item["status"] == 200 and item["asin"] in profit_contexts:
            screen = _rough_profit_screen_from_ctx(profit_contexts.get(item["asin"]), item["rows"])

            base_should_queue = bool(item["base_drop"] and screen.get("base_profitable"))
            qty_should_queue = bool(item["qty_drop"] and screen.get("qty_profitable"))

            if base_should_queue or qty_should_queue:
                payload = {
                    "source": "amazon_endpoint",
                    "reason": "rough_profitable_price_check",
                    "base_price_drop": bool(item["base_drop"]),
                    "qty_price_drop": bool(item["qty_drop"]),
                    "base_profitable": bool(screen.get("base_profitable")),
                    "qty_profitable": bool(screen.get("qty_profitable")),
                    "profitable_qtys": list(screen.get("profitable_qtys") or []),
                }
                queue_payloads.append({"asin": item["asin"], "payload": payload})
                stats["queued"] += 1

        item["screen"] = screen
        saves.append(item)

    return saves, queue_payloads, stats


def _bulk_save_results(saves: List[Dict[str, Any]]) -> None:
    if not saves:
        return

    update_state_rows = [
        (str(s["status"]), s.get("error"), s["asin"])
        for s in saves
    ]

    changed_saves = [s for s in saves if s["status"] == 200 and s["changed"]]
    changed_asins = [s["asin"] for s in changed_saves]

    insert_rows = []
    buy_price_updates = []

    for s in changed_saves:
        asin = s["asin"]
        rows = s.get("rows") or []

        base_row = next(
            (r for r in rows if int(r.get("min_quantity") or 1) == 1 and str(r.get("option_type") or "") == "NEW"),
            None,
        )
        if base_row is None:
            base_row = next(
                (r for r in rows if int(r.get("min_quantity") or 1) == 1 and str(r.get("option_type") or "") not in ("B2B_NEW", "B2B_RD")),
                None,
            )

        if base_row and base_row.get("price_inc_vat") is not None:
            buy_price_updates.append((base_row.get("price_inc_vat"), asin))

        for row in rows:
            insert_rows.append(
                (
                    asin,
                    int(row["min_quantity"]),
                    row["price_inc_vat"],
                    row["price_ex_vat"],
                    row["savings"],
                    json.dumps(row.get("raw") or {}, ensure_ascii=False),
                )
            )

    with get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                UPDATE asin_state AS a
                SET last_price_check_at = NOW(),
                    last_price_status = v.status,
                    last_price_error = v.error
                FROM (VALUES %s) AS v(status, error, asin)
                WHERE a.asin = v.asin
                """,
                update_state_rows,
                page_size=1000,
            )

            if changed_asins:
                cur.execute(
                    "DELETE FROM amazon_endpoint_prices_latest WHERE asin = ANY(%s)",
                    (changed_asins,),
                )

            if insert_rows:
                execute_values(
                    cur,
                    """
                    INSERT INTO amazon_endpoint_prices_latest
                      (asin, min_quantity, price_inc_vat_gbp, price_ex_vat_gbp, savings, raw, fetched_at)
                    VALUES %s
                    """,
                    insert_rows,
                    template="(%s, %s, %s, %s, %s, %s::jsonb, NOW())",
                    page_size=1000,
                )

            if buy_price_updates:
                execute_values(
                    cur,
                    """
                    UPDATE asin_state AS a
                    SET buy_price_gbp = v.buy_price
                    FROM (VALUES %s) AS v(buy_price, asin)
                    WHERE a.asin = v.asin
                    """,
                    buy_price_updates,
                    page_size=1000,
                )

    for s in saves:
        if s["status"] != 200:
            log.warning(
                "endpoint save non200 asin=%s status=%s error=%s",
                s["asin"],
                s["status"],
                _safe_text(s.get("error"), 250),
            )
            continue

        option_types = ",".join(
            sorted({str((r.get("option_type") or "")) for r in (s.get("rows") or []) if r.get("option_type")})
        )

        screen = s["screen"]
        if s["changed"] or s["base_drop"] or s["qty_drop"] or screen.get("base_profitable") or screen.get("qty_profitable"):
            log.info(
                "endpoint save 200 asin=%s rows=%s old_rows=%s changed=%s base_drop=%s qty_drop=%s option_types=%s base_profitable=%s qty_profitable=%s profitable_qtys=%s reason=%s",
                s["asin"],
                len(s.get("rows") or []),
                len(s.get("old_rows") or []),
                s["changed"],
                s["base_drop"],
                s["qty_drop"],
                option_types,
                screen.get("base_profitable"),
                screen.get("qty_profitable"),
                ",".join(str(x) for x in (screen.get("profitable_qtys") or [])),
                screen.get("reason"),
            )


def _enqueue_queue_payloads(queue_payloads: List[Dict[str, Any]]) -> None:
    for item in queue_payloads:
        asin = item["asin"]
        payload = item["payload"]
        enqueue(
            "spapi_offers_scan",
            asin,
            priority=35,
            payload=payload,
            dedupe_open=True,
        )
        log.info(
            "endpoint queued spapi asin=%s payload=%s",
            asin,
            json.dumps(payload, ensure_ascii=False),
        )


def run_once() -> int:
    batch_size = int(getattr(SETTINGS, "amazon_endpoint_batch_size", 500) or 500)
    threads = int(getattr(SETTINGS, "amazon_endpoint_threads", 40) or 40)

    asins = _load_batch(batch_size)
    if not asins:
        return 0

    csrf_token = _get_endpoint_csrf_token()
    cookie_string = _get_endpoint_cookie_string()
    slate_token = _get_endpoint_slate_token()

    if not csrf_token or not cookie_string or not slate_token:
        seed_asin = asins[0]
        log.warning(
            "endpoint startup auth missing csrf_present=%s cookie_present=%s slate_present=%s seed_asin=%s attempting_refresh=true",
            bool(csrf_token),
            bool(cookie_string),
            bool(slate_token),
            seed_asin,
        )
        _refresh_endpoint_auth_package(seed_asin)

    preload_started = time.time()
    old_endpoint_rows = _load_old_endpoint_rows(asins)
    log.info(
        "endpoint preload complete asins=%s old_price_sets=%s elapsed=%ss",
        len(asins),
        len(old_endpoint_rows),
        round(time.time() - preload_started, 2),
    )

    session = _build_session()
    started = time.time()

    results, status_counts, error_samples = _execute_batch(
        asins,
        session,
        threads,
        old_endpoint_rows=old_endpoint_rows,
    )

    if _looks_like_expired_endpoint_auth(status_counts, len(results)):
        seed_asin = next((r.get("asin") for r in results if r.get("asin")), None) or asins[0]
        log.warning(
            "endpoint batch looks expired statuses=%s seed_asin=%s retrying_with_fresh_auth=true",
            dict(status_counts),
            seed_asin,
        )
        try:
            _refresh_endpoint_auth_package(seed_asin)
            session = _build_session()
            results, status_counts, error_samples = _execute_batch(
                asins,
                session,
                threads,
                old_endpoint_rows=old_endpoint_rows,
            )
        except Exception as e:
            log.exception("endpoint auth refresh failed seed_asin=%s err=%s", seed_asin, e)

    process_started = time.time()
    saves, queue_payloads, stats = _process_results(results, old_endpoint_rows)
    log.info(
        "endpoint process stage complete processed=%s changed=%s unchanged=%s queued=%s elapsed=%ss",
        len(saves),
        stats["changed"],
        stats["unchanged"],
        stats["queued"],
        round(time.time() - process_started, 2),
    )

    save_started = time.time()
    _bulk_save_results(saves)
    log.info(
        "endpoint bulk save complete processed=%s elapsed=%ss",
        len(saves),
        round(time.time() - save_started, 2),
    )

    enqueue_started = time.time()
    _enqueue_queue_payloads(queue_payloads)
    log.info(
        "endpoint enqueue complete queued=%s elapsed=%ss",
        len(queue_payloads),
        round(time.time() - enqueue_started, 2),
    )

    elapsed = round(time.time() - started, 2)
    log.info(
        "endpoint batch complete processed=%s elapsed=%ss statuses=%s changed=%s unchanged=%s queued=%s error_samples=%s",
        len(results),
        elapsed,
        dict(status_counts),
        stats["changed"],
        stats["unchanged"],
        stats["queued"],
        error_samples,
    )

    return len(results)


def main() -> None:
    csrf_token = _get_endpoint_csrf_token()
    cookie_string = _get_endpoint_cookie_string()
    slate_token = _get_endpoint_slate_token()
    shard_index = _env_int("ENDPOINT_SHARD_INDEX")
    shard_total = _env_int("ENDPOINT_SHARD_TOTAL")
    batch_workers = int(getattr(SETTINGS, "amazon_endpoint_batch_workers", 4) or 4)

    log.info(
        "starting endpoint scanner batch_size=%s batch_workers=%s threads=%s sleep=%s shard=%s/%s csrf_present=%s csrf_masked=%s csrf_fp=%s slate_present=%s slate_masked=%s slate_fp=%s cookie_present=%s cookie_fp=%s cookie_len=%s include_sns=%s",
        getattr(SETTINGS, "amazon_endpoint_batch_size", 500),
        batch_workers,
        getattr(SETTINGS, "amazon_endpoint_threads", 40),
        getattr(SETTINGS, "amazon_endpoint_cycle_sleep_sec", 300),
        shard_index if shard_index is not None else "-",
        shard_total if shard_total is not None else "-",
        bool(csrf_token),
        _mask_token(csrf_token),
        _fingerprint(csrf_token),
        bool(slate_token),
        _mask_token(slate_token),
        _fingerprint(slate_token),
        bool(cookie_string),
        _fingerprint(cookie_string),
        len(cookie_string),
        bool(getattr(SETTINGS, "amazon_endpoint_include_sns_rows", False)),
    )

    while True:
        total = 0
        while True:
            processed = run_once()
            if processed == 0:
                break
            total += processed

        sleep_sec = int(getattr(SETTINGS, "amazon_endpoint_cycle_sleep_sec", 300) or 300)
        log.info("endpoint full pass complete processed=%s sleeping=%ss", total, sleep_sec)
        time.sleep(sleep_sec)


if __name__ == "__main__":
    main()