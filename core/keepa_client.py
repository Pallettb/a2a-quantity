
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, List, Optional, Tuple
import json
import math

import requests

from .settings import SETTINGS

try:
    import keepa
except Exception:
    keepa = None


# -----------------------------
# Domain helpers
# -----------------------------
def _domain_code(domain: str) -> str:
    d = (domain or "co.uk").strip().lower()
    mapping = {
        "com": "US", "us": "US", "co.uk": "GB", "uk": "GB", "gb": "GB",
        "de": "DE", "fr": "FR", "jp": "JP", "ca": "CA", "cn": "CN",
        "it": "IT", "es": "ES", "in": "IN", "mx": "MX", "br": "BR",
    }
    return mapping.get(d, "GB")


def _graph_domain_code(domain: str) -> int:
    d = (domain or "co.uk").strip().lower()
    mapping = {
        "com": 1, "us": 1, "co.uk": 2, "uk": 2, "gb": 2, "de": 3, "fr": 4,
        "jp": 5, "ca": 6, "cn": 7, "it": 8, "es": 9, "in": 10, "mx": 11, "br": 12,
    }
    return mapping.get(d, 2)


def _amazon_host(domain: str) -> str:
    d = (domain or "co.uk").strip().lower()
    mapping = {
        "com": "www.amazon.com", "us": "www.amazon.com", "co.uk": "www.amazon.co.uk",
        "uk": "www.amazon.co.uk", "gb": "www.amazon.co.uk", "de": "www.amazon.de",
        "fr": "www.amazon.fr", "jp": "www.amazon.co.jp", "ca": "www.amazon.ca",
        "it": "www.amazon.it", "es": "www.amazon.es", "in": "www.amazon.in",
        "mx": "www.amazon.com.mx", "br": "www.amazon.com.br",
    }
    return mapping.get(d, "www.amazon.co.uk")


def _amazon_product_url(asin: str, domain: str) -> str:
    return f"https://{_amazon_host(domain)}/dp/{asin}"


# -----------------------------
# Keepa image parsing (from Keepa imagesCSV)
# -----------------------------
def _keepa_image_url_from_product(p: dict, domain: str) -> Optional[str]:
    images_csv = p.get("imagesCSV")
    if not images_csv or not isinstance(images_csv, str):
        return None
    first = images_csv.split(",")[0].strip()
    if not first:
        return None
    if first.startswith(("http://", "https://")):
        return first
    first = first.lstrip("/")
    if first.startswith("images/"):
        return f"https://m.media-amazon.com/{first}"
    return f"https://m.media-amazon.com/images/I/{first}"


# -----------------------------
# Keepa graphimage URL (legacy fallback)
# -----------------------------
def _keepa_graph_image_api_url(asin: str, domain: str, key: str) -> Optional[str]:
    if not key:
        return None
    d = _graph_domain_code(domain)
    return (
        f"https://api.keepa.com/graphimage?key={key}&domain={d}&asin={asin}"
        f"&type=2&amazon=1&new=1&salesrank=1&bb=1&range=90&yzoom=1&width=500&height=200"
        f"&cBackground=282830&cFont=ffffff&cAmazon=FFA500&cNew=8888dd&cSales=3a883a&cBB=ff00b4"
    )


def _keepa_api_base_url() -> str:
    return getattr(SETTINGS, "keepa_base_url", None) or "https://api.keepa.com"


def _full_keepa_product_present(product: Any) -> bool:
    if not isinstance(product, dict):
        return False
    return (
        isinstance(product.get("csv"), list)
        and len(product.get("csv") or []) > 0
        and isinstance(product.get("stats"), dict)
    )


def _normalize_keepa_http_product(product: Any) -> Optional[dict]:
    if not isinstance(product, dict):
        return None
    out = dict(product)

    csv = out.get("csv")
    data = out.get("data")
    if not isinstance(csv, list) and isinstance(data, dict) and isinstance(data.get("csv"), list):
        out["csv"] = data.get("csv")

    current = out.get("current")
    if not isinstance(current, list) and isinstance(data, dict) and isinstance(data.get("current"), list):
        out["current"] = data.get("current")

    stats = out.get("stats")
    if not isinstance(stats, dict) and isinstance(data, dict) and isinstance(data.get("stats"), dict):
        out["stats"] = data.get("stats")

    return out


def _fetch_keepa_products_http(asins: List[str], domain: str, timeout_s: int = 60) -> List[dict]:
    cleaned = [a.strip().upper() for a in asins if isinstance(a, str) and a.strip()]
    if not cleaned or not SETTINGS.keepa_key:
        return []

    params = {
        "key": SETTINGS.keepa_key,
        "domain": _graph_domain_code(domain),
        "asin": ",".join(cleaned),
        "history": 1,
        "buybox": 1,
        "stats": 365,
        "offers": 20,
        "rating": 1,
    }

    url = f"{_keepa_api_base_url().rstrip('/')}/product"
    r = requests.get(url, params=params, timeout=timeout_s)
    r.raise_for_status()
    payload = r.json() if r.content else {}
    products = payload.get("products") if isinstance(payload, dict) else None
    if not isinstance(products, list):
        return []

    out: List[dict] = []
    for item in products:
        norm = _normalize_keepa_http_product(item)
        if norm is not None:
            out.append(norm)
    return out


def _ensure_full_keepa_products(products: List[Any], asins: List[str], domain: str) -> List[dict]:
    cleaned_asins = [a.strip().upper() for a in asins if isinstance(a, str) and a.strip()]
    by_asin: Dict[str, dict] = {}
    missing: List[str] = []

    for item in products or []:
        norm = _normalize_keepa_http_product(item)
        if not isinstance(norm, dict):
            continue
        asin = norm.get("asin")
        if not isinstance(asin, str) or not asin.strip():
            continue
        asin = asin.strip().upper()
        norm["asin"] = asin
        by_asin[asin] = norm

    for asin in cleaned_asins:
        product = by_asin.get(asin)
        if not _full_keepa_product_present(product):
            missing.append(asin)

    hydration_error: Optional[Exception] = None
    if missing:
        try:
            hydrated = _fetch_keepa_products_http(missing, domain=domain)
            for item in hydrated:
                asin = item.get("asin")
                if isinstance(asin, str) and asin.strip():
                    asin_u = asin.strip().upper()
                    item["asin"] = asin_u
                    by_asin[asin_u] = item
        except Exception as e:
            hydration_error = e

    out: List[dict] = []
    still_missing: List[str] = []
    for asin in cleaned_asins:
        product = by_asin.get(asin)
        if _full_keepa_product_present(product):
            out.append(product)
        else:
            still_missing.append(asin)

    if still_missing and hydration_error is not None:
        raise RuntimeError(
            f"Keepa hydration failed for ASINs with missing csv: {','.join(still_missing)}"
        ) from hydration_error

    return out


KEEPA_EPOCH = datetime(2011, 1, 1, tzinfo=timezone.utc)
BUY_BOX_SHIPPING_INDEX = 18
PRICE_SCALE = 100.0


def get_keepa_client():
    if not SETTINGS.keepa_key:
        raise RuntimeError("KEEPA_KEY missing")
    if keepa is None:
        raise RuntimeError("keepa package not installed")
    return keepa.Keepa(SETTINGS.keepa_key)


def fetch_keepa_token_status(api_key: str, base_url: Optional[str] = None, timeout_s: int = 10, api=None, session: Optional[requests.Session] = None) -> Tuple[Optional[int], Optional[int]]:
    base = (base_url or getattr(SETTINGS, "keepa_base_url", None) or "https://api.keepa.com").rstrip("/")
    url = f"{base}/token"
    try:
        http = session or requests
        r = http.get(url, params={"key": api_key}, timeout=timeout_s)
        r.raise_for_status()
        data = r.json() if r.content else {}
        tokens_left = data.get("tokensLeft")
        refill_in = data.get("refillIn")
        tokens_left_out = int(tokens_left) if isinstance(tokens_left, (int, float)) else None
        refill_in_out = int(refill_in) if isinstance(refill_in, (int, float)) else None
        if tokens_left_out is None and api is not None:
            tokens_left_out = get_tokens_left(api)
        return tokens_left_out, refill_in_out
    except Exception:
        tokens_fallback = get_tokens_left(api) if api is not None else None
        return tokens_fallback, None


def get_tokens_left(api) -> Optional[int]:
    names_to_try = ["tokens_left", "tokensLeft", "tokens", "status", "last_status", "response"]
    for name in names_to_try:
        try:
            obj = getattr(api, name, None)
            if obj is None:
                continue
            val = obj() if callable(obj) else obj
            if isinstance(val, (int, float)):
                return int(val)
            if isinstance(val, dict):
                for k in ("tokensLeft", "tokens_left", "tokens", "remainingTokens"):
                    v = val.get(k)
                    if isinstance(v, (int, float)):
                        return int(v)
            for k in ("tokensLeft", "tokens_left", "tokens", "remainingTokens"):
                v = getattr(val, k, None)
                if isinstance(v, (int, float)):
                    return int(v)
        except Exception:
            continue
    return None


# -----------------------------
# Parsing helpers
# -----------------------------
def _to_int_or_none(v: Any) -> Optional[int]:
    try:
        if v is None or isinstance(v, bool):
            return None
        if isinstance(v, str):
            s = "".join(ch for ch in v if ch.isdigit())
            return int(s) if s else None
        if isinstance(v, (int, float)):
            return int(v)
    except Exception:
        pass
    return None


def _to_float_price_gbp_or_none(v: Any) -> Optional[float]:
    try:
        if isinstance(v, list):
            v = v[0] if v else None
        if isinstance(v, (int, float)) and v > 0:
            return round(float(v) / 100.0, 2)
    except Exception:
        pass
    return None


def _parse_keepa_stats(stats: dict) -> tuple[Optional[float], Optional[int]]:
    avg90 = None
    sales_rank = None
    avg90_arr = stats.get("avg90")
    if isinstance(avg90_arr, list) and len(avg90_arr) > 18:
        avg90 = _to_float_price_gbp_or_none(avg90_arr[18])
    current_arr = stats.get("current")
    if isinstance(current_arr, list) and len(current_arr) > 3:
        rank_raw = current_arr[3]
        if isinstance(rank_raw, list):
            rank_raw = rank_raw[0] if rank_raw else None
        rank = _to_int_or_none(rank_raw)
        sales_rank = rank if (rank is not None and rank > 0) else None
    return avg90, sales_rank


def _format_refill_eta_utc(refill_in_ms: Optional[int]) -> Optional[str]:
    if not isinstance(refill_in_ms, int) or refill_in_ms < 0:
        return None
    eta = datetime.now(timezone.utc) + timedelta(milliseconds=refill_in_ms)
    return eta.isoformat()


def _keepa_minutes_to_dt(m: Any) -> Optional[datetime]:
    try:
        return KEEPA_EPOCH + timedelta(minutes=int(m))
    except Exception:
        return None


def _parse_keepa_triplets(arr: Any) -> List[Tuple[datetime, float]]:
    if not isinstance(arr, list) or not arr:
        return []
    out: List[Tuple[datetime, float]] = []
    i = 0
    n = len(arr)
    while i + 1 < n:
        t = arr[i]
        p = arr[i + 1]
        dtv = _keepa_minutes_to_dt(t)
        if dtv is not None and isinstance(p, (int, float)) and p >= 0:
            out.append((dtv, round(float(p) / PRICE_SCALE, 2)))
        i += 3
    out.sort(key=lambda x: x[0])
    return out


def _time_weighted_average(points: List[Tuple[datetime, float]], days: int) -> Optional[float]:
    if not points:
        return None
    end = points[-1][0]
    start = end - timedelta(days=days)
    pts = [(dtv, price) for dtv, price in points if dtv <= end]
    if not pts:
        return None
    prev_price = None
    for dtv, price in pts:
        if dtv <= start:
            prev_price = price
        else:
            break
    if prev_price is None:
        for dtv, price in pts:
            if dtv >= start:
                prev_price = price
                break
    if prev_price is None:
        return None
    weighted_sum = 0.0
    current_time = start
    for dtv, price in pts:
        if dtv < start:
            continue
        if dtv > end:
            break
        duration = (dtv - current_time).total_seconds()
        if duration > 0:
            weighted_sum += prev_price * duration
            current_time = dtv
        prev_price = price
    tail_duration = (end - current_time).total_seconds()
    if tail_duration > 0:
        weighted_sum += prev_price * tail_duration
    total_duration = (end - start).total_seconds()
    if total_duration <= 0:
        return None
    return round(weighted_sum / total_duration, 2)


def _pct_time_near_current(points: List[Tuple[datetime, float]], days: int, current_price: float, tolerance: float = 0.05) -> Optional[float]:
    if not points:
        return None
    end = points[-1][0]
    start = end - timedelta(days=days)
    threshold = float(current_price) * (1.0 + float(tolerance))
    pts = [(dtv, price) for dtv, price in points if dtv <= end]
    if not pts:
        return None
    prev_price = None
    for dtv, price in pts:
        if dtv <= start:
            prev_price = price
        else:
            break
    if prev_price is None:
        for dtv, price in pts:
            if dtv >= start:
                prev_price = price
                break
    if prev_price is None:
        return None
    near_seconds = 0.0
    current_time = start
    for dtv, price in pts:
        if dtv < start:
            continue
        if dtv > end:
            break
        duration = (dtv - current_time).total_seconds()
        if duration > 0 and prev_price <= threshold:
            near_seconds += duration
        current_time = dtv
        prev_price = price
    tail_duration = (end - current_time).total_seconds()
    if tail_duration > 0 and prev_price <= threshold:
        near_seconds += tail_duration
    total_duration = (end - start).total_seconds()
    if total_duration <= 0:
        return None
    return round(near_seconds / total_duration, 4)


def _analyze_buy_box_history(product: dict, stats: dict) -> Dict[str, Any]:
    csv = product.get('csv') if isinstance(product.get('csv'), list) else []
    raw_bb = csv[BUY_BOX_SHIPPING_INDEX] if len(csv) > BUY_BOX_SHIPPING_INDEX else []
    points = _parse_keepa_triplets(raw_bb)

    current_buy_box_gbp = points[-1][1] if points else None

    avg7 = _time_weighted_average(points, 7)
    avg30 = _time_weighted_average(points, 30)
    avg90_hist = _time_weighted_average(points, 90)
    avg180 = _time_weighted_average(points, 180)
    avg365 = _time_weighted_average(points, 365)
    pct_near_current_30 = _pct_time_near_current(points, 30, current_buy_box_gbp, tolerance=0.05) if current_buy_box_gbp else None

    stats_avg90 = None
    stats_avg90_arr = stats.get('avg90') if isinstance(stats, dict) else None
    if isinstance(stats_avg90_arr, list) and len(stats_avg90_arr) > BUY_BOX_SHIPPING_INDEX:
        stats_avg90 = _to_float_price_gbp_or_none(stats_avg90_arr[BUY_BOX_SHIPPING_INDEX])

    current_arr = product.get('current')
    current_from_array = None
    if isinstance(current_arr, list) and len(current_arr) > BUY_BOX_SHIPPING_INDEX:
        current_from_array = _to_float_price_gbp_or_none(current_arr[BUY_BOX_SHIPPING_INDEX])

    return {
        'buy_box_current_gbp': current_buy_box_gbp,
        'buy_box_avg7_gbp': avg7,
        'buy_box_avg30_gbp': avg30,
        'buy_box_avg90_gbp': avg90_hist or stats_avg90,
        'buy_box_avg180_gbp': avg180,
        'buy_box_avg365_gbp': avg365,
        'buy_box_pct_time_near_current_30d': pct_near_current_30,
        'buy_box_points_count': len(points),
        'buy_box_history': raw_bb if isinstance(raw_bb, list) else [],
        'buy_box_history_last_seen_at': points[-1][0] if points else None,
    }


# -----------------------------
# Main fetch function
# -----------------------------
def fetch_keepa_metrics(asins: List[str], api=None, include_token_status: bool = True) -> Dict[str, Dict[str, Any]]:
    if api is None:
        api = get_keepa_client()
    cleaned_asins = []
    for a in asins:
        if not isinstance(a, str):
            continue
        a = a.strip().upper()
        if a:
            cleaned_asins.append(a)
    now = datetime.now(timezone.utc)
    out: Dict[str, Dict[str, Any]] = {}

    tokens_before = None
    refill_before_ms = None
    if include_token_status and SETTINGS.keepa_key:
        tokens_before, refill_before_ms = fetch_keepa_token_status(SETTINGS.keepa_key, api=api)

    query_error = None
    try:
        products = api.query(cleaned_asins, domain=_domain_code(SETTINGS.keepa_domain), history=True, buybox=True, stats=365)
    except TypeError:
        try:
            products = api.query(cleaned_asins, domain=_domain_code(SETTINGS.keepa_domain), history=True, buybox=True, stats=365)
        except Exception as e:
            products = []
            query_error = str(e)
    except Exception as e:
        products = []
        query_error = str(e)

    try:
        products = _ensure_full_keepa_products(products or [], cleaned_asins, SETTINGS.keepa_domain)
    except Exception as e:
        if not query_error:
            query_error = f"keepa_full_product_hydration_failed: {e}"

    tokens_after = None
    refill_after_ms = None
    if include_token_status and SETTINGS.keepa_key:
        tokens_after, refill_after_ms = fetch_keepa_token_status(SETTINGS.keepa_key, api=api)
    if tokens_after is None:
        tokens_after = get_tokens_left(api)

    for p in products or []:
        if not isinstance(p, dict):
            continue
        asin = p.get('asin')
        if not isinstance(asin, str) or not asin.strip():
            continue
        asin = asin.strip().upper()
        stats = p.get('stats') or {}
        if not isinstance(stats, dict):
            stats = {}
        avg90, sales_rank = _parse_keepa_stats(stats)
        bb = _analyze_buy_box_history(p, stats)
        monthly_sold = _to_int_or_none(p.get('monthlySold'))
        if monthly_sold is None:
            monthly_sold = _to_int_or_none(stats.get('monthlySold'))
        raw_title = p.get('title')
        title = raw_title.strip() if isinstance(raw_title, str) and raw_title.strip() else f"ASIN {asin}"
        image_url = _keepa_image_url_from_product(p, SETTINGS.keepa_domain)
        amazon_url = _amazon_product_url(asin, SETTINGS.keepa_domain)
        referral_fee_pct = _parse_referral_fee_pct(p)
        fba_fee_gbp = _parse_fba_fee_gbp(p)
        root_category = _parse_root_category(p)
        raw_product = _normalize_keepa_http_product(p) or {}
        out[asin] = {
            'title': title,
            'image_url': image_url,
            'amazon_url': amazon_url,
            'avg90_gbp': avg90,
            'referral_fee_pct': referral_fee_pct,
            'fba_fee_gbp': fba_fee_gbp,
            'root_category': root_category,
            'sales_rank': sales_rank,
            'keepa_spm': monthly_sold,
            'graph_image_url': _keepa_graph_image_api_url(asin, SETTINGS.keepa_domain, SETTINGS.keepa_key),
            'raw': raw_product,
            'fetched_at': now,
            'expires_at': now + timedelta(days=SETTINGS.keepa_cache_days),
            **bb,
        }
    for asin in cleaned_asins:
        if asin not in out:
            out[asin] = {
                'title': f"ASIN {asin}", 'image_url': None, 'amazon_url': _amazon_product_url(asin, SETTINGS.keepa_domain),
                'avg90_gbp': None, 'referral_fee_pct': None, 'fba_fee_gbp': None, 'root_category': None, 'sales_rank': None,
                'keepa_spm': None, 'graph_image_url': _keepa_graph_image_api_url(asin, SETTINGS.keepa_domain, SETTINGS.keepa_key),
                'raw': None, 'fetched_at': now, 'expires_at': now + timedelta(days=SETTINGS.keepa_cache_days),
                'buy_box_current_gbp': None, 'buy_box_avg7_gbp': None, 'buy_box_avg30_gbp': None,
                'buy_box_avg90_gbp': None, 'buy_box_avg180_gbp': None, 'buy_box_avg365_gbp': None,
                'buy_box_pct_time_near_current_30d': None, 'buy_box_points_count': 0, 'buy_box_history': [],
                'buy_box_history_last_seen_at': None,
                'error': 'No product data returned from Keepa',
            }
    out['_meta'] = {
        'requested_asins': cleaned_asins,
        'returned_count': len([k for k in out.keys() if k != '_meta']),
        'query_error': query_error,
        'token_status': {
            'before': {'tokens_left': tokens_before, 'refill_in_ms': refill_before_ms, 'refill_eta_utc': _format_refill_eta_utc(refill_before_ms)},
            'after': {'tokens_left': tokens_after, 'refill_in_ms': refill_after_ms, 'refill_eta_utc': _format_refill_eta_utc(refill_after_ms)},
        },
        'fetched_at': now,
    }
    return out


def _parse_referral_fee_pct(product: dict) -> Optional[float]:
    if not isinstance(product, dict):
        return None
    candidates = [product.get('referralFeePercent'), product.get('referralFeePercentage'), product.get('referral_fee_percent'), product.get('referral_fee_percentage')]
    for v in candidates:
        try:
            if isinstance(v, (int, float)):
                pct = float(v)
                if 0 < pct <= 1.5:
                    pct *= 100.0
                return round(pct, 4)
            if isinstance(v, str) and v.strip():
                pct = float(v.strip().replace('%', ''))
                if 0 < pct <= 1.5:
                    pct *= 100.0
                return round(pct, 4)
        except Exception:
            pass
    for key in ('referralFee', 'referral_fee', 'fees', 'fee', 'commission'):
        obj = product.get(key)
        if isinstance(obj, dict):
            for k in ('percentage', 'percent', 'pct', 'value'):
                v = obj.get(k)
                try:
                    if isinstance(v, (int, float)):
                        pct = float(v)
                        if 0 < pct <= 1.5:
                            pct *= 100.0
                        return round(pct, 4)
                    if isinstance(v, str) and v.strip():
                        pct = float(v.strip().replace('%', ''))
                        if 0 < pct <= 1.5:
                            pct *= 100.0
                        return round(pct, 4)
                except Exception:
                    continue
    try:
        for k, v in (product.items() or []):
            lk = str(k).lower()
            if 'referr' in lk and ('percent' in lk or 'pct' in lk or lk.endswith('%')):
                if isinstance(v, (int, float)):
                    pct = float(v)
                    if 0 < pct <= 1.5:
                        pct *= 100.0
                    return round(pct, 4)
                if isinstance(v, str) and v.strip():
                    pct = float(v.strip().replace('%', ''))
                    if 0 < pct <= 1.5:
                        pct *= 100.0
                    return round(pct, 4)
    except Exception:
        pass
    return None



def _parse_root_category(product: dict) -> Optional[str]:
    if not isinstance(product, dict):
        return None

    def _clean(v: Any) -> Optional[str]:
        if not isinstance(v, str):
            return None
        s = v.strip()
        if not s:
            return None
        return s

    direct_keys = (
        'rootCategory', 'root_category', 'categoryRoot', 'category_root',
        'rootCategoryName', 'productGroup', 'productType', 'productTypeName',
    )
    for key in direct_keys:
        val = _clean(product.get(key))
        if val:
            return val

    for key in ('categories', 'categoryTree', 'category_path', 'breadcrumb', 'breadcrumbs'):
        obj = product.get(key)
        if isinstance(obj, list) and obj:
            first = obj[0]
            if isinstance(first, str):
                return _clean(first)
            if isinstance(first, dict):
                for name_key in ('name', 'categoryName', 'title', 'label'):
                    val = _clean(first.get(name_key))
                    if val:
                        return val
        elif isinstance(obj, str) and obj.strip():
            parts = [part.strip() for part in obj.split('>') if part.strip()]
            if parts:
                return parts[0]

    try:
        for key, value in product.items():
            lk = str(key).lower()
            if 'root' in lk and 'categor' in lk:
                val = _clean(value)
                if val:
                    return val
    except Exception:
        pass

    return None

def _parse_fba_fee_gbp(product: dict) -> Optional[float]:
    if not isinstance(product, dict):
        return None
    def _as_money_gbp(v: Any) -> Optional[float]:
        try:
            if isinstance(v, bool) or v is None:
                return None
            if isinstance(v, (int, float)):
                return round(float(v) / 100.0, 2)
            if isinstance(v, str) and v.strip():
                return round(float(v.strip().replace('£', '').replace(',', '')) / 100.0, 2)
        except Exception:
            return None
        return None
    fba = product.get('fbaFees') if isinstance(product.get('fbaFees'), dict) else {}
    candidates = []
    for key in ('pickAndPackFee', 'fulfillmentFee', 'pickPackFee', 'perItemFee', 'feeTotal', 'totalFee', 'totalFees'):
        if key in fba:
            candidates.append(_as_money_gbp(fba.get(key)))
        if key in product:
            candidates.append(_as_money_gbp(product.get(key)))
    for v in candidates:
        if v is not None and v > 0:
            return v
    return None
