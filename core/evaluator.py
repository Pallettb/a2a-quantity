import hashlib
import json
import re
from typing import Dict, Any, List, Optional, Tuple
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation

from .db import fetchall, execute
from .settings import SETTINGS


BLOCKED_BRAND_PREFIXES = ("ring", "blink", "eufy")


def _fingerprint(parts: List[Any]) -> str:
    s = "|".join("" if p is None else str(p) for p in parts)
    return hashlib.sha256(s.encode()).hexdigest()


def calc_profit_roi_vat_logic(
    buy_price_incl_vat: float,
    sale_price: float,
    fba_fee: float,
    referral_fee: float,
    shipping_incl_vat: float = 0.0,
    vat_registered: bool = True,
    closing_fee: float = 0.0,
) -> Tuple[float, float, float, float]:
    """
    Returns:
        (profit_vat, roi_vat, profit_nonvat, roi_nonvat)

    Assumptions:
    - buy and shipping are VAT-inclusive
    - sale_price is VAT-inclusive
    - Amazon fees are ex-VAT, with VAT added on top
    - DST is 2% of (fba + referral)
    """
    D = Decimal

    def q(v: Any) -> Decimal:
        return D(str(v)).quantize(D("0.01"), rounding=ROUND_HALF_UP)

    try:
        buy = q(buy_price_incl_vat)
        sale = q(sale_price)
        fba = q(fba_fee)
        ref = q(referral_fee)
        ship = q(shipping_incl_vat)
        close = q(closing_fee)

        total_buy = (buy + ship).quantize(D("0.01"), rounding=ROUND_HALF_UP)

        dst = ((fba + ref) * D("0.02")).quantize(D("0.01"), rounding=ROUND_HALF_UP)
        total_fees = (fba + ref + dst + close).quantize(D("0.01"), rounding=ROUND_HALF_UP)

        vat_on_fees = (total_fees * D("0.20")).quantize(D("0.01"), rounding=ROUND_HALF_UP)

        vat_on_sale = (sale / D("6")).quantize(D("0.01"), rounding=ROUND_HALF_UP)
        vat_on_buy = (total_buy / D("6")).quantize(D("0.01"), rounding=ROUND_HALF_UP)
        net_vat_pay = (vat_on_sale - vat_on_buy - vat_on_fees).quantize(
            D("0.01"), rounding=ROUND_HALF_UP
        )

        profit_vat = (sale - total_buy - total_fees - vat_on_fees - net_vat_pay).quantize(
            D("0.01"), rounding=ROUND_HALF_UP
        )
        profit_non = (sale - total_buy - total_fees - vat_on_fees).quantize(
            D("0.01"), rounding=ROUND_HALF_UP
        )

        roi_vat = (
            ((profit_vat / total_buy) * D("100")).quantize(D("0.01"), rounding=ROUND_HALF_UP)
            if total_buy > 0
            else D("0.00")
        )
        roi_non = (
            ((profit_non / total_buy) * D("100")).quantize(D("0.01"), rounding=ROUND_HALF_UP)
            if total_buy > 0
            else D("0.00")
        )

        return float(profit_vat), float(roi_vat), float(profit_non), float(roi_non)

    except (InvalidOperation, ValueError, TypeError, ZeroDivisionError):
        return 0.0, 0.0, 0.0, 0.0


def _parse_keepa_root_category(raw: Any) -> Optional[str]:
    if not isinstance(raw, dict):
        return None

    direct_keys = (
        "root_category", "rootCategory", "rootCategoryName", "categoryRoot",
        "category_root", "productGroup", "productType", "productTypeName",
    )
    for key in direct_keys:
        value = raw.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()

    for key in ("categories", "categoryTree", "category_path", "breadcrumb", "breadcrumbs"):
        value = raw.get(key)
        if isinstance(value, list) and value:
            first = value[0]
            if isinstance(first, str) and first.strip():
                return first.strip()
            if isinstance(first, dict):
                for name_key in ("name", "categoryName", "title", "label"):
                    name = first.get(name_key)
                    if isinstance(name, str) and name.strip():
                        return name.strip()
        elif isinstance(value, str) and value.strip():
            parts = [part.strip() for part in value.split(">") if part.strip()]
            if parts:
                return parts[0]

    return None


def _starts_with_blocked_brand(title: Optional[str], brand: Optional[str] = None) -> bool:
    candidates = []

    if brand:
        candidates.append(str(brand).strip().lower())

    if title:
        candidates.append(str(title).strip().lower())

    return any(
        any(candidate.startswith(prefix) for prefix in BLOCKED_BRAND_PREFIXES)
        for candidate in candidates
    )


def _category_matches(name: Optional[str], needles: Tuple[str, ...]) -> bool:
    if not name:
        return False
    lowered = name.strip().lower()
    return any(needle in lowered for needle in needles)


def _manual_referral_fee_gbp(category_name: Optional[str], sale_price_gbp: float, is_fba: bool = True) -> Optional[float]:
    """
    Calculate Amazon referral fee from OUR reference sale price, not from Keepa's
    current buy-box price.
    """
    try:
        price = round(float(sale_price_gbp), 2)
    except Exception:
        return None
    if price <= 0:
        return None

    category = (category_name or "").strip()

    def flat(rate: float) -> float:
        return round(price * rate, 2)

    def tiered(bands: List[Tuple[float, float]]) -> float:
        remaining = price
        last_cap = 0.0
        total = 0.0
        for cap, rate in bands:
            portion = min(remaining, cap - last_cap)
            if portion > 0:
                total += portion * rate
                remaining -= portion
            last_cap = cap
            if remaining <= 0:
                break
        if remaining > 0:
            total += remaining * bands[-1][1]
        return round(total, 2)

    if _category_matches(category, ("amazon device accessories",)):
        return flat(0.45)
    if _category_matches(category, ("automotive", "powersports")):
        return tiered([(45.0, 0.15), (10**9, 0.09)])
    if _category_matches(category, ("baby pushchairs", "safety equipment")):
        return flat(0.08 if price <= 10 else 0.15)
    if _category_matches(category, ("baby products",)):
        return flat(0.08 if price <= 10 else 0.15)
    if _category_matches(category, ("rucksacks", "handbags")):
        return flat(0.15)
    if _category_matches(category, ("beauty", "health", "personal care", "reusable work and safety gloves")):
        return flat(0.08 if price <= 10 else 0.15)
    if _category_matches(category, ("beer", "wine", "spirits")):
        return flat(0.10)
    if _category_matches(category, (
        "books", "business, industrial, and scientific supplies", "compact appliances",
        "cycling accessories", "eyewear", "eyewear protection", "footwear",
        "kitchen", "home linen", "rugs", "lawn", "garden",
        "luggage", "luggage accessories", "mattresses", "music", "video and dvd",
        "office products", "packing materials", "pet supplies", "software",
        "sports and outdoors", "toys and games", "video games and gaming accessories"
    )):
        return flat(0.15)
    if _category_matches(category, ("commercial electrical", "energy supplies", "musical instruments", "av production")):
        return flat(0.12)
    if _category_matches(category, ("computers", "consumer electronics", "full-size appliances", "tyres")):
        return flat(0.07)
    if _category_matches(category, ("electronic accessories", "printer and scanner accessories")):
        return tiered([(100.0, 0.15), (10**9, 0.08)])
    if _category_matches(category, ("furniture accessories",)):
        return flat(0.13)
    if _category_matches(category, ("furniture",)):
        return tiered([(175.0, 0.15), (10**9, 0.10)])
    if _category_matches(category, ("grocery", "gourmet")):
        return flat(0.05 if price <= 10 else 0.15)
    if _category_matches(category, ("handmade",)):
        return flat(0.12)
    if _category_matches(category, ("home products",)):
        return flat(0.08 if price <= 20 else 0.15)
    if _category_matches(category, ("jewellery",)):
        return tiered([(225.0, 0.20), (10**9, 0.05)])
    if _category_matches(category, ("watches",)):
        return tiered([(225.0, 0.15), (10**9, 0.05)])
    if _category_matches(category, ("pet clothing", "pet food", "vitamins", "minerals", "supplements")):
        return flat(0.05 if price <= 10 else 0.15)
    if _category_matches(category, ("tools and home improvement", "door", "window", "shower accessories", "home adhesives", "cable ties")):
        return flat(0.13)
    if _category_matches(category, ("video game consoles",)):
        return flat(0.08)
    if _category_matches(category, ("clothing and accessories",)):
        if is_fba and price > 40:
            return tiered([(40.0, 0.15), (10**9, 0.07)])
        if price <= 15:
            return flat(0.05)
        if price <= 20:
            return flat(0.10)
        return flat(0.15)

    return flat(0.15)


def _resolve_fee_components(row: Dict[str, Any]) -> Optional[Tuple[float, float, float]]:
    sale_price = resolve_reference_sale_price(row)
    if sale_price is None or sale_price <= 0:
        return None

    raw = row.get("keepa_raw") or row.get("raw")
    category_name = row.get("keepa_root_category") or _parse_keepa_root_category(raw)

    fba_raw = row.get("keepa_fba_fee_gbp")
    if fba_raw is None:
        fba_raw = row.get("fba_fee_gbp")

    try:
        fba_fee = round(float(fba_raw), 2) if fba_raw is not None else None
    except Exception:
        fba_fee = None

    if fba_fee is None or fba_fee <= 0:
        return None

    referral_fee = _manual_referral_fee_gbp(category_name, sale_price, is_fba=True)
    if referral_fee is None or referral_fee < 0:
        return None

    total_fee = round(referral_fee + fba_fee, 2)
    if total_fee <= 0:
        return None

    return round(referral_fee, 2), round(fba_fee, 2), total_fee


def _keepa_dip_filters(row: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], List[str]]:
    """
    Suspicious Keepa logic:

    1) Trend ratio rule
       trend_ratio = avg30 / avg90

       Upper distortion:
         > 1.20  => suspicious
         > 1.35  => major distortion

       Lower distortion:
         < 0.85  => suspicious
         < 0.70  => major distortion

    2) Sustained low-reset rule
       If current is very low vs avg90 AND avg30 has already reset lower,
       then avg90 is no longer a trustworthy reference.
    """
    current_price = row.get("buy_box_current_gbp")
    avg7 = row.get("buy_box_avg7_gbp")
    avg30 = row.get("buy_box_avg30_gbp")
    avg90 = row.get("buy_box_avg90_gbp") or row.get("avg90_gbp")
    avg180 = row.get("buy_box_avg180_gbp")
    stale_pct = row.get("buy_box_pct_time_near_current_30d")

    current_f = float(current_price) if current_price is not None else None
    avg7_f = float(avg7) if avg7 is not None else None
    avg30_f = float(avg30) if avg30 is not None else None
    avg90_f = float(avg90) if avg90 is not None else None
    avg180_f = float(avg180) if avg180 is not None else None
    stale_pct_f = float(stale_pct) if stale_pct is not None else None

    reasons: List[str] = []
    trend_ok = None
    trend_ratio = None

    lower_ratio = float(getattr(SETTINGS, "keepa_trend_avg30_vs_avg90_lower_ratio", 0.85))
    lower_major_ratio = float(getattr(SETTINGS, "keepa_trend_avg30_vs_avg90_lower_major_ratio", 0.70))
    upper_ratio = float(getattr(SETTINGS, "keepa_trend_avg30_vs_avg90_upper_ratio", 1.20))
    upper_major_ratio = float(getattr(SETTINGS, "keepa_trend_avg30_vs_avg90_upper_major_ratio", 1.35))

    reset_current_vs_avg90_ratio = float(
        getattr(SETTINGS, "keepa_reset_current_vs_avg90_ratio", 0.40)
    )
    reset_avg30_vs_avg90_ratio = float(
        getattr(SETTINGS, "keepa_reset_avg30_vs_avg90_ratio", 0.85)
    )

    current_vs_avg90_ratio = None
    if current_f is not None and avg90_f is not None and avg90_f > 0:
        current_vs_avg90_ratio = current_f / avg90_f

    if avg30_f is not None and avg90_f is not None and avg90_f > 0:
        trend_ratio = avg30_f / avg90_f
        trend_ok = lower_ratio <= trend_ratio <= upper_ratio

        if trend_ratio >= upper_major_ratio:
            reasons.append(
                f"buybox_avg30_major_distortion_high_vs_avg90:{avg30_f:.2f}/{avg90_f:.2f}={trend_ratio:.3f}"
            )
        elif trend_ratio > upper_ratio:
            reasons.append(
                f"buybox_avg30_too_high_vs_avg90:{avg30_f:.2f}/{avg90_f:.2f}={trend_ratio:.3f}"
            )
        elif trend_ratio <= lower_major_ratio:
            reasons.append(
                f"buybox_avg30_major_distortion_low_vs_avg90:{avg30_f:.2f}/{avg90_f:.2f}={trend_ratio:.3f}"
            )
        elif trend_ratio < lower_ratio:
            reasons.append(
                f"buybox_avg30_too_low_vs_avg90:{avg30_f:.2f}/{avg90_f:.2f}={trend_ratio:.3f}"
            )

    if (
        current_vs_avg90_ratio is not None
        and trend_ratio is not None
        and current_vs_avg90_ratio <= reset_current_vs_avg90_ratio
        and trend_ratio < reset_avg30_vs_avg90_ratio
    ):
        reasons.append(
            f"buybox_sustained_low_reset_vs_avg90:{current_f:.2f}/{avg30_f:.2f}/{avg90_f:.2f}"
        )

    return {
        "keepa_buy_box_current_gbp": round(current_f, 2) if current_f is not None else None,
        "keepa_buy_box_avg7_gbp": round(avg7_f, 2) if avg7_f is not None else None,
        "keepa_buy_box_avg30_gbp": round(avg30_f, 2) if avg30_f is not None else None,
        "keepa_buy_box_avg90_gbp": round(avg90_f, 2) if avg90_f is not None else None,
        "keepa_buy_box_avg180_gbp": round(avg180_f, 2) if avg180_f is not None else None,
        "keepa_stale_near_current_pct_30d": round(stale_pct_f, 4) if stale_pct_f is not None else None,
        "keepa_is_dip": None,
        "keepa_trend_ok": bool(trend_ok) if trend_ok is not None else None,
        "keepa_fresh_drop": None,
        "keepa_stale_low": None,
    }, reasons


def _q2(v: Any) -> Decimal:
    return Decimal(str(v)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _parse_multibuy_discount_pct(label: Optional[str]) -> Optional[float]:
    if not label:
        return None
    m = re.search(r"save\s+(\d+(?:\.\d+)?)%", str(label), flags=re.I)
    if not m:
        return None
    try:
        pct = float(m.group(1))
    except Exception:
        return None
    if pct <= 0 or pct >= 100:
        return None
    return pct


def _calc_multibuy_effective_unit(base_unit_gbp: float, required_qty: int, discount_pct: float) -> Optional[Tuple[float, float, float]]:
    try:
        qty = int(required_qty)
        unit = _q2(base_unit_gbp)
        pct = Decimal(str(discount_pct))
    except Exception:
        return None

    if qty <= 1 or unit <= 0 or pct <= 0 or pct >= 100:
        return None

    basket_total = (unit * Decimal(qty)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    discount_value = ((basket_total * pct) / Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    discounted_total = (basket_total - discount_value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    effective_unit = (discounted_total / Decimal(qty)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    if discounted_total <= 0 or effective_unit <= 0:
        return None

    return float(discounted_total), float(effective_unit), float(discount_value)


def min_roi_vat_pct_for_buy(buy_price_gbp: float) -> float:
    return 25.0 if float(buy_price_gbp) > 20.0 else 30.0


def resolve_reference_sale_price(row: Dict[str, Any]) -> Optional[float]:
    """
    Prefer avg90, then avg30, then avg7, then current.

    Suspicious routing is handled separately by Keepa rules.
    """
    def _f(key: str) -> Optional[float]:
        val = row.get(key)
        if val is None:
            return None
        try:
            v = float(val)
        except Exception:
            return None
        return v if v > 0 else None

    current = _f("buy_box_current_gbp")
    avg7 = _f("buy_box_avg7_gbp")
    avg30 = _f("buy_box_avg30_gbp")
    avg90 = _f("avg90_gbp") or _f("buy_box_avg90_gbp")

    for v in (avg90, avg30, avg7, current):
        if v is not None and v > 0:
            return v

    return None


def keepa_ready_for_final_check(row: Dict[str, Any]) -> bool:
    required_numeric = (
        "buy_box_current_gbp",
        "buy_box_avg30_gbp",
        "buy_box_avg90_gbp",
    )
    for key in required_numeric:
        val = row.get(key)
        if val is None:
            return False
        try:
            if float(val) <= 0:
                return False
        except Exception:
            return False

    graph_image_url = row.get("graph_image_url")
    if not isinstance(graph_image_url, str) or not graph_image_url.strip():
        return False

    return True




def _safe_int(v: Any) -> Optional[int]:
    try:
        if v is None:
            return None
        return int(v)
    except Exception:
        return None


def _keepa_stats_dict(raw: Any) -> Dict[str, Any]:
    if not isinstance(raw, dict):
        return {}
    stats = raw.get("stats")
    return stats if isinstance(stats, dict) else {}


def _keepa_sales_rank_drops(raw: Any) -> Tuple[int, int]:
    stats = _keepa_stats_dict(raw)
    d30 = _safe_int(stats.get("salesRankDrops30")) or _safe_int(raw.get("salesRankDrops30")) or 0
    d90 = _safe_int(stats.get("salesRankDrops90")) or _safe_int(raw.get("salesRankDrops90")) or 0
    return max(0, d30), max(0, d90)


def _rank_hint_from_row(row: Dict[str, Any]) -> Optional[int]:
    for key in ("sales_rank",):
        val = _safe_int(row.get(key))
        if val and val > 0:
            return val
    raw = row.get("keepa_raw")
    stats = _keepa_stats_dict(raw)
    for key in ("current", "avg30", "avg90", "avg180", "avg365"):
        arr = stats.get(key)
        if isinstance(arr, list) and len(arr) > 3:
            val = _safe_int(arr[3])
            if val and val > 0:
                return val
    return None


def _k_for_rank(rank: Optional[int]) -> float:
    if not isinstance(rank, int) or rank <= 0:
        return 1.4
    if rank <= 2_000:
        return 3.0
    if rank <= 10_000:
        return 2.2
    if rank <= 50_000:
        return 1.6
    if rank <= 200_000:
        return 1.3
    return 1.1


def _estimate_spm_from_rank_drops(
    drops30: Optional[int],
    drops90: Optional[int],
    rank_hint: Optional[int] = None,
) -> Tuple[int, int, int]:
    d30 = int(drops30 or 0)
    d90 = int(drops90 or 0)
    d90m = (d90 / 3.0) if d90 > 0 else 0.0

    if d30 <= 0 and d90m <= 0:
        return 0, 0, 0

    k = _k_for_rank(rank_hint)

    if d30 > 0 and d90m > 0:
        ratio = d30 / max(1.0, d90m)
        if ratio > 2.0 or ratio < 0.5:
            drops_pm = 0.7 * d30 + 0.3 * d90m
        else:
            drops_pm = 0.85 * d30 + 0.15 * d90m
    elif d30 > 0:
        drops_pm = float(d30)
    else:
        drops_pm = float(d90m)

    mid = _k_for_rank(rank_hint) * drops_pm

    if drops_pm < 3:
        low_mul, high_mul = 0.60, 1.80
    elif drops_pm < 10:
        low_mul, high_mul = 0.75, 1.50
    else:
        low_mul, high_mul = 0.85, 1.25

    low = mid * low_mul
    high = mid * high_mul
    return max(0, int(round(mid))), max(0, int(round(low))), max(0, int(round(high)))


def _sales_context_from_row(row: Dict[str, Any]) -> Dict[str, Any]:
    known = _safe_int(row.get("bought_past_month_min"))
    if known is None:
        known = _safe_int(row.get("keepa_spm"))

    drops30, drops90 = _keepa_sales_rank_drops(row.get("keepa_raw"))
    rank_hint = _rank_hint_from_row(row)

    if known is not None and known > 0:
        return {
            "est_sales_pm": int(known),
            "sales_estimated": False,
            "sales_estimate_available": True,
            "sales_rank_drops30": drops30,
            "sales_rank_drops90": drops90,
        }

    est_mid, est_low, est_high = _estimate_spm_from_rank_drops(drops30, drops90, rank_hint=rank_hint)
    if est_mid > 0:
        return {
            "est_sales_pm": est_mid,
            "sales_estimated": True,
            "sales_estimate_available": True,
            "sales_estimate_low": est_low,
            "sales_estimate_high": est_high,
            "sales_rank_drops30": drops30,
            "sales_rank_drops90": drops90,
        }

    return {
        "est_sales_pm": 0,
        "sales_estimated": False,
        "sales_estimate_available": False,
        "sales_rank_drops30": drops30,
        "sales_rank_drops90": drops90,
    }

def _has_hard_block_reason(reasons: List[str]) -> bool:
    if not reasons:
        return False

    hard_block_prefixes = (
        "blocked_brand_prefix",
    )
    return any(any(r.startswith(p) for p in hard_block_prefixes) for r in reasons)


def _should_route_to_manual_review(reasons: List[str]) -> bool:
    if not reasons:
        return False

    manual_review_prefixes = (
        "buybox_avg30_too_high_vs_avg90",
        "buybox_avg30_too_low_vs_avg90",
        "buybox_avg30_major_distortion_high_vs_avg90",
        "buybox_avg30_major_distortion_low_vs_avg90",
        "buybox_sustained_low_reset_vs_avg90",
    )

    return any(any(r.startswith(p) for p in manual_review_prefixes) for r in reasons)


def _has_non_manual_review_blocker(reasons: List[str]) -> bool:
    if not reasons:
        return False

    exact_or_prefix = (
        "amazon_in_title",
        "roi_below_min",
        "seller_count_below_min",
        "spread_below_trigger",
        "awaiting_keepa_final_check",
    )
    return any(any(r.startswith(p) for p in exact_or_prefix) for r in reasons)


def _apply_posting_route(out: Dict[str, Any]) -> Dict[str, Any]:
    reasons = list(out.get("reasons") or [])
    hard_block = _has_hard_block_reason(reasons)
    manual_review = _should_route_to_manual_review(reasons)

    out["manual_review"] = False

    if hard_block:
        out["profitable"] = False
        return out

    if manual_review and not _has_non_manual_review_blocker(reasons):
        out["manual_review"] = True
        out["channel"] = "manual_review"
        out["profitable"] = True
        return out

    est_sales_pm = _safe_int(out.get("est_sales_pm")) or 0
    if out.get("channel") == "a2a" and est_sales_pm < int(getattr(SETTINGS, "min_est_sales_pm", 50) or 50):
        out["channel"] = "a2a_slow"

    return out


def _apply_common_filters(
    *,
    title: Optional[str],
    buy_price_gbp: float,
    sale_price_gbp: float,
    roi_vat_pct: float,
    sellers: int,
    channel: str,
    keepa_filter_reasons: List[str],
) -> Tuple[bool, List[str]]:
    reasons = list(keepa_filter_reasons)
    profitable = True

    title_l = (title or "").strip().lower()
    if title_l.startswith("amazon") and channel != "business_leads":
        profitable = False
        reasons.append("amazon_in_title")

    if _starts_with_blocked_brand(title):
        profitable = False
        reasons.append("blocked_brand_prefix")

    if roi_vat_pct < min_roi_vat_pct_for_buy(buy_price_gbp):
        profitable = False
        reasons.append("roi_below_min")

    min_sellers = SETTINGS.min_sellers_a2a if channel == "a2a" else SETTINGS.min_sellers_3p
    if channel == "business_leads":
        min_sellers = SETTINGS.min_sellers_a2a

    if sellers < int(min_sellers):
        profitable = False
        reasons.append("seller_count_below_min")

    spread_gbp = sale_price_gbp - buy_price_gbp
    spread_pct = ((spread_gbp / buy_price_gbp) * 100) if buy_price_gbp else 0.0

    if channel != "business_leads":
        if spread_gbp < float(SETTINGS.spread_trigger_gbp) and spread_pct < float(SETTINGS.spread_trigger_pct):
            profitable = False
            reasons.append("spread_below_trigger")

    return profitable, reasons


def eval_readiness(asin: str) -> Tuple[bool, List[str]]:
    rows = fetchall(
        """
        SELECT a.asin,
               a.buy_price_gbp,
               o.fetched_at AS offers_fetched_at,
               k.avg90_gbp,
               k.buy_box_current_gbp, k.buy_box_avg7_gbp, k.buy_box_avg30_gbp, k.buy_box_avg90_gbp,
               k.buy_box_low90_gbp,
               k.keepa_spm,
               k.raw AS keepa_raw,
               a.bought_past_month_min,
               o.amazon_offer_present,
               f.referral_fee_gbp, f.fba_fee_gbp, f.total_fees_gbp,
               f.fetched_at AS fees_fetched_at
        FROM asin_state a
        LEFT JOIN spapi_offers_latest o ON o.asin=a.asin
        LEFT JOIN keepa_cache k ON k.asin=a.asin
        LEFT JOIN spapi_fees_latest f ON f.asin=a.asin
        WHERE a.asin=%s
        """,
        (asin,),
    )
    if not rows:
        return False, ["missing_asin_state"]

    r = rows[0]
    missing = []

    if r.get("buy_price_gbp") is None:
        missing.append("missing_buy_price")
    if r.get("offers_fetched_at") is None:
        missing.append("missing_offers")
    if resolve_reference_sale_price(r) is None:
        missing.append("missing_reference_price")

    sales_ctx = _sales_context_from_row(r)
    if not sales_ctx.get("sales_estimate_available") and not bool(r.get("amazon_offer_present")):
        missing.append("missing_sales_estimate")

    return len(missing) == 0, missing


def evaluate_asin(asin: str) -> Optional[Dict[str, Any]]:
    rows = fetchall(
        """
        SELECT a.asin, a.title, a.image_url, a.buy_price_gbp, a.bought_past_month_min, a.qty_discount_hint,
               o.unique_sellers_count, o.amazon_offer_present, o.amazon_buybox, o.buybox_seller_id,
               k.avg90_gbp, k.sales_rank, k.keepa_spm, k.graph_image_url,
               k.buy_box_current_gbp, k.buy_box_avg7_gbp, k.buy_box_avg30_gbp, k.buy_box_avg90_gbp,
               k.buy_box_avg180_gbp, k.buy_box_low90_gbp, k.buy_box_pct_time_near_current_30d,
               k.raw AS keepa_raw,
               f.referral_fee_gbp, f.fba_fee_gbp, f.total_fees_gbp
        FROM asin_state a
        LEFT JOIN spapi_offers_latest o ON o.asin=a.asin
        LEFT JOIN keepa_cache k ON k.asin=a.asin
        LEFT JOIN spapi_fees_latest f ON f.asin=a.asin
        WHERE a.asin=%s
        """,
        (asin,),
    )
    if not rows:
        return None

    r = rows[0]

    if r["buy_price_gbp"] is None:
        reasons = ["missing_buy_price"]
        _store_eval(asin, profitable=False, channel=None, deal_type="normal", reasons=reasons, manual_review=False)
        return None

    reference_price = resolve_reference_sale_price(r)
    if reference_price is None:
        reasons = ["missing_reference_price"]
        _store_eval(asin, profitable=False, channel=None, deal_type="normal", reasons=reasons, manual_review=False)
        return None

    fee_bits = _resolve_fee_components(r)
    if not fee_bits:
        reasons = ["missing_or_invalid_fees"]
        _store_eval(asin, profitable=False, channel=None, deal_type="normal", reasons=reasons, manual_review=False)
        return None

    referral_fee, fba_fee, total_fee = fee_bits
    final_keepa_ready = keepa_ready_for_final_check(r)
    keepa_filter_metrics, keepa_filter_reasons = _keepa_dip_filters(r) if final_keepa_ready else ({}, [])

    buy = float(r["buy_price_gbp"])
    avg90 = float(reference_price)
    fees = round(total_fee, 2)

    sellers = int(r["unique_sellers_count"] or 0)
    buybox_seller_id = str(r.get("buybox_seller_id") or "").strip()
    is_amazon_buy_price = bool(r.get("amazon_buybox")) or (
        buybox_seller_id in set(SETTINGS.amazon_seller_ids)
    )
    channel = "a2a" if is_amazon_buy_price else "3rd_party"
    deal_type = "normal"

    profit_vat, roi_vat, profit_nonvat, roi_nonvat = calc_profit_roi_vat_logic(
        buy_price_incl_vat=buy,
        sale_price=avg90,
        fba_fee=fba_fee,
        referral_fee=referral_fee,
        shipping_incl_vat=0.0,
        vat_registered=True,
        closing_fee=0.0,
    )

    profitable, reasons = _apply_common_filters(
        title=r["title"],
        buy_price_gbp=buy,
        sale_price_gbp=avg90,
        roi_vat_pct=roi_vat,
        sellers=sellers,
        channel=channel,
        keepa_filter_reasons=keepa_filter_reasons,
    )

    sales_ctx = _sales_context_from_row(r)
    if sales_ctx.get("sales_estimated"):
        reasons = list(dict.fromkeys(list(reasons) + ["sales_estimated_rank"]))
    elif not sales_ctx.get("sales_estimate_available"):
        reasons = list(dict.fromkeys(list(reasons) + ["sales_unknown"]))

    normal_candidate = {
        "asin": asin,
        "title": r["title"],
        "image_url": r["image_url"],
        "buy_price_gbp": round(buy, 2),
        "effective_unit_buy_price_gbp": None,
        "keepa_avg90_gbp": round(avg90, 2),
        "sales_rank": r["sales_rank"],
        "est_sales_pm": sales_ctx.get("est_sales_pm"),
        "unique_sellers_count": sellers,
        "is_amazon_buy_price": is_amazon_buy_price,
        "channel": channel,
        "deal_type": "normal",
        "fees_total_gbp": fees,
        "referral_fee_gbp": referral_fee,
        "fba_fee_gbp": fba_fee,
        "keepa_root_category": r.get("keepa_root_category") or _parse_keepa_root_category(r.get("keepa_raw")),
        "profit_vat_gbp": profit_vat,
        "roi_vat_pct": roi_vat,
        "profit_nonvat_gbp": profit_nonvat,
        "roi_nonvat_pct": roi_nonvat,
        "seller_id": r["buybox_seller_id"],
        "profitable": profitable,
        "reasons": reasons,
        "graph_image_url": r["graph_image_url"],
        "scraper_qty_discount_hint": r.get("qty_discount_hint"),
        "keepa_final_ready": final_keepa_ready,
        "qty_required": None,
        "qty_tier_label": None,
        "manual_review": False,
        **(keepa_filter_metrics or {}),
    }

    qty_rows = fetchall(
        """
        SELECT asin,
               min_quantity AS quantity_tier,
               ROUND((price_inc_vat_gbp * min_quantity::numeric), 2) AS tier_total_gbp,
               price_inc_vat_gbp AS effective_unit_gbp,
               savings,
               raw
        FROM amazon_endpoint_prices_latest
        WHERE asin=%s
          AND min_quantity > 1
        ORDER BY price_inc_vat_gbp ASC NULLS LAST, min_quantity ASC
        """,
        (asin,),
    )

    seller_rows = fetchall(
        """
        SELECT seller_id, is_amazon, consumer_total_gbp, business_total_gbp, has_business_base_price
        FROM spapi_offer_sellers_latest
        WHERE asin=%s
        """,
        (asin,),
    )
    amazon_seller_ids = {
        row["seller_id"]
        for row in seller_rows
        if row.get("seller_id") is not None and (bool(row.get("is_amazon")) or row.get("seller_id") in SETTINGS.amazon_seller_ids)
    }

    spapi_qty_rows = fetchall(
        """
        SELECT seller_id, quantity_tier, effective_unit_gbp
        FROM spapi_qty_tiers_latest
        WHERE asin=%s
        """,
        (asin,),
    )

    amazon_qty_tiers_by_seller = {}
    for qr in spapi_qty_rows:
        sid = qr.get("seller_id")
        if sid is None:
            continue
        sid = str(sid)
        if sid in SETTINGS.amazon_seller_ids:
            amazon_seller_ids.add(sid)
            try:
                qty = int(qr.get("quantity_tier") or 0)
            except Exception:
                qty = 0
            if qty > 1:
                amazon_qty_tiers_by_seller.setdefault(sid, set()).add(qty)

    confirmed_amazon_seller_id = None
    for sid in SETTINGS.amazon_seller_ids:
        if sid in amazon_seller_ids:
            confirmed_amazon_seller_id = sid
            break
    if confirmed_amazon_seller_id is None and amazon_seller_ids:
        confirmed_amazon_seller_id = next(iter(amazon_seller_ids))

    confirmed_amazon_qty_tiers = set()
    if confirmed_amazon_seller_id:
        confirmed_amazon_qty_tiers = set(amazon_qty_tiers_by_seller.get(confirmed_amazon_seller_id) or set())

    has_confirmed_amazon_qty_seller = bool(confirmed_amazon_seller_id and confirmed_amazon_qty_tiers)

    amazon_qty_rows = []
    for q in qty_rows:
        if not has_confirmed_amazon_qty_seller:
            break
        try:
            qty = int(q.get("quantity_tier") or 0)
        except Exception:
            continue
        if qty <= 1:
            continue
        try:
            endpoint_unit = float(q.get("effective_unit_gbp")) if q.get("effective_unit_gbp") is not None else None
        except Exception:
            endpoint_unit = None
        if endpoint_unit is None or endpoint_unit <= 0:
            continue

        amazon_qty_rows.append(
            {
                "seller_id": confirmed_amazon_seller_id,
                "quantity_tier": qty,
                "effective_unit_gbp": endpoint_unit,
                "savings": q.get("savings"),
                "raw": q.get("raw"),
            }
        )

    business_candidates = []

    for q in amazon_qty_rows:
        try:
            qty_required = int(q.get("quantity_tier") or 0)
        except Exception:
            continue

        if qty_required <= 1:
            continue

        try:
            unit_buy = float(q.get("effective_unit_gbp")) if q.get("effective_unit_gbp") is not None else None
        except Exception:
            unit_buy = None
        if unit_buy is None or unit_buy <= 0:
            continue

        seller_id = q.get("seller_id")
        p_v, r_v, p_nv, r_nv = calc_profit_roi_vat_logic(
            buy_price_incl_vat=unit_buy,
            sale_price=avg90,
            fba_fee=fba_fee,
            referral_fee=referral_fee,
            shipping_incl_vat=0.0,
            vat_registered=True,
            closing_fee=0.0,
        )

        business_profitable, business_reasons = _apply_common_filters(
            title=r["title"],
            buy_price_gbp=unit_buy,
            sale_price_gbp=avg90,
            roi_vat_pct=r_v,
            sellers=sellers,
            channel="business_leads",
            keepa_filter_reasons=keepa_filter_reasons,
        )

        business_candidates.append(
            {
                "qty_required": qty_required,
                "effective_unit_buy_price_gbp": round(unit_buy, 2),
                "buy_price_gbp": round(unit_buy, 2),
                "profit_vat_gbp": p_v,
                "roi_vat_pct": r_v,
                "profit_nonvat_gbp": p_nv,
                "roi_nonvat_pct": r_nv,
                "deal_type": "business_qty",
                "channel": "business_leads",
                "qty_tier_label": (q.get("savings") or f"Buy {qty_required}+"),
                "seller_id": seller_id,
                "profitable": business_profitable,
                "reasons": business_reasons,
                "raw": q.get("raw"),
                "manual_review": False,
            }
        )

    def _business_sort_key(c: Dict[str, Any]):
        return (
            0 if int(c.get("qty_required") or 1) > 1 else 1,
            -float(c.get("roi_vat_pct") or 0.0),
            -float(c.get("profit_vat_gbp") or 0.0),
            float(c.get("buy_price_gbp") or 0.0),
            int(c.get("qty_required") or 1),
        )

    viable_business = [c for c in business_candidates if c["profitable"]]
    best_business = None

    if viable_business:
        viable_business = sorted(viable_business, key=_business_sort_key)
        best_business = viable_business[0]

    execute("DELETE FROM deal_eval_qty_tiers_latest WHERE asin=%s", (asin,))
    for tier in viable_business:
        if int(tier.get("qty_required") or 1) <= 1:
            continue
        total_buy = round(float(tier.get("buy_price_gbp") or 0.0) * int(tier.get("qty_required") or 1), 2)
        execute(
            """
            INSERT INTO deal_eval_qty_tiers_latest
            (asin, qty_required, unit_buy_gbp, total_buy_gbp, profit_vat_gbp, roi_vat_pct, savings_text, raw, evaluated_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb, now())
            ON CONFLICT (asin, qty_required) DO UPDATE SET
              unit_buy_gbp=EXCLUDED.unit_buy_gbp,
              total_buy_gbp=EXCLUDED.total_buy_gbp,
              profit_vat_gbp=EXCLUDED.profit_vat_gbp,
              roi_vat_pct=EXCLUDED.roi_vat_pct,
              savings_text=EXCLUDED.savings_text,
              raw=EXCLUDED.raw,
              evaluated_at=EXCLUDED.evaluated_at
            """,
            (
                asin,
                tier.get("qty_required"),
                tier.get("buy_price_gbp"),
                total_buy,
                tier.get("profit_vat_gbp"),
                tier.get("roi_vat_pct"),
                tier.get("qty_tier_label"),
                json.dumps(tier, default=str),
            ),
        )

    chosen_business = best_business

    if chosen_business:
        chosen_reasons = list(chosen_business.get("reasons") or [])
        if sales_ctx.get("sales_estimated"):
            chosen_reasons = list(dict.fromkeys(chosen_reasons + ["sales_estimated_rank"]))
        elif not sales_ctx.get("sales_estimate_available"):
            chosen_reasons = list(dict.fromkeys(chosen_reasons + ["sales_unknown"]))

        out = {
            "asin": asin,
            "title": r["title"],
            "image_url": r["image_url"],
            "sales_rank": r["sales_rank"],
            "est_sales_pm": sales_ctx.get("est_sales_pm"),
            "unique_sellers_count": sellers,
            "is_amazon_buy_price": is_amazon_buy_price,
            "keepa_avg90_gbp": avg90,
            "fees_total_gbp": fees,
            "graph_image_url": r["graph_image_url"],
            "scraper_qty_discount_hint": r.get("qty_discount_hint"),
            "keepa_final_ready": final_keepa_ready,
            "manual_review": False,
            **(keepa_filter_metrics or {}),
            **chosen_business,
            "reasons": chosen_reasons,
        }
        if not final_keepa_ready:
            out["profitable"] = False
            out["reasons"] = list(dict.fromkeys(list(out.get("reasons") or []) + ["awaiting_keepa_final_check"]))

        out = _apply_posting_route(out)

        out["deal_fingerprint"] = _fingerprint(
            [
                asin,
                out["channel"],
                out["deal_type"],
                out["effective_unit_buy_price_gbp"],
                round(avg90, 2),
                round(fees, 2),
                out["qty_required"],
                out.get("manual_review"),
            ]
        )
        _upsert_eval(out)
        return out

    promo_rows = fetchall(
        """
        SELECT mode, required_qty, label, raw
        FROM asin_faceout_promos_latest
        WHERE asin=%s
          AND mode='multibuy'
        ORDER BY last_seen_at DESC
        """,
        (asin,),
    )

    qualifying_candidates = []
    for promo in promo_rows:
        try:
            qty_required = int(promo.get("required_qty") or 0)
        except Exception:
            continue
        if qty_required <= 1:
            continue

        discount_pct = _parse_multibuy_discount_pct(promo.get("label"))
        if discount_pct is None:
            continue

        calc = _calc_multibuy_effective_unit(buy, qty_required, discount_pct)
        if not calc:
            continue

        basket_total_gbp, effective_unit_gbp, discount_value_gbp = calc

        p_v, r_v, p_nv, r_nv = calc_profit_roi_vat_logic(
            buy_price_incl_vat=effective_unit_gbp,
            sale_price=avg90,
            fba_fee=fba_fee,
            referral_fee=referral_fee,
            shipping_incl_vat=0.0,
            vat_registered=True,
            closing_fee=0.0,
        )

        qual_profitable, qual_reasons = _apply_common_filters(
            title=r["title"],
            buy_price_gbp=effective_unit_gbp,
            sale_price_gbp=avg90,
            roi_vat_pct=r_v,
            sellers=sellers,
            channel=channel,
            keepa_filter_reasons=keepa_filter_reasons,
        )

        if sales_ctx.get("sales_estimated"):
            qual_reasons = list(dict.fromkeys(list(qual_reasons) + ["sales_estimated_rank"]))
        elif not sales_ctx.get("sales_estimate_available"):
            qual_reasons = list(dict.fromkeys(list(qual_reasons) + ["sales_unknown"]))

        qualifying_candidates.append(
            {
                "asin": asin,
                "title": r["title"],
                "image_url": r["image_url"],
                "buy_price_gbp": round(buy, 2),
                "effective_unit_buy_price_gbp": round(effective_unit_gbp, 2),
                "keepa_avg90_gbp": round(avg90, 2),
                "sales_rank": r["sales_rank"],
                "est_sales_pm": sales_ctx.get("est_sales_pm"),
                "unique_sellers_count": sellers,
                "is_amazon_buy_price": is_amazon_buy_price,
                "channel": channel,
                "deal_type": "qualifying_discount",
                "fees_total_gbp": fees,
                "profit_vat_gbp": p_v,
                "roi_vat_pct": r_v,
                "profit_nonvat_gbp": p_nv,
                "roi_nonvat_pct": r_nv,
                "seller_id": buybox_seller_id or r["buybox_seller_id"],
                "profitable": qual_profitable,
                "reasons": qual_reasons,
                "graph_image_url": r["graph_image_url"],
                "scraper_qty_discount_hint": r.get("qty_discount_hint"),
                "keepa_final_ready": final_keepa_ready,
                "qty_required": qty_required,
                "qty_tier_label": promo.get("label") or f"Buy {qty_required}+ Save {discount_pct:g}%",
                "deal_total_buy_gbp": round(basket_total_gbp, 2),
                "deal_discount_pct": round(discount_pct, 2),
                "deal_discount_value_gbp": round(discount_value_gbp, 2),
                "manual_review": False,
                **(keepa_filter_metrics or {}),
            }
        )

    if qualifying_candidates:
        if not final_keepa_ready:
            for candidate in qualifying_candidates:
                candidate["profitable"] = False
                candidate["reasons"] = list(dict.fromkeys(list(candidate.get("reasons") or []) + ["awaiting_keepa_final_check"]))

        qualifying_candidates.sort(
            key=lambda c: (
                0 if c["profitable"] else 1,
                -c["roi_vat_pct"],
                -c["profit_vat_gbp"],
                c["qty_required"],
                c["effective_unit_buy_price_gbp"],
            )
        )
        out = qualifying_candidates[0]
        out = _apply_posting_route(out)
        out["deal_fingerprint"] = _fingerprint(
            [
                asin,
                out["channel"],
                out["deal_type"],
                round(out["buy_price_gbp"], 2),
                round(out["effective_unit_buy_price_gbp"], 2),
                round(avg90, 2),
                round(fees, 2),
                out["qty_required"],
                out.get("qty_tier_label"),
                out.get("manual_review"),
            ]
        )
        _upsert_eval(out)
        return out

    out = normal_candidate
    if not final_keepa_ready:
        out["profitable"] = False
        out["reasons"] = list(dict.fromkeys(list(out.get("reasons") or []) + ["awaiting_keepa_final_check"]))
    out = _apply_posting_route(out)
    out["deal_fingerprint"] = _fingerprint(
        [asin, out["channel"], deal_type, round(buy, 2), round(avg90, 2), round(fees, 2), sellers, out.get("manual_review")]
    )
    _upsert_eval(out)
    return out


def _store_eval(
    asin: str,
    profitable: bool,
    channel: Optional[str],
    deal_type: str,
    reasons: List[str],
    manual_review: bool = False,
):
    execute(
        """
        INSERT INTO deal_eval_latest(asin, profitable, channel, deal_type, reasons, manual_review, evaluated_at)
        VALUES (%s,%s,%s,%s,%s::jsonb,%s, now())
        ON CONFLICT (asin) DO UPDATE SET
            profitable=EXCLUDED.profitable,
            channel=EXCLUDED.channel,
            deal_type=EXCLUDED.deal_type,
            reasons=EXCLUDED.reasons,
            manual_review=EXCLUDED.manual_review,
            evaluated_at=EXCLUDED.evaluated_at
        """,
        (asin, profitable, channel, deal_type, json.dumps(reasons), manual_review),
    )


def _upsert_eval(out: Dict[str, Any]):
    execute(
        """
        INSERT INTO deal_eval_latest(
            asin, profitable, channel, deal_type, seller_id, is_amazon_buy_price, unique_sellers_count,
            buy_price_gbp, effective_unit_buy_price_gbp, keepa_avg90_gbp,
            keepa_buy_box_current_gbp, keepa_buy_box_avg7_gbp, keepa_buy_box_avg30_gbp, keepa_buy_box_avg90_gbp, keepa_buy_box_avg180_gbp,
            keepa_stale_near_current_pct_30d, keepa_is_dip, keepa_trend_ok, keepa_fresh_drop, keepa_stale_low,
            sales_rank, est_sales_pm, fees_total_gbp, profit_vat_gbp, roi_vat_pct, profit_nonvat_gbp, roi_nonvat_pct,
            qty_required, qty_tier_label, deal_fingerprint, reasons, manual_review, evaluated_at
        )
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,now())
        ON CONFLICT (asin) DO UPDATE SET
            profitable=EXCLUDED.profitable,
            channel=EXCLUDED.channel,
            deal_type=EXCLUDED.deal_type,
            seller_id=EXCLUDED.seller_id,
            is_amazon_buy_price=EXCLUDED.is_amazon_buy_price,
            unique_sellers_count=EXCLUDED.unique_sellers_count,
            buy_price_gbp=EXCLUDED.buy_price_gbp,
            effective_unit_buy_price_gbp=EXCLUDED.effective_unit_buy_price_gbp,
            keepa_avg90_gbp=EXCLUDED.keepa_avg90_gbp,
            keepa_buy_box_current_gbp=EXCLUDED.keepa_buy_box_current_gbp,
            keepa_buy_box_avg7_gbp=EXCLUDED.keepa_buy_box_avg7_gbp,
            keepa_buy_box_avg30_gbp=EXCLUDED.keepa_buy_box_avg30_gbp,
            keepa_buy_box_avg90_gbp=EXCLUDED.keepa_buy_box_avg90_gbp,
            keepa_buy_box_avg180_gbp=EXCLUDED.keepa_buy_box_avg180_gbp,
            keepa_stale_near_current_pct_30d=EXCLUDED.keepa_stale_near_current_pct_30d,
            keepa_is_dip=EXCLUDED.keepa_is_dip,
            keepa_trend_ok=EXCLUDED.keepa_trend_ok,
            keepa_fresh_drop=EXCLUDED.keepa_fresh_drop,
            keepa_stale_low=EXCLUDED.keepa_stale_low,
            sales_rank=EXCLUDED.sales_rank,
            est_sales_pm=EXCLUDED.est_sales_pm,
            fees_total_gbp=EXCLUDED.fees_total_gbp,
            profit_vat_gbp=EXCLUDED.profit_vat_gbp,
            roi_vat_pct=EXCLUDED.roi_vat_pct,
            profit_nonvat_gbp=EXCLUDED.profit_nonvat_gbp,
            roi_nonvat_pct=EXCLUDED.roi_nonvat_pct,
            qty_required=EXCLUDED.qty_required,
            qty_tier_label=EXCLUDED.qty_tier_label,
            deal_fingerprint=EXCLUDED.deal_fingerprint,
            reasons=EXCLUDED.reasons,
            manual_review=EXCLUDED.manual_review,
            evaluated_at=EXCLUDED.evaluated_at
        """,
        (
            out.get("asin"),
            out.get("profitable"),
            out.get("channel"),
            out.get("deal_type"),
            out.get("seller_id"),
            out.get("is_amazon_buy_price"),
            out.get("unique_sellers_count"),
            out.get("buy_price_gbp"),
            out.get("effective_unit_buy_price_gbp"),
            out.get("keepa_avg90_gbp"),
            out.get("keepa_buy_box_current_gbp"),
            out.get("keepa_buy_box_avg7_gbp"),
            out.get("keepa_buy_box_avg30_gbp"),
            out.get("keepa_buy_box_avg90_gbp"),
            out.get("keepa_buy_box_avg180_gbp"),
            out.get("keepa_stale_near_current_pct_30d"),
            out.get("keepa_is_dip"),
            out.get("keepa_trend_ok"),
            out.get("keepa_fresh_drop"),
            out.get("keepa_stale_low"),
            out.get("sales_rank"),
            out.get("est_sales_pm"),
            out.get("fees_total_gbp"),
            out.get("profit_vat_gbp"),
            out.get("roi_vat_pct"),
            out.get("profit_nonvat_gbp"),
            out.get("roi_nonvat_pct"),
            out.get("qty_required"),
            out.get("qty_tier_label"),
            out.get("deal_fingerprint"),
            json.dumps(out.get("reasons") or []),
            bool(out.get("manual_review")),
        ),
    )