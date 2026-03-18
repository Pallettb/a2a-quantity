from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import json
import urllib.parse

import requests

from .custom_graph import generate_keepa_chart_png
from .settings import SETTINGS


@dataclass(frozen=True)
class DiscordEmbedPackage:
    payload: dict[str, Any]
    graph_bytes: Optional[bytes] = None


def _webhook_for(channel: str) -> str:
    return {
        "a2a": SETTINGS.discord_webhook_a2a,
        "a2a_slow": getattr(SETTINGS, "discord_webhook_a2a_slow", ""),
        "3rd_party": SETTINGS.discord_webhook_3p,
        "business_leads": SETTINGS.discord_webhook_business,
        "manual_review": getattr(SETTINGS, "discord_webhook_manual_review", ""),
    }.get(channel, "")


def _role_for(channel: str) -> str:
    return {
        "a2a": SETTINGS.discord_role_a2a,
        "a2a_slow": getattr(SETTINGS, "discord_role_a2a_slow", ""),
        "3rd_party": SETTINGS.discord_role_3p,
        "business_leads": SETTINGS.discord_role_business,
        "manual_review": getattr(SETTINGS, "discord_role_manual_review", ""),
    }.get(channel, "")


def _fmt_money(v: Any) -> str:
    try:
        return f"£{float(v):.2f}"
    except Exception:
        return "£0.00"


def _fmt_rank(rank: Any) -> str:
    try:
        n = int(rank)
        if n <= 0:
            return "—"
        if n >= 1000:
            return f"{round(n / 1000)}k"
        return str(n)
    except Exception:
        return "—"


def _fmt_est_sales(monthly_sold: Any, estimated: bool = False) -> str:
    try:
        n = int(monthly_sold)
        if n <= 0:
            return "—"
        return f"≈{n:,}/mo" if estimated else f"{n:,}+/mo"
    except Exception:
        return "—"


def _fmt_sellers(v: Any) -> str:
    try:
        return str(int(v))
    except Exception:
        return "—"


def _manual_review_reason_lines(reasons: Any) -> list[str]:
    if not isinstance(reasons, list):
        return []

    interesting_prefixes = (
        "buybox_avg30_too_high_vs_avg90",
        "buybox_avg30_too_low_vs_avg90",
        "buybox_current_far_below_avg30",
        "buybox_current_far_below_avg90",
    )

    out = []
    for r in reasons:
        try:
            s = str(r)
        except Exception:
            continue
        if any(s.startswith(p) for p in interesting_prefixes):
            out.append(f"• {s}")
    return out[:8]


def build_arbi_style_payload(*, row: Dict[str, Any]) -> DiscordEmbedPackage:
    asin = (row.get("asin") or "").strip() or "N/A"
    channel = (row.get("channel") or "").strip()
    manual_review = bool(row.get("manual_review"))
    title = (row.get("title") or f"Product {asin}")

    if channel == "manual_review":
        title = f"{title}"

    safe_title = title[:256]

    url = (row.get("product_url") or "").strip() or None
    image_url = (row.get("image_url") or "").strip() or None

    sales_rank = row.get("sales_rank")
    est_sales = row.get("est_sales_pm")
    unique_sellers = row.get("unique_sellers_count")
    reasons = row.get("reasons") or []
    sales_estimated = any(str(r).startswith("sales_estimated_rank") for r in reasons)

    ref_sale_gbp = row.get("keepa_avg90_gbp")
    base_buy_gbp = row.get("buy_price_gbp")
    unit_buy_gbp = (
        row.get("effective_unit_buy_price_gbp")
        if row.get("effective_unit_buy_price_gbp") is not None
        else base_buy_gbp
    )

    profit_vat_unit = row.get("profit_vat_gbp")
    roi_vat_unit = row.get("roi_vat_pct")
    profit_non_unit = row.get("profit_nonvat_gbp")
    roi_non_unit = row.get("roi_nonvat_pct")

    required_qty = row.get("qty_required")
    tier_label = row.get("qty_tier_label")

    req_qty = max(1, int(required_qty or 1))
    is_deal = row.get("deal_type") in {"business_qty", "qualifying_discount"}
    show_deal_fields = bool(is_deal) and req_qty > 1
    deal_total_buy_gbp = row.get("deal_total_buy_gbp")
    total_buy_cost = (
        float(deal_total_buy_gbp)
        if deal_total_buy_gbp is not None
        else float(unit_buy_gbp or 0.0) * float(req_qty)
    )

    keepa_link = f"https://keepa.com/#!product/2-{asin}"
    selleramp_link = f"https://sas.selleramp.com/sas/lookup?search_term={asin}"
    google_q = urllib.parse.quote((row.get("title") or asin))
    google_link = f"https://www.google.com/search?q={google_q}"

    embed_fields: list[dict[str, Any]] = [
        {"name": "ASIN", "value": f"`{asin}` ❐", "inline": False},
        {
            "name": "Product Information",
            "value": "\n".join(
                [
                    f"Sales Rank: {_fmt_rank(sales_rank)}",
                    f"{'Est. Sales (Rank Est.)' if sales_estimated else 'Est. Sales'}: {_fmt_est_sales(est_sales, sales_estimated)}",
                    f"Unique Sellers: {_fmt_sellers(unique_sellers)}",
                ]
            ),
            "inline": False,
        },
        {
            "name": "Pricing Information",
            "value": "\n".join(
                [
                    f"Buy (incl. VAT): {_fmt_money(unit_buy_gbp)}",
                    f"90-Day Avg: {_fmt_money(ref_sale_gbp if ref_sale_gbp is not None else 0.0)}",
                ]
            ),
            "inline": False,
        },
    ]

    if show_deal_fields:
        deal_text = (tier_label or "").strip() or f"Must order ≥{req_qty} units"
        embed_fields.append({"name": "Deal", "value": deal_text, "inline": False})

        all_tiers = row.get("all_profitable_tiers") or []
        if all_tiers:
            lines = []
            for t in all_tiers:
                try:
                    qty = int(t.get("qty_required") or 0)
                except Exception:
                    qty = 0
                if qty <= 1:
                    continue
                lines.append(
                    f"{qty}+ | {_fmt_money(t.get('unit_buy_gbp'))} each | "
                    f"Total {_fmt_money(t.get('total_buy_gbp'))} | "
                    f"Profit {_fmt_money(t.get('profit_vat_gbp'))} | "
                    f"ROI {float(t.get('roi_vat_pct') or 0):.2f}%"
                )
            if lines:
                embed_fields.append(
                    {
                        "name": "Profitable Quantity Tiers",
                        "value": "\n".join(lines[:10]),
                        "inline": False,
                    }
                )

    embed_fields.append(
        {
            "name": "Profit & ROI (per unit)" if show_deal_fields else "Profit & ROI",
            "value": (
                f"VAT: {_fmt_money(profit_vat_unit)} | ROI: {float(roi_vat_unit or 0):.2f}%\n"
                f"Non-VAT: {_fmt_money(profit_non_unit)} | ROI: {float(roi_non_unit or 0):.2f}%"
            ),
            "inline": False,
        }
    )

    if show_deal_fields:
        embed_fields.append(
            {
                "name": "Deal Requirement",
                "value": "\n".join(
                    [
                        f"Must order ≥{req_qty} units",
                        f"Total ({req_qty} units): {_fmt_money(total_buy_cost)}",
                    ]
                ),
                "inline": False,
            }
        )

    embed_fields.append(
        {
            "name": "Links",
            "value": f"[Keepa]({keepa_link}) | [SellerAMP]({selleramp_link}) | [Google]({google_link})",
            "inline": False,
        }
    )

    EMBED_COLOR = 2829099

    embed: dict[str, Any] = {
        "title": safe_title,
        "color": EMBED_COLOR,
        "fields": embed_fields,
        "footer": {
            "text": "Mastermind Arbitrage - Amazon Bot",
            "icon_url": "https://cdn.discordapp.com/attachments/1266519400287174658/1268338281150419068/Copy_of_Mastermind.png",
        },
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    if url:
        embed["url"] = url
    if image_url:
        embed["thumbnail"] = {"url": image_url}

    graph_bytes: Optional[bytes] = None
    raw_product = row.get("keepa_raw") or row.get("raw")

    if isinstance(raw_product, dict) and raw_product:
        try:
            graph_bytes = generate_keepa_chart_png(raw_product, asin)
            if graph_bytes:
                embed["image"] = {"url": "attachment://ma_graph.png"}
        except Exception as e:
            print(f"[discord_notify] custom graph generation failed for ASIN={asin}: {e}")
            graph_bytes = None

    if not graph_bytes:
        graph_url = (row.get("graph_image_url") or "").strip() or None
        if graph_url:
            try:
                r = requests.get(graph_url, timeout=25)
                ct = (r.headers.get("Content-Type") or "").lower()
                if r.ok and r.content and ("image/png" in ct or "image" in ct):
                    graph_bytes = r.content
                    embed["image"] = {"url": "attachment://ma_graph.png"}
                else:
                    print(
                        f"[discord_notify] Keepa graph fetch failed for ASIN={asin}: "
                        f"status={r.status_code}, ct={ct}"
                    )
            except Exception as e:
                print(f"[discord_notify] Keepa graph fetch exception for ASIN={asin}: {e}")
                graph_bytes = None

    payload: dict[str, Any] = {"embeds": [embed]}

    role_id = (_role_for(channel) or "").strip()
    if role_id:
        payload["content"] = f"<@&{role_id}>"
        payload["allowed_mentions"] = {"roles": [role_id]}

    return DiscordEmbedPackage(payload=payload, graph_bytes=graph_bytes)


def _post_with_retry(webhook_url: str, pkg: DiscordEmbedPackage) -> requests.Response:
    last = None
    for _ in range(3):
        if pkg.graph_bytes:
            files = {
                "payload_json": (None, json.dumps(pkg.payload), "application/json"),
                "file": ("ma_graph.png", pkg.graph_bytes, "image/png"),
            }
            last = requests.post(webhook_url, files=files, timeout=30)
        else:
            last = requests.post(webhook_url, json=pkg.payload, timeout=30)

        if last.status_code != 429:
            return last

        try:
            data = last.json()
            retry_after = float(data.get("retry_after", 1.0))
        except Exception:
            retry_after = 1.0

        import time
        time.sleep(max(0.5, min(retry_after, 10.0)))

    return last


def post_deal(channel: str, row: Dict[str, Any]):
    wh = _webhook_for(channel)
    if not wh:
        raise RuntimeError(f"Webhook missing for channel {channel}")

    if not row.get("channel"):
        row = {**row, "channel": channel}

    pkg = build_arbi_style_payload(row=row)
    resp = _post_with_retry(wh, pkg)
    return getattr(resp, "status_code", None)