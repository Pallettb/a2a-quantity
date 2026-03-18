#!/usr/bin/env python3
from pathlib import Path
import sys
import time

sys.path.append(str(Path(__file__).resolve().parents[1]))

from core.logging_utils import configure_logging
from core.settings import SETTINGS
from core.queue import claim_jobs, mark_done, mark_retry, enqueue
from core.db import fetchall
from core.repos import should_post, should_post_asin_24h_same_buy, record_post
from core.discord_notify import post_deal
from core.evaluator import min_roi_vat_pct_for_buy, keepa_ready_for_final_check

log = configure_logging("discord_publisher")


def main():
    worker_id = f"pub-{int(time.time())}"

    while True:
        jobs = claim_jobs(worker_id, ["discord_publish"], SETTINGS.claim_limit)
        if not jobs:
            time.sleep(2)
            continue

        for job in jobs:
            try:
                rows = fetchall(
                    """
                    SELECT
                        e.*,
                        a.title,
                        a.image_url,
                        k.buy_box_current_gbp,
                        k.buy_box_avg30_gbp,
                        k.buy_box_avg90_gbp,
                        k.buy_box_low90_gbp,
                        k.graph_image_url,
                        k.raw AS keepa_raw,
                        ('https://www.amazon.co.uk/dp/' || a.asin) AS product_url,
                        ('https://keepa.com/#!product/2-' || a.asin) AS keepa_url,
                        ('https://www.google.com/search?q=' || a.asin) AS google_url,
                        ('https://selleramp.com') AS selleramp_url
                    FROM deal_eval_latest e
                    JOIN asin_state a ON a.asin = e.asin
                    LEFT JOIN keepa_cache k ON k.asin = e.asin
                    WHERE e.asin = %s
                      AND e.profitable = true
                      AND e.channel IN ('a2a', 'a2a_slow', '3rd_party', 'business_leads', 'manual_review')
                      AND e.buy_price_gbp IS NOT NULL
                      AND e.roi_vat_pct IS NOT NULL
                    """,
                    (job["asin"],),
                )

                if not rows:
                    mark_done(job["id"])
                    continue

                row = dict(rows[0])
                channel = row.get("channel")

                if not keepa_ready_for_final_check(row):
                    enqueue(
                        "keepa_enrich",
                        row["asin"],
                        priority=12,
                        payload={
                            "source": "discord_publisher",
                            "reason": "missing_final_keepa_fields",
                        },
                        dedupe_open=True,
                    )
                    log.info(
                        "skip asin=%s awaiting final Keepa-ready fields before publish",
                        row.get("asin"),
                    )
                    mark_done(job["id"])
                    continue

                if row.get("deal_type") == "business_qty":
                    tier_rows = fetchall(
                        """
                        SELECT qty_required, unit_buy_gbp, total_buy_gbp, profit_vat_gbp, roi_vat_pct, savings_text
                        FROM deal_eval_qty_tiers_latest
                        WHERE asin=%s
                        ORDER BY qty_required ASC
                        """,
                        (row["asin"],),
                    )
                    row["all_profitable_tiers"] = [dict(t) for t in tier_rows]

                try:
                    if channel != "manual_review":
                        roi_gate_buy = (
                            row.get("effective_unit_buy_price_gbp")
                            if row.get("effective_unit_buy_price_gbp") is not None
                            else row.get("buy_price_gbp")
                        )
                        buy = float(roi_gate_buy or 0.0)
                        roi_vat = float(row.get("roi_vat_pct") or 0.0)
                        min_roi = min_roi_vat_pct_for_buy(buy)

                        if roi_vat < min_roi:
                            log.info(
                                "skip asin=%s ROI threshold failed roi_vat_pct=%.2f < min=%.2f (buy=%.2f)",
                                row.get("asin"),
                                roi_vat,
                                min_roi,
                                buy,
                            )
                            mark_done(job["id"])
                            continue
                except Exception:
                    log.info(
                        "skip asin=%s could not validate ROI threshold",
                        row.get("asin"),
                    )
                    mark_done(job["id"])
                    continue

                fingerprint = row.get("deal_fingerprint")

                if not should_post(row["asin"], channel, fingerprint):
                    log.info("dedupe skip asin=%s channel=%s", row["asin"], channel)
                    mark_done(job["id"])
                    continue

                buy_for_24h = row.get("buy_price_gbp")
                if row.get("effective_unit_buy_price_gbp") is not None:
                    buy_for_24h = row.get("effective_unit_buy_price_gbp")

                if not should_post_asin_24h_same_buy(row["asin"], channel, buy_for_24h):
                    log.info(
                        "asin24h skip asin=%s channel=%s buy=%s",
                        row["asin"],
                        channel,
                        buy_for_24h,
                    )
                    mark_done(job["id"])
                    continue

                if channel in ("a2a", "a2a_slow") and not bool(row.get("is_amazon_buy_price")):
                    log.warning(
                        "skip asin=%s channel=%s because is_amazon_buy_price=false",
                        row.get("asin"),
                        channel,
                    )
                    mark_done(job["id"])
                    continue

                log.info(
                    "publish asin=%s channel=%s manual_review=%s graph_image_url=%s",
                    row["asin"],
                    channel,
                    row.get("manual_review"),
                    row.get("graph_image_url"),
                )

                post_deal(channel, row)
                record_post(channel, row.get("deal_type"), fingerprint, row["asin"], row)
                mark_done(job["id"])
                log.info("posted asin=%s channel=%s", row["asin"], channel)

            except Exception as e:
                mark_retry(job["id"], str(e), 180)
                log.exception("publish fail asin=%s err=%s", job.get("asin"), e)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("discord_publisher stopped by operator")