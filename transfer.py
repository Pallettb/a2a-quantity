#!/usr/bin/env python3
from pathlib import Path
import json
import re
from collections import Counter

import openpyxl
import psycopg2

DSN = "postgresql://dealuser:DealPipe_9vK7!mQ2%23tR8@localhost:5432/dealsdb"

XLSX_PATHS = sorted(str(p) for p in Path("/root/A2A-Project/keepa").glob("*.xlsx"))


def clean_text(v):
    if v is None:
        return None
    s = str(v).strip()
    return s if s else None


def to_int(v):
    if v is None or v == "":
        return None
    try:
        if isinstance(v, str):
            v = v.replace(",", "").strip()
        return int(float(v))
    except Exception:
        return None


def to_float(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)

    s = str(v).strip()
    if not s:
        return None

    s = s.replace(",", "")
    s = s.replace("£", "").replace("$", "").replace("€", "")
    s = s.replace("%", "").strip()

    m = re.search(r"-?\d+(?:\.\d+)?", s)
    if not m:
        return None

    try:
        return float(m.group(0))
    except Exception:
        return None


def first_image_only(v):
    s = clean_text(v)
    if not s:
        return None
    return s.split(";")[0].strip()


def referral_pct_to_fraction(v):
    """
    Supports both:
    - 15   -> 0.15
    - 0.15 -> 0.15
    """
    if v is None:
        return None
    if v > 1:
        return v / 100.0
    return v


def load_rows_from_xlsx(path):
    wb = openpyxl.load_workbook(path, data_only=True, read_only=True)
    ws = wb[wb.sheetnames[0]]

    rows = ws.iter_rows(values_only=True)
    headers = list(next(rows))
    header_map = {str(h).strip(): i for i, h in enumerate(headers) if h is not None}

    required_headers = [
        "ASIN",
        "Buy Box: 90 days avg.",
        "FBA Pick&Pack Fee",
    ]
    missing_headers = [h for h in required_headers if h not in header_map]
    if missing_headers:
        wb.close()
        raise ValueError(f"{path} missing required columns: {missing_headers}")

    def get(row, name):
        if name not in header_map:
            return None
        idx = header_map[name]
        if idx >= len(row):
            return None
        return row[idx]

    data = {}
    stats = {
        "file_name": Path(path).name,
        "rows_seen": 0,
        "rows_valid": 0,
        "rows_skipped": 0,
        "missing_any_required": 0,
        "missing_counts": Counter(),
        "rows_with_multiple_missing_fields": 0,
        "duplicate_asins_within_file": 0,
    }

    for row in rows:
        stats["rows_seen"] += 1

        asin = clean_text(get(row, "ASIN"))
        bought_past_month_min = to_int(get(row, "Bought in past month"))
        buy_box_avg90_gbp = to_float(get(row, "Buy Box: 90 days avg."))
        referral_fee_pct_raw = to_float(get(row, "Referral Fee %"))
        fba_fee_gbp = to_float(get(row, "FBA Pick&Pack Fee"))

        missing_fields = []
        if not asin:
            missing_fields.append("ASIN")
        if buy_box_avg90_gbp is None:
            missing_fields.append("Buy Box: 90 days avg.")
        if fba_fee_gbp is None:
            missing_fields.append("FBA Pick&Pack Fee")

        if missing_fields:
            stats["rows_skipped"] += 1
            stats["missing_any_required"] += 1
            if len(missing_fields) > 1:
                stats["rows_with_multiple_missing_fields"] += 1
            for field in missing_fields:
                stats["missing_counts"][field] += 1
            continue

        title = clean_text(get(row, "Title"))
        image_url = first_image_only(get(row, "Image"))
        sales_rank_current = to_int(get(row, "Sales Rank: Current"))
        sales_rank_avg90 = to_int(get(row, "Sales Rank: 90 days avg."))
        buy_box_current_gbp = to_float(get(row, "Buy Box: Current"))
        buy_box_avg30_gbp = to_float(get(row, "Buy Box: 30 days avg."))
        new_offer_count_current = to_int(get(row, "New Offer Count: Current"))
        total_offer_count = to_int(get(row, "Total Offer Count"))
        amazon_current_gbp = to_float(get(row, "Amazon: Current"))
        amazon_avg90_gbp = to_float(get(row, "Amazon: 90 days avg."))
        new_current_gbp = to_float(get(row, "New: Current"))
        new_avg90_gbp = to_float(get(row, "New: 90 days avg."))
        new_3p_fba_current_gbp = to_float(get(row, "New, 3rd Party FBA: Current"))
        new_3p_fba_avg90_gbp = to_float(get(row, "New, 3rd Party FBA: 90 days avg."))
        new_3p_fbm_current_gbp = to_float(get(row, "New, 3rd Party FBM: Current"))
        new_3p_fbm_avg90_gbp = to_float(get(row, "New, 3rd Party FBM: 90 days avg."))
        brand = clean_text(get(row, "Brand"))
        ean = clean_text(get(row, "Product Codes: EAN"))
        categories_root = clean_text(get(row, "Categories: Root"))
        categories_sub = clean_text(get(row, "Categories: Sub"))
        url_slug = clean_text(get(row, "URL: URL slug"))

        referral_fee_pct_fraction = referral_pct_to_fraction(referral_fee_pct_raw)

        estimated_sell_price_gbp = buy_box_avg90_gbp
        referral_fee_gbp = 0.00
        total_fees_gbp = round(fba_fee_gbp, 2)

        if asin in data:
            stats["duplicate_asins_within_file"] += 1

        data[asin] = {
            "asin": asin,
            "title": title,
            "image_url": image_url,
            "bought_past_month_min": bought_past_month_min,
            "sales_rank_current": sales_rank_current,
            "sales_rank_avg90": sales_rank_avg90,
            "buy_box_current_gbp": buy_box_current_gbp,
            "buy_box_avg30_gbp": buy_box_avg30_gbp,
            "buy_box_avg90_gbp": buy_box_avg90_gbp,
            "referral_fee_pct_raw": referral_fee_pct_raw,
            "referral_fee_pct_fraction": referral_fee_pct_fraction,
            "fba_fee_gbp": fba_fee_gbp,
            "referral_fee_gbp": referral_fee_gbp,
            "total_fees_gbp": total_fees_gbp,
            "estimated_sell_price_gbp": estimated_sell_price_gbp,
            "new_offer_count_current": new_offer_count_current,
            "total_offer_count": total_offer_count,
            "amazon_current_gbp": amazon_current_gbp,
            "amazon_avg90_gbp": amazon_avg90_gbp,
            "new_current_gbp": new_current_gbp,
            "new_avg90_gbp": new_avg90_gbp,
            "new_3p_fba_current_gbp": new_3p_fba_current_gbp,
            "new_3p_fba_avg90_gbp": new_3p_fba_avg90_gbp,
            "new_3p_fbm_current_gbp": new_3p_fbm_current_gbp,
            "new_3p_fbm_avg90_gbp": new_3p_fbm_avg90_gbp,
            "brand": brand,
            "ean": ean,
            "categories_root": categories_root,
            "categories_sub": categories_sub,
            "url_slug": url_slug,
            "source_file": Path(path).name,
        }
        stats["rows_valid"] += 1

    wb.close()
    stats["unique_valid_asins_in_file"] = len(data)
    return data, stats


def main():
    merged = {}
    total_rows_seen = 0
    total_rows_skipped = 0
    file_summaries = []
    overwritten_by_later_file = 0
    overwritten_examples = []

    for path in XLSX_PATHS:
        p = Path(path)
        if not p.exists():
            raise FileNotFoundError(f"Missing file: {p}")

        rows, stats = load_rows_from_xlsx(str(p))
        total_rows_seen += stats["rows_seen"]
        total_rows_skipped += stats["rows_skipped"]
        file_summaries.append(stats)

        for asin, item in rows.items():
            if asin in merged:
                overwritten_by_later_file += 1
                if len(overwritten_examples) < 20:
                    overwritten_examples.append(
                        f"{asin}: {merged[asin].get('source_file')} -> {item.get('source_file')}"
                    )
            merged[asin] = item

    conn = psycopg2.connect(DSN)
    conn.autocommit = False

    inserted_state = 0
    updated_state = 0
    seeded_keepa = 0
    seeded_fees = 0

    try:
        with conn, conn.cursor() as cur:
            for asin, item in merged.items():
                cur.execute(
                    """
                    INSERT INTO asin_state (
                        asin,
                        title,
                        image_url,
                        bought_past_month_min,
                        source_seen_at,
                        last_scraper_seen_at,
                        next_spapi_check_at,
                        next_keepa_check_at,
                        status
                    )
                    VALUES (
                        %s, %s, %s, %s,
                        now(), now(),
                        NULL, now() + interval '15 days',
                        'new'
                    )
                    ON CONFLICT (asin) DO UPDATE SET
                        title = COALESCE(EXCLUDED.title, asin_state.title),
                        image_url = COALESCE(EXCLUDED.image_url, asin_state.image_url),
                        bought_past_month_min = COALESCE(EXCLUDED.bought_past_month_min, asin_state.bought_past_month_min),
                        last_scraper_seen_at = now(),
                        next_spapi_check_at = NULL,
                        next_keepa_check_at = now() + interval '15 days',
                        status = 'new',
                        last_eval_reason = NULL
                    RETURNING (xmax = 0) AS inserted
                    """,
                    (
                        item["asin"],
                        item["title"],
                        item["image_url"],
                        item["bought_past_month_min"],
                    ),
                )
                if cur.fetchone()[0]:
                    inserted_state += 1
                else:
                    updated_state += 1

                raw_payload = {
                    "source": "keepa_product_finder_xlsx",
                    "source_file": item.get("source_file"),
                    "title": item["title"],
                    "image_url": item["image_url"],
                    "bought_in_past_month": item["bought_past_month_min"],
                    "sales_rank_current": item["sales_rank_current"],
                    "sales_rank_avg90": item["sales_rank_avg90"],
                    "buy_box_current_gbp": item["buy_box_current_gbp"],
                    "buy_box_avg30_gbp": item["buy_box_avg30_gbp"],
                    "buy_box_avg90_gbp": item["buy_box_avg90_gbp"],
                    "referral_fee_pct_raw": item["referral_fee_pct_raw"],
                    "referral_fee_pct_fraction": item["referral_fee_pct_fraction"],
                    "fba_fee_gbp": item["fba_fee_gbp"],
                    "new_offer_count_current": item["new_offer_count_current"],
                    "total_offer_count": item["total_offer_count"],
                    "amazon_current_gbp": item["amazon_current_gbp"],
                    "amazon_avg90_gbp": item["amazon_avg90_gbp"],
                    "new_current_gbp": item["new_current_gbp"],
                    "new_avg90_gbp": item["new_avg90_gbp"],
                    "new_3p_fba_current_gbp": item["new_3p_fba_current_gbp"],
                    "new_3p_fba_avg90_gbp": item["new_3p_fba_avg90_gbp"],
                    "new_3p_fbm_current_gbp": item["new_3p_fbm_current_gbp"],
                    "new_3p_fbm_avg90_gbp": item["new_3p_fbm_avg90_gbp"],
                    "brand": item["brand"],
                    "ean": item["ean"],
                    "categories_root": item["categories_root"],
                    "categories_sub": item["categories_sub"],
                    "url_slug": item["url_slug"],
                }

                cur.execute(
                    """
                    INSERT INTO keepa_cache (
                        asin,
                        avg90_gbp,
                        sales_rank,
                        keepa_spm,
                        buy_box_current_gbp,
                        buy_box_avg30_gbp,
                        buy_box_avg90_gbp,
                        referral_fee_pct,
                        raw,
                        fetched_at,
                        expires_at
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb,
                        now(), now() + interval '15 days'
                    )
                    ON CONFLICT (asin) DO UPDATE SET
                        avg90_gbp = EXCLUDED.avg90_gbp,
                        sales_rank = COALESCE(EXCLUDED.sales_rank, keepa_cache.sales_rank),
                        keepa_spm = COALESCE(EXCLUDED.keepa_spm, keepa_cache.keepa_spm),
                        buy_box_current_gbp = COALESCE(EXCLUDED.buy_box_current_gbp, keepa_cache.buy_box_current_gbp),
                        buy_box_avg30_gbp = COALESCE(EXCLUDED.buy_box_avg30_gbp, keepa_cache.buy_box_avg30_gbp),
                        buy_box_avg90_gbp = EXCLUDED.buy_box_avg90_gbp,
                        referral_fee_pct = COALESCE(EXCLUDED.referral_fee_pct, keepa_cache.referral_fee_pct),
                        raw = COALESCE(keepa_cache.raw, '{}'::jsonb) || EXCLUDED.raw,
                        fetched_at = now(),
                        expires_at = now() + interval '15 days'
                    """,
                    (
                        item["asin"],
                        item["buy_box_avg90_gbp"],
                        item["sales_rank_current"],
                        item["bought_past_month_min"],
                        item["buy_box_current_gbp"],
                        item["buy_box_avg30_gbp"],
                        item["buy_box_avg90_gbp"],
                        item["referral_fee_pct_fraction"],
                        json.dumps(raw_payload),
                    ),
                )
                seeded_keepa += 1

                cur.execute(
                    """
                    INSERT INTO spapi_fees_latest (
                        asin,
                        estimated_sell_price_gbp,
                        referral_fee_gbp,
                        fba_fee_gbp,
                        total_fees_gbp,
                        raw,
                        fetched_at
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s::jsonb, now()
                    )
                    ON CONFLICT (asin) DO UPDATE SET
                        estimated_sell_price_gbp = EXCLUDED.estimated_sell_price_gbp,
                        referral_fee_gbp = EXCLUDED.referral_fee_gbp,
                        fba_fee_gbp = EXCLUDED.fba_fee_gbp,
                        total_fees_gbp = EXCLUDED.total_fees_gbp,
                        raw = COALESCE(spapi_fees_latest.raw, '{}'::jsonb) || EXCLUDED.raw,
                        fetched_at = now()
                    """,
                    (
                        item["asin"],
                        item["estimated_sell_price_gbp"],
                        item["referral_fee_gbp"],
                        item["fba_fee_gbp"],
                        item["total_fees_gbp"],
                        json.dumps(
                            {
                                "source": "keepa_product_finder_xlsx",
                                "source_file": item.get("source_file"),
                                "estimated_sell_price_basis": "buy_box_90_day_avg",
                                "buy_box_avg90_gbp": item["buy_box_avg90_gbp"],
                                "referral_fee_pct_raw": item["referral_fee_pct_raw"],
                                "referral_fee_pct_fraction": item["referral_fee_pct_fraction"],
                                "referral_fee_ignored": True,
                            }
                        ),
                    ),
                )
                seeded_fees += 1

        print("DONE")
        print(f"Files found:                 {len(XLSX_PATHS)}")
        print(f"Rows seen across files:      {total_rows_seen}")
        print(f"Rows skipped:                {total_rows_skipped}")
        print(f"Unique ASINs loaded:         {len(merged)}")
        print(f"asin_state inserted:         {inserted_state}")
        print(f"asin_state updated:          {updated_state}")
        print(f"keepa_cache rows seeded:     {seeded_keepa}")
        print(f"spapi_fees_latest seeded:    {seeded_fees}")
        print(f"Overwritten by later file:   {overwritten_by_later_file}")

        if overwritten_examples:
            print("\nDUPLICATE ASIN OVERWRITE EXAMPLES (first 20)")
            for example in overwritten_examples:
                print(f"  - {example}")

        print("\nPER-FILE SUMMARY")
        for s in file_summaries:
            print(f"\n{s['file_name']}")
            print(f"  Rows seen:                 {s['rows_seen']}")
            print(f"  Valid rows:                {s['rows_valid']}")
            print(f"  Skipped rows:              {s['rows_skipped']}")
            print(f"  Unique valid ASINs:        {s['unique_valid_asins_in_file']}")
            print(f"  Duplicate ASINs in file:   {s['duplicate_asins_within_file']}")
            print(f"  Missing any required:      {s['missing_any_required']}")
            print(f"  Missing multiple fields:   {s['rows_with_multiple_missing_fields']}")

            if s["missing_counts"]:
                print("  Missing field counts:")
                for field, count in s["missing_counts"].most_common():
                    print(f"    - {field}: {count}")
            else:
                print("  Missing field counts:")
                print("    - None")

    finally:
        conn.close()


if __name__ == "__main__":
    main()