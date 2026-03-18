#!/usr/bin/env python3
# src/workers/amazon_asin_scraper_worker.py
#
# Bridge scraper (runs on the VPS that can scrape, writes into main VPS DB):
# - NO core/*
# - NO src.db.queries
# - Writes to NEW pipeline schema: asin_state + scan_jobs
#
# DB env:
#   Uses STATE_DB_URL first, else PG_DSN, else DATABASE_URL
#
# IMPORTANT:
#   This assumes your MAIN DB already has:
#     - asin_state
#     - scan_jobs
#
# NOTE ABOUT EARLY EVALS:
#   This worker intentionally DOES NOT queue `deal_evaluate`.
#   It should only seed upstream jobs (`spapi_offers_scan`, `keepa_enrich`) and
#   let the main app decide when an ASIN is actually ready for evaluation.

import os
import time
import json
import re
import random
import asyncio
import logging
from pathlib import Path
from typing import Any, Optional

import httpx
import psycopg2
from psycopg2.pool import SimpleConnectionPool
from dotenv import load_dotenv

print("SCRAPER PID:", os.getpid())

# Load .env from repo root (…/src/workers -> repo root is parents[2])
PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")
load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("amazon_scraper_bridge")


# ----------------- helpers -----------------
def _env_bool(name: str, default: bool = False) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "y", "on")


def _mask_dsn(dsn: str) -> str:
    if not dsn:
        return ""
    return re.sub(r"(postgres(?:ql)?://[^:]+:)([^@]+)(@)", r"\1***\3", dsn)


def _get_dsn() -> str:
    return (
        os.getenv("STATE_DB_URL", "").strip()
        or os.getenv("PG_DSN", "").strip()
        or os.getenv("DATABASE_URL", "").strip()
    )


DSN = _get_dsn()
if not DSN:
    raise RuntimeError("No DB DSN set. Set STATE_DB_URL (preferred) or PG_DSN or DATABASE_URL.")

print("✅ Using DB DSN:", _mask_dsn(DSN))


# ----------------- Proxy (ENV Controlled) -----------------
USE_PROXY = _env_bool("SCRAPER_USE_PROXY", False)
PROXY_URL = (os.getenv("SCRAPER_PROXY_URL", "") or "").strip()
if USE_PROXY and not PROXY_URL:
    raise RuntimeError("SCRAPER_USE_PROXY=true but SCRAPER_PROXY_URL is empty/missing in .env")


# ---------------- CONFIG (env first, json second) ----------------
def _load_node_ids_from_json() -> list[str]:
    nodes_path = PROJECT_ROOT / "data" / "amazon_nodes.json"
    if not nodes_path.exists():
        return []

    try:
        data = json.loads(nodes_path.read_text(encoding="utf-8"))
    except Exception:
        return []

    if not isinstance(data, dict):
        return []

    wanted_groups = [g.strip() for g in os.getenv("AMAZON_NODE_GROUPS", "").split(",") if g.strip()]
    node_ids: list[str] = []

    if wanted_groups:
        lower_map = {str(k).lower(): k for k in data.keys()}
        for g in wanted_groups:
            key = lower_map.get(g.lower())
            if key is None:
                continue
            vals = data.get(key)
            if isinstance(vals, list):
                node_ids.extend([str(x).strip() for x in vals])
    else:
        for vals in data.values():
            if isinstance(vals, list):
                node_ids.extend([str(x).strip() for x in vals])

    seen: set[str] = set()
    cleaned: list[str] = []
    for n in node_ids:
        if n.isdigit() and n not in seen:
            seen.add(n)
            cleaned.append(n)

    return cleaned


def _get_node_ids() -> list[str]:
    env_nodes = [x.strip() for x in os.getenv("AMAZON_NODE_IDS", "").split(",") if x.strip().isdigit()]
    if env_nodes:
        return env_nodes
    return _load_node_ids_from_json()


NODE_IDS = _get_node_ids()
if not NODE_IDS:
    raise RuntimeError("No node IDs loaded. Ensure data/amazon_nodes.json exists OR set AMAZON_NODE_IDS in .env")

BASE_URL = os.getenv("AMAZON_BASE_URL", "https://www.amazon.co.uk/s")

UA = os.getenv(
    "AMAZON_UA",
    "Mozilla/5.0 (Linux; Android 16; sdk_gphone64_x86_64 Build/BE4B.251210.005; wv) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/134.0.6998.135 Mobile Safari/537.36",
)

COOKIES = os.getenv("AMAZON_COOKIES", "")

CONCURRENCY = int(os.getenv("SCRAPER_CONCURRENCY", "3"))
MAX_EMPTY_PAGES = int(os.getenv("SCRAPER_MAX_EMPTY_PAGES", "3"))
MAX_PAGES_PER_NODE = int(os.getenv("SCRAPER_MAX_PAGES_PER_NODE", "50"))

MIN_SLEEP = float(os.getenv("SCRAPER_MIN_SLEEP", "0.6"))
MAX_SLEEP = float(os.getenv("SCRAPER_MAX_SLEEP", "1.2"))

DB_BATCH_COMMIT = int(os.getenv("SCRAPER_DB_COMMIT_BATCH", "50"))

PRICE_CAP_PENCE = int(os.getenv("AMAZON_PRICE_CAP_PENCE", "25000"))
PRICE_MIN_PENCE = int(os.getenv("AMAZON_PRICE_MIN_PENCE", "0"))

AMAZON_SELLER_ID = os.getenv("AMAZON_SELLER_ID", "A3P5ROKL5A1OLE")

DEALS_ONLY = _env_bool("SCRAPER_DEALS_ONLY", False)
DEAL_TYPE_RNID = os.getenv("SCRAPER_DEAL_TYPE_RNID", "26901100031").strip()

PARSE_SPM = _env_bool("SCRAPER_PARSE_SPM", True)
PARSE_PRICE = _env_bool("SCRAPER_PARSE_PRICE", True)
PARSE_RRP = _env_bool("SCRAPER_PARSE_RRP", True)

# Default: strict gate like your new script (only seed if BOTH RRP + SPM present)
REQUIRE_RRP_AND_SPM = _env_bool("SCRAPER_REQUIRE_RRP_AND_SPM", True)


# ---------------- parsing regex ----------------
ASIN_RE = re.compile(r'data-asin="([A-Z0-9]{10})"')
SPLIT_CARD_RE = re.compile(r'data-component-type="s-search-result"')

_CCY = r"(?:£|&pound;|\u00a3)"

BOUGHT_PAST_MONTH_RE = re.compile(
    r'([0-9]{1,3}(?:[.,][0-9]{1,3})?)(\s*[Kk])?\s*\+\s*bought in past month',
    re.IGNORECASE,
)

PRICE_RECIPE_REGION_RE = re.compile(r'data-cy="price-recipe"', re.IGNORECASE)
PRICE_FROM_PRICE_RECIPE_RE = re.compile(
    rf'class="a-price"[^>]*>.*?<span class="a-offscreen">\s*{_CCY}\s*([0-9]+(?:\.[0-9]{{1,2}})?)\s*</span>',
    re.IGNORECASE | re.DOTALL,
)

RRP_RE_1 = re.compile(
    rf'a-offscreen">\s*RRP:\s*{_CCY}\s*([0-9]+(?:\.[0-9]{{1,2}})?)\s*<',
    re.IGNORECASE | re.DOTALL,
)
RRP_RE_2 = re.compile(
    rf'RRP:\s*</span>\s*<span class="a-price[^"]*"[^>]*>\s*<span class="a-offscreen">\s*{_CCY}\s*([0-9]+(?:\.[0-9]{{1,2}})?)\s*</span>',
    re.IGNORECASE | re.DOTALL,
)


def _is_captcha_page(text: str) -> bool:
    if not text:
        return False
    return (
        "Enter the characters you see below" in text
        or "api-services-support@amazon.com" in text
        or "/errors/validateCaptcha" in text
    )


def _build_rh(node_id: str) -> str:
    parts = [
        f"n:{node_id}",
        f"p_36:{PRICE_MIN_PENCE}-{PRICE_CAP_PENCE}",
        f"p_6:{AMAZON_SELLER_ID}",
    ]
    if DEALS_ONLY and DEAL_TYPE_RNID.isdigit():
        parts.append(f"p_n_deal_type:{DEAL_TYPE_RNID}")
    return ",".join(parts)


def extract_asins(html: str) -> list[str]:
    asins = ASIN_RE.findall(html or "")
    return [a for a in asins if a != "0000000000"]


def _split_cards(html: str) -> list[str]:
    if not html:
        return []
    starts = [m.start() for m in SPLIT_CARD_RE.finditer(html)]
    if not starts:
        return []
    out: list[str] = []
    for i, st in enumerate(starts):
        en = starts[i + 1] if i + 1 < len(starts) else len(html)
        out.append(html[st:en])
    return out


def _parse_int_from_bought_text(num_str: str, is_k: bool) -> int:
    s = num_str.replace(",", ".")
    try:
        val = float(s)
    except Exception:
        return 0
    return int(val * 1000) if is_k else int(val)


def _price_region(chunk: str) -> str:
    m = PRICE_RECIPE_REGION_RE.search(chunk)
    if not m:
        return ""
    i = m.start()
    return chunk[i : i + 12000]


def _parse_float_price(s: str) -> Optional[float]:
    if not s:
        return None
    try:
        return float(s.replace(",", ""))
    except Exception:
        return None


def extract_faceout_metadata(html: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}

    for chunk in _split_cards(html):
        m_asin = ASIN_RE.search(chunk)
        if not m_asin:
            continue
        asin = m_asin.group(1)
        if asin == "0000000000":
            continue

        meta: dict[str, Any] = {}

        # price/rrp from price-recipe region
        region = _price_region(chunk)
        if region:
            if PARSE_PRICE:
                m_price = PRICE_FROM_PRICE_RECIPE_RE.search(region)
                if m_price:
                    v = _parse_float_price(m_price.group(1))
                    if v is not None:
                        meta["price_gbp"] = v
            if PARSE_RRP:
                m_rrp = RRP_RE_1.search(region) or RRP_RE_2.search(region)
                if m_rrp:
                    v = _parse_float_price(m_rrp.group(1))
                    if v is not None:
                        meta["rrp_gbp"] = v

        # bought past month
        if PARSE_SPM:
            m_spm = BOUGHT_PAST_MONTH_RE.search(chunk)
            if m_spm:
                num = m_spm.group(1)
                is_k = bool(m_spm.group(2))
                spm_val = _parse_int_from_bought_text(num, is_k)
                if spm_val > 0:
                    meta["bought_past_month_min"] = spm_val

        if meta:
            out[asin] = meta

    return out


# ---------------- DB (new pipeline schema) ----------------
_pool: Optional[SimpleConnectionPool] = None


def _get_pool() -> SimpleConnectionPool:
    global _pool
    if _pool is None:
        _pool = SimpleConnectionPool(minconn=1, maxconn=5, dsn=DSN)
    return _pool


class _ConnCtx:
    def __enter__(self):
        self.pool = _get_pool()
        self.conn = self.pool.getconn()
        self.conn.autocommit = False
        return self.conn

    def __exit__(self, exc_type, exc, tb):
        try:
            if exc_type is None:
                self.conn.commit()
            else:
                self.conn.rollback()
        finally:
            self.pool.putconn(self.conn)


def get_conn():
    return _ConnCtx()


def _queue_job_once(cur, asin: str, job_type: str, priority: int) -> None:
    cur.execute(
        """
        INSERT INTO scan_jobs(job_type, asin, priority, payload)
        SELECT %s, %s, %s, '{}'::jsonb
        WHERE NOT EXISTS (
          SELECT 1
          FROM scan_jobs
          WHERE asin = %s
            AND job_type = %s
            AND status IN ('queued','processing')
        )
        """,
        (job_type, asin, priority, asin, job_type),
    )


def _upsert_asin_state_and_queue(conn, asins: list[str], faceout_rows: list[dict[str, Any]], source_name: str) -> int:
    faceout_by_asin: dict[str, dict[str, Any]] = {r["asin"]: r for r in faceout_rows if r.get("asin")}

    unique_asins: list[str] = []
    seen: set[str] = set()
    for a in asins:
        aa = str(a or "").upper().strip()
        if aa and aa not in seen:
            seen.add(aa)
            unique_asins.append(aa)

    inserted = 0
    with conn.cursor() as cur:
        for asin in unique_asins:
            meta = faceout_by_asin.get(asin, {})

            buy_price = meta.get("price_gbp")
            rrp = meta.get("rrp_gbp")
            spm = meta.get("bought_past_month_min")

            if REQUIRE_RRP_AND_SPM:
                if rrp is None or spm is None:
                    continue
            else:
                if rrp is None and spm is None and buy_price is None:
                    continue

            cur.execute(
                """
                INSERT INTO asin_state(
                  asin, buy_price_gbp, rrp_gbp, bought_past_month_min,
                  source_seen_at, last_scraper_seen_at, updated_at
                )
                VALUES (%s,%s,%s,%s, now(), now(), now())
                ON CONFLICT (asin) DO UPDATE SET
                  buy_price_gbp = COALESCE(EXCLUDED.buy_price_gbp, asin_state.buy_price_gbp),
                  rrp_gbp = COALESCE(EXCLUDED.rrp_gbp, asin_state.rrp_gbp),
                  bought_past_month_min = COALESCE(EXCLUDED.bought_past_month_min, asin_state.bought_past_month_min),
                  source_seen_at = now(),
                  last_scraper_seen_at = now(),
                  updated_at = now()
                """,
                (asin, buy_price, rrp, spm),
            )
            inserted += 1

            # Intentionally do NOT queue deal_evaluate here.
            # This bridge should only seed upstream enrichment/scans.
            _queue_job_once(cur, asin, "spapi_offers_scan", 10)
            _queue_job_once(cur, asin, "keepa_enrich", 20)

    return inserted


async def scrape_page(
    client: httpx.AsyncClient,
    page: int,
    sem: asyncio.Semaphore,
    node_id: str,
) -> tuple[int, list[str], dict[str, dict[str, Any]], Optional[str]]:
    async with sem:
        # IMPORTANT: keep the same params as your WORKING script (NO "s" param)
        params = {
            "rh": _build_rh(node_id),
            "page": str(page),
            "ni": "1",
            "language": "en_GB",
            "dc": "1",
        }
        headers = {
            "user-agent": UA,
            "x-requested-with": "com.amazon.mShop.android.shopping",
        }
        if COOKIES:
            headers["cookie"] = COOKIES

        try:
            r = await client.get(BASE_URL, params=params, headers=headers)
            if r.status_code != 200:
                return page, [], {}, f"HTTP {r.status_code}"
            if _is_captcha_page(r.text):
                return page, [], {}, "CAPTCHA"

            asins = extract_asins(r.text)
            faceout = extract_faceout_metadata(r.text)
            return page, asins, faceout, None
        except Exception as e:
            return page, [], {}, f"ERR: {e}"


async def _db_upsert_async(asins: list[str], faceout_rows: list[dict[str, Any]], source_name: str) -> int:
    def _do():
        with get_conn() as conn:
            return _upsert_asin_state_and_queue(conn, asins, faceout_rows, source_name)

    return await asyncio.to_thread(_do)


async def run() -> None:
    found_set: set[str] = set()
    total_inserted = 0

    start_time = time.time()
    sem = asyncio.Semaphore(CONCURRENCY)

    print("\n✅ Starting Amazon ASIN seed scrape (bridge)")
    print(f"✅ Repo root: {PROJECT_ROOT}")
    print(f"✅ Node IDs: {len(NODE_IDS)}")
    print(f"✅ Price filter: £{PRICE_MIN_PENCE/100:.2f} - £{PRICE_CAP_PENCE/100:.2f}")
    print(f"✅ Deals-only: {DEALS_ONLY} (rnid={DEAL_TYPE_RNID})")
    print(f"✅ Proxy enabled: {USE_PROXY}")
    print(f"✅ Concurrency: {CONCURRENCY} | Max pages/node: {MAX_PAGES_PER_NODE} | Empty stop: {MAX_EMPTY_PAGES}")
    print(f"✅ DB batch commit: {DB_BATCH_COMMIT}")
    print(f"✅ Gate REQUIRE_RRP_AND_SPM={REQUIRE_RRP_AND_SPM}")
    print("✅ deal_evaluate is NOT queued from this bridge\n")

    captcha_hit = False
    proxy_arg = PROXY_URL if USE_PROXY else None

    async with httpx.AsyncClient(
        http2=True,
        timeout=20,
        follow_redirects=True,
        proxy=proxy_arg if proxy_arg else None,
    ) as client:
        for node_id in NODE_IDS:
            page = 1
            empty_streak = 0

            source_name = f"cat_{node_id}_cap_{PRICE_CAP_PENCE}_amazononly" + ("_dealsonly" if DEALS_ONLY else "")
            pending_asins: list[str] = []
            pending_faceout: list[dict[str, Any]] = []

            print(f"\n--- 🚀 node={node_id} ---")
            print(f"    rh={_build_rh(node_id)}")

            while empty_streak < MAX_EMPTY_PAGES and page <= MAX_PAGES_PER_NODE:
                tasks = [
                    scrape_page(client, page + i, sem, node_id)
                    for i in range(CONCURRENCY)
                    if (page + i) <= MAX_PAGES_PER_NODE
                ]
                results = await asyncio.gather(*tasks)

                batch_new = 0

                for p, asins, faceout_map, err in results:
                    if err:
                        print(f"[Node {node_id} | Page {p}] ⚠️ {err}")
                        if err == "CAPTCHA":
                            captcha_hit = True
                            break
                        continue

                    # new asins set
                    new_asins = []
                    for a in set(asins):
                        if a not in found_set:
                            found_set.add(a)
                            new_asins.append(a)

                    if new_asins:
                        pending_asins.extend(new_asins)
                        batch_new += len(new_asins)

                    # normalize faceout rows into list with asin key
                    for asin, meta in (faceout_map or {}).items():
                        row = {"asin": asin}
                        row.update(meta)
                        row["source"] = source_name
                        row["node_id"] = node_id
                        row["page"] = p
                        pending_faceout.append(row)

                    print(f"[Node {node_id} | Page {p}] +{len(new_asins)} new (total {len(found_set)}) | faceout={len(faceout_map)}")

                if captcha_hit:
                    print("🛑 CAPTCHA hit — stopping.")
                    break

                if batch_new == 0:
                    empty_streak += 1
                    print(f"⚠️ Empty streak: {empty_streak}/{MAX_EMPTY_PAGES}")
                else:
                    empty_streak = 0

                if len(pending_asins) >= DB_BATCH_COMMIT:
                    chunk_asins = pending_asins[:]
                    pending_asins.clear()

                    chunk_faceout = pending_faceout[:]
                    pending_faceout.clear()

                    inserted = await _db_upsert_async(chunk_asins, chunk_faceout, source_name)
                    total_inserted += int(inserted or 0)
                    print(f"✅ Upserted {inserted} into asin_state + queued scan_jobs (chunk_asins={len(chunk_asins)})")

                page += CONCURRENCY
                await asyncio.sleep(random.uniform(MIN_SLEEP, MAX_SLEEP))

            if pending_asins:
                inserted = await _db_upsert_async(pending_asins, pending_faceout, source_name)
                total_inserted += int(inserted or 0)
                print(f"✅ Final upsert for node {node_id}: {inserted}")

            if captcha_hit:
                break

    print("\n======================")
    print("✅ AMAZON SCRAPER DONE")
    print("======================")
    print(f"✅ Unique ASINs seen: {len(found_set)}")
    print(f"✅ Inserted/updated (gate applied): {total_inserted}")
    print(f"⏱️ Runtime: {round(time.time() - start_time, 2)}s")


if __name__ == "__main__":
    asyncio.run(run())
