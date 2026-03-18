#!/usr/bin/env python3
# workers/amazon_asin_scraper_worker.py
#
# Harvest scraper with Postgres enabled:
# - Reads PG_DSN / STATE_DB_URL / DATABASE_URL from .env
# - Writes to asin_state + scan_jobs (same as old scraper)
# - Writes qualifying promo rows to asin_faceout_promos_latest
#
# Gate:
# - MUST have bought_past_month_min
# - MUST have buy_price_gbp
# - RRP is OPTIONAL
#
# Saves:
# - asin
# - buy_price_gbp
# - rrp_gbp (if found)
# - bought_past_month_min
#
# Queues:
# - spapi_offers_scan
# - keepa_enrich
#
# Stop condition:
# - If there are N consecutive pages with 0 KEPT ASINs (after your gate),
#   skip the rest of that curl block and move to the next curl.
#
# Debug:
# - Page 1 response is only saved if SAVE_DEBUG_PAGE1=1

from __future__ import annotations

import os
import re
import json
import shlex
import time
import random
import argparse
import logging
from pathlib import Path
from typing import Dict, List, Tuple, Optional, Set, Any
from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse

import requests
from psycopg2.pool import SimpleConnectionPool
from dotenv import load_dotenv


# ----------------------------
# Logging / env
# ----------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")
load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(levelname)s - %(message)s"
)
log = logging.getLogger("harvest")


# ----------------------------
# ENV / PATHS
# ----------------------------
BASE_DIR = os.getcwd()
BUSINESS_CURL_DIR = Path(BASE_DIR) / os.getenv("BUSINESS_CURL_DIR", "business-curls")
CONSUMER_CURL_DIR = Path(BASE_DIR) / "curls"
DEBUG_DIR = Path(BASE_DIR) / "debug-harvest-pages"

SAVE_DEBUG_PAGE1 = os.getenv("SAVE_DEBUG_PAGE1", "0") == "1"
TZ = os.getenv("TZ", "Europe/London")

HARVEST_MAX_RETRIES = int(os.getenv("HARVEST_MAX_RETRIES", "5"))
DEFAULT_EMPTY_PAGE_LIMIT = int(os.getenv("EMPTY_PAGE_LIMIT", "3"))

MIN_BOUGHT_MONTH = int(os.getenv("MIN_BOUGHT_MONTH", "15"))
DB_BATCH_COMMIT = int(os.getenv("SCRAPER_DB_COMMIT_BATCH", "50"))

UA_LIST = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Linux; Android 11; SM-G991B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Mobile Safari/537.36",
]

RETRYABLE_STATUSES = {403, 429, 500, 502, 503, 504}

ASIN_ATTR_RE = re.compile(r'data-asin="([A-Z0-9]{10})"')
ASIN_JSON_RE = re.compile(r'"ASIN"\s*:\s*"([A-Z0-9]{10})"', re.I)

# ----------------------------
# Price extraction (per ASIN card)
# ----------------------------
PRICE_TO_PAY_RE = re.compile(r'data-csa-c-price-to-pay="([\d.,]+)"', re.I)
A_OFFSCREEN_PRICE_RE = re.compile(r'<span[^>]*class="a-offscreen"[^>]*>\s*£\s*([\d.,]+)\s*</span>', re.I)
PLAIN_GBP_RE = re.compile(r'£\s*([\d]{1,5}(?:[.,]\d{2})?)')
RRP_RE = re.compile(r'RRP:\s*£\s*([\d.,]+)', re.I)

# ----------------------------
# Promo extraction
# ----------------------------
MULTIBUY_RE_1 = re.compile(r"Save\s*(\d+)\s*%\s*on\s*any\s*(\d+)\s*qualifying\s*items", re.I)
MULTIBUY_RE_2 = re.compile(r"Buy\s*(?:any\s*)?(\d+)\s*,?\s*Save\s*(\d+)\s*%", re.I)
MULTIBUY_RE_3 = re.compile(r"(\d+)\s*for\s*(\d+)\s*%", re.I)

VOUCHER_RE_1 = re.compile(r"Save\s*£\s*([\d.,]+)\s*(?:with\s*)?voucher", re.I)
VOUCHER_RE_2 = re.compile(r"£\s*([\d.,]+)\s*voucher", re.I)

BABY_WISHLIST_RE = re.compile(r"baby\s*wish\s*list|baby\s*wishlist", re.I)

MAX_REQUIRED_QTY = 50

# ----------------------------
# Bought-in-past-month extraction
# ----------------------------
BOUGHT_PAST_MONTH_RE = re.compile(
    r'([0-9]{1,3}(?:[.,][0-9]{1,3})?)(\s*[Kk])?\s*\+\s*bought in past month',
    re.IGNORECASE,
)


# ----------------------------
# DB helpers
# ----------------------------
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

log.info("Using DB DSN: %s", _mask_dsn(DSN))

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


def _upsert_faceout_promos(cur, asin: str, asin_promos: List[Dict[str, Any]], source_name: str) -> None:
    for promo in asin_promos or []:
        mode = str(promo.get("mode") or "").strip().lower()

        if mode == "multibuy":
            continue

        required_qty = int(promo.get("required_qty") or 1)
        label = str(promo.get("label") or "").strip()
        if not mode or not label or required_qty < 1:
            continue

        raw = json.dumps(promo, ensure_ascii=False)

        cur.execute(
            """
            INSERT INTO asin_faceout_promos_latest(
              asin, mode, required_qty, label, source, raw, first_seen_at, last_seen_at
            )
            VALUES (%s,%s,%s,%s,%s,%s::jsonb, now(), now())
            ON CONFLICT (asin, mode, required_qty, label) DO UPDATE SET
              source = EXCLUDED.source,
              raw = EXCLUDED.raw,
              last_seen_at = now()
            """,
            (asin, mode, required_qty, label, source_name, raw),
        )


def _upsert_asin_state_promos_and_queue(
    conn,
    asins: List[str],
    prices: Dict[str, Optional[float]],
    rrps: Dict[str, Optional[float]],
    promos: Dict[str, List[Dict]],
    spm_map: Dict[str, Optional[int]],
    source_name: str,
) -> Tuple[int, int]:
    unique_asins: List[str] = []
    seen: Set[str] = set()

    for a in asins:
        aa = str(a or "").upper().strip()
        if aa and aa not in seen:
            seen.add(aa)
            unique_asins.append(aa)

    inserted = 0
    skipped = 0

    with conn.cursor() as cur:
        for asin in unique_asins:
            buy_price = prices.get(asin)
            rrp = rrps.get(asin)
            spm = spm_map.get(asin)
            asin_promos = promos.get(asin, []) or []

            if spm is None:
                skipped += 1
                continue

            if buy_price is None or buy_price <= 0:
                skipped += 1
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

            if asin_promos:
                _upsert_faceout_promos(cur, asin, asin_promos, source_name)

            _queue_job_once(cur, asin, "spapi_offers_scan", 10)
            _queue_job_once(cur, asin, "keepa_enrich", 20)

            inserted += 1

    return inserted, skipped


# ----------------------------
# Helpers
# ----------------------------
def _status_code_from_exc(e) -> Optional[int]:
    try:
        resp = getattr(e, "response", None)
        if resp is not None and getattr(resp, "status_code", None):
            return int(resp.status_code)
    except Exception:
        pass
    m = re.search(r"\b(\d{3})\b", str(e))
    try:
        return int(m.group(1)) if m else None
    except Exception:
        return None


def _to_gbp_float(s: str) -> Optional[float]:
    if not s:
        return None
    x = str(s).strip().replace(" ", "")
    if re.search(r"\d+,\d{3}\.\d{2}", x):
        x = x.replace(",", "")
    elif re.search(r"\d+,\d{2}$", x):
        x = x.replace(",", ".")
    try:
        return float(x)
    except Exception:
        return None


def _parse_bought_past_month(num_str: str, is_k: bool) -> int:
    s = num_str.replace(",", ".")
    try:
        val = float(s)
    except Exception:
        return 0
    return int(val * 1000) if is_k else int(val)


def extract_buy_price_from_html(html: str) -> Optional[float]:
    if not html:
        return None

    m = PRICE_TO_PAY_RE.search(html)
    if m:
        return _to_gbp_float(m.group(1))

    m = A_OFFSCREEN_PRICE_RE.search(html)
    if m:
        return _to_gbp_float(m.group(1))

    m = PLAIN_GBP_RE.search(html)
    if m:
        return _to_gbp_float(m.group(1))

    return None


def extract_rrp_from_html(html: str) -> Optional[float]:
    if not html:
        return None
    m = RRP_RE.search(html)
    if m:
        return _to_gbp_float(m.group(1))
    return None


def extract_bought_past_month_from_html(html: str) -> Optional[int]:
    if not html:
        return None
    m = BOUGHT_PAST_MONTH_RE.search(html)
    if not m:
        return None
    num = m.group(1)
    is_k = bool(m.group(2))
    v = _parse_bought_past_month(num, is_k)
    return v if v > 0 else None


def parse_curl(curl_str: str) -> Tuple[str, str, Dict[str, str], Dict[str, str], str]:
    curl_str = str(curl_str or "").strip()
    if not curl_str.lower().startswith("curl "):
        raise ValueError("Not a valid 'Copy as cURL (bash)' string.")

    parts = shlex.split(curl_str)
    url = None
    method = "GET"
    headers: Dict[str, str] = {}
    cookies: Dict[str, str] = {}
    data = ""

    i = 1
    while i < len(parts):
        p = parts[i]

        if p == "-X" and i + 1 < len(parts):
            method = parts[i + 1].upper()
            i += 2
            continue

        if p.startswith("http"):
            url = p
            i += 1
            continue

        if p in ("-H", "--header") and i + 1 < len(parts):
            h = parts[i + 1]
            i += 2
            if ":" in h:
                k, v = h.split(":", 1)
                headers[k.strip()] = v.strip()
            continue

        if p in ("-b", "--cookie") and i + 1 < len(parts):
            v = parts[i + 1]
            i += 2
            headers["Cookie"] = v
            for kv in v.split(";"):
                if "=" in kv:
                    ck, cv = kv.split("=", 1)
                    cookies[ck.strip()] = cv.strip()
            continue

        if p in ("--data", "--data-raw", "--data-binary") and i + 1 < len(parts):
            data = parts[i + 1]
            i += 2
            if method == "GET":
                method = "POST"
            continue

        i += 1

    if not url:
        raise ValueError("Could not find URL in cURL.")

    return url, method, headers, cookies, data


def set_query_param(url: str, key: str, value: str) -> str:
    u = urlparse(url)
    q = dict(parse_qsl(u.query, keep_blank_values=True))
    q[key] = value
    return urlunparse((u.scheme, u.netloc, u.path, u.params, urlencode(q, doseq=True), u.fragment))


def fetch(
    session: requests.Session,
    url: str,
    method: str,
    headers: Dict[str, str],
    cookies: Dict[str, str],
    data: str,
    timeout: int = 30,
) -> str:
    h = dict(headers or {})
    h.setdefault("User-Agent", random.choice(UA_LIST))
    if method.upper() == "POST":
        return session.post(url, headers=h, cookies=cookies, data=data, timeout=timeout).text
    return session.get(url, headers=h, cookies=cookies, timeout=timeout, allow_redirects=True).text


def _split_curl_blocks(text: str) -> List[str]:
    lines = text.splitlines()
    starts = [i for i, line in enumerate(lines) if line.lstrip().startswith("curl ")]
    if not starts:
        return [text] if text.strip() else []

    blocks: List[str] = []
    for idx, sidx in enumerate(starts):
        eidx = starts[idx + 1] if idx + 1 < len(starts) else len(lines)
        block = "\n".join(lines[sidx:eidx]).strip()
        if block:
            blocks.append(block)
    return blocks


def extract_promos_from_text(text: str) -> List[Dict]:
    if not text:
        return []

    promos: List[Dict] = []

    for m in MULTIBUY_RE_1.finditer(text):
        qty = int(m.group(2))
        if 1 <= qty <= MAX_REQUIRED_QTY:
            promos.append({"mode": "multibuy", "required_qty": qty, "label": m.group(0).strip()})

    for m in MULTIBUY_RE_2.finditer(text):
        qty = int(m.group(1))
        if 1 <= qty <= MAX_REQUIRED_QTY:
            promos.append({"mode": "multibuy", "required_qty": qty, "label": m.group(0).strip()})

    for m in MULTIBUY_RE_3.finditer(text):
        qty = int(m.group(1))
        if 1 <= qty <= MAX_REQUIRED_QTY:
            promos.append({"mode": "multibuy", "required_qty": qty, "label": m.group(0).strip()})

    mv1 = VOUCHER_RE_1.search(text)
    if mv1:
        amt = _to_gbp_float(mv1.group(1))
        if amt is not None and amt > 0:
            promos.append({"mode": "voucher", "required_qty": 1, "label": mv1.group(0).strip()})
    else:
        mv2 = VOUCHER_RE_2.search(text)
        if mv2:
            amt = _to_gbp_float(mv2.group(1))
            if amt is not None and amt > 0:
                promos.append({"mode": "voucher", "required_qty": 1, "label": mv2.group(0).strip()})

    seen = set()
    out: List[Dict] = []
    for p in promos:
        key = (p.get("mode"), int(p.get("required_qty", 1)), str(p.get("label") or ""))
        if key in seen:
            continue
        seen.add(key)
        out.append(p)

    return out


def _prefer_voucher(promos: List[Dict]) -> List[Dict]:
    if not promos:
        return []
    has_voucher = any((p.get("mode") == "voucher") for p in promos)
    if has_voucher:
        return [p for p in promos if p.get("mode") == "voucher"]
    return [p for p in promos if p.get("mode") == "multibuy"]


def _asin_passes_gate(
    asin: str,
    prices: Dict[str, Optional[float]],
    rrps: Dict[str, Optional[float]],
    spm_map: Dict[str, Optional[int]],
) -> bool:
    spm = spm_map.get(asin)
    price = prices.get(asin)

    if spm is None:
        return False

    if price is None or price <= 0:
        return False

    return True


def extract_asins_prices_promos_spm_per_card(
    text: str
) -> Tuple[
    Set[str],
    Dict[str, Optional[float]],
    Dict[str, Optional[float]],
    Dict[str, List[Dict]],
    Dict[str, Optional[int]],
    Set[str],
]:
    asins: Set[str] = set()
    prices: Dict[str, Optional[float]] = {}
    rrps: Dict[str, Optional[float]] = {}
    promos: Dict[str, List[Dict]] = {}
    spm_map: Dict[str, Optional[int]] = {}
    baby_skipped_asins: Set[str] = set()

    if not text:
        return asins, prices, rrps, promos, spm_map, baby_skipped_asins

    if "&&&" in text:
        chunks = [c for c in text.split("&&&") if c.strip()]
        for ch in chunks:
            ch = ch.strip()
            try:
                parsed = json.loads(ch)
            except Exception:
                continue

            if isinstance(parsed, list) and len(parsed) >= 3 and isinstance(parsed[2], dict):
                d = parsed[2]
                asin = str(d.get("asin", "")).strip().upper()
                html = d.get("html")

                if not asin or len(asin) != 10:
                    continue
                if not isinstance(html, str) or not html:
                    continue

                if BABY_WISHLIST_RE.search(html):
                    baby_skipped_asins.add(asin)
                    continue

                asins.add(asin)
                prices[asin] = extract_buy_price_from_html(html)
                rrps[asin] = extract_rrp_from_html(html)

                p = extract_promos_from_text(html)
                p = _prefer_voucher(p)
                if p:
                    promos[asin] = p

                spm_map[asin] = extract_bought_past_month_from_html(html)

        if asins or baby_skipped_asins:
            return asins, prices, rrps, promos, spm_map, baby_skipped_asins

    matches = list(ASIN_ATTR_RE.finditer(text))
    if matches:
        for idx, m in enumerate(matches):
            asin = m.group(1).strip().upper()
            if not asin or len(asin) != 10:
                continue

            start = m.start()
            end = matches[idx + 1].start() if idx + 1 < len(matches) else min(len(text), start + 12000)
            block = text[start:end]

            if BABY_WISHLIST_RE.search(block):
                baby_skipped_asins.add(asin)
                continue

            asins.add(asin)
            prices[asin] = extract_buy_price_from_html(block)
            rrps[asin] = extract_rrp_from_html(block)

            p = extract_promos_from_text(block)
            p = _prefer_voucher(p)
            if p:
                promos[asin] = p

            spm_map[asin] = extract_bought_past_month_from_html(block)

    if not asins and not baby_skipped_asins:
        for a in ASIN_JSON_RE.findall(text):
            a = a.strip().upper()
            if len(a) == 10:
                asins.add(a)

    return asins, prices, rrps, promos, spm_map, baby_skipped_asins


# ----------------------------
# Core runner
# ----------------------------
def iter_pages_from_curl_block(
    curl_block: str,
    pages_per_run: int,
    start_page: int,
    sleep_min: float,
    sleep_max: float,
    empty_page_limit: int,
):
    url, method, headers, cookies, data = parse_curl(curl_block)

    page = max(1, int(start_page))

    proxy = os.getenv("PROXY_URL", "").strip()
    proxies = {"http": proxy, "https": proxy} if proxy else None

    session = requests.Session()
    if proxies:
        session.proxies = proxies

    empty_streak = 0
    saved_debug_page1 = False

    for _ in range(pages_per_run):
        page_url = set_query_param(url, "page", str(page))

        txt = None
        for attempt in range(1, HARVEST_MAX_RETRIES + 1):
            try:
                txt = fetch(session, page_url, method, headers, cookies, data, timeout=30)
                break
            except Exception as e:
                code = _status_code_from_exc(e)
                if code in RETRYABLE_STATUSES:
                    wait = min(8, attempt) * random.uniform(0.6, 1.4)
                    log.warning(
                        f"Retryable error page={page} status={code} attempt={attempt}/{HARVEST_MAX_RETRIES} wait={wait:.1f}s"
                    )
                    time.sleep(wait)
                    continue
                log.warning(f"Non-retry error page={page}: {e}")
                break

        if SAVE_DEBUG_PAGE1 and txt is not None and page == 1 and not saved_debug_page1:
            try:
                DEBUG_DIR.mkdir(parents=True, exist_ok=True)
                debug_path = DEBUG_DIR / "page1_response.html"
                debug_path.write_text(txt, encoding="utf-8", errors="ignore")
                log.info(f"Saved page 1 response to {debug_path}")
                saved_debug_page1 = True
            except Exception as e:
                log.warning(f"Failed to save page 1 response: {e}")

        if txt is None:
            asins_set, prices, rrps, promos, spm_map, baby_skipped = set(), {}, {}, {}, {}, set()
        else:
            asins_set, prices, rrps, promos, spm_map, baby_skipped = extract_asins_prices_promos_spm_per_card(txt)

        kept_count = 0
        if asins_set:
            for asin in asins_set:
                if _asin_passes_gate(asin, prices, rrps, spm_map):
                    kept_count += 1

        if kept_count == 0:
            empty_streak += 1
        else:
            empty_streak = 0

        yield page, asins_set, prices, rrps, promos, spm_map, baby_skipped

        if empty_page_limit > 0 and empty_streak >= empty_page_limit:
            log.warning(
                f"🟡 Hit {empty_streak} consecutive pages with 0 kept ASINs "
                f"(after gate). Skipping rest of this curl block -> moving to next curl."
            )
            break

        page += 1
        time.sleep(random.uniform(sleep_min, sleep_max))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages-per-run", type=int, default=None, help="Pages to fetch per curl block")
    ap.add_argument("--max-pages", type=int, default=None, help="Alias for --pages-per-run")
    ap.add_argument("--inter-curl-delay", type=float, default=float(os.getenv("INTER_CURL_DELAY", "2")))
    ap.add_argument("--inter-curl-jitter", type=float, default=float(os.getenv("INTER_CURL_JITTER", "2")))
    ap.add_argument("--sleep-min", type=float, default=float(os.getenv("SLEEP_MIN", "0.15")))
    ap.add_argument("--sleep-max", type=float, default=float(os.getenv("SLEEP_MAX", "0.20")))
    ap.add_argument("--empty-page-limit", type=int, default=DEFAULT_EMPTY_PAGE_LIMIT)
    ap.add_argument("--mode", choices=["once", "loop"], default=os.getenv("HARVEST_MODE", "once").lower())
    ap.add_argument("--interval-secs", type=int, default=int(os.getenv("HARVEST_INTERVAL_HOURS", "24")) * 3600)

    args = ap.parse_args()

    env_default = int(os.getenv("PAGES_PER_RUN", "500"))
    env_start_page = int(os.getenv("START_PAGE", "1"))

    if args.pages_per_run is not None:
        pages_per_run = int(args.pages_per_run)
    elif args.max_pages is not None:
        pages_per_run = int(args.max_pages)
    else:
        pages_per_run = env_default

    start_page = max(1, int(env_start_page))
    pages_per_run = max(1, int(pages_per_run))
    empty_page_limit = max(1, int(args.empty_page_limit))

    log.info(f"BASE_DIR={BASE_DIR}")
    log.info(f"BUSINESS_CURL_DIR={BUSINESS_CURL_DIR}")
    log.info(f"CONSUMER_CURL_DIR={CONSUMER_CURL_DIR}")
    log.info(
        f"pages_per_run={pages_per_run} start_page={start_page} "
        f"mode={args.mode} empty_page_limit={empty_page_limit}"
    )
    log.info(f"MIN_BOUGHT_MONTH={MIN_BOUGHT_MONTH} (kept for env compatibility; not used in gate)")
    log.info("Gate = require bought_past_month_min AND buy_price_gbp; rrp_gbp optional ✅")
    log.info("Quantity discounts / multibuys are NOT saved to PG ✅")
    log.info(f"MAX_REQUIRED_QTY={MAX_REQUIRED_QTY} (promo parsing retained)")
    log.info("Skipping cards containing: Baby Wish List / Baby Wishlist")
    log.info(f"DB batch commit: {DB_BATCH_COMMIT}")
    log.info(f"SAVE_DEBUG_PAGE1={SAVE_DEBUG_PAGE1}")
    log.info("Start page comes from .env START_PAGE ✅")
    log.info("Empty-page rule = skip curl block after N consecutive pages with 0 kept ASINs ✅")

    RUN_ORDER = [
        "toys",
        "videogames",
        "beauty",
        "electronics",
        "home",
        "kitchen",
        "computers",
        "grocery",
        "baby",
        "diy",
        "pets",
        "health",
    ]
    order_index = {name: i for i, name in enumerate(RUN_ORDER)}

    while True:
        started = time.time()

        grand_total_inserted = 0
        grand_total_skipped = 0
        grand_total_baby_skipped = 0

        try:
            for feed_name, feed_dir in (("business", BUSINESS_CURL_DIR), ("consumer", CONSUMER_CURL_DIR)):
                if not feed_dir.exists():
                    log.info(f"[{feed_name}] no dir: {feed_dir}")
                    continue

                curl_files = sorted(
                    feed_dir.glob("*.curl"),
                    key=lambda p: (order_index.get(p.stem, 9999), p.stem),
                )

                if not curl_files:
                    log.info(f"[{feed_name}] no .curl files found in {feed_dir}")
                    continue

                log.info(f"[{feed_name}] found {len(curl_files)} curl files")

                for i, cf in enumerate(curl_files, 1):
                    source = cf.stem
                    curl_text = cf.read_text(encoding="utf-8", errors="ignore")
                    blocks = _split_curl_blocks(curl_text)

                    log.info(f"[{feed_name}] {cf.name} blocks={len(blocks)}")

                    total_inserted = 0
                    total_skipped = 0
                    total_baby_skipped = 0

                    pending_asins: List[str] = []
                    pending_prices: Dict[str, Optional[float]] = {}
                    pending_rrps: Dict[str, Optional[float]] = {}
                    pending_promos: Dict[str, List[Dict]] = {}
                    pending_spm_map: Dict[str, Optional[int]] = {}

                    for b in blocks:
                        for page, asins_set, prices, rrps, promos, spm_map, baby_skipped in iter_pages_from_curl_block(
                            b,
                            pages_per_run=pages_per_run,
                            start_page=start_page,
                            sleep_min=args.sleep_min,
                            sleep_max=args.sleep_max,
                            empty_page_limit=empty_page_limit,
                        ):
                            kept_asins: List[str] = []
                            skipped_this_page = 0

                            for asin in sorted(list(asins_set)):
                                spm = spm_map.get(asin)
                                price = prices.get(asin)

                                if spm is None:
                                    skipped_this_page += 1
                                    continue

                                if price is None or price <= 0:
                                    skipped_this_page += 1
                                    continue

                                kept_asins.append(asin)
                                pending_asins.append(asin)
                                pending_prices[asin] = price
                                pending_rrps[asin] = rrps.get(asin)
                                pending_promos[asin] = promos.get(asin, []) or []
                                pending_spm_map[asin] = spm

                            if baby_skipped:
                                total_baby_skipped += len(baby_skipped)

                            total_skipped += skipped_this_page

                            promo_count = sum(len(v) for v in promos.values()) if promos else 0
                            log.info(
                                f"[{source}][{feed_name}] page={page} kept_asins={len(kept_asins)} "
                                f"skipped={skipped_this_page} "
                                f"baby_skipped={len(baby_skipped)} "
                                f"promos_found={promo_count}"
                            )

                            if len(pending_asins) >= DB_BATCH_COMMIT:
                                with get_conn() as conn:
                                    inserted, skipped_db = _upsert_asin_state_promos_and_queue(
                                        conn=conn,
                                        asins=pending_asins,
                                        prices=pending_prices,
                                        rrps=pending_rrps,
                                        promos=pending_promos,
                                        spm_map=pending_spm_map,
                                        source_name=source,
                                    )
                                total_inserted += inserted
                                total_skipped += skipped_db
                                grand_total_inserted += inserted
                                grand_total_skipped += skipped_db

                                log.info(
                                    f"[{source}][{feed_name}] DB flush: inserted={inserted} skipped_db={skipped_db} "
                                    f"chunk_asins={len(pending_asins)}"
                                )

                                pending_asins.clear()
                                pending_prices.clear()
                                pending_rrps.clear()
                                pending_promos.clear()
                                pending_spm_map.clear()

                    if pending_asins:
                        with get_conn() as conn:
                            inserted, skipped_db = _upsert_asin_state_promos_and_queue(
                                conn=conn,
                                asins=pending_asins,
                                prices=pending_prices,
                                rrps=pending_rrps,
                                promos=pending_promos,
                                spm_map=pending_spm_map,
                                source_name=source,
                            )
                        total_inserted += inserted
                        total_skipped += skipped_db
                        grand_total_inserted += inserted
                        grand_total_skipped += skipped_db

                        log.info(
                            f"[{source}][{feed_name}] final DB flush: inserted={inserted} skipped_db={skipped_db} "
                            f"chunk_asins={len(pending_asins)}"
                        )

                        pending_asins.clear()
                        pending_prices.clear()
                        pending_rrps.clear()
                        pending_promos.clear()
                        pending_spm_map.clear()

                    grand_total_baby_skipped += total_baby_skipped

                    log.info(
                        f"[{source}][{feed_name}] totals: inserted_asins={total_inserted} "
                        f"skipped={total_skipped} "
                        f"baby_skipped={total_baby_skipped}"
                    )

                    if i < len(curl_files):
                        base = float(args.inter_curl_delay)
                        jitter = float(args.inter_curl_jitter)
                        lo = max(0.0, base - jitter)
                        hi = base + jitter
                        pause = random.uniform(lo, hi)
                        log.info(f"[{feed_name}] sleeping {pause:.1f}s before next curl...")
                        time.sleep(pause)

        finally:
            pass

        log.info("==============================================")
        log.info(f"GRAND TOTAL inserted into PG this run: {grand_total_inserted}")
        log.info(f"GRAND TOTAL skipped this run: {grand_total_skipped}")
        log.info(f"GRAND TOTAL baby_skipped this run: {grand_total_baby_skipped}")
        log.info("==============================================")

        if args.mode == "once":
            log.info("Done (mode=once).")
            return

        elapsed = time.time() - started
        sleep_for = max(1, int(args.interval_secs - elapsed))
        log.info(f"Loop sleeping {sleep_for}s until next pass...")
        time.sleep(sleep_for)


if __name__ == "__main__":
    main()