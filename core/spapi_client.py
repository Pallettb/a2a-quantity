#!/usr/bin/env python3
import os
import time
import random
import threading
import re
from dataclasses import dataclass
from typing import Dict, Any, List, Optional

from .settings import SETTINGS

try:
    from sp_api.api import Products, ProductFees
    from sp_api.base import Marketplaces
except Exception:  # pragma: no cover
    Products = None
    ProductFees = None
    Marketplaces = None


_GLOBAL_LOCK = threading.Lock()
_GLOBAL_LAST_OFFERS_TS = 0.0


def _marketplace_obj():
    if Marketplaces is None:
        raise RuntimeError("python-amazon-sp-api not installed")
    key = SETTINGS.marketplace
    if key == "UK":
        key = "GB"
    return getattr(Marketplaces, key)


def _obj_to_plain(value: Any) -> Any:
    if value is None:
        return None

    if isinstance(value, (str, int, float, bool)):
        return value

    if isinstance(value, list):
        return [_obj_to_plain(v) for v in value]

    if isinstance(value, tuple):
        return [_obj_to_plain(v) for v in value]

    if isinstance(value, dict):
        return {k: _obj_to_plain(v) for k, v in value.items()}

    if hasattr(value, "payload"):
        return _obj_to_plain(getattr(value, "payload"))

    if hasattr(value, "__dict__"):
        try:
            return {
                k: _obj_to_plain(v)
                for k, v in vars(value).items()
                if not k.startswith("_")
            }
        except Exception:
            pass

    out = {}
    for attr in dir(value):
        if attr.startswith("_"):
            continue
        try:
            attr_val = getattr(value, attr)
        except Exception:
            continue
        if callable(attr_val):
            continue
        out[attr] = _obj_to_plain(attr_val)

    if out:
        return out

    return value


@dataclass
class SpApiProfile:
    name: str
    credentials: Dict[str, Optional[str]]
    _last_call_ts: float = 0.0
    _last_fee_ts: float = 0.0

    def throttle(self, min_interval: float, global_lock: bool = True):
        global _GLOBAL_LAST_OFFERS_TS
        while True:
            now = time.time()
            wait_profile = max(0.0, (self._last_call_ts + min_interval) - now)
            wait_global = 0.0
            if global_lock:
                with _GLOBAL_LOCK:
                    wait_global = max(0.0, (_GLOBAL_LAST_OFFERS_TS + min_interval) - now)
                    if wait_profile <= 0 and wait_global <= 0:
                        self._last_call_ts = now
                        _GLOBAL_LAST_OFFERS_TS = now
                        return
            else:
                if wait_profile <= 0:
                    self._last_call_ts = now
                    return
            time.sleep(max(wait_profile, wait_global, 0.05))

    def throttle_fees(self, min_interval: float):
        while True:
            now = time.time()
            wait_profile = max(0.0, (self._last_fee_ts + min_interval) - now)
            if wait_profile <= 0:
                self._last_fee_ts = now
                return
            time.sleep(max(wait_profile, 0.05))

    def _products(self):
        return Products(credentials=self.credentials, marketplace=_marketplace_obj())

    def _fees(self):
        return ProductFees(credentials=self.credentials, marketplace=_marketplace_obj())

    def _retry(self, fn):
        delay = SETTINGS.spapi_throttle_backoff_start
        for attempt in range(SETTINGS.spapi_throttle_max_retries + 1):
            try:
                return fn()
            except Exception as e:
                msg = str(e).lower()
                if (
                    "quota" not in msg
                    and "throttl" not in msg
                    and "too many requests" not in msg
                ) or attempt >= SETTINGS.spapi_throttle_max_retries:
                    raise
                jitter = 1 + random.uniform(
                    -SETTINGS.spapi_throttle_jitter,
                    SETTINGS.spapi_throttle_jitter,
                )
                time.sleep(min(SETTINGS.spapi_throttle_backoff_cap, delay) * jitter)
                delay = min(SETTINGS.spapi_throttle_backoff_cap, delay * 2)

    def get_item_offers_consumer(self, asin: str) -> Dict[str, Any]:
        self.throttle(SETTINGS.spapi_call_min_interval_sec, global_lock=False)
        p = self._products()
        return _obj_to_plain(
            self._retry(
                lambda: p.get_item_offers(
                    asin=asin,
                    item_condition="New",
                    marketplace_id=_marketplace_obj().marketplace_id,
                )
            )
        ) or {}

    def get_item_offers_business(self, asin: str) -> Dict[str, Any]:
        self.throttle(SETTINGS.spapi_call_min_interval_sec, global_lock=False)
        p = self._products()
        return _obj_to_plain(
            self._retry(
                lambda: p.get_item_offers(
                    asin=asin,
                    item_condition="New",
                    marketplace_id=_marketplace_obj().marketplace_id,
                    CustomerType="Business",
                )
            )
        ) or {}

    def _invoke_batch_endpoint(self, requests_payload: List[Dict[str, Any]]) -> Any:
        self.throttle(SETTINGS.spapi_batch_call_min_interval_sec, global_lock=False)
        p = self._products()
        body = {"requests": requests_payload}

        def _call():
            if hasattr(p, "get_item_offers_batch"):
                fn = getattr(p, "get_item_offers_batch")
                for args, kwargs in (
                    ((requests_payload,), {}),
                    ((), {"requests_": requests_payload}),
                    ((body,), {}),
                    ((), {"body": body}),
                    ((), {"requests": requests_payload}),
                ):
                    try:
                        return fn(*args, **kwargs)
                    except TypeError:
                        continue

            for attr in ("request", "_request"):
                if hasattr(p, attr):
                    fn = getattr(p, attr)
                    for kwargs in (
                        {
                            "method": "POST",
                            "path": "/batches/products/pricing/v0/itemOffers",
                            "data": body,
                        },
                        {
                            "method": "POST",
                            "path": "/batches/products/pricing/v0/itemOffers",
                            "body": body,
                        },
                        {
                            "verb": "POST",
                            "path": "/batches/products/pricing/v0/itemOffers",
                            "data": body,
                        },
                        {
                            "verb": "POST",
                            "path": "/batches/products/pricing/v0/itemOffers",
                            "body": body,
                        },
                    ):
                        try:
                            return fn(**kwargs)
                        except TypeError:
                            continue

            raise RuntimeError(
                "python-amazon-sp-api Products client does not expose a usable batch request method; "
                "update the library or add a custom batch caller"
            )

        return self._retry(_call)

    @staticmethod
    def _safe_int_status(value: Any, default: int = 200) -> int:
        if value is None:
            return default
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            return int(value)
        if isinstance(value, str):
            m = re.search(r"\d{3}", value)
            if m:
                try:
                    return int(m.group(0))
                except Exception:
                    pass
        return default

    def get_item_offers_batch(self, asins: List[str], customer_type: str = "Consumer") -> Dict[str, Any]:
        requests_payload = []
        for asin in asins:
            req = {
                "uri": f"/products/pricing/v0/items/{asin}/offers",
                "method": "GET",
                "MarketplaceId": _marketplace_obj().marketplace_id,
                "ItemCondition": "New",
            }
            if str(customer_type).lower() == "business":
                req["CustomerType"] = "Business"
            requests_payload.append(req)

        raw = self._invoke_batch_endpoint(requests_payload)
        plain = _obj_to_plain(raw) or {}

        results = plain.get("responses") or plain.get("Responses") or plain.get("results") or []
        normalized: List[Dict[str, Any]] = []

        for idx, entry in enumerate(results):
            if not isinstance(entry, dict):
                continue

            status = self._safe_int_status(
                entry.get("status")
                or entry.get("Status")
                or entry.get("status_code")
                or entry.get("StatusCode"),
                200,
            )

            body = (
                entry.get("body")
                or entry.get("Body")
                or entry.get("response")
                or entry.get("Response")
                or {}
            )
            body = _obj_to_plain(body) or {}

            if isinstance(body, dict):
                payload = body.get("payload") or body.get("Payload")
                payload = _obj_to_plain(payload)
                if isinstance(payload, dict):
                    body = payload

            headers = entry.get("headers") or entry.get("Headers") or {}
            req_meta = entry.get("request") or entry.get("Request") or {}
            asin = asins[idx] if idx < len(asins) else None

            normalized.append(
                {
                    "asin": asin,
                    "status": status,
                    "headers": headers,
                    "body": body,
                    "request": req_meta,
                }
            )

        return {"responses": normalized}

    def get_fees_estimate(self, asin: str, price_gbp: float, is_fba: bool = True) -> Dict[str, Any]:
        self.throttle_fees(SETTINGS.spapi_fee_min_interval_s)
        f = self._fees()
        return _obj_to_plain(
            self._retry(
                lambda: f.get_product_fees_estimate_for_asin(
                    asin=asin,
                    price=price_gbp,
                    currency="GBP",
                    shipping_price=0.0,
                    is_fba=is_fba,
                )
            )
        ) or {}


def load_profiles() -> List[SpApiProfile]:
    profiles: List[SpApiProfile] = []
    only_suffix = (os.getenv("SPAPI_PROFILE_SUFFIX") or "").strip().upper()
    suffixes = [only_suffix] if only_suffix else [chr(c) for c in range(ord("A"), ord("Z") + 1)]

    for suffix in suffixes:
        refresh = os.getenv(f"refresh_token_{suffix}")
        appid = os.getenv(f"lwa_app_id_{suffix}")
        secret = os.getenv(f"lwa_client_secret_{suffix}")
        aws_key = os.getenv(f"aws_access_key_{suffix}")
        aws_sec = os.getenv(f"aws_secret_key_{suffix}")
        role_arn = os.getenv(f"role_arn_{suffix}")

        if all([refresh, appid, secret, aws_key, aws_sec]):
            profiles.append(
                SpApiProfile(
                    name=f"profile_{suffix}",
                    credentials={
                        "refresh_token": refresh,
                        "lwa_app_id": appid,
                        "lwa_client_secret": secret,
                        "aws_access_key": aws_key,
                        "aws_secret_key": aws_sec,
                        "role_arn": role_arn,
                    },
                )
            )

    if not profiles:
        raise RuntimeError(f'No SP-API profiles found in env (suffix {only_suffix or "A..Z"})')

    return profiles


def parse_fees_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    root = _obj_to_plain(payload) or {}

    if isinstance(root.get("FeesEstimateResultList"), list) and root["FeesEstimateResultList"]:
        first = root["FeesEstimateResultList"][0]
        if isinstance(first, dict):
            root = first

    fer = root.get("FeesEstimateResult") or root
    fee_estimate = fer.get("FeesEstimate") or {}

    total = 0.0
    total_obj = fee_estimate.get("TotalFeesEstimate") or {}
    if isinstance(total_obj, dict):
        total = float(total_obj.get("Amount") or 0.0)

    referral = 0.0
    fba = 0.0

    details = fee_estimate.get("FeeDetailList") or []
    if isinstance(details, list):
        for item in details:
            if not isinstance(item, dict):
                continue
            fee_type = str(item.get("FeeType") or "")
            amount = float((item.get("FeeAmount") or {}).get("Amount") or 0.0)

            fee_type_upper = fee_type.upper()
            if "REFERRAL" in fee_type_upper:
                referral += amount
            elif "FBA" in fee_type_upper or "FULFILL" in fee_type_upper or "PICK" in fee_type_upper:
                fba += amount
            else:
                if amount > 0:
                    fba += amount

    return {
        "referral_fee_gbp": round(referral, 2),
        "fba_fee_gbp": round(fba, 2),
        "total_fees_gbp": round(total, 2),
        "raw": root,
    }