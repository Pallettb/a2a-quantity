import os
from dataclasses import dataclass
from typing import List
from dotenv import load_dotenv

load_dotenv()


def _env(name: str, default: str = "") -> str:
    return os.getenv(name, default)


def _env_any(names, default: str = "") -> str:
    for name in names:
        v = os.getenv(name)
        if v not in (None, ""):
            return v
    return default


def _env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _env_float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def _env_bool(name: str, default: bool = False) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return v.strip().lower() in {"1", "true", "yes", "on", "y"}


@dataclass(frozen=True)
class Settings:
    pg_dsn: str = _env("PG_DSN", "postgresql://postgres:postgres@localhost:5432/postgres")
    timezone: str = _env("TZ", "Europe/London")
    marketplace: str = _env("SPAPI_MARKETPLACE", "UK")
    amazon_seller_ids_csv: str = _env("AMAZON_SELLER_IDS", "ATZ9J29WRYJD1,A3P5ROKL5A1OLE")
    keepa_domain: str = _env("KEEPA_DOMAIN", "co.uk")
    keepa_key: str = _env("KEEPA_KEY", "")

    discord_webhook_a2a: str = _env("DISCORD_WEBHOOK_A2A", "")
    discord_webhook_a2a_slow: str = _env_any(["DISCORD_WEBHOOK_A2A_SLOW", "DISCORD_WEBHOOK_LOW_SPM"], "")
    discord_webhook_3p: str = _env("DISCORD_WEBHOOK_3P", "")
    discord_webhook_business: str = _env("DISCORD_WEBHOOK_BUSINESS", "")
    discord_webhook_manual_review: str = _env("DISCORD_WEBHOOK_MANUAL_REVIEW", "")

    discord_role_a2a: str = _env("DISCORD_ROLE_A2A", "")
    discord_role_a2a_slow: str = _env_any(["DISCORD_ROLE_A2A_SLOW", "DISCORD_ROLE_LOW_SPM"], "")
    discord_role_3p: str = _env("DISCORD_ROLE_3P", "")
    discord_role_business: str = _env("DISCORD_ROLE_BUSINESS", "")
    discord_role_manual_review: str = _env("DISCORD_ROLE_MANUAL_REVIEW", "")

    claim_limit: int = _env_int("CLAIM_LIMIT", 20)
    spapi_batch_size: int = _env_int("SPAPI_BATCH_SIZE", 20)

    amazon_endpoint_csrf_token: str = _env("AMAZON_ENDPOINT_CSRF_TOKEN", "")
    amazon_endpoint_cookie_string: str = _env("AMAZON_ENDPOINT_COOKIE_STRING", "")
    amazon_endpoint_threads: int = _env_int("AMAZON_ENDPOINT_THREADS", 40)
    amazon_endpoint_batch_workers: int = _env_int("AMAZON_ENDPOINT_BATCH_WORKERS", 4)
    amazon_endpoint_batch_size: int = _env_int("AMAZON_ENDPOINT_BATCH_SIZE", 3000)
    amazon_endpoint_cycle_sleep_sec: int = _env_int("AMAZON_ENDPOINT_CYCLE_SLEEP_SEC", 0)
    amazon_endpoint_timeout_sec: int = _env_int("AMAZON_ENDPOINT_TIMEOUT_SEC", 5)
    amazon_endpoint_user_agent: str = _env(
        "AMAZON_ENDPOINT_USER_AGENT",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36 Edg/146.0.0.0",
    )

    # Loosened a bit so more deals make it through.
    # MIN_ROI_PCT remains available for legacy tooling, but the live evaluator/publisher
    # now enforce the shared dynamic rule: 30% ROI for buy <= £20, else 25%.
    spread_trigger_gbp: float = _env_float("SPREAD_TRIGGER_GBP", 4.0)
    spread_trigger_pct: float = _env_float("SPREAD_TRIGGER_PCT", 25.0)
    min_roi_pct: float = _env_float("MIN_ROI_PCT", 25.0)

    hot_interval_sec: int = _env_int("HOT_INTERVAL_SEC", 180)
    warm_interval_sec: int = _env_int("WARM_INTERVAL_SEC", 1800)
    cold_interval_sec: int = _env_int("COLD_INTERVAL_SEC", 43200)

    min_sellers_a2a: int = _env_int("MIN_SELLERS_A2A", 1)
    min_sellers_3p: int = _env_int("MIN_SELLERS_3P", 3)
    min_est_sales_pm: int = _env_int("MIN_EST_SALES_PM", 50)

    deal_post_cooldown_min: int = _env_int("DEAL_POST_COOLDOWN_MIN", 4320)
    low_sellers_cooldown_days: int = _env_int("LOW_SELLERS_COOLDOWN_DAYS", 7)
    keepa_cache_days: int = _env_int("KEEPA_CACHE_DAYS", 15)

    # Keepa deal filters
    # Dip: current price should be <= 93% of avg30 (about 7% below avg30)
    keepa_dip_current_vs_avg30_ratio: float = _env_float("KEEPA_DIP_CURRENT_VS_AVG30_RATIO", 0.93)

    # Trend guard: allow some distortion, but flag suspicious trend when avg30 drifts
    # too far from avg90 in either direction.
    keepa_trend_avg30_vs_avg90_lower_ratio: float = _env_float("KEEPA_TREND_AVG30_VS_AVG90_LOWER_RATIO", 0.85)
    keepa_trend_avg30_vs_avg90_upper_ratio: float = _env_float("KEEPA_TREND_AVG30_VS_AVG90_UPPER_RATIO", 1.20)

    # Cliff / floor regime checks
    keepa_cliff_current_vs_avg90_ratio: float = _env_float("KEEPA_CLIFF_CURRENT_VS_AVG90_RATIO", 0.75)
    keepa_cliff_near_low_ratio: float = _env_float("KEEPA_CLIFF_NEAR_LOW_RATIO", 1.08)

    # Hard block ratios for abnormal current price moves
    keepa_current_vs_avg30_hard_block_ratio: float = _env_float("KEEPA_CURRENT_VS_AVG30_HARD_BLOCK_RATIO", 0.75)
    keepa_current_vs_avg90_hard_block_ratio: float = _env_float("KEEPA_CURRENT_VS_AVG90_HARD_BLOCK_RATIO", 0.65)
    keepa_current_vs_avg30_high_block_ratio: float = _env_float("KEEPA_CURRENT_VS_AVG30_HIGH_BLOCK_RATIO", 1.35)
    keepa_current_vs_avg90_high_block_ratio: float = _env_float("KEEPA_CURRENT_VS_AVG90_HIGH_BLOCK_RATIO", 1.60)

    # Stale-low veto: only fail once the price has sat near current for a fairly large part of the month
    keepa_stale_near_current_pct_30d: float = _env_float("KEEPA_STALE_NEAR_CURRENT_PCT_30D", 0.45)

    min_landed_gbp: float = _env_float("MIN_LANDED_GBP", 0.0)

    spapi_call_min_interval_sec: float = _env_float("SPAPI_CALL_MIN_INTERVAL_SEC", 8.8)
    spapi_batch_call_min_interval_sec: float = _env_float("SPAPI_BATCH_CALL_MIN_INTERVAL_SEC", 8.8)
    spapi_fee_min_interval_s: float = _env_float("SPAPI_FEE_MIN_INTERVAL_S", 2.0)

    spapi_throttle_sleep_sec: float = _env_float("SPAPI_THROTTLE_SLEEP_SEC", 2.0)
    spapi_throttle_max_retries: int = _env_int("SPAPI_THROTTLE_MAX_RETRIES", 8)
    spapi_throttle_backoff_start: float = _env_float("SPAPI_THROTTLE_BACKOFF_START", 1.5)
    spapi_throttle_backoff_cap: float = _env_float("SPAPI_THROTTLE_BACKOFF_CAP", 45)
    spapi_throttle_jitter: float = _env_float("SPAPI_THROTTLE_JITTER", 0.2)

    # When publishing to Discord, re-check the current Amazon buy price via SP-API.
    # Any detected change should refresh the stored price and force a fresh evaluation before posting.
    publish_price_verify_tolerance_gbp: float = _env_float("PUBLISH_PRICE_VERIFY_TOLERANCE_GBP", 0.25)

    log_level: str = _env("LOG_LEVEL", "INFO")

    @property
    def amazon_seller_ids(self) -> List[str]:
        return [x.strip() for x in self.amazon_seller_ids_csv.split(",") if x.strip()]


SETTINGS = Settings()