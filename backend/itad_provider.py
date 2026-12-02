"""
IsThereAnyDeal (ITAD) API v2 - price history provider.

Fetches real historical Steam price data for a game from ITAD's history
endpoint. Requires a free API key: https://isthereanydeal.com/apps/my/
Without a key the provider stays silent and the plugin uses local tracking.
"""

import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

from .http_utils import RateLimitError, RequestFailedError, fetch_json_with_retry

logger = logging.getLogger("potato_deals.itad")

ITAD_BASE = "https://api.isthereanydeal.com"
STEAM_SHOP_ID = 61  # Steam's shop ID in ITAD
HISTORY_CACHE_SECONDS = 6 * 60 * 60


class ITADHistoryProvider:
    """Fetches real price history from IsThereAnyDeal API v2."""

    def __init__(self, api_key: str = "", request_timeout: int = 8) -> None:
        self.api_key = api_key
        self.request_timeout = request_timeout
        self.user_agent = "PotatoDeals/3.2 (Decky Loader plugin)"
        # steam_appid -> ITAD game id (stable, changes rarely)
        self._id_cache: Dict[int, Optional[str]] = {}
        # (appid, country) -> (fetched_at_monotonic, history)
        self._history_cache: Dict[str, Any] = {}
        self._last_request_time: float = 0.0
        self._min_request_interval: float = 0.15

    def _rate_limit(self) -> None:
        elapsed = time.monotonic() - self._last_request_time
        if elapsed < self._min_request_interval:
            time.sleep(self._min_request_interval - elapsed)
        self._last_request_time = time.monotonic()

    def _fetch_json(self, url: str) -> Any:
        self._rate_limit()
        return fetch_json_with_retry(
            url,
            timeout=self.request_timeout,
            user_agent=self.user_agent,
            max_retries=1,
            backoff_seconds=1.0,
        )

    def is_configured(self) -> bool:
        return bool(self.api_key and self.api_key.strip())

    def set_api_key(self, api_key: str) -> None:
        api_key = str(api_key or "").strip()
        if api_key != self.api_key:
            self.api_key = api_key
            self._id_cache.clear()
            self._history_cache.clear()

    def lookup_itad_id(self, steam_appid: int) -> Optional[str]:
        """Resolve Steam appid -> ITAD game id (cached). Raises RateLimitError."""
        if steam_appid in self._id_cache:
            return self._id_cache[steam_appid]
        if not self.is_configured():
            return None

        url = f"{ITAD_BASE}/games/lookup/v1?{urlencode({'key': self.api_key, 'appid': int(steam_appid)})}"
        try:
            data = self._fetch_json(url)
        except RequestFailedError as err:
            logger.warning("ITAD lookup failed for appid %d: %s", steam_appid, err)
            return None

        itad_id: Optional[str] = None
        if isinstance(data, dict) and data.get("found"):
            game = data.get("game") or {}
            if isinstance(game, dict) and game.get("id"):
                itad_id = str(game["id"])
        self._id_cache[steam_appid] = itad_id
        return itad_id

    @staticmethod
    def parse_history(raw: Any) -> List[Dict[str, Any]]:
        if not isinstance(raw, list):
            return []
        history: List[Dict[str, Any]] = []
        for entry in raw:
            if not isinstance(entry, dict):
                continue
            ts = entry.get("timestamp")
            deal = entry.get("deal") or {}
            if not isinstance(deal, dict):
                continue
            price_obj = deal.get("price") or {}
            regular_obj = deal.get("regular") or {}
            price = price_obj.get("amount") if isinstance(price_obj, dict) else None
            regular = regular_obj.get("amount") if isinstance(regular_obj, dict) else None
            currency = price_obj.get("currency") if isinstance(price_obj, dict) else None
            if ts is None or price is None:
                continue
            try:
                parsed_price = round(float(price), 2)
                parsed_regular = round(float(regular), 2) if regular is not None else None
                cut = int(deal.get("cut") or 0)
            except (TypeError, ValueError):
                continue
            row: Dict[str, Any] = {
                "timestamp": str(ts),
                "price": parsed_price,
                "regular_price": parsed_regular,
                "discount_percent": max(0, min(cut, 99)),
                "source": "itad",
            }
            if currency:
                row["currency"] = str(currency).upper()[:6]
            history.append(row)
        history.sort(key=lambda item: item["timestamp"])
        return history

    def fetch_price_history(
        self,
        steam_appid: int,
        months: int = 6,
        country: str = "US",
    ) -> List[Dict[str, Any]]:
        """
        Fetch Steam price history for a game from ITAD.

        Returns rows sorted oldest first:
        {"timestamp", "price", "regular_price", "discount_percent", "currency", "source": "itad"}

        RateLimitError is propagated so the caller can stop the whole batch.
        """
        if not self.is_configured():
            return []

        country_code = str(country or "US").upper()[:2]
        cache_key = f"{steam_appid}:{country_code}"
        cached = self._history_cache.get(cache_key)
        if cached and time.monotonic() - cached[0] < HISTORY_CACHE_SECONDS:
            return list(cached[1])

        itad_id = self.lookup_itad_id(steam_appid)
        if not itad_id:
            return []

        since = (datetime.now(timezone.utc) - timedelta(days=months * 30)).strftime("%Y-%m-%dT00:00:00Z")
        params = {
            "key": self.api_key,
            "id": itad_id,
            "country": country_code,
            "shops": str(STEAM_SHOP_ID),
            "since": since,
        }
        url = f"{ITAD_BASE}/games/history/v2?{urlencode(params)}"
        try:
            raw = self._fetch_json(url)
        except RequestFailedError as err:
            logger.warning("ITAD history fetch failed for appid %d: %s", steam_appid, err)
            return []

        history = self.parse_history(raw)
        self._history_cache[cache_key] = (time.monotonic(), history)
        return history


__all__ = ["ITADHistoryProvider", "RateLimitError"]
