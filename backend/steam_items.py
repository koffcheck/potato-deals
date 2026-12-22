"""Fast Steam source: one request returns prices, titles, covers, release dates
and Steam Deck ratings for up to 100 games.

IStoreBrowseService/GetItems needs no API key, but Valve does not document it,
so every caller must be ready to fall back to the older appdetails endpoint.
"""

import json
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote

from .http_utils import RateLimitError, RequestFailedError

ASSET_BASE_URL = "https://shared.fastly.steamstatic.com/store_item_assets/"

STEAM_LANGUAGES = {"en": "english", "ru": "russian", "zh-CN": "schinese"}

# Used only when the store does not confirm its currency (see _currency).
COUNTRY_CURRENCIES = {
    "us": "USD",
    "de": "EUR",
    "gb": "GBP",
    "ru": "RUB",
    "kz": "KZT",
    "uz": "USD",
    "tr": "USD",
    "ar": "USD",
    "ua": "UAH",
    "br": "BRL",
    "cn": "CNY",
    "in": "INR",
}


def _as_dict(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


class SteamItemsProvider:
    # 200 games still work, 300 exceed Steam's URL length limit.
    BATCH_SIZE = 100

    def __init__(self, fetch_json: Callable[[str], Any]) -> None:
        self._fetch_json = fetch_json
        self._confirmed_currencies: Dict[str, str] = {}

    def fetch(
        self, appids: List[int], country: str, language: str
    ) -> Tuple[Dict[int, Dict[str, Any]], List[str]]:
        """Returns ({appid: current-price entry}, error codes). Games that Steam
        did not return are simply absent from the result."""
        items: Dict[int, Dict[str, Any]] = {}
        errors: List[str] = []
        for start in range(0, len(appids), self.BATCH_SIZE):
            chunk = appids[start : start + self.BATCH_SIZE]
            try:
                payload = self._fetch_json(self._url(chunk, country, language))
            except RateLimitError:
                errors.append("rate_limited")
                break
            except RequestFailedError as err:
                errors.append(str(err))
                break
            rows = _as_dict(_as_dict(payload).get("response")).get("store_items")
            wanted = set(chunk)
            for row in rows if isinstance(rows, list) else []:
                appid = _as_int(_as_dict(row).get("appid"))
                if appid in wanted:
                    items[appid] = row

        priced = [appid for appid, item in items.items() if self._price_cents(item) is not None]
        currency = self._currency(country, priced[0] if priced else None)
        if currency is None:
            # Never guess a currency: let the older source price these games.
            for appid in priced:
                items.pop(appid)
        return {appid: self._entry(appid, item, currency) for appid, item in items.items()}, errors

    def _url(self, appids: List[int], country: str, language: str) -> str:
        query = {
            "ids": [{"appid": appid} for appid in appids],
            "context": {
                "language": STEAM_LANGUAGES.get(language, "english"),
                "country_code": country.upper(),
                "steam_realm": 1,
            },
            "data_request": {"include_assets": True, "include_release": True, "include_platforms": True},
        }
        packed = quote(json.dumps(query, separators=(",", ":")))
        return f"https://api.steampowered.com/IStoreBrowseService/GetItems/v1/?input_json={packed}"

    def _currency(self, country: str, sample_appid: Optional[int]) -> Optional[str]:
        """GetItems returns amounts without a currency code, and Steam does move
        countries between currencies, so ask the store once per session."""
        if country in self._confirmed_currencies:
            return self._confirmed_currencies[country]
        if sample_appid is not None:
            try:
                payload = self._fetch_json(
                    "https://store.steampowered.com/api/appdetails"
                    f"?appids={sample_appid}&cc={country}&filters=price_overview"
                )
                data = _as_dict(_as_dict(_as_dict(payload).get(str(sample_appid))).get("data"))
                code = str(_as_dict(data.get("price_overview")).get("currency") or "").strip().upper()
                if code:
                    self._confirmed_currencies[country] = code
                    return code
            except (RateLimitError, RequestFailedError):
                pass
        return COUNTRY_CURRENCIES.get(country)

    def _price_cents(self, item: Dict[str, Any]) -> Optional[int]:
        return _as_int(_as_dict(item.get("best_purchase_option")).get("final_price_in_cents"))

    def _availability(self, item: Dict[str, Any]) -> str:
        if self._price_cents(item) is not None:
            return "ok"
        # The misspelled key is Steam's own.
        if item.get("unvailable_for_country_restriction"):
            return "region"
        if _as_dict(item.get("release")).get("is_coming_soon"):
            return "upcoming"
        if item.get("is_free"):
            return "free"
        return "not_sold"

    def _release_date(self, release: Dict[str, Any]) -> Optional[str]:
        """ISO date, or a shorter form when only a month, quarter or year is known."""
        timestamp = _as_int(release.get("steam_release_date"))
        if not timestamp:
            return None
        try:
            date = datetime.fromtimestamp(timestamp, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
        if release.get("is_coming_soon"):
            display = str(release.get("coming_soon_display") or "")
            if display == "date_month":
                return date.strftime("%Y-%m")
            if display == "date_quarter":
                return f"Q{(date.month - 1) // 3 + 1} {date.year}"
            if display == "date_year":
                return str(date.year)
            if display != "date_full":
                return None
        return date.date().isoformat()

    def _asset_url(self, assets: Dict[str, Any], *names: str) -> Optional[str]:
        template = str(assets.get("asset_url_format") or "")
        if "${FILENAME}" not in template:
            return None
        for name in names:
            if assets.get(name):
                return ASSET_BASE_URL + template.replace("${FILENAME}", str(assets[name]))
        return None

    def _entry(self, appid: int, item: Dict[str, Any], currency: Optional[str]) -> Dict[str, Any]:
        availability = self._availability(item)
        option = _as_dict(item.get("best_purchase_option"))
        assets = _as_dict(item.get("assets"))
        release = _as_dict(item.get("release"))

        price: Optional[float] = None
        initial: Optional[float] = None
        cents = self._price_cents(item)
        if cents is not None:
            price = round(cents / 100.0, 2)
            initial = max(price, round((_as_int(option.get("original_price_in_cents")) or cents) / 100.0, 2))
        elif availability == "free":
            price = initial = 0.0
        discount = max(0, min(_as_int(option.get("discount_pct")) or 0, 99))

        return {
            "price": price,
            "initial_price": initial,
            "currency": currency if price is not None else None,
            "discount_percent": discount,
            "on_sale": discount > 0,
            "price_data_consistent": True,
            "price_data_error": None,
            "title": str(item.get("name") or "").strip() or None,
            "metacritic_score": None,
            "release_date": self._release_date(release),
            # Blocked games come without release data: leave it unknown.
            "is_released": not release.get("is_coming_soon") if release else None,
            "capsule_url": self._asset_url(assets, "main_capsule", "header"),
            "cover_url": self._asset_url(assets, "library_capsule_2x", "library_capsule"),
            "deck_compat": _as_int(_as_dict(item.get("platforms")).get("steam_deck_compat_category")),
            "availability": availability,
            "store_url": f"https://store.steampowered.com/app/{appid}/",
            "retrieved_at": datetime.now(timezone.utc).isoformat(),
        }
