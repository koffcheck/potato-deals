"""Tests for v3.3.0. Run: python3 -m unittest discover -s tests"""

import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock
from urllib.parse import unquote

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from backend import http_utils  # noqa: E402
from backend.providers import SteamPriceProvider  # noqa: E402
from backend.service import PotatoDealsService  # noqa: E402
from backend.store import DataStore, StorageReadError  # noqa: E402
from backend.wishlist import WishlistProvider  # noqa: E402

RATES = {"USD": 1.0, "RUB": 100.0, "EUR": 0.9}


def ago(**kwargs):
    return (datetime.now(timezone.utc) - timedelta(**kwargs)).isoformat()


def store_item(appid, **extra):
    """An item as IStoreBrowseService/GetItems returns it (trimmed)."""
    item = {
        "id": appid,
        "success": 1,
        "visible": True,
        "name": f"Игра {appid}",
        "appid": appid,
        "assets": {
            "asset_url_format": f"steam/apps/{appid}/${{FILENAME}}?t=1",
            "main_capsule": "capsule_616x353.jpg",
            "library_capsule_2x": "abc/library_capsule_2x.jpg",
        },
        "release": {"steam_release_date": 1548374400},
        "platforms": {"steam_deck_compat_category": 3},
        "best_purchase_option": {
            "final_price_in_cents": "599",
            "original_price_in_cents": "2999",
            "discount_pct": 80,
        },
    }
    item.update(extra)
    return {key: value for key, value in item.items() if value is not None}


class FakeSteam:
    """Answers the URLs the price provider asks for and records them."""

    def __init__(self, items=(), items_error=None, currency="USD", appdetails=None, metacritic=None):
        self.items = {item["appid"]: item for item in items}
        self.items_error = items_error
        self.currency = currency
        self.appdetails = appdetails or {}
        self.metacritic = metacritic or {}
        self.calls = []

    def count(self, part):
        return sum(1 for url in self.calls if part in url)

    def steam(self, url):
        self.calls.append(url)
        if "GetItems" in url:
            if self.items_error:
                raise self.items_error
            asked = json.loads(unquote(url.split("input_json=")[1]))
            found = [self.items[row["appid"]] for row in asked["ids"] if row["appid"] in self.items]
            return {"response": {"store_items": found}}
        ids = url.split("appids=")[1].split("&")[0].split(",")
        if "filters=price_overview" in url:
            overview = {"currency": self.currency, "initial": 2999, "final": 599, "discount_percent": 80}
            return {i: {"success": True, "data": {"price_overview": overview}} for i in ids}
        return {i: self.appdetails.get(int(i), {"success": False}) for i in ids}

    def cheapshark(self, url):
        self.calls.append(url)
        ids = unquote(url).split("steamAppID=")[1].split("&")[0].split(",")
        return [
            {"steamAppID": i, "gameID": "1", "metacriticScore": str(self.metacritic[int(i)])}
            for i in ids
            if int(i) in self.metacritic
        ]

    def provider(self):
        provider = SteamPriceProvider()
        provider._fetch_json = self.steam
        provider.cheapshark_provider._fetch_json = self.cheapshark
        return provider


class NoSleepCase(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch("backend.providers.time.sleep")
        patcher.start()
        self.addCleanup(patcher.stop)


class FastPriceTests(NoSleepCase):
    def refresh(self, steam, appids, region="uz", cache=None, language="ru"):
        cache = {} if cache is None else cache
        summary = steam.provider().update_prices(appids, region, cache, language=language)
        return cache, summary

    def test_one_request_brings_price_title_cover_and_deck_rating(self):
        steam = FakeSteam([store_item(10)])
        cache, summary = self.refresh(steam, [10])
        current = cache["10:uz"]["current"]
        self.assertEqual((current["price"], current["initial_price"], current["currency"]), (5.99, 29.99, "USD"))
        self.assertEqual((current["discount_percent"], current["on_sale"]), (80, True))
        self.assertEqual(current["deck_compat"], 3)
        self.assertEqual(current["release_date"], "2019-01-25")
        self.assertEqual(
            current["cover_url"],
            "https://shared.fastly.steamstatic.com/store_item_assets/steam/apps/10/abc/library_capsule_2x.jpg?t=1",
        )
        self.assertEqual(summary["titles"], {10: "Игра 10"})
        self.assertEqual(summary["updated"], 1)
        self.assertEqual(steam.count("&l=en"), 0, "no slow per-game requests")

    def test_large_wishlist_is_split_into_batches(self):
        steam = FakeSteam([store_item(i) for i in range(1, 251)])
        cache, summary = self.refresh(steam, list(range(1, 251)))
        self.assertEqual(steam.count("GetItems"), 3)
        self.assertEqual(summary["updated"], 250)

    def test_currency_comes_from_the_store(self):
        steam = FakeSteam([store_item(10)], currency="TRY")
        cache, _ = self.refresh(steam, [10], region="tr")
        self.assertEqual(cache["10:tr"]["current"]["currency"], "TRY")

    def test_language_is_passed_to_steam(self):
        steam = FakeSteam([store_item(10)])
        self.refresh(steam, [10], language="zh-CN")
        self.assertIn("schinese", unquote(steam.calls[0]))

    def test_reason_for_a_missing_price(self):
        steam = FakeSteam(
            [
                store_item(1, success=15, visible=False, unvailable_for_country_restriction=True, best_purchase_option=None),
                store_item(2, best_purchase_option=None),
                store_item(3, best_purchase_option=None, is_free=True),
                store_item(4, best_purchase_option=None, release={"is_coming_soon": True}),
                store_item(5),
                store_item(6, best_purchase_option=None, is_free=True, release={"is_coming_soon": True}),
            ]
        )
        cache, _ = self.refresh(steam, [1, 2, 3, 4, 5, 6])
        found = {i: cache[f"{i}:uz"]["current"]["availability"] for i in range(1, 7)}
        self.assertEqual(
            found, {1: "region", 2: "not_sold", 3: "free", 4: "upcoming", 5: "ok", 6: "upcoming"}
        )
        self.assertEqual(cache["3:uz"]["current"]["price"], 0.0)
        self.assertIsNone(cache["1:uz"]["current"]["price"])

    def test_release_date_precision_is_kept(self):
        def release(display):
            return {"steam_release_date": 1798704000, "is_coming_soon": True, "coming_soon_display": display}

        steam = FakeSteam(
            [
                store_item(1, release=release("date_full")),
                store_item(2, release=release("date_month")),
                store_item(3, release=release("date_quarter")),
                store_item(4, release=release("date_year")),
                store_item(5, release=release("text_comingsoon")),
            ]
        )
        cache, _ = self.refresh(steam, [1, 2, 3, 4, 5])
        dates = [cache[f"{i}:uz"]["current"]["release_date"] for i in range(1, 6)]
        self.assertEqual(dates, ["2026-12-31", "2026-12", "Q4 2026", "2026", None])

    def test_falls_back_to_the_old_source(self):
        for error in (http_utils.RequestFailedError("http_error_404"), http_utils.RateLimitError("rate_limited")):
            with self.subTest(error=error):
                steam = FakeSteam([store_item(10)], items_error=error)
                cache, summary = self.refresh(steam, [10])
                self.assertEqual(cache["10:uz"]["current"]["price"], 5.99)
                self.assertEqual(summary["updated"], 1)

    def test_game_missing_from_fast_answer_uses_the_old_source(self):
        steam = FakeSteam([store_item(10)])
        cache, _ = self.refresh(steam, [10, 20])
        self.assertEqual(cache["20:uz"]["current"]["price"], 5.99)

    def test_metacritic_is_batched_and_not_asked_again(self):
        steam = FakeSteam([store_item(i) for i in range(1, 71)], metacritic={1: 91})
        cache, _ = self.refresh(steam, list(range(1, 71)))
        self.assertEqual(steam.count("cheapshark"), 2)
        self.assertEqual(cache["1:uz"]["metacritic_score"], 91)
        self.refresh(steam, list(range(1, 71)), cache=cache)
        self.assertEqual(steam.count("cheapshark"), 2)


class PreorderTests(NoSleepCase):
    def test_preorder_stays_unreleased_after_old_source_refresh(self):
        steam = FakeSteam([store_item(10, release={"is_coming_soon": True})])
        provider, cache = steam.provider(), {}
        provider.update_prices([10], "us", cache)
        self.assertFalse(cache["10:us"]["is_released"])
        steam.items_error = http_utils.RequestFailedError("http_error_500")
        provider.update_prices([10], "us", cache)
        self.assertFalse(cache["10:us"]["is_released"])


    def test_preorder_is_not_called_released_in_a_new_region(self):
        steam = FakeSteam([], items_error=http_utils.RequestFailedError("http_error_500"))
        cache = {"10:us": {"is_released": False, "capsule_url": "x", "current": {"price": 5.0}}}
        steam.provider().update_prices([10], "kz", cache)
        self.assertIsNone(cache["10:kz"]["current"]["is_released"])
        self.assertNotIn("is_released", cache["10:kz"])


class OfflineTests(NoSleepCase):
    def test_offline_refresh_gives_up_quickly(self):
        calls = []

        def offline(url):
            calls.append(url)
            raise http_utils.RequestFailedError("dns_error")

        provider = SteamPriceProvider()
        provider._fetch_json = provider.cheapshark_provider._fetch_json = offline
        summary = provider.update_prices(list(range(1, 65)), "us", {})
        self.assertEqual((summary["updated"], summary["failed"]), (0, 64))
        self.assertLessEqual(len(calls), 3)


class HiddenWishlistTests(unittest.TestCase):
    def test_empty_official_answer_is_final(self):
        provider, calls = WishlistProvider(), []

        def empty(url):
            calls.append(url)
            return {"response": {}}

        with mock.patch.object(provider, "_fetch_json", side_effect=empty):
            games, status = provider.fetch_wishlist("7" * 17, "", "auto")
        self.assertEqual((games, status), ([], "wishlist_empty_or_private"))
        self.assertEqual([url for url in calls if "store.steampowered.com" in url], [])


class StoreReadTests(unittest.TestCase):
    def test_read_error_never_overwrites_saved_data(self):
        service = PotatoDealsService(tempfile.mkdtemp())
        with service._mutate() as data:
            data["wishlist"] = [{"appid": 10, "title": "CS", "order": 1}]
        with mock.patch.object(service.store, "_read_json", side_effect=PermissionError("denied")), mock.patch(
            "backend.service.detect_steam_id", return_value="7" * 17
        ), mock.patch("backend.store.time.sleep"):
            with self.assertRaises(StorageReadError):
                service.get_bootstrap()
        self.assertEqual(len(service._load()["wishlist"]), 1)

    def test_short_read_glitch_is_retried(self):
        store = DataStore(tempfile.mkdtemp())
        real = store._read_json
        with mock.patch.object(store, "_read_json", side_effect=[OSError("EIO"), real(store.file_path)]), mock.patch(
            "backend.store.time.sleep"
        ):
            self.assertIn("settings", store.load())


class ServiceCase(NoSleepCase):
    def setUp(self):
        super().setUp()
        for name in ("detect_steam_id", "detect_steam_region"):
            patcher = mock.patch(f"backend.service.{name}", return_value=None)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.service = PotatoDealsService(tempfile.mkdtemp())

    def seed(self, region="ru", price=100.0, currency="RUB", synced=None, **settings):
        with self.service._mutate() as data:
            data["wishlist"] = [{"appid": 10, "title": "App 10", "order": 1}]
            data["settings"].update(region=region, **settings)
            data["meta"]["price_last_sync"] = synced or ago(minutes=1)
            data["price_cache"][f"10:{region}"] = {
                "current": {"price": price, "initial_price": price, "currency": currency}
            }

    def use_steam(self, steam):
        self.service.price_provider = steam.provider()


class RatesTests(ServiceCase):
    def rates(self, error=None):
        fetched = {"rates": dict(RATES), "result": "success"}
        return mock.patch.object(
            self.service.exchange_provider, "_fetch_json", side_effect=error, return_value=fetched
        )

    def test_bootstrap_asks_for_rates_when_store_currency_differs(self):
        self.seed(currency="RUB")
        self.assertTrue(self.service.get_bootstrap()["rates_needed"])

    def test_bootstrap_does_not_ask_for_rates_without_conversion(self):
        self.seed(currency="USD")
        self.assertFalse(self.service.get_bootstrap()["rates_needed"])

    def test_price_refresh_loads_rates_for_the_selected_currency(self):
        self.seed()
        self.use_steam(FakeSteam([store_item(10)], currency="RUB"))
        with self.rates():
            game = self.service.update_prices()["games"][0]
        self.assertEqual((game["converted_price"], game["converted_currency"]), (0.06, "USD"))

    def test_price_refresh_survives_missing_rates(self):
        self.seed()
        self.use_steam(FakeSteam([store_item(10)], currency="RUB"))
        with self.rates(error=http_utils.RequestFailedError("timeout")):
            game = self.service.update_prices()["games"][0]
        self.assertEqual((game["converted_price"], game["converted_currency"]), (5.99, "RUB"))


class RefreshOnOpenTests(ServiceCase):
    def test_fresh_prices_are_not_stale(self):
        self.seed(synced=ago(minutes=5))
        self.assertFalse(self.service.get_bootstrap()["prices_stale"])

    def test_old_prices_are_stale(self):
        self.seed(synced=ago(hours=2))
        self.assertTrue(self.service.get_bootstrap()["prices_stale"])

    def test_region_without_prices_is_stale(self):
        self.seed(synced=ago(minutes=5))
        self.service.save_settings({"region": "kz"})
        self.assertTrue(self.service.get_bootstrap()["prices_stale"])

    def test_empty_wishlist_is_not_stale(self):
        self.assertFalse(self.service.get_bootstrap()["prices_stale"])

    def test_offline_refresh_keeps_prices_and_sync_time(self):
        self.seed(synced=ago(hours=2))
        before = self.service._load()["meta"]["price_last_sync"]
        with mock.patch.object(
            self.service.price_provider, "_fetch_json", side_effect=http_utils.RequestFailedError("dns_error")
        ), mock.patch.object(
            self.service.price_provider.cheapshark_provider,
            "_fetch_json",
            side_effect=http_utils.RequestFailedError("dns_error"),
        ), mock.patch.object(
            self.service.exchange_provider, "_fetch_json", side_effect=http_utils.RequestFailedError("dns_error")
        ):
            payload = self.service.update_prices()
        self.assertEqual(payload["price_update_summary"]["updated"], 0)
        self.assertEqual(payload["games"][0]["current_price"], 100.0)
        self.assertEqual(self.service._load()["meta"]["price_last_sync"], before)


class GameViewTests(ServiceCase):
    def test_view_carries_new_fields_and_localized_title(self):
        self.seed(region="uz", currency="USD", language="ru")
        self.use_steam(FakeSteam([store_item(10)]))
        game = self.service.update_prices()["games"][0]
        self.assertEqual(game["title"], "Игра 10")
        self.assertEqual((game["availability"], game["deck_compat"]), ("ok", 3))
        self.assertIn("library_capsule_2x", game["cover_url"])

    def test_cover_and_deck_rating_come_from_another_region_if_blocked_here(self):
        self.seed(region="uz", currency="USD")
        self.use_steam(FakeSteam([store_item(10)]))
        self.service.update_prices()
        self.service.save_settings({"region": "ru"})
        self.use_steam(FakeSteam([store_item(10, success=15, visible=False, assets=None, platforms=None,
                                             best_purchase_option=None, unvailable_for_country_restriction=True)]))
        game = self.service.update_prices()["games"][0]
        self.assertEqual((game["availability"], game["deck_compat"]), ("region", 3))
        self.assertIn("library_capsule_2x", game["cover_url"])


class SortSettingTests(ServiceCase):
    def test_every_sort_of_the_panel_is_saved(self):
        for mode in ("discount", "price_asc", "price_desc", "title_asc", "date_added", "metacritic"):
            self.service.save_settings({"sort_mode": mode})
            self.assertEqual(self.service.get_bootstrap()["settings"]["sort_mode"], mode)

    def test_unknown_sort_becomes_discount(self):
        self.service.save_settings({"sort_mode": "nonsense"})
        self.assertEqual(self.service.get_bootstrap()["settings"]["sort_mode"], "discount")


if __name__ == "__main__":
    unittest.main()
