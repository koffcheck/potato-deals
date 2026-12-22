"""Regression tests for v3.2.0 fixes. Run: python3 -m unittest discover -s tests"""

import json
import os
import sys
import tempfile
import threading
import time
import unittest
from email.message import Message
from unittest import mock
from urllib.error import HTTPError

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from backend import http_utils  # noqa: E402
from backend.itad_provider import ITADHistoryProvider  # noqa: E402
from backend.service import PotatoDealsService  # noqa: E402
from backend.store import DataStore, StorageReadError, StorageWriteError  # noqa: E402
from backend.wishlist import WishlistProvider  # noqa: E402


def make_service(tmp: str) -> PotatoDealsService:
    with mock.patch("backend.service.detect_steam_region", return_value=None), mock.patch(
        "backend.service.detect_steam_id", return_value=None
    ):
        return PotatoDealsService(tmp)


def http_error(code: int, retry_after: str = "") -> HTTPError:
    headers = Message()
    if retry_after:
        headers["Retry-After"] = retry_after
    return HTTPError("https://example.test", code, "err", headers, None)


class HttpUtilsTests(unittest.TestCase):
    def test_429_becomes_rate_limit_error_without_curl(self):
        with mock.patch.object(http_utils, "_urlopen_body", side_effect=http_error(429)) as opener, mock.patch.object(
            http_utils, "_curl_body"
        ) as curl, mock.patch.object(http_utils.time, "sleep"):
            with self.assertRaises(http_utils.RateLimitError):
                http_utils.fetch_text_with_retry("https://x.test", timeout=1, user_agent="t", max_retries=1)
        curl.assert_not_called()
        self.assertEqual(opener.call_count, 2)

    def test_403_is_reported_as_http_error(self):
        with mock.patch.object(http_utils, "_urlopen_body", side_effect=http_error(403)):
            with self.assertRaises(http_utils.RequestFailedError) as ctx:
                http_utils.fetch_text_with_retry("https://x.test", timeout=1, user_agent="t", max_retries=0)
        self.assertEqual(str(ctx.exception), "http_error_403")

    def test_retry_after_is_capped(self):
        headers = Message()
        headers["Retry-After"] = "3600"
        self.assertEqual(http_utils._retry_after_seconds(headers), http_utils.MAX_RETRY_AFTER_SECONDS)

    def test_curl_errors_classified_by_return_code(self):
        self.assertEqual(http_utils._classify_network_error(http_utils.CurlError(6)), "dns_error")
        self.assertEqual(http_utils._classify_network_error(http_utils.CurlError(28)), "timeout")
        self.assertEqual(http_utils._classify_network_error(http_utils.CurlError(22)), "network_or_parse_error")


class WishlistTests(unittest.TestCase):
    def test_empty_public_wishlist_is_not_ok(self):
        provider = WishlistProvider()
        with mock.patch.object(provider, "_fetch_json", return_value=[]):
            games, status = provider.fetch_public_wishlist("76561198000000000")
        self.assertEqual(games, [])
        self.assertEqual(status, "wishlist_empty_or_private")

    def test_auto_mode_prefers_official_keyless_endpoint(self):
        provider = WishlistProvider()
        official = {"response": {"items": [{"appid": 570, "priority": 1}, {"appid": 730, "priority": 2}]}}
        calls = []

        def fake_fetch(url):
            calls.append(url)
            return official

        with mock.patch.object(provider, "_fetch_json", side_effect=fake_fetch):
            games, status = provider.fetch_wishlist("76561198000000000", "", "auto")
        self.assertEqual(status, "ok")
        self.assertEqual([g["appid"] for g in games], [570, 730])
        self.assertIn("IWishlistService", calls[0])


class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.service = make_service(self.tmp)

    def _seed(self, appids):
        with self.service._mutate() as data:
            data["wishlist"] = [{"appid": a, "title": f"Game {a}", "order": i} for i, a in enumerate(appids, 1)]
            for a in appids:
                data["price_cache"][f"{a}:us"] = {"current": {"price": 10.0, "initial_price": 10.0, "currency": "USD"}}
            data["alerts"] = {str(appids[0]): {"active": True, "target_price_usd": 5.0}}

    def test_empty_wishlist_result_keeps_saved_data(self):
        self._seed([570, 730])
        with mock.patch.object(
            self.service.wishlist_provider, "fetch_wishlist", return_value=([], "ok")
        ), mock.patch("backend.service.detect_steam_id", return_value=None):
            result = self.service.sync_wishlist(steam_id="76561198000000000")
        self.assertEqual(result["sync_status"], "wishlist_empty_or_private")
        data = self.service._load()
        self.assertEqual(len(data["wishlist"]), 2)
        self.assertIn("570:us", data["price_cache"])
        self.assertIn("570", data["alerts"])

    def test_pin_during_price_refresh_is_not_lost(self):
        self._seed([570])
        started = threading.Event()
        release = threading.Event()

        def slow_update(appids, region, cache, language):
            started.set()
            release.wait(5)
            cache["570:us"]["current"] = {"price": 7.0, "initial_price": 10.0, "currency": "USD", "on_sale": True}
            return {"titles": {}}

        with mock.patch.object(self.service.price_provider, "update_prices", side_effect=slow_update):
            worker = threading.Thread(target=self.service.update_prices)
            worker.start()
            self.assertTrue(started.wait(5))
            self.service.set_game_preferences(570, pinned=True)
            # A second refresh while the first one runs is refused, not queued.
            busy = self.service.update_prices()
            self.assertTrue(busy.get("busy"))
            release.set()
            worker.join(5)

        entry = self.service._load()["price_cache"]["570:us"]
        self.assertTrue(entry.get("pinned"))
        self.assertEqual(entry["current"]["price"], 7.0)

    def test_user_chosen_us_region_is_not_overwritten(self):
        self.service.save_settings({"region": "us"})
        with mock.patch("backend.service.detect_steam_region", return_value="eu"), mock.patch(
            "backend.service.detect_steam_id", return_value=None
        ):
            payload = self.service.get_bootstrap()
        self.assertEqual(payload["settings"]["region"], "us")

    def test_default_region_is_still_autodetected(self):
        with mock.patch("backend.service.detect_steam_region", return_value="eu"), mock.patch(
            "backend.service.detect_steam_id", return_value=None
        ):
            payload = self.service.get_bootstrap()
        self.assertEqual(payload["settings"]["region"], "eu")

    def test_converted_view_is_not_flagged_as_currency_mismatch(self):
        with self.service._mutate() as data:
            data["settings"]["currency"] = "EUR"
            data["rates_cache"] = {"base": "USD", "rates": {"USD": 1.0, "EUR": 0.9}, "updated_at": None}
            data["wishlist"] = [{"appid": 570, "title": "Dota", "order": 1}]
            data["price_cache"]["570:us"] = {
                "current": {"price": 5.0, "initial_price": 10.0, "currency": "USD", "on_sale": True, "discount_percent": 50},
                "history_6m": [
                    {"timestamp": "2026-10-01T00:00:00+00:00", "price": 10.0, "initial_price": 10.0, "currency": "USD"},
                    {"timestamp": "2026-11-01T00:00:00+00:00", "price": 5.0, "initial_price": 10.0, "currency": "USD"},
                ],
            }
        game = self.service.get_bootstrap()["games"][0]
        self.assertTrue(game["price_data_consistent"])
        self.assertIsNone(game["price_data_error"])

    def test_synthetic_history_is_not_a_verified_low(self):
        with self.service._mutate() as data:
            data["wishlist"] = [{"appid": 570, "title": "Dota", "order": 1}]
            data["price_cache"]["570:us"] = {
                "current": {"price": 5.0, "initial_price": 10.0, "currency": "USD"},
                "history_source": "synthetic_fallback",
                "history_6m": [
                    {"timestamp": "2026-09-01T00:00:00+00:00", "price": 10.0, "currency": "USD", "source": "synthetic_baseline"},
                    {"timestamp": "2026-12-01T00:00:00+00:00", "price": 5.0, "currency": "USD", "source": "current_snapshot"},
                ],
            }
        game = self.service.get_bootstrap()["games"][0]
        self.assertFalse(game["all_time_low_verified"])

    def test_save_failure_is_reported(self):
        with mock.patch.object(self.service.store, "_atomic_write", side_effect=OSError("disk full")):
            with self.assertRaises(StorageWriteError):
                self.service.save_settings({"language": "ru"})


class StoreTests(unittest.TestCase):
    def test_corrupt_file_restored_from_valid_backup(self):
        tmp = tempfile.mkdtemp()
        store = DataStore(tmp)
        good = store.load()
        good["settings"]["steam_id"] = "123"
        backup = os.path.join(tmp, "potato_data.json.manual.20260101T000000Z.bak")
        with open(backup, "w", encoding="utf-8") as handle:
            json.dump(good, handle)
        with open(store.file_path, "w", encoding="utf-8") as handle:
            handle.write("{not json")
        self.assertEqual(store.load()["settings"]["steam_id"], "123")

    def test_unreadable_file_is_not_renamed(self):
        tmp = tempfile.mkdtemp()
        store = DataStore(tmp)
        with mock.patch.object(store, "_read_json", side_effect=PermissionError("denied")):
            with self.assertRaises(StorageReadError):
                store.load()
        self.assertTrue(os.path.exists(store.file_path))
        self.assertEqual([p for p in os.listdir(tmp) if p.endswith(".bak")], [])

    def test_data_file_is_private(self):
        tmp = tempfile.mkdtemp()
        store = DataStore(tmp)
        store.save(store.load())
        self.assertEqual(os.stat(store.file_path).st_mode & 0o777, 0o600)


class ItadTests(unittest.TestCase):
    def test_lookup_uses_appid_and_history_keeps_currency(self):
        provider = ITADHistoryProvider(api_key="k")
        urls = []

        def fake_fetch(url):
            urls.append(url)
            if "/games/lookup/" in url:
                return {"found": True, "game": {"id": "game-id"}}
            return [
                {"timestamp": "2026-10-01T00:00:00+00:00", "deal": {"price": {"amount": 499, "currency": "RUB"}, "regular": {"amount": 999}, "cut": 50}},
                {"timestamp": "2026-09-01T00:00:00+00:00", "deal": {"price": {"amount": 999, "currency": "RUB"}, "regular": {"amount": 999}, "cut": 0}},
            ]

        with mock.patch.object(provider, "_fetch_json", side_effect=fake_fetch):
            history = provider.fetch_price_history(570, country="RU")
        self.assertIn("appid=570", urls[0])
        self.assertNotIn("shopId", urls[0])
        self.assertIn("shops=61", urls[1])
        self.assertEqual([row["currency"] for row in history], ["RUB", "RUB"])
        self.assertEqual(history[0]["price"], 999.0)


class SalesWindowTests(unittest.TestCase):
    def test_running_sale_is_reported(self):
        from datetime import datetime, timezone

        service = make_service(tempfile.mkdtemp())
        name, _ = service._next_sale_window(datetime(2026, 12, 2, tzinfo=timezone.utc))
        self.assertEqual(name, "Autumn Sale")


class BatchPriceTests(unittest.TestCase):
    def test_prices_come_from_batch_even_if_details_fail(self):
        from backend.providers import SteamPriceProvider

        provider = SteamPriceProvider()
        overview = {"currency": "USD", "initial": 2999, "final": 2999, "discount_percent": 0}

        def fake_fetch(url):
            if "filters=price_overview" in url:
                return {
                    "883710": {"success": True, "data": {"price_overview": overview}},
                    "570": {"success": True, "data": []},
                }
            raise http_utils.RateLimitError("rate_limited")

        with mock.patch.object(provider, "_fetch_json", side_effect=fake_fetch), mock.patch(
            "backend.providers.time.sleep"
        ):
            result = provider.getCurrentPrices([883710, 570], "uz", detail_ids=[883710, 570])
        self.assertEqual(result["prices"][883710]["price"], 29.99)
        self.assertEqual(result["prices"][883710]["currency"], "USD")
        self.assertIsNone(result["prices"][570])
        self.assertTrue(result["rate_limited"])

    def test_one_request_per_50_games(self):
        from backend.providers import SteamPriceProvider

        provider = SteamPriceProvider()
        calls = []

        def fake_fetch(url):
            if "GetItems" in url:
                raise http_utils.RequestFailedError("http_error_500")
            calls.append(url)
            ids = url.split("appids=")[1].split("&")[0].split(",")
            return {
                i: {"success": True, "data": {"price_overview": {"currency": "USD", "initial": 100, "final": 100}}}
                for i in ids
            }

        with mock.patch.object(provider, "_fetch_json", side_effect=fake_fetch), mock.patch(
            "backend.providers.time.sleep"
        ):
            result = provider.getCurrentPrices(list(range(1, 121)), "uz", detail_ids=[])
        self.assertEqual(len(calls), 3)
        self.assertTrue(all(result["prices"][i] for i in range(1, 121)))


class RegionSwitchTests(unittest.TestCase):
    def test_pin_survives_region_switch(self):
        service = make_service(tempfile.mkdtemp())
        with service._mutate() as data:
            data["wishlist"] = [{"appid": 570, "title": "Dota", "order": 1}]
            data["price_cache"]["570:us"] = {"pinned": True, "current": {"price": 1.0, "currency": "USD"}}
            data["settings"]["region"] = "uz"

        def fake_update(appids, region, cache, language):
            cache.setdefault("570:uz", {})["current"] = {"price": 0.5, "currency": "USD"}
            return {"titles": {}}

        with mock.patch.object(service.price_provider, "update_prices", side_effect=fake_update):
            service.update_prices()
        self.assertTrue(service._load()["price_cache"]["570:uz"].get("pinned"))


if __name__ == "__main__":
    unittest.main()
