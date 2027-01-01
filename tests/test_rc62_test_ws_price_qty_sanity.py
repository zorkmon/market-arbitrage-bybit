import unittest, sys, asyncio, types, json, tempfile

from unittest.mock import patch

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

import dashboard

from dashboard_data import *

from ws_price_qty_sanity import *



def book(bid, bid_qty, ask, ask_qty):

    return BookTicker(bid, bid_qty, ask, ask_qty, 0)



class RC62TriangleFilterTests(unittest.IsolatedAsyncioTestCase):

    def setUp(self):

        self.triangle = (

            Market("AAAUSDT", "AAA", "USDT"),

            Market("AAABBB", "AAA", "BBB"),

            Market("BBBUSDT", "BBB", "USDT"),

        )

        self.profitable_books = {

            "AAAUSDT": book(9.9, 100, 10, 100),

            "AAABBB": book(2, 100, 2.1, 100),

            "BBBUSDT": book(6, 100, 6.1, 100),

        }



    def test_gate1_allows_cached_calculation_during_recovery(self):

        now = 100.0

        books = {

            market.symbol: BookTicker(1, 100, 1, 100, now, connection_generation=7)

            for market in self.triangle

        }

        ready, reason, ages = gate1_source_readiness(

            self.triangle, books, {"state": "CONNECTING", "connection_generation": 7},

            now, 3000, 1000,

        )

        self.assertTrue(ready)

        self.assertIn("INDICATIVE_REFRESH_REQUIRED", reason)

        self.assertIn("WS_CONNECTION_NOT_READY:CONNECTING", reason)

        self.assertEqual(ages, [0, 0, 0])



    def test_gate1_allows_mixed_generation_stale_or_skewed_indication(self):

        now = 100.0

        books = {

            self.triangle[0].symbol: BookTicker(1, 100, 1, 100, now, connection_generation=8),

            self.triangle[1].symbol: BookTicker(1, 100, 1, 100, now, connection_generation=7),

            self.triangle[2].symbol: BookTicker(1, 100, 1, 100, now, connection_generation=8),

        }

        context = {"state": "READY", "connection_generation": 8}

        ready, reason, _ = gate1_source_readiness(

            self.triangle, books, context, now, 3000, 1000

        )

        self.assertTrue(ready)

        self.assertIn("MIXED_WS_GENERATION", reason)

        books[self.triangle[1].symbol] = BookTicker(

            1, 100, 1, 100, now - 4, connection_generation=8,

        )

        ready, reason, _ = gate1_source_readiness(

            self.triangle, books, context, now, 3000, 1000

        )

        self.assertTrue(ready)

        self.assertIn("STALE_BOOK_TICKER", reason)

        books[self.triangle[1].symbol] = BookTicker(

            1, 100, 1, 100, now - 1.5, connection_generation=8,

        )

        ready, reason, _ = gate1_source_readiness(

            self.triangle, books, context, now, 3000, 1000

        )

        self.assertTrue(ready)

        self.assertIn("SKEWED_BOOK_TICKERS", reason)



    def test_gate1_still_rejects_missing_or_invalid_books(self):

        now = 100.0

        context = {"state": "READY", "connection_generation": 8}

        books = {

            market.symbol: BookTicker(1, 100, 1, 100, now, connection_generation=8)

            for market in self.triangle

        }

        books.pop(self.triangle[2].symbol)

        ready, reason, _ = gate1_source_readiness(

            self.triangle, books, context, now, 3000, 1000

        )

        self.assertFalse(ready)

        self.assertIn("MISSING_BOOK_TICKER", reason)

        books[self.triangle[2].symbol] = BookTicker(

            1, 100, float("nan"), 100, now, connection_generation=8

        )

        ready, reason, _ = gate1_source_readiness(

            self.triangle, books, context, now, 3000, 1000

        )

        self.assertFalse(ready)

        self.assertIn("INVALID_BOOK_TICKER", reason)









    def test_gate1_refresh_targets_stale_leg_but_recovery_targets_all_legs(self):

        now = 100.0

        books = {

            market.symbol: BookTicker(1, 100, 1, 100, now, connection_generation=8)

            for market in self.triangle

        }

        books[self.triangle[1].symbol] = BookTicker(

            1, 100, 1, 100, now - 4, connection_generation=8

        )

        context = {"state": "READY", "connection_generation": 8}

        self.assertEqual(

            gate1_refresh_symbols(self.triangle, books, context, now, 3000, 5000),

            (self.triangle[1].symbol,),

        )

        context["state"] = "CONNECTING"

        self.assertEqual(

            set(gate1_refresh_symbols(self.triangle, books, context, now, 3000, 1000)),

            {market.symbol for market in self.triangle},

        )







    def test_gate2_rechecks_all_three_after_targeted_refresh(self):

        now = 100.0

        depths = {

            market.symbol: DepthBook(

                ((1, 100),), ((1.1, 100),), now,

                source_update_id=index + 1, connection_generation=8,

            )

            for index, market in enumerate(self.triangle)

        }

        ready, reason, ages = gate2_source_readiness(

            self.triangle, depths,

            {"state": "READY", "connection_generation": 8},

            now, 1000, 500,

        )

        self.assertTrue(ready)

        self.assertEqual(reason, "READY")

        self.assertEqual(ages, [0, 0, 0])



    def test_development_config_enables_controlled_rest_depth_fallback(self):

        config = json.loads((ROOT / "src/bybit_ws_sanity_v0_2/config.example.json").read_text(encoding="utf-8"))

        self.assertIs(config["advanced_rest_depth_fallback_enabled"], True)

        self.assertEqual(config["rest_depth_fallback_stages"], [1000])

        self.assertIs(config["rest_execution_confirmation_required"], True)

        self.assertIs(config["scanner_handoff_freshness_blocking"], False)

        self.assertEqual(config["rest_execution_max_book_age_ms"], 3000)

        self.assertEqual(config["rest_execution_max_book_skew_ms"], 1000)

        production = json.loads(

            (ROOT / "src/bybit_ws_sanity_v0_2/config.example.json").read_text(encoding="utf-8")

        )

        self.assertNotIn("gate2_candidate_refresh_timeout_ms", production)





class RC62MarketWebSocketKeepaliveTests(unittest.IsolatedAsyncioTestCase):

    async def test_individual_depth_recovery_paces_every_control_frame(self):

        stop = asyncio.Event()

        recovery = asyncio.Event()

        recovery.set()

        sent_at = []

        receive_count = 0



        class FakeSocket:

            async def send(self, message):

                sent_at.append((json.loads(message), asyncio.get_running_loop().time()))



            async def recv(self):

                nonlocal receive_count

                receive_count += 1

                if receive_count == 1:

                    return json.dumps({"id": 1, "result": None})

                stop.set()

                return json.dumps({"result": None})



        class FakeContext:

            async def __aenter__(self):

                return FakeSocket()



            async def __aexit__(self, *_args):

                return False



        fake_websockets = types.SimpleNamespace(

            connect=lambda *_args, **_kwargs: FakeContext()

        )

        with patch.dict("sys.modules", {"websockets": fake_websockets}):

            await stream_book_tickers(

                "wss://example.invalid", ["AAAUSDT"], {}, {}, stop,

                {"connections": 0, "reconnects": 0},

                __import__("logging").getLogger("paced-depth-test"),

                3.0, 20, 100, 0.25, {}, 17.0, 9.0,

                None, recovery, {"AAAUSDT"},

            )

        control = [item for item in sent_at if item[0].get("method") != "SUBSCRIBE"

                   or item[0].get("id") != 1]

        self.assertEqual([item[0]["method"] for item in control], ["UNSUBSCRIBE", "SUBSCRIBE"])

        self.assertGreaterEqual(control[1][1] - control[0][1], 0.34)





