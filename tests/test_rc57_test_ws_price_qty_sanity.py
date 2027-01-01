import unittest, sys

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

from ws_price_qty_sanity import *

from unittest.mock import patch

import asyncio, types, json



class RC57UpstreamTests(unittest.IsolatedAsyncioTestCase):

    def test_depth20_maintenance_recovers_individually_through_threshold(self):

        cache = {

            "FRESH": DepthBook(((1, 1),), ((2, 1),), 99.0),

            "STALE": DepthBook(((1, 1),), ((2, 1),), 70.0),

        }

        self.assertEqual(

            stale_or_missing_symbols(

                ["FRESH", "STALE", "MISSING"], cache, 100.0, 20.0

            ),

            ["STALE", "MISSING"],

        )

        self.assertEqual(depth20_recovery_mode(40, 100, 0.4), "INDIVIDUAL")

        self.assertEqual(depth20_recovery_mode(41, 100, 0.4), "BULK")



    def test_hourly_preventive_recovery_is_inclusive_at_ten_percent(self):

        self.assertFalse(preventive_full_recovery_required(9, 100, 0.10))

        self.assertTrue(preventive_full_recovery_required(10, 100, 0.10))

        self.assertTrue(preventive_full_recovery_required(40, 100, 0.10))

        self.assertFalse(preventive_full_recovery_required(0, 0, 0.10))



    def test_order_book_health_separates_gate_staleness_from_bulk_trigger(self):

        health = websocket_order_book_health(

            ["AAAUSDT", "BBBUSDT"],

            {

                "AAAUSDT": BookTicker(1, 1, 1, 1, 99.8, connection_generation=7),

                "BBBUSDT": BookTicker(1, 1, 1, 1, 95.0, connection_generation=7),

            },

            {

                "AAAUSDT": DepthBook(((1, 1),), ((2, 1),), 99.8, connection_generation=7),

                "BBBUSDT": DepthBook(((1, 1),), ((2, 1),), 98.0, connection_generation=7),

            },

            100.0, {"state": "READY", "connection_generation": 7},

            3000, 1000, 20.0, 0.4,

        )

        self.assertEqual(health["book_ticker"]["stale_books"], 1)

        self.assertEqual(health["book_ticker"]["management_stale_books"], 0)

        self.assertEqual(health["depth20"]["stale_books"], 1)

        self.assertEqual(health["management"]["bulk_refresh_trigger_percent"], 40.0)



    def test_hourly_preventive_maintenance_config_must_be_valid(self):

        config = json.loads((ROOT / "src/bybit_ws_sanity_v0_2/config.example.json").read_text(encoding="utf-8"))

        config["websocket_preventive_maintenance_interval_seconds"] = 0

        with self.assertRaisesRegex(ValueError, "preventive_maintenance_interval"):

            validate_config(config)

        config["websocket_preventive_maintenance_interval_seconds"] = 3600

        config["websocket_preventive_stale_ratio_for_full_recovery"] = 0

        with self.assertRaisesRegex(ValueError, "preventive_stale_ratio"):

            validate_config(config)



    async def test_depth_recovery_event_forces_clean_nonblocking_resubscription(self):

        stop = asyncio.Event()

        recovery = asyncio.Event()

        recovery.set()



        class FakeSocket:

            async def send(self, _message):

                return None



            async def recv(self):

                return json.dumps({"id": 1, "result": None})



        class FakeContext:

            async def __aenter__(self):

                return FakeSocket()



            async def __aexit__(self, *_args):

                stop.set()

                return False



        fake_websockets = types.SimpleNamespace(connect=lambda *_args, **_kwargs: FakeContext())

        stats = {"connections": 0, "reconnects": 0}

        with patch.dict("sys.modules", {"websockets": fake_websockets}):

            await stream_book_tickers(

                "wss://example.invalid", ["AAAUSDT"], {}, {}, stop, stats,

                __import__("logging").getLogger("depth-recovery-test"),

                3.0, 20, 100, 0.3, {}, 17.0, 9.0, recovery,

            )

        self.assertFalse(recovery.is_set())

        self.assertEqual(stats["reconnects"], 1)



    async def test_individual_depth_recovery_resubscribes_only_target_symbols(self):

        stop = asyncio.Event()

        recovery = asyncio.Event()

        recovery.set()

        targets = {"BBBUSDT", "AAAUSDT"}

        sent = []

        receive_count = 0



        class FakeSocket:

            async def send(self, message):

                sent.append(json.loads(message))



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

        stats = {"connections": 0, "reconnects": 0}

        with patch.dict("sys.modules", {"websockets": fake_websockets}):

            await stream_book_tickers(

                "wss://example.invalid", ["AAAUSDT", "BBBUSDT"], {}, {},

                stop, stats, __import__("logging").getLogger("individual-depth-test"),

                3.0, 20, 100, 0.3, {}, 17.0, 9.0,

                None, recovery, targets,

            )

        methods = [message.get("method") for message in sent]

        self.assertEqual(methods, ["SUBSCRIBE", "UNSUBSCRIBE", "SUBSCRIBE"])

        self.assertEqual(

            sent[1]["params"], ["aaausdt@depth20@100ms", "bbbusdt@depth20@100ms"]

        )

        self.assertEqual(sent[1]["params"], sent[2]["params"])

        self.assertEqual(stats["reconnects"], 0)

        self.assertEqual(stats["depth_individual_resubscriptions"], 2)





