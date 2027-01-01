import asyncio

import unittest

from unittest.mock import patch

from ws_price_qty_sanity import BookTicker, Market, gate1_source_readiness, schedule_stale_book_refresh



class RC41ScannerTests(unittest.TestCase):

    triangle=(Market("AAAUSDT","AAA","USDT"),Market("AAABBB","AAA","BBB"),Market("BBBUSDT","BBB","USDT"))



    def test_gate1_requires_ready_current_generation_fresh_coherent_books(self):

        now = 100.0

        books = {

            market.symbol: BookTicker(

                1, 100, 1, 100, now - 0.1,

                connection_generation=7,

            )

            for market in self.triangle

        }

        context = {"state": "READY", "connection_generation": 7}

        self.assertEqual(

            gate1_source_readiness(self.triangle, books, context, now, 3000, 1000),

            (True, "READY", [100, 100, 100]),

        )



    def test_gate1_marks_recovery_as_indicative(self):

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

        self.assertEqual(reason, "INDICATIVE_REFRESH_REQUIRED:WS_CONNECTION_NOT_READY:CONNECTING")

        self.assertEqual(ages, [0, 0, 0])



    def test_gate1_marks_mixed_generation_and_stale_or_skewed_books(self):

        now = 100.0

        books = {

            self.triangle[0].symbol: BookTicker(1, 100, 1, 100, now, connection_generation=8),

            self.triangle[1].symbol: BookTicker(1, 100, 1, 100, now, connection_generation=7),

            self.triangle[2].symbol: BookTicker(1, 100, 1, 100, now, connection_generation=8),

        }

        context = {"state": "READY", "connection_generation": 8}

        self.assertEqual(

            gate1_source_readiness(self.triangle, books, context, now, 3000, 1000)[1],

            "INDICATIVE_REFRESH_REQUIRED:MIXED_WS_GENERATION",

        )

        books[self.triangle[1].symbol] = BookTicker(

            1, 100, 1, 100, now - 4, connection_generation=8,

        )

        self.assertEqual(

            gate1_source_readiness(self.triangle, books, context, now, 3000, 1000)[1],

            "INDICATIVE_REFRESH_REQUIRED:STALE_BOOK_TICKER|SKEWED_BOOK_TICKERS",

        )

        books[self.triangle[1].symbol] = BookTicker(

            1, 100, 1, 100, now - 1.5, connection_generation=8,

        )

        self.assertEqual(

            gate1_source_readiness(self.triangle, books, context, now, 3000, 1000)[1],

            "INDICATIVE_REFRESH_REQUIRED:SKEWED_BOOK_TICKERS",

        )



    def test_stale_book_refresh_is_scheduled_without_blocking_scanner(self):

        async def exercise():

            release = asyncio.Event()



            async def slow_refresh(*_args, **_kwargs):

                await release.wait()

                return 3



            books = {

                "FRESH": BookTicker(1, 1, 1, 1, 99.0, connection_generation=4),

                "STALE": BookTicker(1, 1, 1, 1, 50.0, connection_generation=4),

            }

            with patch("ws_price_qty_sanity.refresh_book_tickers_safely", slow_refresh):

                task, stale_count = schedule_stale_book_refresh(

                    "wss://test.invalid", ["FRESH", "STALE", "MISSING"], books,

                    __import__("logging").getLogger("test"), 100.0, 20.0, 0.4, 4,

                )

                self.assertEqual(stale_count, 2)

                self.assertIsNotNone(task)

                self.assertFalse(task.done())

                # A second timer tick reuses the in-flight task rather than

                # launching an overlapping refresh.

                same_task, _ = schedule_stale_book_refresh(

                    "wss://test.invalid", ["FRESH", "STALE", "MISSING"], books,

                    __import__("logging").getLogger("test"), 100.0, 20.0, 0.4, 4,

                    task,

                )

                self.assertIs(same_task, task)

                release.set()

                self.assertEqual(await task, 3)



        asyncio.run(exercise())

