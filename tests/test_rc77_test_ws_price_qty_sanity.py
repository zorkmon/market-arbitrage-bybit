import unittest, sys, asyncio, types, json, tempfile

from unittest.mock import patch

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

import dashboard

from dashboard import *

from dashboard_data import *

from ws_price_qty_sanity import *

from verify_transaction_audits import verify_record



def book(bid,bid_qty,ask,ask_qty):

    return BookTicker(bid,bid_qty,ask,ask_qty,1.0)



class RC77TriangleFilterTests(unittest.IsolatedAsyncioTestCase):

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





    def test_bulk_recovery_waits_for_valid_books_not_just_generation_increment(self):

        required = {"AAA", "BBB"}

        context = {"state": "READY", "connection_generation": 9}

        depths = {

            "AAA": DepthBook(

                ((1, 1),), ((2, 1),), 100,

                source_update_id=1, connection_generation=9,

            )

        }

        self.assertEqual(

            current_generation_depth_symbols(required, depths, context), {"AAA"}

        )

        self.assertFalse(bulk_depth_recovery_complete(required, depths, context, 9))

        depths["BBB"] = DepthBook(

            ((1, 1),), ((2, 1),), 100,

            source_update_id=2, connection_generation=9,

        )

        self.assertTrue(bulk_depth_recovery_complete(required, depths, context, 9))

        depths["BBB"] = DepthBook(

            ((1, 1),), ((2, 1),), 100,

            source_update_id=2, connection_generation=8,

        )

        self.assertFalse(bulk_depth_recovery_complete(required, depths, context, 9))







