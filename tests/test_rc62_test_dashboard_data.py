import unittest, sys, asyncio, types, json, tempfile

from unittest.mock import patch

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

import dashboard

from dashboard_data import *

from ws_price_qty_sanity import *



class RC62DashboardDataTests(unittest.IsolatedAsyncioTestCase):

    def test_scanner_state_exposes_non_blocking_gate2_refresh_pending(self):

        state = {"recent_checks": [{

            "evaluation_id": "refresh-1",

            "opportunity_id": "refresh-1",

            "timestamp_utc": "2026-10-13T00:00:00.000Z",

            "triangle": "AAAUSDT>AAABTC>BTCUSDT",

            "trade_amount": 500,

            "top_projected_profit_percent": 0.75,

            "ws_projected_profit_percent": 0.75,

            "websocket_result": "PENDING · STALE_DEPTH20",

            "qty_depth_status": "GATE2_REFRESH_WAIT",

            "gate2_refresh_reason": "STALE_DEPTH20",

            "rest_result": "NOT_CALLED",

            "result": "GATE2_REFRESH_WAIT",

        }]}

        row = scanner_state_checks(state)[0]

        self.assertEqual(row["websocket_result"], "PENDING")

        self.assertEqual(row["websocket_reason"], "STALE DEPTH20")

        self.assertEqual(row["status"], "PENDING")

        self.assertEqual(row["status_reason"], "STALE DEPTH20")



