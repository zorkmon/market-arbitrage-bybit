import unittest, sys, asyncio, types, json, tempfile

from unittest.mock import patch

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

import dashboard

from dashboard_data import *

from ws_price_qty_sanity import *



class RC62DashboardSmokeTests(unittest.IsolatedAsyncioTestCase):

    def test_gate1_configuration_uses_the_runtime_handoff_fallbacks(self):

        rendered = dashboard.format_order_book_configuration({

            "ws_config": {

                "handoff_max_book_age_ms": 3000,

                "handoff_max_book_skew_ms": 1000,

                "gate2_depth_max_age_ms": 1000,

                "gate2_candidate_refresh_timeout_ms": 3000,

                "websocket_depth_levels": 20,

                "max_data_age_seconds": 20,

                "stale_book_ratio_for_refresh": 0.4,

                "websocket_preventive_maintenance_interval_seconds": 3600,

                "websocket_preventive_stale_ratio_for_full_recovery": 0.10,

            },

            "rest_config": {},

            "scanner_state": {},

        })

        self.assertIn("Gate 1 max age           3000 ms", rendered)

        self.assertIn("Gate 1 max skew          1000 ms", rendered)

        self.assertIn("Gate 1 stale handling    indicative calculation", rendered)

        self.assertIn("immediate Gate 3 REST fallback", rendered)

        self.assertIn("Hourly preventive        every 3600 s", rendered)

        self.assertIn("stale/missing ≥ 10.0% per source", rendered)



    def test_strategy_help_matches_targeted_refresh_and_optional_rest(self):

        source=(ROOT/'src/arbitrage_dashboard_v0_1/dashboard.py').read_text(encoding='utf-8')

        self.assertNotIn('stale/skewed triangles are skipped',source)

        self.assertNotIn('Each agent fetches three fresh',source)

        self.assertIn('routes immediately to agent REST without candidate refresh or wait',source)



    def test_canary_catalog_slippage_matches_positive_runtime_budget(self):

        config=json.loads((ROOT/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

        config.update(min_profit_percent=-.75,minimum_net_profit_usdt=-7.5,slippage_budget_cap_percent=.325)

        catalog=build_triangle_catalog([],config,'live','test')

        self.assertEqual(catalog['strategy']['total_slippage_budget_percent'],.325)



