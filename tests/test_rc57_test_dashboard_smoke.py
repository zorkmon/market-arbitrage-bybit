import unittest, sys

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

import dashboard

from dashboard_data import gate3_order_book_health



class RC57UpstreamTests(unittest.IsolatedAsyncioTestCase):

    def test_compact_order_book_health_widget_is_single_and_in_place(self):

        source = (ROOT / "src/arbitrage_dashboard_v0_1/dashboard.py").read_text(encoding="utf-8")

        self.assertEqual(source.count('ui.label("Order Book Health")'), 1)

        self.assertIn("order_book_health_view.text = format_order_book_health(data)", source)

        self.assertIn("Current state only", source)

        self.assertIn("Gate stale age decides whether data may be used", source)

        self.assertIn("Recovery", source)

        self.assertIn("depth20_recovery_pending", source)

        self.assertIn("Hourly preventive", source)

        self.assertIn("last_preventive_actions", source)

        self.assertIn("REST Gate 3", source)

        self.assertIn("ON DEMAND", source)



    def test_order_book_health_separates_gate_and_maintenance_staleness(self):

        rendered = dashboard.format_order_book_health({

            "scanner_state": {

                "order_book_health": {

                    "book_ticker": {

                        "expected_books": 100,

                        "stale_books": 85,

                        "stale_percent": 85.0,

                        "management_stale_books": 8,

                    },

                    "depth20": {

                        "expected_books": 100,

                        "stale_books": 82,

                        "stale_percent": 82.0,

                        "management_stale_books": 21,

                    },

                    "management": {"depth20_recovery_mode": "INDIVIDUAL"},

                },

            },

        })

        self.assertIn("Top of book  N/A          N/A/100 healthy", rendered)

        self.assertIn("Gate stale             85/100 = 85.00%", rendered)

        self.assertIn(

            "Maintenance affected   21/100 = 21.00%",

            rendered,

        )

        self.assertIn("Recovery               INDIVIDUAL IDLE", rendered)

        self.assertIn("Maintenance affected   8/100 = 8.00%", rendered)



    def test_strategy_section_contains_runtime_order_book_gate_configuration(self):

        source = (ROOT / "src/arbitrage_dashboard_v0_1/dashboard.py").read_text(encoding="utf-8")

        self.assertIn("ORDER BOOK / GATE CONFIGURATION", source)

        self.assertIn("Gate 1 max age", source)

        self.assertIn("Gate 2 max age", source)

        self.assertIn("WS bulk stale trigger", source)

        self.assertIn("depth1000 individual", source)

        self.assertIn("Hourly full recovery", source)

        self.assertIn("Gate 3 REST depths", source)

        self.assertIn("rest_lineage_retry_limit", source)

        self.assertIn("compare REST >= Gate 2 when Gate 2 lineage exists", source)



    def test_gate1_configuration_uses_the_runtime_handoff_fallbacks(self):

        rendered = dashboard.format_order_book_configuration({

            "ws_config": {

                "handoff_max_book_age_ms": 3000,

                "handoff_max_book_skew_ms": 1000,

                "gate2_depth_max_age_ms": 1000,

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

        self.assertIn("Hourly preventive        every 3600 s", rendered)

        self.assertIn("stale/missing ≥ 10.0% per source", rendered)



