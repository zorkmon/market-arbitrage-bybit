import unittest, sys

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

import dashboard

from dashboard_data import gate3_order_book_health



class RC57UpstreamTests(unittest.IsolatedAsyncioTestCase):

    def test_gate3_order_book_health_uses_latest_on_demand_rest_evidence(self):

        records = [{

            "triangle": "AAAUSDT>AAABBB>BBBUSDT",

            "rest_execution_gate": {

                "gate_event": "REST_EXECUTION_GATE", "status": "PASS",

                "decision_at_ms": 2000, "depth": 500, "rest_fetch_ms": 118,

                "progressive_attempts": [{"depth": 500, "lineage": [

                    {"result": "PASS"}, {"result": "PASS"}, {"result": "PASS"},

                ]}],

            },

        }]

        health = gate3_order_book_health(records, {})

        self.assertEqual(health["mode"], "ON DEMAND")

        self.assertEqual(health["state"], "IDLE")

        self.assertEqual(health["last_depth"], 500)

        self.assertEqual(health["last_rest_rtt_ms"], 118)

        self.assertEqual(health["freshness"], "3/3 >= WS")

        self.assertEqual(health["last_result"], "PASS")



    def test_gate3_order_book_health_reports_running_agent_state(self):

        services = {"Execution Agent executor-1": {"state": {

            "busy": True, "in_flight_validation_mode": "DEEP_REST_REQUIRED",

            "in_flight_triangle": "AAAUSDT>AAABBB>BBBUSDT",

        }}}

        health = gate3_order_book_health([], services)

        self.assertEqual(health["state"], "RUNNING")

        self.assertEqual(health["last_gate3_triangle"], "AAAUSDT>AAABBB>BBBUSDT")



