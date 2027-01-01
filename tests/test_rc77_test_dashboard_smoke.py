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

ROOT=Path(__file__).resolve().parents[1]



class RC77DashboardSmokeTests(unittest.IsolatedAsyncioTestCase):

    def test_u_near_audit_values_always_explain_asset_and_price_meaning(self):

        self.assertEqual("U per NEAR", market_price_unit("U", "NEAR", "BUY"))

        self.assertEqual("USDT per NEAR", market_price_unit("NEAR", "USDT", "SELL"))

        self.assertEqual("2.09842500 NEAR", format_market_value(2.098425, "NEAR"))

        self.assertEqual(

            "0.20000000 U per NEAR",

            format_market_value(0.2, market_price_unit("U", "NEAR", "BUY")),

        )

        source = (ROOT / "src/arbitrage_dashboard_v0_1/dashboard.py").read_text(encoding="utf-8")

        self.assertIn('"price": format_market_value(leg.get("price"), price_unit)', source)

        self.assertIn('"best": format_market_value(leg.get("best_price"), price_unit)', source)

        self.assertIn('"quote_value": format_market_value(', source)



    def test_market_data_lineage_shows_gate2_and_rest_update_id_comparison(self):

        record = {

            "timeline": {

                "book_ticker_completed_at_utc": "2026-10-09T08:14:45.804Z",

                "ws_depth_completed_at_utc": "2026-10-09T08:14:45.804Z",

            },

            "source_snapshots": [{

                "source": "WS_DEPTH20", "leg": 1, "symbol": "USDCUSDT",

                "local_received_at_utc": "2026-10-09T08:14:45.456Z",

                "source_update_id": 21340, "book_age_ms_at_candidate": 348,

            }],

            "rest_execution_gate": {

                "decision_at_ms": 1791533686551,

                "book_ages_ms": [46],

                "book_snapshots": [{

                    "leg": 1, "symbol": "USDCUSDT", "source": "REST_DEPTH100",

                    "request_started_at_ms": 1791533685811,

                    "received_at_ms": 1791533686505,

                    "last_update_id": 21340,

                }],

                "progressive_attempts": [{

                    "depth": 100,

                    "lineage": [{

                        "symbol": "USDCUSDT", "gate2_update_id": 21340,

                        "rest_last_update_id": 21340, "result": "PASS",

                    }],

                }],

            },

        }

        rows = market_data_lineage_rows(record)

        self.assertEqual(2, len(rows))

        self.assertEqual("FROZEN FOR GATE 3", rows[0]["lineage"])

        self.assertEqual(21340, rows[1]["gate2_update_id"])

        self.assertEqual(21340, rows[1]["update_id"])

        self.assertEqual("PASS", rows[1]["lineage"])

        self.assertEqual("N/A", rows[1]["exchange_event"])

        comparison = gate2_gate3_comparison_rows(record)

        self.assertEqual(1, len(comparison))

        self.assertEqual(0, comparison[0]["update_id_delta"])

        self.assertEqual(1049.0, comparison[0]["snapshot_delta_ms"])

        self.assertEqual("LINEAGE PASS", comparison[0]["lineage"])

        source = (ROOT / "src/arbitrage_dashboard_v0_1/dashboard.py").read_text(encoding="utf-8")

        self.assertIn("Lineage comparison (not trade result)", source)

        self.assertIn("does not mean quantity, price, profit, or the trade leg passed", source)



    def test_schema_v2_audit_profit_sources_and_snapshot_evidence_are_visible(self):

        source = (ROOT / "src/arbitrage_dashboard_v0_1/dashboard.py").read_text(encoding="utf-8")

        self.assertIn("Profit calculation reconciliation", source)

        self.assertIn("WebSocket book-ticker discovery", source)

        self.assertIn("Top qty available", source)

        self.assertIn("Qty required", source)

        self.assertIn("Rounded order qty", source)

        self.assertIn("Input dust", source)

        self.assertIn("% covered", source)

        self.assertIn("Age at discovery", source)

        self.assertIn("Gate 1 — WS book ticker discovery", source)

        self.assertIn("Price cross-check — WS depth top price only (not a gate)", source)

        self.assertIn("Gate 2 authoritative — depth-1000 executable", source)

        self.assertIn('"label": "Result"', source)

        self.assertIn("Gate 2 authoritative — depth-1000 executable", source)

        self.assertNotIn("Legacy scanner REST depth executable", source)

        self.assertIn("Gate 2 decision — final scanner calculation (pre-handoff)", source)

        self.assertIn('"PRICE SIGNAL PASS" if top_pass else "PRICE SIGNAL FAIL"', source)

        self.assertIn('stage_result = ws_display_result', source)

        self.assertIn('else "FAIL → GATE 3 FALLBACK"', source)

        self.assertIn(

            "The final trade/execution outcome is the red or green status above", source,

        )

        self.assertIn("Decision trail — calculation through execution", source)

        self.assertIn('"label": "Observed value"', source)

        self.assertIn('"label": "Required rule"', source)

        self.assertIn('"label": "Exact reason"', source)

        self.assertIn("Gate 3 — execution-agent REST re-evaluation", source)





