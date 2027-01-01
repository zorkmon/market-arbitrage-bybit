import unittest, sys, asyncio, types, json, tempfile

from unittest.mock import patch

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

import dashboard

from dashboard import nonnegative_timing_values, calculation_integrity_errors

from dashboard_data import *

from ws_price_qty_sanity import *

from verify_transaction_audits import verify_record



class RC72DashboardSmokeTests(unittest.IsolatedAsyncioTestCase):

    def test_timing_summary_ignores_na_sentinels_without_crashing(self):

        self.assertEqual(

            nonnegative_timing_values({

                "delivery": 1, "rest": "N/A", "cache": None,

                "calculation": "2.5", "invalid": -1,

            }),

            {"delivery": 1.0, "calculation": 2.5},

        )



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

        self.assertIn("otherwise fresh REST is authoritative", source)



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

        self.assertIn(

            "The final trade/execution outcome is the red or green status above", source,

        )

        self.assertIn("Decision trail — calculation through execution", source)

        self.assertIn('"label": "Observed value"', source)

        self.assertIn('"label": "Required rule"', source)

        self.assertIn('"label": "Exact reason"', source)

        self.assertIn("Gate 3 — execution-agent REST re-evaluation", source)



    def test_mixed_snapshot_profit_is_rejected_by_dashboard(self):

        item = {

            "final_amount": 994.07890124,

            "net_profit": -5.92109876,

            "profit_percent": 0.607985,

        }

        self.assertEqual(

            calculation_integrity_errors(item, 1000.0),

            ["PROFIT_PERCENT_MISMATCH"],

        )



    def test_obsolete_bridge_ui_is_absent(self):

        source = (ROOT / "src/arbitrage_dashboard_v0_1/dashboard.py").read_text(encoding="utf-8")

        for obsolete in (

            "Scanner decision → legacy bridge pickup",

            "Legacy bridge pickup → executor invocation",

            "Legacy scanner REST — DISABLED (not a gate)",

            "Legacy scanner REST depth executable",

        ):

            self.assertNotIn(obsolete, source)

        self.assertIn("Actual exchange execution (filled orders)", source)

        self.assertIn("Pre-execution projected final", source)

        self.assertIn("Post-execution actual final", source)

        self.assertIn('"label": "Actual net USDT"', source)

        self.assertIn('"label": "Actual net %"', source)

        self.assertIn('final_source = "EXCHANGE_FILLS"', source)

        self.assertIn("SUCCESSFUL TRADE only after completed and reconciled execution", source)

        self.assertIn("WebSocket order books — Gate 2 evidence", source)

        self.assertIn("Scanner order books at handoff — informational only", source)

        self.assertIn("Execution-agent Gate-3 REST order books — fallback re-evaluation", source)

        self.assertIn("Gate-3 progressive REST stages and frozen-lineage comparison", source)

        self.assertIn('"label": "Gate-2 WS → REST update IDs"', source)

        self.assertIn("Gate 4 — actual order execution · exchange results", source)

        self.assertIn("Backout reconciliation", source)

        self.assertIn('"label": "Actual output"', source)

        self.assertIn('"label": "Commission"', source)

        self.assertIn("Gate 3 — execution-agent REST re-evaluation", source)

        self.assertIn("Execution timing — scanner to execution-agent REST gate", source)

        self.assertIn('"label": "Elapsed (ms)"', source)

        self.assertIn("Scanner decision → WebSocket send", source)

        self.assertIn("receive → ACK", source)

        self.assertNotIn("Executor invocation → process start", source)

        self.assertIn("Execution-agent receive → REST check start", source)

        self.assertIn("REST depth request — Leg", source)

        self.assertIn("Trading-rule cache lookup — Leg", source)

        self.assertIn("Local calculation and gate decision", source)

        self.assertIn("exchange order", source)

        self.assertIn('"label": "Execution REST"', source)

        self.assertIn('"label": "Execution REST reason"', source)

        self.assertIn("Execution-agent REST depth · authoritative pre-order snapshot", source)

        self.assertIn("Book ticker → WebSocket screener → Execution-agent REST comparison", source)

        self.assertIn('"label": "WS → REST %"', source)

        self.assertIn('"label": "REST + buffer qty"', source)

        self.assertIn('"label": "REST output after fee"', source)

        self.assertIn('"label": "Order-book received UTC"', source)

        self.assertIn('"label": "Age at screening (ms)"', source)

        self.assertIn('"label": "Handoff age (ms)"', source)

        self.assertIn('"label": "Max allowed (ms)"', source)

        self.assertIn('"label": "Leg 1 input"', source)

        self.assertIn('"label": "Leg 3 output"', source)

        self.assertIn('"label": "Final USDT"', source)

        self.assertIn('"label": "Net USDT"', source)

        self.assertIn("Market-data snapshot IDs and ages", source)

        self.assertIn("source_update_id", source)

        self.assertIn("candidate_to_final_decision_ms", source)



