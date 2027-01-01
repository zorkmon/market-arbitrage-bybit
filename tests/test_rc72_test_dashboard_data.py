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



class RC72DashboardDataTests(unittest.IsolatedAsyncioTestCase):

    def test_gate2_refresh_timeout_is_reported_as_attempted_not_not_checked(self):

        row = {

            "opportunity_id": "gate2-timeout-1",

            "triangle": "AAAUSDT>AAAUSDC>USDCUSDT",

            "gate2_refresh_status": "GATE2_REFRESH_TIMEOUT",

            "gate2_refresh_reason": "GATE2_REFRESH_TIMEOUT:STALE_DEPTH20",

            "rest_status": "NOT_CALLED",

            "websocket": {"legs": []},

            "calculations": {"ws_depth20_executable": {"profit_percent": None}},

            "executive_summary": {

                "decision": "REJECT", "calculation_complete": False,

                "failed_stage": "GATE_2_REFRESH", "failed_leg": None,

                "failure_reason": "GATE2_REFRESH_TIMEOUT:STALE_DEPTH20",

                "target_profit_percent": 0.0,

            },

        }

        result = apply_execution_outcomes([row], {})[0]

        self.assertEqual(result["ws_depth_check"], "REFRESH TIMEOUT — NOT CALCULATED")

        self.assertEqual(

            result["ws_depth_reason"], "GATE2_REFRESH_TIMEOUT:STALE_DEPTH20",

        )

        self.assertEqual(result["websocket_result"], "FAIL")

        self.assertEqual(result["trade_stage"], "GATE_2_REFRESH")

        self.assertEqual(result["trade_reason"], "GATE2_REFRESH_TIMEOUT:STALE_DEPTH20")



    def test_agent_fail_result_does_not_overwrite_completed_backout_summary(self):

        with tempfile.TemporaryDirectory() as value:

            rest = Path(value)

            logs = rest / "logs"

            agents = rest / "agents"

            logs.mkdir()

            agents.mkdir()

            ledger_rows = [

                {"opportunity_id": "backout-authoritative", "event": "LEG", "leg": 1,

                 "status": "FILLED"},

                {"opportunity_id": "backout-authoritative", "event": "LEG", "leg": 2,

                 "status": "EXPIRED"},

                {"opportunity_id": "backout-authoritative", "event": "BACKOUT",

                 "status": "FILLED"},

                {"opportunity_id": "backout-authoritative", "event": "SUMMARY",

                 "success": False, "backed_out": True, "actual_final_amount": "999.925",

                 "final_portfolio_value_base": "999.925",

                 "final_portfolio_pnl_base": "-0.075",

                 "actual_profit_percent": "-0.0075", "failure": "leg 2 expired"},

            ]

            (logs / "rest_trade_ledger.jsonl").write_text(

                "\n".join(json.dumps(row) for row in ledger_rows), encoding="utf-8"

            )

            (agents / "result.json").write_text(json.dumps({

                "opportunity_id": "backout-authoritative", "status": "FAIL",

                "reason": "EXECUTION_FAILED",

            }), encoding="utf-8")

            outcome = execution_outcomes(rest)["backout-authoritative"]

            from validation_audit import attach_validation

            import hashlib

            (agents/(hashlib.sha256(b"backout-authoritative").hexdigest()+'.json')).write_text(json.dumps({

                "opportunity_id":"backout-authoritative", "status":"REJECTED", "reason":"EXECUTION_FAILED"}))

            outcome = attach_validation([dict(outcome,opportunity_id="backout-authoritative")],agents)[0]

            self.assertEqual(outcome["trade_outcome"], "BACKED OUT")

            self.assertEqual(outcome["trade_stage"], "BACKOUT")

            self.assertEqual(outcome["actual_final_amount"], "999.925")

            self.assertEqual(outcome["actual_net_profit"], "-0.075")

            self.assertEqual(outcome["actual_profit_percent"], "-0.0075")



    def test_leg_one_zero_fill_is_failed_without_exposure_not_backed_out(self):

        with tempfile.TemporaryDirectory() as value:

            rest = Path(value)

            logs = rest / "logs"

            logs.mkdir()

            rows = [

                {"opportunity_id": "no-exposure", "event": "LEG", "leg": 1,

                 "status": "EXPIRED"},

                {"opportunity_id": "no-exposure", "event": "SUMMARY", "success": False,

                 "backed_out": False, "manual_recovery": False,

                 "status": "EXECUTION_FAILED_NO_EXPOSURE",

                 "actual_final_amount": "1000", "final_portfolio_value_base": "1000",

                 "final_portfolio_pnl_base": "0", "actual_profit_percent": "0",

                 "failure": "leg 1 expired"},

            ]

            (logs / "rest_trade_ledger.jsonl").write_text(

                "\n".join(json.dumps(row) for row in rows), encoding="utf-8"

            )

            outcome = execution_outcomes(rest)["no-exposure"]

            self.assertNotEqual(outcome["trade_outcome"], "BACKED OUT")

            self.assertEqual(outcome["trade_stage"], "EXECUTION")

            self.assertEqual(outcome["actual_final_amount"], "1000")

            self.assertEqual(outcome["actual_net_profit"], "0")



    def test_recent_triangle_audits_reads_rotations_deduplicates_and_keeps_newest(self):

        with tempfile.TemporaryDirectory() as value:

            path = Path(value) / "opportunity_transaction_audit.jsonl"

            def record(opportunity_id, timestamp):

                return json.dumps({

                    "opportunity_id": opportunity_id,

                    "timestamp_utc": timestamp,

                    "executive_summary": {"decision": "REJECT", "calculation_complete": True},

                })

            path.write_text("\n".join([

                record("current-old", "2026-10-15T00:00:03Z"),

                record("current-new", "2026-10-15T00:00:04Z"),

            ]), encoding="utf-8")

            path.with_suffix(path.suffix + ".1").write_text("\n".join([

                record("rotation-old", "2026-10-15T00:00:01Z"),

                record("current-old", "2026-10-15T00:00:02Z"),

            ]), encoding="utf-8")

            rows = recent_triangle_audits(path, limit=3)

            self.assertEqual([row["opportunity_id"] for row in rows], [

                "current-new", "current-old", "rotation-old",

            ])



