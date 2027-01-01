import sys,unittest

from pathlib import Path

R=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(R/'src/arbitrage_dashboard_v0_1'),str(R/'src/bybit_ws_sanity_v0_2')]

from dashboard_data import scanner_state_checks,latest_candidate_summary

from dashboard import format_profit_percent,rest_leg_display_flows



class RC80UpstreamDashboardTests(unittest.TestCase):

    def test_executor_pending_is_not_a_failed_scanner_decision(self):

            for status in ("EXECUTOR_FAST_PATH_PENDING", "EXECUTOR_REST_PENDING"):

                row = scanner_state_checks({"recent_checks": [{

                    "evaluation_id": "pending",

                    "triangle": "A>B>C",

                    "websocket_result": "PASS",

                    "top_projected_profit_percent": 0.6,

                    "ws_projected_profit_percent": 0.55,

                    "result": status,

                    "rest_result": "BYPASSED_TO_EXECUTION_AGENT",

                }]})[0]

                self.assertEqual(row["status"], "PENDING")

                self.assertIn("SEE OPPORTUNITY AUDIT", row["status_reason"])

                self.assertEqual(row["websocket_result"], "PASS")



    def test_latest_summary_uses_authoritative_gate3_failed_leg(self):

            row = {

                "executive_summary": {"failed_leg": 1},

                "final_classification": "REST-REJECTED OPPORTUNITY",

                "rest_result": "BYPASSED_TO_EXECUTION_AGENT",

                "rest_execution_gate": {"status": "FAIL", "legs": [

                    {"leg": 1, "result": "PASS"},

                    {"leg": 2, "result": "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT"},

                    {"leg": 3, "result": "NOT_EVALUATED"},

                ]},

            }

            text = latest_candidate_summary(row)

            self.assertIn("REST: FAIL", text)

            self.assertIn("Failed stage: LEG_2", text)



    def test_latest_summary_validated_and_fast_path_are_not_failures(self):

            row = {

                "executive_summary": {"failed_leg": 1},

                "final_classification": "DRY RUN VALIDATED",

                "rest_execution_gate": {

                    "status": "PASS", "validation_mode": "DEEP_REST_REQUIRED",

                },

            }

            self.assertIn("Failed stage: NONE", latest_candidate_summary(row))

            row["rest_execution_gate"]["validation_mode"] = "WS_FAST_PATH"

            self.assertIn("REST: NOT REQUIRED", latest_candidate_summary(row))



    def test_missing_gate3_profit_is_na_not_none_percent(self):

            for missing in (None, "N/A", "", float("nan"), float("inf")):

                self.assertEqual(format_profit_percent(missing), "N/A")

            self.assertEqual(format_profit_percent(0), "+0.000000%")

            self.assertEqual(format_profit_percent(-0.3), "-0.300000%")



    def test_rejected_gate3_output_does_not_feed_not_evaluated_leg(self):

            flows = rest_leg_display_flows([

                {"result": "PASS", "output_after_fee": 500.0},

                {

                    "result": "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT",

                    "input_qty": 500.0,

                    "output_after_fee": 12.5,

                },

                {"result": "NOT_EVALUATED"},

            ], 1000.0)

            self.assertEqual(flows[0]["input"], 1000.0)

            self.assertEqual(flows[1]["output"], 12.5)

            self.assertEqual(flows[2], {"input": None, "output": None, "required": None})



    def test_successful_gate3_flow_still_propagates_outputs(self):

            flows = rest_leg_display_flows([

                {"result": "PASS", "output_after_fee": 50.0},

                {

                    "result": "PASS",

                    "input": {"quantity": 49.99},

                    "output_after_fee": 90.0,

                },

                {"result": "PASS", "output_after_fee": 1005.0},

            ], 1000.0)

            self.assertEqual([row["input"] for row in flows], [1000.0, 49.99, 90.0])

