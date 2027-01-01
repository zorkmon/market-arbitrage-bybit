import sys

from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src/arbitrage_dashboard_v0_1"))

import unittest



from audit_all_opportunities import (

    calculation_errors,

    dashboard_gate_errors,

    flow_errors,

    validate_agent_result,

)





class FullPopulationAuditTests(unittest.TestCase):

    def test_each_gate_financial_formula_is_checked_independently(self):

        valid = {

            "final_amount": "1001.25",

            "net_profit": "1.25",

            "profit_percent": "0.125",

            "legs": [{}, {}, {}],

        }

        self.assertEqual(calculation_errors("one", "GATE1", valid, "1000"), [])

        overwritten = dict(valid, profit_percent="9.0")

        self.assertIn(

            "one:GATE2:PERCENT_MISMATCH",

            calculation_errors("one", "GATE2", overwritten, "1000"),

        )



    def test_gate_leg_asset_and_quantity_chain_is_checked(self):

        legs = [

            {"leg": 1, "output_asset": "AAA", "output_after_fee": "2"},

            {"leg": 2, "input": {"asset": "BBB", "quantity": "3"}},

        ]

        failures = flow_errors("one", "GATE2", legs)

        self.assertIn("one:GATE2:ASSET_CHAIN_1_2", failures)

        self.assertIn("one:GATE2:QUANTITY_CHAIN_1_2", failures)



    def test_order_failure_does_not_rewrite_passing_gate3(self):

        result = {

            "status": "FAIL",

            "outcome": {

                "terminal_reason_code": "EXECUTION_FAILED",

                "actual_final_amount": "999",

                "actual_profit_percent": "-0.1",

            },

        }

        events = [{"event": "REST_EXECUTION_GATE", "status": "PASS"}]

        self.assertEqual(validate_agent_result("one", result, events, "1000"), [])



    def test_gate3_rejection_must_match_ledger_and_bounded_weight(self):

        result = {

            "status": "FAIL",

            "outcome": {"rest_request_weight": 405},

        }

        events = [{"event": "REST_EXECUTION_GATE", "status": "PASS"}]

        failures = validate_agent_result("one", result, events, "1000")

        self.assertIn("one:RESULT_LEDGER_STATUS_MISMATCH", failures)

        self.assertIn("one:INVALID_REST_WEIGHT:405", failures)



    def test_dashboard_all_gate_percentages_are_checked_independently(self):

        source = {"calculations": {

            "ws_book_ticker_top": {"profit_percent": 1.25},

            "ws_depth20_executable": {"profit_percent": -0.20},

        }}

        result = {"status": "FAIL", "outcome": {

            "rest_profit_percent": -0.30,

            "rest_legs": [{"result": "PASS"}] * 3,

        }}

        displayed = {

            "screener_projected_percent": "+1.250000%",

            "ws_projected_percent": "-0.200000%",

            "execution_rest_projected_percent": "-0.300000%",

            "execution_rest_result": "FAIL",

            "trade_outcome": "REST-REJECTED OPPORTUNITY",

            "actual_net_percent": "N/A",

        }

        self.assertEqual(

            dashboard_gate_errors(

                "one", source, displayed, result,

                [{

                    "event": "REST_EXECUTION_GATE", "status": "FAIL",

                    "profit_percent": -0.30,

                    "legs": [{"result": "PASS"}] * 3,

                }],

            ), []

        )

        displayed["ws_projected_percent"] = "+1.250000%"

        self.assertIn(

            "one:DASHBOARD_GATE2_PERCENT_MISMATCH",

            dashboard_gate_errors(

                "one", source, displayed, result,

                [{

                    "event": "REST_EXECUTION_GATE", "status": "FAIL",

                    "profit_percent": -0.30,

                    "legs": [{"result": "PASS"}] * 3,

                }],

            ),

        )



    def test_dashboard_incomplete_gate2_and_gate3_render_na(self):

        source = {"calculations": {

            "ws_book_ticker_top": {"profit_percent": 0.75},

            "ws_depth20_executable": {},

        }}

        result = {"status": "FAIL", "outcome": {

            "rest_profit_percent": -0.10,

            "rest_legs": [{"result": "PASS"}, {"result": "REJECT"}],

        }}

        displayed = {

            "screener_projected_percent": "+0.750000%",

            "ws_projected_percent": "N/A",

            "execution_rest_projected_percent": "N/A",

            "execution_rest_result": "FAIL",

            "trade_outcome": "REST-REJECTED OPPORTUNITY",

            "actual_net_percent": "N/A",

        }

        self.assertEqual(

            dashboard_gate_errors(

                "two", source, displayed, result,

                [{

                    "event": "REST_EXECUTION_GATE", "status": "FAIL",

                    "profit_percent": -0.10,

                    "legs": [{"result": "PASS"}, {"result": "REJECT"}],

                }],

            ), []

        )



    def test_dashboard_gate3_pass_is_not_rewritten_by_later_order_failure(self):

        source = {"calculations": {

            "ws_book_ticker_top": {"profit_percent": 1.0},

            "ws_depth20_executable": {"profit_percent": 0.8},

        }}

        result = {"status": "FAIL", "outcome": {

            "rest_profit_percent": 0.7,

            "rest_legs": [{"result": "PASS"}] * 3,

            "actual_profit_percent": -0.1,

        }}

        displayed = {

            "screener_projected_percent": "+1.000000%",

            "ws_projected_percent": "+0.800000%",

            "execution_rest_projected_percent": "+0.700000%",

            "execution_rest_result": "PASS",

            "trade_outcome": "FAILED — BACKOUT COMPLETED",

            "actual_net_percent": "N/A",

        }

        self.assertEqual(dashboard_gate_errors(

            "three", source, displayed, result,

            [{

                "event": "REST_EXECUTION_GATE", "status": "PASS",

                "profit_percent": 0.7,

                "legs": [{"result": "PASS"}] * 3,

            }],

        ), [])



    def test_dashboard_gate3_uses_ledger_when_terminal_result_omits_rest_fields(self):

        source = {"calculations": {

            "ws_book_ticker_top": {"profit_percent": 1.0},

            "ws_depth20_executable": {"profit_percent": 0.8},

        }}

        result = {"status": "PASS", "outcome": {

            "terminal_reason_code": "EXECUTION_COMPLETE",

            "planned_profit_percent": 0.7,

            "actual_profit_percent": 0.1,

        }}

        displayed = {

            "screener_projected_percent": "+1.000000%",

            "ws_projected_percent": "+0.800000%",

            "execution_rest_projected_percent": "+0.700000%",

            "execution_rest_result": "PASS",

            "trade_outcome": "SUCCESSFUL TRADE",

            "actual_net_percent": "+0.100000%",

        }

        events = [{

            "event": "REST_EXECUTION_GATE", "status": "PASS",

            "profit_percent": 0.7,

            "legs": [{"result": "PASS"}] * 3,

        }]

        self.assertEqual(

            dashboard_gate_errors("four", source, displayed, result, events), []

        )





if __name__ == "__main__":

    unittest.main()



