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



class RC77DashboardDataTests(unittest.IsolatedAsyncioTestCase):

    def test_latest_summary_rest_rejection_replaces_earlier_ws_failed_leg(self):

        # Real production cases: WS failed SPX leg 1 / STRK leg 2;

        # independent REST later failed SPX leg 2 / STRK leg 1.

        for ws_failed, rest_failed in ((1, 2), (2, 1)):

            row = dict(executive_summary=dict(failed_leg=ws_failed),

                       final_classification="DRY RUN REJECTED",

                       rest_execution_gate=dict(status="FAIL", legs=[

                           dict(leg=i, result=("PASS" if i < rest_failed else

                                "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT" if i == rest_failed else "NOT_EVALUATED"))

                           for i in (1, 2, 3)]))

            text = latest_candidate_summary(row)

            self.assertIn(f"Failed stage: LEG_{rest_failed}", text)

            self.assertIn("REST: FAIL", text)



    def test_latest_summary_uses_authoritative_agent_gate(self):

        row = dict(executive_summary=dict(failed_leg=1), final_classification="DRY RUN VALIDATED",

                   rest_execution_gate=dict(status="PASS", validation_mode="DEEP_REST_REQUIRED"))

        text = latest_candidate_summary(row)

        self.assertIn("REST: PASS", text)

        self.assertIn("Failed stage: NONE", text)

        row["rest_execution_gate"]["validation_mode"] = "WS_FAST_PATH"

        self.assertIn("REST: NOT REQUIRED", latest_candidate_summary(row))



    def test_executor_pending_is_not_a_failed_scanner_decision(self):

        for status in ('EXECUTOR_FAST_PATH_PENDING','EXECUTOR_REST_PENDING'):

            row=scanner_state_checks({'recent_checks':[dict(evaluation_id='pending',triangle='A>B>C',

                websocket_result='PASS',top_projected_profit_percent=-.3,ws_projected_profit_percent=-.31,

                result=status,rest_result='BYPASSED_TO_EXECUTION_AGENT') ]})[0]

            self.assertEqual(row['status'],'PENDING')

            self.assertIn('SEE OPPORTUNITY AUDIT',row['status_reason'])

            self.assertEqual(row['websocket_result'],'PASS')



    def test_gate2_pending_does_not_copy_gate1_profit_into_ws_depth_column(self):

        state = {"recent_checks": [{

            "evaluation_id": "refresh-independent-gates",

            "timestamp_utc": "2026-10-18T00:00:00.000Z",

            "triangle": "AAAUSDT>AAABTC>BTCUSDT",

            "trade_amount": 1000,

            "top_projected_profit_percent": 1.4955,

            "ws_projected_profit_percent": None,

            "websocket_result": "PENDING · MISSING_DEPTH1000:AAAUSDT",

            "qty_depth_status": "GATE2_REFRESH_WAIT",

            "gate2_refresh_reason": "MISSING_DEPTH1000:AAAUSDT",

            "rest_result": "NOT_CALLED",

            "result": "GATE2_REFRESH_WAIT",

        }]}

        row = scanner_state_checks(state)[0]

        self.assertEqual(row["top_profit_percent"], "+1.495500%")

        self.assertEqual(row["ws_profit_percent"], "N/A")

        self.assertEqual(row["websocket_result"], "PENDING")



