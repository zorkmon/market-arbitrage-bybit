"""Gate status must survive independent execution lifecycle/result joining."""

import hashlib

import json

import sys

import tempfile

import unittest

from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'src/arbitrage_dashboard_v0_1'))

from dashboard_data import apply_execution_outcomes, latest_candidate_summary

from validation_audit import attach_validation





class Gate2StatusTests(unittest.TestCase):

    def row(self, reason='TARGET_PROFIT_NOT_MET'):

        return dict(opportunity_id='candidate', websocket_result='PASS',

                    gate2_decision='DEEP_REST_REQUIRED', gate2_reason=reason,

                    websocket={'legs': [{'result': 'PASS'}]*3},

                    calculations={'ws_depth20_executable': {'profit_percent': -.3}},

                    executive_summary={'decision': 'EXECUTOR_REST_PENDING',

                                       'target_profit_percent': .5})



    def test_complete_legs_below_target_are_failed_even_after_rest_pass(self):

        for reason in ('TARGET_PROFIT_NOT_MET', 'MIN_NET_PROFIT_NOT_MET'):

            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as tmp:

                directory = Path(tmp)

                result = dict(opportunity_id='candidate', status='FINAL_REST_PASSED_EXECUTION_DISABLED',

                              execution_validation_mode='DEEP_REST_REQUIRED', reason='REST passed',

                              final_amount=1006, profit_percent=.6)

                (directory/(hashlib.sha256(b'candidate').hexdigest()+'.json')).write_text(json.dumps(result))

                row = attach_validation([self.row(reason)], directory)[0]

                self.assertEqual(row['websocket_result'], 'FAIL')

                self.assertEqual(row['execution_rest_result'], 'PASS')

                self.assertIn('WebSocket: FAIL', latest_candidate_summary(row))



    def test_busy_handoff_without_result_keeps_timeout_inconclusive(self):

        row = self.row()

        row.update(handoff_status='SKIPPED', handoff_reason='EXECUTOR_BUSY',

                   gate2_refresh_status='GATE2_REFRESH_TIMEOUT',

                   gate2_refresh_reason='GATE2_REFRESH_TIMEOUT:STALE_DEPTH1000')

        with tempfile.TemporaryDirectory() as tmp:

            joined = attach_validation(apply_execution_outcomes([row], {}), Path(tmp))[0]

        self.assertEqual(joined['websocket_result'], 'INCONCLUSIVE')

        self.assertEqual(joined['handoff_failure_category'], 'EXECUTOR_BUSY')

        self.assertIn('WebSocket: INCONCLUSIVE', latest_candidate_summary(joined))



    def test_failed_profit_without_agent_result_does_not_inherit_pass(self):

        with tempfile.TemporaryDirectory() as tmp:

            row = attach_validation([self.row()], Path(tmp))[0]

        self.assertEqual(row['websocket_result'], 'FAIL')



    def test_actual_ws_fast_path_pass_is_preserved(self):

        row = self.row('ALL_GATE2_CHECKS_PASSED')

        row['gate2_decision'] = 'WS_FAST_PATH'

        with tempfile.TemporaryDirectory() as tmp:

            joined = attach_validation([row], Path(tmp))[0]

        self.assertEqual(joined['websocket_result'], 'PASS')

