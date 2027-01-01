import hashlib

import json

import sys

import tempfile

import unittest

from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/arbitrage_dashboard_v0_1'))

from validation_audit import attach_validation,performance_row



class ValidationAuditTests(unittest.TestCase):

    def test_timeout_can_pass_rest_without_becoming_a_websocket_pass(self):

        with tempfile.TemporaryDirectory() as tmp:

            directory=Path(tmp)

            result=dict(opportunity_id='candidate',status='FINAL_REST_PASSED_EXECUTION_DISABLED',

                reason='Final REST check passed',execution_validation_mode='DEEP_REST_REQUIRED',

                test_only=True,profit_percent=-.3,final_amount=997)

            (directory/(hashlib.sha256(b'candidate').hexdigest()+'.json')).write_text(json.dumps(result))

            row=dict(opportunity_id='candidate',websocket_result='PASS',gate2_refresh_status='GATE2_REFRESH_TIMEOUT',

                executive_summary={'target_profit_percent':-.75})

            joined=attach_validation([row],directory)[0]

            self.assertEqual(joined['websocket_result'],'INCONCLUSIVE')

            self.assertEqual(joined['execution_rest_result'],'PASS')

            self.assertIn('DEV CANARY · target -0.75%',joined['trade_reason'])

            self.assertEqual(joined['actual_net_percent'],'N/A')



    def test_real_scanner_timeline_is_joined_without_fabricating_missing_times(self):

        from dashboard import performance_rows

        with tempfile.TemporaryDirectory() as tmp:

            directory=Path(tmp)

            result=dict(opportunity_id='candidate',execution_agent_id='executor-1',

                status='FINAL_REST_PASSED_EXECUTION_DISABLED',

                pipeline_timing={'scanner_sent_at_ms':1001,'executor_received_at_ms':1003},

                rest_started_at_ms=1009,decision_at_ms=1050)

            (directory/(hashlib.sha256(b'candidate').hexdigest()+'.json')).write_text(json.dumps(result))

            row=dict(opportunity_id='candidate',timeline={'final_decision_at_utc':'1970-01-01T00:00:01.000Z'},executor_ack_at_ms=1004)

            joined=attach_validation([row],directory)[0]

            perf=performance_rows({'unsuccessful_or_incomplete':[joined]})[0]

            self.assertEqual(perf['queue_ms'],1)

            self.assertEqual(perf['total_gate_ms'],50)



    def join(self,result):

        with tempfile.TemporaryDirectory() as tmp:

            directory=Path(tmp)

            (directory/(hashlib.sha256(b'candidate').hexdigest()+'.json')).write_text(json.dumps(result))

            return attach_validation([dict(opportunity_id='candidate',triangle='A>B>C')],directory)[0]



    def test_validated_route_is_not_a_trade_and_no_fake_order_latency(self):

        record=self.join(dict(opportunity_id='candidate',status='FINAL_REST_PASSED_EXECUTION_DISABLED',

            pipeline_timing=dict(validation_duration_ms=7,scanner_stage_timing=dict(rest_fallback_total_ms=40))))

        self.assertEqual(record['trade_outcome'],'DRY RUN VALIDATED')

        self.assertEqual(record['orders_submitted'],0)

        row=performance_row(record)

        self.assertEqual(row['bridge_ms'],7)

        self.assertEqual(row['depth_ms'],40)

        self.assertEqual(row['total_gate_ms'],'N/A')

        self.assertIn('execution disabled',row['orders_ms'])



    def test_rejection_reason_is_preserved(self):

        row=self.join(dict(opportunity_id='candidate',status='PREFLIGHT_REJECTED',reason='BELOW_MINIMUM_NOTIONAL'))

        self.assertEqual(row['trade_outcome'],'DRY RUN REJECTED')

        self.assertEqual(row['trade_reason'],'BELOW_MINIMUM_NOTIONAL')



    def test_wrong_identity_and_old_simulated_fills_are_not_joined(self):

        for identity,status in [('other','FINAL_REST_PASSED_EXECUTION_DISABLED'),('candidate','PAPER_COMPLETED')]:

            row=self.join(dict(opportunity_id=identity,status=status))

            self.assertNotIn('validation_result',row)

