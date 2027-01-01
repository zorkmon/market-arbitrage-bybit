"""Permanent RC81 regression matrix; execution/backout cases are fixtures only."""

import copy,hashlib,json,sys,tempfile,unittest

from pathlib import Path

R=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(R/'src/arbitrage_dashboard_v0_1')]

from dashboard_data import classify_opportunity_lifecycle,apply_execution_outcomes

from validation_audit import attach_validation,gate2_refresh_evidence,is_rest_capacity_reason



PROFIT='REST net profit -0.7639429050000000000000000100% is below target 0.5%'

class RC81ReportingTests(unittest.TestCase):

    def fixture(self,explicit=False):

        r=dict(opportunity_id='candidate',triangle='AAAUSDT>AAABBB>BBBUSDT',rest_status='BYPASSED_TO_EXECUTION_AGENT',

          gate2_reason='GATE2_REFRESH_TIMEOUT:STALE_DEPTH1000',websocket={'legs':[]},

          calculations={'ws_depth20_executable':{'profit_percent':None},'ws_book_ticker_top':{'profit_percent':.6,'final_amount':1006}},

          source_snapshots=[{'symbol':'AAAUSDT','source_update_id':429418}],

          executive_summary={'decision':'EXECUTOR_REST_PENDING','calculation_complete':False,'failed_stage':'GATE_2_REFRESH','failure_reason':'GATE2_REFRESH_TIMEOUT:STALE_DEPTH1000','starting_amount':1000,'target_profit_percent':.5})

        if explicit:r['gate2_refresh_status']='GATE2_REFRESH_TIMEOUT'

        return r

    def join(self,row,result):

        with tempfile.TemporaryDirectory() as tmp:

            d=Path(tmp)

            if result is not None:

                result=dict(result,opportunity_id='candidate')

                (d/(hashlib.sha256(b'candidate').hexdigest()+'.json')).write_text(json.dumps(result))

            return attach_validation(apply_execution_outcomes([row],{}),d)[0]

    def test_A_profit_decimal_is_financial_reject(self):

        self.assertFalse(is_rest_capacity_reason(PROFIT))

        self.assertEqual(classify_opportunity_lifecycle('NOT EXECUTED','REST EXECUTION GATE',PROFIT),('PASS','FAIL','NOT STARTED','REST-REJECTED OPPORTUNITY'))

    def test_B_explicit_http_and_native_capacity_reasons(self):

        for reason in ('429','418',' HTTP 429 Too Many Requests ','HTTP status: 418','ERROR 429','HTTP STATUS 429','STATUS: 429','CODE=429','REST_WEIGHT_LIMIT','EXECUTOR_RATE_LIMITED','RATE_LIMIT','COOLDOWN','CONCURRENCY','DEFER','RETRY'):

            with self.subTest(reason=reason):

                self.assertTrue(is_rest_capacity_reason(reason))

                self.assertEqual(classify_opportunity_lifecycle('NOT EXECUTED','REST',reason)[1: ],('DEFERRED','NOT STARTED','QUALIFIED — REST PENDING'))

    def test_C_unrelated_numeric_values_do_not_defer(self):

        for reason in (PROFIT,'quantity 429','price 418.25','update_id=429418','opportunity_id=abc429def418','HTTP 429.25','CODE=4299','ERROR 418x'):

            with self.subTest(reason=reason):self.assertFalse(is_rest_capacity_reason(reason))

    def test_D_explicit_timeout_exact_native_reason(self):

        for suffix in ('STALE_DEPTH1000','WS_CONNECTION_NOT_READY:CONNECTING','STALE_DEPTH20'):

            row=self.fixture(True);row['gate2_refresh_reason']='GATE2_REFRESH_TIMEOUT:'+suffix

            view=self.join(row,None)

            self.assertEqual(view['ws_depth_check'],'REFRESH TIMEOUT — NOT CALCULATED')

            self.assertEqual(view['ws_depth_reason'],row['gate2_refresh_reason'])

            self.assertEqual(view['websocket_result'],'INCONCLUSIVE')

    def test_E_missing_status_uses_gate2_failure_evidence_only(self):

        row=self.fixture();row.pop('gate2_reason')

        view=self.join(row,None)

        self.assertEqual(view['ws_depth_check'],'REFRESH TIMEOUT — NOT CALCULATED')

        self.assertEqual(view['ws_depth_reason'],row['executive_summary']['failure_reason'])

        self.assertIsNone(view['calculations']['ws_depth20_executable']['profit_percent'])

    def test_F_rest_pass_or_fail_never_overwrites_gate1_gate2(self):

        for status in ('FINAL_REST_PASSED_EXECUTION_DISABLED','REST_RECHECK_REJECTED'):

            row=self.fixture();before=copy.deepcopy(row)

            result=dict(status=status,reason='REST decision',execution_validation_mode='DEEP_REST_REQUIRED',final_amount=1007,profit_percent=.7,legs=[],book_snapshots=[{'source_update_id':777}])

            view=self.join(row,result)

            self.assertEqual(view['calculations'],before['calculations']);self.assertEqual(view['source_snapshots'],before['source_snapshots'])

            self.assertEqual(view['websocket'],before['websocket']);self.assertEqual(view['websocket_result'],'INCONCLUSIVE')

            self.assertEqual(view['ws_depth_check'],'REFRESH TIMEOUT — NOT CALCULATED')

            self.assertEqual(view['rest_execution_gate']['status'],'PASS' if status.startswith('FINAL_REST_PASSED') else 'FAIL')

            self.assertEqual(view['actual_net_percent'],'N/A')

    def test_G_order_failure_preserves_gate3_pass_fixture_only(self):

        for outcome in ('EXECUTION FAILED','BACKED OUT','MANUAL RECOVERY REQUIRED'):

            row=self.fixture();gate={'status':'PASS','profit_percent':.6,'final_amount':1006,'legs':[]}

            view=apply_execution_outcomes([row],{'candidate':{'trade_outcome':outcome,'trade_stage':'EXECUTION','trade_reason':'fixture order failure','orders_submitted':1,'rest_execution_gate':gate,'execution_events':[{'fixture_only':True}]}})[0]

            self.assertEqual(view['rest_execution_gate'],gate);self.assertEqual(view['purchase_rest_gate_result'],'PASS')

            self.assertNotEqual(view['execution_result'],'PASS')

    def test_H_busy_and_rate_skip_have_no_downstream_result(self):

        for reason in ('EXECUTOR_BUSY','EXECUTOR_RATE_LIMITED: shared REST IP-weight budget'):

            row=self.fixture();row.update(handoff_status='SKIPPED',handoff_reason=reason)

            view=self.join(row,None)

            self.assertEqual(view['orders_submitted'],0);self.assertNotIn('validation_result',view);self.assertNotIn('rest_execution_gate',view)

            self.assertEqual(view['execution_result'],'NOT STARTED')

            self.assertIn('EXECUTOR_BUSY' if reason=='EXECUTOR_BUSY' else 'RATE_LIMIT',view['handoff_failure_category'])

    def test_native_capacity_result_is_deferred_not_financial_fail(self):

        view=self.join(self.fixture(),dict(status='REJECTED',reason='REST_WEIGHT_LIMIT',execution_validation_mode='DEEP_REST_REQUIRED'))

        self.assertEqual(view['execution_rest_result'],'DEFERRED');self.assertEqual(view['execution_result'],'NOT STARTED')

        self.assertEqual(view['rest_execution_gate']['status'],'DEFERRED');self.assertEqual(view['trade_reason'],'REST_WEIGHT_LIMIT')

    def test_numeric_profit_native_result_is_not_deferred(self):

        view=self.join(self.fixture(),dict(status='REST_RECHECK_REJECTED',reason=PROFIT,execution_validation_mode='DEEP_REST_REQUIRED'))

        self.assertEqual(view['execution_rest_result'],'FAIL');self.assertEqual(view['trade_reason'],PROFIT)

    def test_wrong_id_does_not_join_result(self):

        row=self.fixture();row['opportunity_id']='different'

        view=self.join(row,dict(status='FINAL_REST_PASSED_EXECUTION_DISABLED'))

        self.assertNotIn('validation_result',view)

