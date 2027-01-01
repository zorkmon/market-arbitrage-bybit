import json,sys,unittest

from pathlib import Path

R=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(R/'src/arbitrage_dashboard_v0_1'),str(R/'src/bybit_ws_sanity_v0_2')]

from dashboard import rest_leg_display_flows,format_profit_percent

from validation_audit import canonical_rest_leg

from ws_price_qty_sanity import gate2_summary_failure_fields,DEEP_REST_REQUIRED



class RC78ReportingTests(unittest.TestCase):

    def test_production_rejected_output_does_not_become_skipped_leg_input(self):

        record=json.loads((R/'tests/fixtures/rc78_zro_rest_rejection.json').read_text())

        legs=[canonical_rest_leg(x) for x in record['outcome']['legs']]

        flows=rest_leg_display_flows(legs,1000)

        self.assertEqual(flows[0]['input'],1000)

        self.assertAlmostEqual(flows[1]['input'],200)

        self.assertAlmostEqual(flows[1]['output'],30)

        self.assertEqual(flows[2],dict(input=None,output=None,required=None))

    def test_successful_flow_still_propagates_and_preserves_explicit_rounding(self):

        flows=rest_leg_display_flows([

            dict(result='PASS',output_after_fee=50),

            dict(result='PASS',input=dict(quantity=49.99),required_input_qty=None,output_after_fee=90),

            dict(result='PASS',output_after_fee=1005)],1000)

        self.assertEqual([x['input'] for x in flows],[1000,49.99,90])

        self.assertEqual(flows[1]['required'],49.99)

        self.assertEqual(flows[-1]['output'],1005)

    def test_missing_profit_is_na_not_none_or_a_percentage(self):

        for missing in (None,'N/A','',float('nan'),float('inf')):

            self.assertEqual(format_profit_percent(missing),'N/A')

        self.assertEqual(format_profit_percent(0),'+0.000000%')

        self.assertEqual(format_profit_percent(-.3),'-0.300000%')

    def test_bybit_depth1000_timeout_is_logged_as_source_failure(self):

        reason='GATE2_REFRESH_TIMEOUT:MISSING_DEPTH1000:ZROUSDT'

        self.assertEqual(gate2_summary_failure_fields((),DEEP_REST_REQUIRED,reason),('GATE_2_SOURCE_INTEGRITY',reason))

    def test_minimum_net_profit_failure_is_not_erased_by_rest_routing(self):

        self.assertEqual(gate2_summary_failure_fields((),DEEP_REST_REQUIRED,'MIN_NET_PROFIT_NOT_MET'),('FINAL_PROFIT_CHECK','MIN_NET_PROFIT_NOT_MET'))

