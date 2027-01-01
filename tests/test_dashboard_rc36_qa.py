import sys

import unittest

from pathlib import Path



sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'src/arbitrage_dashboard_v0_1'))

from dashboard import measured_durations, performance_health

from dashboard_data import market_data_divergence_rows, tail_text_with_rotations

from validation_audit import canonical_rest_leg





class DashboardRC36QA(unittest.TestCase):

    def test_direct_executor_candidate_is_counted_in_health(self):

        result=performance_health({'unsuccessful_or_incomplete':[dict(opportunity_id='test',

            executive_summary={'decision':'EXECUTOR_REST_PENDING'},pipeline_timing={'rest_started_at_ms':1})]})

        self.assertEqual((result['qualified'],result['timed'],result['missing']),(1,1,0))



    def test_comparison_uses_executor_book_not_scanner_rescue(self):

        row=dict(top_of_book={'legs':[{'leg':1,'symbol':'AUSDT','price':2}]},

                 websocket={'legs':[{'leg':1,'best_price':2,'result':'PASS'}]},

                 rest={'legs':[{'leg':1,'best_price':10}]},

                 rest_execution_gate={'legs':[{'leg':1,'best_price':3,'output_after_fee':5,

                     'quantity_coverage_percent':105,'result':'PASS'}]})

        comparison=market_data_divergence_rows(row)[0]

        self.assertEqual(comparison['rest_price'],3)

        self.assertEqual(comparison['rest_output_after_fee'],5)

        self.assertEqual(comparison['rest_qty_coverage_percent'],105)



    def test_rotated_agent_logs_remain_visible(self):

        import tempfile

        with tempfile.TemporaryDirectory() as tmp:

            path=Path(tmp)/'executor.log'

            path.write_text('current evidence')

            path.with_suffix('.log.1').write_text('older evidence')

            rendered=tail_text_with_rotations(path)

            self.assertIn('current evidence',rendered)

            self.assertIn('older evidence',rendered)



    def test_missing_timing_never_crashes_profit_comparison(self):

        self.assertEqual(measured_durations({'missing':'N/A','none':None,'negative':-1,

            'nan':float('nan'),'inf':float('inf'),'zero':0,'network':'123.4'}),

            {'zero':0.0,'network':123.4})



    def test_execution_rest_widget_adapter_preserves_rounding_and_flow(self):

        leg = dict(asset_out='BTC',net_output={'quantity':1.25},result='PASS',

            required_input_qty=100,buffered_required_input_qty=105,available_input_qty=110,

            rounded_order_qty=1.3,input_dust=.05)

        row=canonical_rest_leg(leg)

        self.assertEqual(row['output_after_fee'],1.25)

        self.assertEqual(row['output_asset'],'BTC')

        self.assertEqual(row['rounded_order_qty'],1.3)

        self.assertEqual(row['input_dust'],.05)

        self.assertAlmostEqual(row['quantity_coverage_percent'],110)

        self.assertEqual(row['reason'],'PASS')

