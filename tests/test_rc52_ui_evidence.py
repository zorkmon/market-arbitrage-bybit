import sys,unittest

from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/arbitrage_dashboard_v0_1'))

from dashboard import market_data_lineage_rows,gate2_gate3_comparison_rows,performance_rows

from dashboard_data import scanner_state_checks



class EvidenceTests(unittest.TestCase):

    def test_fast_path_never_fabricates_rest_timing_or_projection(self):

        record=dict(opportunity_id='fast',executive_summary={'decision':'EXECUTOR_FAST_PATH_PENDING'},

            rest_execution_gate=dict(validation_mode='WS_FAST_PATH',profit_percent=.6,rest_fetch_ms=0,decision_at_ms=110),

            pipeline_timing=dict(transport='persistent_websocket',executor_received_at_ms=100,validation_started_at_ms=101))

        row=performance_rows({'unsuccessful_or_incomplete':[record]})[0]

        self.assertEqual(row['setup_ms'],'N/A')

        self.assertEqual(row['depth_ms'],'N/A')

        self.assertEqual(row['profit_transition'],'N/A')

        self.assertIn('REST NOT REQUIRED',row['profit_impact'])



    def test_native_bybit_ids_and_times_survive_both_widgets(self):

        record=dict(source_snapshots=[dict(source='WS_DEPTH20',symbol='BTCUSDT',leg=1,

            source_update_id=42,local_received_at_utc='2026-10-11T00:00:00.000Z')],

            rest_execution_gate=dict(book_snapshots=[dict(symbol='BTCUSDT',leg=1,

                source_update_id=43,request_started_at_ms=1791676800100,

                received_at_utc='2026-10-11T00:00:00.200Z')],

                progressive_attempts=[dict(lineage=[dict(symbol='BTCUSDT',gate2_update_id=42,result='PASS')])]))

        lineage=market_data_lineage_rows(record)

        self.assertEqual([x['update_id'] for x in lineage],[42,43])

        self.assertEqual(lineage[0]['source'],'WS_DEPTH1000')

        comparison=gate2_gate3_comparison_rows(record)[0]

        self.assertEqual(comparison['update_id_delta'],1)

        self.assertEqual(comparison['snapshot_delta_ms'],200)

        self.assertNotEqual(comparison['gate3_requested'],'N/A')



    def test_uninvoked_rest_is_not_a_failed_check(self):

        # Use the same state list consumed by the recent-evaluations widget.

        state={'recent_checks':[dict(triangle='BTCUSDT>ETHBTC>ETHUSDT',timestamp_utc='2026-10-11',

            websocket_result='REJECT · SKEWED_DEPTH1000',rest_result='NOT_APPLICABLE',

            result='DROP_SOURCE_UNHEALTHY',trade_amount=1000)]}

        rows=scanner_state_checks(state)

        self.assertEqual(len(rows),1)

        self.assertEqual(rows[0]['rest_result'],'NOT CALLED')

        self.assertEqual(rows[0]['websocket_reason'],'SKEWED DEPTH1000')

