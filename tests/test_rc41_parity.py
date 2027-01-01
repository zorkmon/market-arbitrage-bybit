import sys

import unittest

import tempfile

import json

import time

from unittest.mock import MagicMock

from dataclasses import replace

from pathlib import Path



ROOT = Path(__file__).resolve().parents[1]

for folder in ('bybit_ws_sanity_v0_2', 'arbitrage_dashboard_v0_1', 'bybit_execution_agent_v0_2'):

    sys.path.insert(0, str(ROOT / 'src' / folder))

from ws_price_qty_sanity import BookTicker, Market, gate1_source_readiness, sweep_blockers

from dashboard_data import scanner_state_checks, handoff_failure_category, is_execution_rest_record, apply_execution_outcomes

from dashboard import performance_rows

from business_engine import BybitExecutionEngine

from rules_cache import RulesCache

from test_paper_execution import rules_fixture

from validation_audit import performance_row





class RC41ParityTests(unittest.TestCase):

    def test_validation_timing_uses_real_transport_boundaries(self):

        record = dict(validation_result={'execution_agent_id':'executor-1','status':'REJECTED'},

            pipeline_timing={'scanner_final_decision_at_ms':100,'scanner_sent_at_ms':101,

                'executor_received_at_ms':103,'executor_ack_at_ms':104},

            rest_execution_gate={'rest_started_at_ms':109,'decision_at_ms':150})

        row=performance_row(record)

        self.assertEqual([row[k] for k in ('queue_ms','bridge_ms','startup_ms','setup_ms','total_gate_ms')], [1,2,1,6,50])



    def test_bybit_result_uses_full_rc41_performance_calculation(self):

        record = dict(opportunity_id='current', execution_agent_id='executor-2',

            validation_result={'status':'FINAL_REST_PASSED_EXECUTION_DISABLED'},

            executive_summary={'decision':'PASS','target_profit_percent':0.5},

            calculations={'ws_depth20_executable':{'profit_percent':0.8}},

            pipeline_timing={'transport':'persistent_websocket','scanner_final_decision_at_ms':100,

                'scanner_sent_at_ms':101,'executor_received_at_ms':103,'executor_ack_at_ms':104},

            rest_execution_gate={'rest_started_at_ms':109,'decision_at_ms':150,'rest_fetch_ms':40,

                'rest_rules_lookup_ms':0.02,'rest_local_calculation_ms':0.4,'profit_percent':0.6},

            trade_reason='Final REST passed; real orders blocked')

        row=performance_rows({'unsuccessful_or_incomplete':[record]})[0]

        self.assertEqual([row[k] for k in ('queue_ms','bridge_ms','startup_ms','setup_ms','total_gate_ms')], [1,2,1,6,50])

        self.assertEqual(row['profit_impact'], 'RETAINED ABOVE TARGET')

        self.assertEqual(row['execution_agent_id'],'executor-2')

        self.assertEqual(row['orders_ms'],'N/A')

        self.assertEqual(row['reached'],'EXECUTION-AGENT REST GATE')



    def test_background_refresh_and_peer_adoption_have_distinct_success_logs(self):

        with tempfile.TemporaryDirectory() as directory:

            path = Path(directory) / 'rules.json'

            cache = RulesCache(path, lambda: list(rules_fixture().values()))

            cache.ensure()

            peer = RulesCache(path, lambda: self.fail('peer should adopt shared snapshot'))

            engine = BybitExecutionEngine.__new__(BybitExecutionEngine)

            engine.cache, engine.logger = cache, MagicMock()

            engine.config, engine.agent_id = {'environment': 'live'}, 'executor-1'

            payload = json.loads(path.read_text())

            payload['fetched_at'] -= 4000

            path.write_text(json.dumps(payload))

            cache.snapshot = cache.decode(payload)

            self.assertTrue(engine.refresh_rules())

            self.assertIn('RULES CACHE REFRESH', engine.logger.info.call_args.args[0])

            self.assertIn('source=BACKGROUND', engine.logger.info.call_args.args[0])

            engine.logger.reset_mock()

            engine.cache, engine.agent_id = peer, 'executor-2'

            self.assertFalse(engine.refresh_rules())

            self.assertIn('RULES CACHE ADOPT', engine.logger.info.call_args.args[0])

            engine.logger.reset_mock()

            self.assertFalse(engine.refresh_rules())

            engine.logger.info.assert_not_called()



    def test_independent_bybit_groups_require_their_own_current_generation(self):

        triangle = tuple(Market(s, 'A', 'USDT') for s in ('A', 'B', 'C'))

        books = {s: BookTicker(1, 10, 1, 10, 100, connection_scope=f'bybit-group-{i}',

                              connection_generation=i * 1000000 + 2) for i, s in enumerate(('A', 'B', 'C'))}

        context = dict(state='READY', scope_generations={f'bybit-group-{i}': i * 1000000 + 2 for i in range(3)})

        self.assertTrue(gate1_source_readiness(triangle, books, context, 100, 3000, 1000)[0])

        books['B'] = replace(books['B'], connection_generation=1000001)

        self.assertEqual(gate1_source_readiness(triangle, books, context, 100, 3000, 1000)[1], 'INDICATIVE_REFRESH_REQUIRED:MIXED_WS_GENERATION')

        blockers = sweep_blockers({('A', 'B', 'C')}, set(), books, 100, 3, context, 1000)

        self.assertEqual(blockers[0]['wrong_generation_symbols'], ['B'])

        context['state'] = 'PARTIAL'

        self.assertTrue(gate1_source_readiness(triangle, books, context, 100, 3000, 1000)[0])



    def test_bursts_keep_newest_checkpoint_per_triangle_before_limiting(self):

        state = {'recent_checks': [dict(triangle='A>B>C', timestamp_utc=f'2026-10-08T00:00:{i:02d}Z',

            result='FAIL', projected_profit_percent=i) for i in range(40)] +

            [dict(triangle='D>E>F', timestamp_utc='2026-10-08T00:00:38Z', result='FAIL')]}

        rows = scanner_state_checks(state, 2)

        self.assertEqual(len(rows), 2)

        self.assertEqual({r['triangle'] for r in rows}, {'A>B>C', 'D>E>F'})

        self.assertIn('39', str(rows[0]))



    def test_handoff_failures_remain_visible_without_downstream_timing(self):

        for detail, category in [('EXECUTOR_BUSY', 'EXECUTOR_BUSY'), ('EXECUTOR_RATE_LIMITED', 'REST_WEIGHT_LIMIT'),

                                 ('ACK TIMEOUT', 'ACK_TIMEOUT'), ('CONNECTION unavailable', 'EXECUTOR_UNAVAILABLE')]:

            row = dict(opportunity_id='candidate', triangle='A>B>C', executor_error=detail,

                       handoff_status='SKIPPED', executive_summary={'decision': 'EXECUTOR_REST_PENDING'})

            self.assertEqual(handoff_failure_category(row), category)

            enriched = apply_execution_outcomes([row], {})[0]

            result = performance_rows({'unsuccessful_or_incomplete': [enriched]})[0]

            self.assertEqual(result['failure_category'], category)

            self.assertEqual(result['performance'], 'NOT REACHED')

            self.assertEqual(enriched['orders_submitted'], 0)



    def test_execution_rest_lifecycle_includes_validation_and_excludes_scanner_only(self):

        for stage in ('REST EXECUTION GATE', 'DRY RUN', 'EXECUTION'):

            self.assertTrue(is_execution_rest_record({'trade_stage': stage}))

        self.assertFalse(is_execution_rest_record({'trade_stage': 'HANDOFF'}))

        self.assertTrue(is_execution_rest_record({'rest_execution_gate': {'status': 'FAIL'}}))

