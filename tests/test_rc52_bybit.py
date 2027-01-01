import json,tempfile,time,unittest,sys

from pathlib import Path

from dataclasses import replace

from unittest.mock import patch

from test_bybit_bridge import fixture, INDEX, MARKETS

from test_paper_execution import rules_fixture

from test_persistent_bybit import BybitExecutionEngine, ROOT, api

import bybit_bridge as bridge

import ws_price_qty_sanity as core



class RC52BybitTests(unittest.TestCase):

    def fresh_payload(self):

        payload,books=fixture();now=int(time.time()*1000)

        payload.update(detected_at_ms=now,scanner_ws_depth_passed=True,gate2_update_ids={m.symbol:10 for m in MARKETS})

        for leg in payload['legs']:leg['book_received_at_ms']=now

        return payload,{s:replace(b,received_at=now/1000,exchange_event_at_ms=now,source_update_id=10) for s,b in books.items()}



    def engine(self,directory):

        p=Path(directory)/'config.json';p.write_text((ROOT/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

        with patch.object(api,'public_get',return_value={'list':list(rules_fixture().values())}):

            return BybitExecutionEngine(p,'executor-1')



    def test_fast_path_has_zero_rest_requests_and_no_fake_rest_legs(self):

        payload,_=self.fresh_payload();payload['execution_validation_mode']='WS_FAST_PATH'

        with tempfile.TemporaryDirectory() as tmp:

            engine=self.engine(tmp)

            with patch.object(api,'fetch_depth_observed',side_effect=AssertionError('No REST on fast path')):

                result=engine.process(payload,{})

        self.assertTrue(result['success'],result)

        self.assertEqual(result['rest_request_weight'],0)

        self.assertEqual(result['legs'],[])

        self.assertEqual(result['orders_submitted'],0)



    def test_fast_path_rejects_stale_and_missing_gate_evidence(self):

        payload,_=self.fresh_payload()

        for field,value in [('scanner_ws_depth_passed',False),('gate2_update_ids',{}),('detected_at_ms',0)]:

            result=bridge.validate_fast_path(dict(payload,**{field:value}),INDEX,bridge.POLICY)

            self.assertEqual(result['status'],'REJECTED')



    def test_rest_older_than_frozen_ws_retries_once_then_rejects(self):

        payload,books=self.fresh_payload()

        with tempfile.TemporaryDirectory() as tmp:

            engine=self.engine(tmp)

            with patch.object(api,'fetch_depth_observed',side_effect=lambda env,s,limit,timeout:(replace(books[s],source_update_id=9),200,{})) as fetch:

                result=engine.process(payload,{})

        self.assertFalse(result['success'])

        self.assertEqual(result['reason'],'REST_OLDER_THAN_WS')

        self.assertEqual(fetch.call_count,6)

        self.assertEqual(result['rest_request_weight'],6)



    def test_rest_equal_lineage_is_accepted(self):

        payload,books=self.fresh_payload()

        with tempfile.TemporaryDirectory() as tmp:

            engine=self.engine(tmp)

            with patch.object(api,'fetch_depth_observed',side_effect=lambda env,s,limit,timeout:(books[s],200,{})):

                result=engine.process(payload,{})

        self.assertTrue(result['success'],result)

        self.assertEqual(result['rest_request_weight'],3)



    def test_gate2_accepts_current_bybit_group_generations(self):

        _,books=self.fresh_payload();now=time.time()

        books={s:replace(b,exchange_sequence=42,connection_scope=f'bybit-group-{i}',connection_generation=i*1000000+1) for i,(s,b) in enumerate(books.items())}

        context=dict(state='READY',connection_generation=1,scope_generations={b.connection_scope:b.connection_generation for b in books.values()})

        self.assertTrue(core.gate2_source_readiness(MARKETS,books,context,now,1000,500)[0])

        context['scope_generations']['bybit-group-1']+=1

        self.assertEqual(core.gate2_source_readiness(MARKETS,books,context,now,1000,500)[1],'MIXED_WS_GENERATION')



if __name__=='__main__':unittest.main()

