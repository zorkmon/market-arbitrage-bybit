import json

from dataclasses import replace

from pathlib import Path

import sys

import tempfile

import time

import unittest

import asyncio

import threading

import websockets

from unittest.mock import patch

from test_bybit_bridge import fixture

from test_paper_execution import rules_fixture



ROOT=Path(__file__).resolve().parents[1]

sys.path.insert(0,str(ROOT/'src/bybit_execution_agent_v0_2'))

from business_engine import BybitExecutionEngine

from service import ExecutionAgentService

from execution_transport import ExecutionClientPool, PersistentExecutionClient

import bybit_public as api



class PersistentBybitTests(unittest.TestCase):

    def test_two_real_websocket_agents_validate_and_reconcile_ids(self):

        self.check_agent_routing()



    def test_55_minute_refresh_does_not_block_round_robin(self):

        self.check_agent_routing(3301)



    def test_expired_cache_and_failed_refresh_do_not_block_round_robin(self):

        self.check_agent_routing(7201)



    def check_agent_routing(self, cache_age=None):

        async def scenario():

            payload,books=fixture()

            config=json.loads((ROOT/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

            with tempfile.TemporaryDirectory() as tmp:

                directory=Path(tmp); path=directory/'config.json';path.write_text(json.dumps(config))

                with patch.object(api,'public_get',return_value={'list':list(rules_fixture().values())}):

                    engines=[BybitExecutionEngine(path,f'executor-{i}') for i in (1,2)]

                release, entered = threading.Event(), threading.Event()

                refresh_worker = None

                if cache_age is not None:

                    disk = json.loads(engines[0].cache.path.read_text())

                    disk['fetched_at'] = time.time()-cache_age

                    engines[0].cache.path.write_text(json.dumps(disk))

                    for engine in engines:

                        engine.cache.snapshot = (*engine.cache.snapshot[:2], disk['fetched_at'])

                    def stalled_refresh():

                        entered.set()

                        release.wait(8)

                        raise ValueError('controlled refresh failure')

                    engines[0].cache.fetcher = stalled_refresh

                    def background_refresh():

                        try:

                            engines[0].refresh_rules()

                        except ValueError:

                            pass

                    refresh_worker = threading.Thread(target=background_refresh)

                    refresh_worker.start()

                    self.assertTrue(entered.wait(1))

                    engines[1].cache.fetcher = lambda: self.fail('peer must not duplicate refresh')

                    self.assertFalse(engines[1].refresh_rules())

                services=[ExecutionAgentService(environment='live',agent_id=e.agent_id,processor=e.process,

                    journal_path=directory/(e.agent_id+'.ids'),audit_dir=directory/e.agent_id,

                    state_path=directory/(e.agent_id+'.json'),heartbeat_log_interval_seconds=300) for e in engines]

                servers=[await websockets.serve(s.handler,'127.0.0.1',0,ping_interval=None) for s in services]

                clients=[PersistentExecutionClient(f'ws://127.0.0.1:{s.sockets[0].getsockname()[1]}','live','test-scanner') for s in servers]

                pool=ExecutionClientPool(clients,directory/'routes.jsonl',rest_weight_limit_per_minute=60,rest_weight_per_opportunity=3)

                def fetch(env,symbol,limit,timeout):

                    return replace(books[symbol],received_at=time.time(),source_update_id=42,exchange_event_at_ms=int(time.time()*1000)),200,{}

                try:

                    await pool.start()

                    self.assertTrue(all(await asyncio.gather(*(c.ready.wait() for c in clients))))

                    with patch.object(api,'fetch_depth_observed',side_effect=fetch), patch('bybit_paper_execution.simulate',side_effect=AssertionError('simulation prohibited')):

                        for i in range(1,7):

                            if i == 4 and refresh_worker is not None:

                                release.set()

                                refresh_worker.join(1)

                            item=dict(payload,opportunity_id=f'bybit-two-agent-{i}',detected_at_ms=int(time.time()*1000))

                            submitted=await pool.submit(item)

                            self.assertEqual(submitted.ack['agent_id'],f'executor-{1+(i-1)%2}')

                            result=await asyncio.wait_for(submitted.result,3)

                            self.assertEqual(result['status'],'PASS',result)

                            self.assertEqual(result['outcome']['orders_submitted'],0)

                    routes=[json.loads(line) for line in (directory/'routes.jsonl').read_text().splitlines()]

                    self.assertEqual(len(routes),6)

                    for service in services:

                        self.assertEqual(service.accepted,3)

                        self.assertEqual(service.completed,3)

                finally:

                    release.set()

                    if refresh_worker is not None:

                        refresh_worker.join(1)

                    await pool.close()

                    for server in servers:server.close()

                    await asyncio.gather(*(s.wait_closed() for s in servers))

        asyncio.run(asyncio.wait_for(scenario(),10))



    def test_two_agents_and_orders_blocked_guards(self):

        config=json.loads((ROOT/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

        api.validate_config(config)

        for changes in ({'execute':True},{'execution_agent_ws_urls':config['execution_agent_ws_urls']+['ws://127.0.0.1:8867']},{'paper_bridge_enabled':True}):

            with self.assertRaises(ValueError):api.validate_config(dict(config,**changes))



    def test_old_ws_evidence_uses_fresh_rest_and_never_simulates(self):

        self.check(False)



    def test_stale_final_rest_is_rejected(self):

        self.check(True)



    def check(self,stale):

        payload,books=fixture()

        now=int(time.time()*1000)

        payload['detected_at_ms']=now

        for leg in payload['legs']:leg['book_received_at_ms']=now-10000

        books={s:replace(b,received_at=time.time(),source_update_id=42,exchange_event_at_ms=now-(10000 if stale else 0)) for s,b in books.items()}

        config=json.loads((ROOT/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

        with tempfile.TemporaryDirectory() as tmp:

            path=Path(tmp)/'config.json';path.write_text(json.dumps(config))

            with patch.object(api,'public_get',return_value={'list':list(rules_fixture().values())}):

                engine=BybitExecutionEngine(path,'executor-1')

            with patch.object(api,'fetch_depth_observed',side_effect=lambda env,symbol,limit,timeout:(books[symbol],200,{})) as fetch, patch('bybit_paper_execution.simulate',side_effect=AssertionError('simulation prohibited')):

                result=engine.process(payload,{})

            self.assertEqual(result['orders_submitted'],0)

            self.assertNotIn('paper_execution',result)

            self.assertEqual(fetch.call_count,3)

            self.assertEqual(result['success'],not stale,result)

            if not stale:self.assertEqual(result['preflight']['status'],'PREFLIGHT_PASSED')

