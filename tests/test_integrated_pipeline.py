import asyncio

import json

import socket

import tempfile

import time

import unittest

from dataclasses import replace

from pathlib import Path

from types import SimpleNamespace

from unittest.mock import patch

from test_bybit_bridge import fixture, MARKETS

from test_paper_execution import rules_fixture

import bybit_public as api

import ws_price_qty_sanity as core

from bybit_paper_bridge import process_confirmed



class IntegratedPipelineTests(unittest.TestCase):

    def test_real_scanner_ranked_rest_gate_to_paper_uses_only_three_calls(self):

        config=json.loads((Path(__file__).resolve().parents[1]/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

        config.update(paper_bridge_enabled=True,rest_execution_confirmation_required=True,

            execution_transport_mode='file',scanner_rest_rescue_mode='scanner_rest',

            test_duration_seconds=1.2,scanner_state_interval_seconds=.1,trade_amount=100,

            rest_depth_fallback_local_weight_per_minute=3)

        _,fixture_books=fixture()

        calls,results=[],[]

        def fresh():

            now=time.time()

            return {s:replace(b,received_at=now,exchange_event_at_ms=int(now*1000),source_update_id=1,connection_generation=1) for s,b in fixture_books.items()}

        async def discover():return list(MARKETS)

        async def stream(symbols,books,depths,stop,stats,logger,reconnect_delay,context,maintenance=None):

            context.update(state='READY', connection_generation=1)

            while not stop.is_set():

                for s,b in fresh().items():

                    depths[s]=b

                    books[s]=core.BookTicker(*b.bids[0],*b.asks[0],b.received_at,connection_generation=1)

                stats['messages']+=3;stats['depth_messages']+=3

                await asyncio.sleep(.03)

        def fetch(environment,symbol,limit,timeout=15):

            calls.append((symbol,limit));return fresh()[symbol],200,{}

        def handoff(payload,config,books,directory,monitor):

            before=monitor.snapshot()['permitted']

            result=process_confirmed(payload,config,books,rules_fixture(),directory)

            self.assertEqual(monitor.snapshot()['permitted'],before)

            results.append(result);return result

        provider=SimpleNamespace(validate_config=api.validate_config,valid_depths=api.valid_depths,

            discover_markets=discover,stream_snapshots=stream,fetch_depth_observed=fetch,

            PublicRequestMonitor=api.PublicRequestMonitor,software_version='OFFLINE_TEST',

            depth_description='OFFLINE_TEST',process_paper_handoff=handoff,paper_bridge_status=lambda:{'mode':'INTEGRATED_DRY_RUN'})

        with tempfile.TemporaryDirectory() as tmp, patch('urllib.request.urlopen',side_effect=AssertionError('network forbidden')), patch('websockets.connect',side_effect=AssertionError('network forbidden')):

            path=Path(tmp)/'config.json';path.write_text(json.dumps(config))

            try:

                self.assertEqual(asyncio.run(core.run(path,market_data=provider)),0)

            finally:

                import logging

                logging.shutdown()

            self.assertEqual(len(calls),3)

            self.assertEqual(len(results),1)

            self.assertEqual(results[0]['status'],'FINAL_REST_PASSED_EXECUTION_DISABLED')

            self.assertNotIn('paper_execution',results[0])

            import hashlib

            result_path=path.parent/'paper_bridge/results'/(hashlib.sha256(results[0]['opportunity_id'].encode()).hexdigest()+'.json')

            saved=json.loads(result_path.read_text())

            self.assertGreaterEqual(saved['pipeline_timing']['validation_duration_ms'],0)

            self.assertIsNotNone(saved['pipeline_timing']['scanner_stage_timing']['rest_fallback_total_ms'])

            self.assertEqual(saved['preflight']['status'],'PREFLIGHT_PASSED')

            self.assertEqual(results[0]['additional_rest_calls'],0)

            state=json.loads((path.parent/'state/scanner_state.json').read_text())

            self.assertEqual(state['orders_submitted'],0)



if __name__=='__main__':unittest.main()

