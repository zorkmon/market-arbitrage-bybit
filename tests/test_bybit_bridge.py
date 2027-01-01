import copy

import json

import sys

import tempfile

import unittest

from pathlib import Path

from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/bybit_ws_sanity_v0_2'))

import bybit_bridge as bridge

import bybit_public as api

import ws_price_qty_sanity as core



NOW = 1000000

MARKETS = (core.Market('AAAUSDT','AAA','USDT'),core.Market('AAABBB','AAA','BBB'),core.Market('BBBUSDT','BBB','USDT'))

INDEX = {m.symbol:m for m in MARKETS}



def fixture():

    books = {m.symbol:core.DepthBook(((bid,100000.),),((ask,100000.),),NOW/1000, exchange_event_at_ms=NOW) for m,bid,ask in zip(MARKETS,(9.99,2.,5.2),(10.,2.01,5.21))}

    config = dict(exchange='bybit',base_currency='USDT',trade_amount=100.,min_profit_percent=.5,fee_percent=.1)

    passed,profit,legs = core.evaluate_depth_triangle(MARKETS,books,'USDT',100.,.5,.1,.325,5.)

    assert passed

    payload = core.build_opportunity_payload(MARKETS,legs,config,'live',profit,{m.symbol:NOW for m in MARKETS},'fixture-only')

    payload.pop('gate2_update_ids', None)

    payload['execution_validation_mode'] = 'DEEP_REST_REQUIRED'

    payload['detected_at_ms'] = NOW

    return payload,books



class BridgeTests(unittest.TestCase):

    def setUp(self):

        self.payload,self.books = fixture()

    def check(self,payload=None,books=None):

        return bridge.recheck(payload or self.payload,INDEX,fetcher=(books or self.books).__getitem__,now_ms=lambda:NOW)

    def test_actual_scanner_payload_passes_without_executor(self):

        with patch('subprocess.run',side_effect=AssertionError('executor forbidden')):

            result = self.check()

        self.assertEqual(result['status'],'FINAL_REST_PASSED_EXECUTION_DISABLED')

        self.assertEqual(result['orders_submitted'],0)

        self.assertFalse(result['executor_invoked'])

        self.assertAlmostEqual(result['final_amount'],100/10*2*5.2*.999**3)

    def test_expiry_future_wrong_exchange_fee_and_size(self):

        for key,value in [('detected_at_ms',NOW-5001),('detected_at_ms',NOW+1),('exchange','binance'),('fee_percent',.05),('trade_amount',1001),('trade_amount',float('nan')),('base_currency','EUR')]:

            p=copy.deepcopy(self.payload);p[key]=value

            with patch.object(api,'fetch_depth',side_effect=AssertionError('must reject before REST')):

                self.assertEqual(self.check(p)['status'],'REJECTED')

    def test_broken_chain_fiat_and_side(self):

        for key,value in [('symbol','USDEUR'),('side','SELL'),('asset_in','BBB')]:

            p=copy.deepcopy(self.payload);p['legs'][0][key]=value

            self.assertEqual(self.check(p)['status'],'REJECTED')

    def test_stale_and_skewed_handoff(self):

        for age in (3001,1100):

            p=copy.deepcopy(self.payload);p['legs'][0]['book_received_at_ms']=NOW-age

            self.assertEqual(self.check(p)['status'],'REJECTED')

    def test_stale_exchange_timestamp_rejected_despite_recent_receipt(self):

        from dataclasses import replace

        self.books['AAAUSDT']=replace(self.books['AAAUSDT'],exchange_event_at_ms=NOW-4000)

        self.assertEqual(self.check()['reason'],'STALE_OR_FUTURE_REST_EXCHANGE_BOOK')

    def test_price_move_and_insufficient_depth_reject(self):

        from dataclasses import replace

        for bid,qty in ((4.9,100000.),(5.2,.001)):

            books=dict(self.books);books['BBBUSDT']=replace(books['BBBUSDT'],bids=((bid,qty),))

            self.assertEqual(self.check(books=books)['status'],'REST_RECHECK_REJECTED')

    def test_network_failure_cannot_pass(self):

        def fail(symbol): raise TimeoutError('fixture timeout')

        result=bridge.recheck(self.payload,INDEX,fetcher=fail,now_ms=lambda:NOW)

        self.assertEqual(result['status'],'REST_NETWORK_ERROR')

        self.assertEqual(result['orders_submitted'],0)

    def test_disabled_flags_cannot_be_overridden(self):

        for key,value in [('execute',True),('dry_run',False),('scanner_only',False)]:

            with self.assertRaises(ValueError):

                bridge.recheck(self.payload,INDEX,dict(bridge.POLICY,**{key:value}))

    def test_atomic_claim_archive_and_restart_dedup(self):

        with tempfile.TemporaryDirectory() as tmp:

            root=Path(tmp);(root/'inbox').mkdir();path=root/'inbox/test.json'

            path.write_text(json.dumps(self.payload))

            result=bridge.process_one(path,root,INDEX,fetcher=self.books.__getitem__,now_ms=lambda:NOW)

            self.assertEqual(result['status'],'FINAL_REST_PASSED_EXECUTION_DISABLED')

            self.assertFalse(path.exists())

            self.assertEqual(len(list((root/'archive').iterdir())),1)

            path.write_text(json.dumps(self.payload))

            def fail(symbol): raise AssertionError('duplicate must not fetch')

            self.assertEqual(bridge.process_one(path,root,INDEX,fetcher=fail,now_ms=lambda:NOW)['status'],'DUPLICATE')

    def test_malformed_and_outside_inbox(self):

        with tempfile.TemporaryDirectory() as tmp:

            root=Path(tmp);(root/'inbox').mkdir();path=root/'inbox/bad.json';path.write_text('{bad')

            self.assertEqual(bridge.process_one(path,root,INDEX)['status'],'MALFORMED')

            with self.assertRaises(ValueError):bridge.process_one(root/'wrong.json',root,INDEX)

    def test_separate_socket_generations_compatible_same_socket_mixed_rejected(self):

        from dataclasses import replace

        books={m.symbol:replace(self.books[m.symbol],connection_scope=str(i),connection_generation=i+1) for i,m in enumerate(MARKETS)}

        self.assertTrue(core.validate_handoff_freshness(MARKETS,books,NOW,3000,1000)[0])

        books['AAABBB']=replace(books['AAABBB'],connection_scope='0')

        self.assertEqual(core.validate_handoff_freshness(MARKETS,books,NOW,3000,1000)[1],'MIXED_WS_GENERATION')

    def test_quiet_refresh_is_bounded_and_cooldown_limited(self):

        self.assertEqual(api.quiet_symbols(list(INDEX),self.books,{},NOW/1000+16),list(INDEX))

        self.assertEqual(api.quiet_symbols(list(INDEX),self.books,{s:NOW/1000+15 for s in INDEX},NOW/1000+16),[])



if __name__=='__main__':unittest.main()

