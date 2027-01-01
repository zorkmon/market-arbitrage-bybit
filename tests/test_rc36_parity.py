import copy

import json

import sys

import tempfile

import threading

import time

import unittest

from dataclasses import replace

from pathlib import Path

from unittest.mock import patch



from test_bybit_bridge import fixture, MARKETS

from test_paper_execution import rules_fixture

ROOT=Path(__file__).resolve().parents[1]

sys.path.insert(0,str(ROOT/'src/bybit_execution_agent_v0_2'))

sys.path.insert(0,str(ROOT/'src/arbitrage_dashboard_v0_1'))

import ws_price_qty_sanity as core

import bybit_public as api

from bybit_bridge import POLICY, recheck

from bybit_paper_execution import preflight

from rules_cache import RulesCache

from actual_results import attach_actual_results





class RC36ParityTests(unittest.TestCase):

    def test_canary_requires_dev_opt_in_and_expires(self):

        config=json.loads((ROOT/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

        config['dev_canary_until']=time.time()+120

        with patch.dict('os.environ',{'BYBIT_DEV_CANARY':'0'}):

            with self.assertRaises(ValueError):api.validate_config(config)

        with patch.dict('os.environ',{'BYBIT_DEV_CANARY':'1'}):

            config['dev_canary_until']=time.time()-1

            with self.assertRaises(ValueError):api.validate_config(config)



    def test_failed_rest_leg_retains_three_leg_snapshot_evidence(self):

        payload,books=fixture()

        books[MARKETS[1].symbol]=replace(books[MARKETS[1].symbol],bids=((2.,.001),))

        result=recheck(payload,{m.symbol:m for m in MARKETS},fetcher=books.__getitem__,now_ms=lambda:1000000)

        self.assertEqual(result['status'],'REST_RECHECK_REJECTED')

        self.assertEqual(len(result['book_snapshots']),3)

        self.assertEqual(len(result['legs']),3)

        self.assertEqual(result['legs'][2]['result'],'NOT_EVALUATED')

        self.assertIsNone(result['final_amount'])



    def test_stablecoin_integer_step_matches_top_and_depth(self):

        market=core.Market('FDUSDUSDT','FDUSD','USDT','1')

        ticker=core.BookTicker(.9991,1_000_000,.9992,1_000_000,time.time())

        depth=core.DepthBook(((.9991,1_000_000),),((.9992,1_000_000),),time.time())

        for leg in (core.conversion_leg(market,ticker,'USDT',1000,.1),

                    core.depth_conversion_leg(market,depth,'USDT',1000,.1,0,0)):

            self.assertEqual(leg.rounded_order_qty,1000)

            self.assertAlmostEqual(leg.input_dust,.8)

            self.assertAlmostEqual(leg.qty_out,999)



    def test_instrument_precision_retained(self):

        rows=list(rules_fixture().values())

        rows[0]['lotSizeFilter']['basePrecision']='0.01'

        self.assertEqual(api.normalize_instruments(rows)[0].quantity_step,'0.01')



    def test_buy_and_sell_round_before_fees(self):

        m=core.Market('AUSDT','A','USDT','0.1')

        b=core.BookTicker(3,100,4,100,time.time())

        buy=core.conversion_leg(m,b,'USDT',10.1,0.1,0)

        sell=core.conversion_leg(m,b,'A',2.59,0.1,0)

        self.assertAlmostEqual(buy.qty_out,2.5*.999)

        self.assertAlmostEqual(buy.input_dust,.1)

        self.assertAlmostEqual(sell.qty_out,2.5*3*.999)

        self.assertAlmostEqual(sell.input_dust,.09)



    def test_multilevel_rounding_keeps_actual_consumed_prices(self):

        m=core.Market('AUSDT','A','USDT','1')

        book=core.DepthBook(((9.,1.),(8.,10.)),((10.,1.),(11.,10.)),time.time())

        buy=core.depth_conversion_leg(m,book,'USDT',26.5,.1,20,0)

        sell=core.depth_conversion_leg(m,book,'A',2.5,.1,20,0)

        self.assertEqual(buy.rounded_order_qty,2)

        self.assertAlmostEqual(buy.consumed_input_qty,21)

        self.assertAlmostEqual(buy.input_dust,5.5)

        self.assertAlmostEqual(sell.qty_out,17*.999)

        self.assertAlmostEqual(sell.input_dust,.5)

        self.assertAlmostEqual(sum(x.quote_value for x in sell.fills),17)



    def test_identical_books_scanner_rest_preflight_match(self):

        payload,books=fixture()

        rules=rules_fixture()

        for r in rules.values():r['lotSizeFilter']['basePrecision']='0.01'

        markets=api.normalize_instruments(list(rules.values()))

        triangle=tuple(next(m for m in markets if m.symbol==x.symbol) for x in MARKETS)

        passed,profit,legs=core.evaluate_depth_triangle(triangle,books,'USDT',100,.5,.1,.325,5)

        self.assertTrue(passed)

        plan=preflight(payload,triangle,books,rules,POLICY)

        self.assertEqual(plan['status'],'PREFLIGHT_PASSED',plan)

        self.assertAlmostEqual(float(plan['projected_profit_percent']),profit,places=9)

        for leg,p in zip(legs,plan['order_plans']):

            self.assertAlmostEqual(leg.rounded_order_qty,float(p['quantity']),places=10)

            self.assertAlmostEqual(leg.input_dust,float(p['input_dust']),places=10)



    def test_reconciled_fills_override_projection_without_destroying_it(self):

        record=dict(trade_outcome='SUCCESSFUL TRADE',executive_summary=dict(starting_amount=100,final_amount=110),

            execution_events=[dict(event='LEG',leg=i,status='FILLED',output=dict(quantity=q,asset=a))

                for i,q,a in ((1,5,'A'),(2,3,'B'),(3,102,'USDT'))])

        row=attach_actual_results(record)

        self.assertEqual(row['actual_net_usdt'],'+2.00000000')

        self.assertEqual(row['actual_net_percent'],'+2.000000%')

        self.assertEqual(row['final_source'],'EXCHANGE_FILLS')

        self.assertEqual(row['executive_summary']['final_amount'],110)

        for status in ('PARTIAL','UNKNOWN','REJECTED'):

            altered=copy.deepcopy(record)

            altered['execution_events'][1]['status']=status

            self.assertNotEqual(attach_actual_results(altered).get('final_source'),'EXCHANGE_FILLS')



    def test_cache_failure_preserves_snapshot_and_expired_cache_is_usable(self):

        with tempfile.TemporaryDirectory() as tmp:

            path=Path(tmp)/'rules.json'

            cache=RulesCache(path,lambda:list(rules_fixture().values()))

            cache.ensure()

            old=cache.snapshot

            cache.fetcher=lambda: []

            with self.assertRaises(ValueError):cache.refresh(force=True)

            self.assertIs(cache.snapshot,old)

            data=json.loads(path.read_text());data['fetched_at']-=7200;path.write_text(json.dumps(data))

            restored=RulesCache(path,lambda: self.fail('hot-path refresh'))

            self.assertIsNotNone(restored.ensure())



    def test_refresh_does_not_block_readers_and_waits_for_idle_pool(self):

        with tempfile.TemporaryDirectory() as tmp:

            cache=RulesCache(Path(tmp)/'rules.json',lambda:list(rules_fixture().values()))

            cache.ensure()

            self.assertFalse(cache.refresh(allowed=lambda:False,force=True))

            entered,release=threading.Event(),threading.Event()

            def blocked_fetch():

                entered.set();release.wait(2)

                return list(rules_fixture().values())

            cache.fetcher=blocked_fetch

            old=cache.snapshot

            worker=threading.Thread(target=lambda:cache.refresh(force=True))

            worker.start()

            try:

                self.assertTrue(entered.wait(1))

                started=time.monotonic()

                self.assertIs(cache.ensure(),old)

                self.assertLess(time.monotonic()-started,.1)

            finally:release.set();worker.join(3)



    def test_invalid_delta_invalidates_both_public_caches(self):

        now=time.time();books={};depths={};cache={};stats=dict(messages=0,depth_messages=0,invalid_messages=0)

        p=dict(type='snapshot',topic='orderbook.1000.AUSDT',ts=int(now*1000),

               data=dict(s='AUSDT',u=10,seq=10,b=[['1','2']],a=[['2','3']]))

        api.consume_book(p,{'AUSDT'},books,depths,stats,1,cache)

        bad=copy.deepcopy(p);bad['type']='delta'

        with self.assertRaises(ValueError):api.consume_book(bad,{'AUSDT'},books,depths,stats,1,cache)

        self.assertFalse(books);self.assertFalse(depths);self.assertFalse(cache)



    def test_selected_renderer_keeps_binance_rc36_widgets(self):

        source=(ROOT/'src/arbitrage_dashboard_v0_1/dashboard.py').read_text(encoding='utf-8')

        for text in ('Pre-execution projected final','Post-execution actual final',

                     'Actual exchange execution (filled orders)','Rounded order qty','Input dust',

                     'Execution REST %','Actual net USDT','Actual net %'):

            self.assertIn(text,source)

