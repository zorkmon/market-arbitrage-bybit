import asyncio

import json

import logging

import sys

import time

import types

import unittest

from pathlib import Path

from unittest.mock import patch

sys.path[:0] = [str(Path(__file__).resolve().parents[1]/'src'/p) for p in

               ('bybit_ws_sanity_v0_2', 'arbitrage_dashboard_v0_1')]

from bybit_book_maintenance import BookMaintenance

from ws_price_qty_sanity import BookTicker, DepthBook, websocket_order_book_health

from dashboard_data import gate3_order_book_health

import bybit_public





def complete_recovery(manager,symbol,now):

    manager.controls.clear()

    manager.control_sent(('test',symbol),[symbol],'depth','subscribe',7,now-.1)

    manager.control_ack(('test',symbol),True,now-.05)

    manager.snapshot_received(symbol,now,7)





class NativeMaintenanceTests(unittest.IsolatedAsyncioTestCase):

    def manager(self, stale=1, count=10):

        symbols = [str(i) for i in range(count)]

        books = {s: BookTicker(1, 1, 2, 1, 70 if int(s)<stale else 99) for s in symbols}

        depths = {s: DepthBook(((1, 1),), ((2, 1),), b.received_at) for s,b in books.items()}

        return BookMaintenance(symbols, {}, books, depths, logging.getLogger('test'), started=0)



    def test_individual_recovery_keeps_other_books_and_waits_for_snapshot(self):

        m=self.manager(4);m.poll(20,100)

        self.assertEqual(m.state['depth20_recovery_mode'],'INDIVIDUAL')

        self.assertEqual(len(m.books),10) # retained only for indicative Gate 1

        self.assertEqual(len(m.depths),6)

        self.assertEqual(m.take(['0','1']),['0','1'])

        self.assertEqual(len(m.pending),4) # subscription send is not completion

        for s in ['0','1','2','3']:complete_recovery(m,s,21)

        self.assertEqual(m.state['last_depth20_recovery_result'],'SUCCESS')



    def test_bulk_boundary_and_all_books_invalidated(self):

        m=self.manager(5);m.poll(20,100)

        self.assertEqual(m.state['depth20_recovery_mode'],'BULK')

        self.assertEqual(len(m.pending),10)

        self.assertFalse(m.depths)

        self.assertEqual(len(m.books),10)



    def test_hourly_inclusive_ten_percent_and_no_early_trigger(self):

        m=self.manager();m.next_check=4000;m.poll(3599,100)

        self.assertFalse(m.pending)

        m.poll(3600,100)

        self.assertEqual(m.state['depth20_recovery_mode'],'HOURLY_BULK')

        self.assertEqual(m.state['last_preventive_depth20_stale_percent'],10)



    def test_timeout_does_not_claim_success_and_retry_remains_available(self):

        m=self.manager();m.poll(20,100);m.next_check=1000

        m.take(['0']);m.control_sent('r',['0'],'depth','subscribe',1,20);m.poll(26,100)

        self.assertEqual(m.state['last_depth20_recovery_result'],'TIMEOUT_BACKOFF')

        m.next_check=27;m.poll(27,100)

        self.assertFalse(m.pending)

        m.poll(87,100);self.assertTrue(m.pending)



    def test_pending_recovery_does_not_duplicate_commands(self):

        m=self.manager();m.poll(20,100);self.assertEqual(m.take(['0']),['0'])

        m.poll(40,100);self.assertEqual(m.take(['0']),[])



    def test_health_uses_each_bybit_connection_scope(self):

        books={'A':BookTicker(1,1,2,1,99.9,connection_generation=1000001,connection_scope='bybit-group-1')}

        context=dict(state='READY',connection_generation=7,scope_generations={'bybit-group-1':1000001})

        health=websocket_order_book_health(['A'],books,books,100,context,3000,1000,20,.4)

        self.assertEqual(health['depth20']['healthy_books'],1)

        context['scope_generations']['bybit-group-1']=1000002

        health=websocket_order_book_health(['A'],books,books,100,context,3000,1000,20,.4)

        self.assertEqual(health['depth20']['healthy_books'],0)



    def test_fast_path_never_claims_rest_running(self):

        h=gate3_order_book_health([],{'agent':{'state':dict(busy=True,in_flight_validation_mode='WS_FAST_PATH')}})

        self.assertEqual(h['state'],'IDLE')



    async def test_native_recovery_uses_bybit_topics_and_only_validated_snapshot_completes(self):

        m=self.manager(1,1);m.poll(20,100)

        stop=asyncio.Event();sent=[];queue=asyncio.Queue();stats=dict(messages=0,depth_messages=0,invalid_messages=0,connections=0,reconnects=0)

        snapshot=dict(type='snapshot',topic='orderbook.1000.0',ts=int(time.time()*1000),

                      data=dict(s='0',u=2,seq=2,b=[['1','1']],a=[['2','1']]))

        class Socket:

            async def send(self,message):

                msg=json.loads(message);sent.append(msg)

                if msg['op'] in ('subscribe','unsubscribe'):

                    await queue.put(dict(op=msg['op'],success=True,req_id=msg['req_id']))

                    if msg['req_id'].startswith('refresh'):

                        await queue.put({**snapshot,'type':'delta'})

                        await queue.put(snapshot)

            async def recv(self):

                item=await queue.get()

                if item.get('type')=='snapshot':stop.set()

                return json.dumps(item)

        class Connection:

            async def __aenter__(self):return Socket()

            async def __aexit__(self,*args):pass

        with patch.dict(sys.modules,{'websockets':types.SimpleNamespace(connect=lambda *a,**kw:Connection())}):

            await asyncio.wait_for(bybit_public.stream_snapshots(['0'],m.books,m.depths,stop,stats,

                logging.getLogger('native-test'),.01,{},m),5)

        self.assertEqual([r['args'] for r in sent if r['op']=='unsubscribe'],[['orderbook.1000.0']])

        self.assertEqual(stats['depth_messages'],1)

        self.assertEqual(m.state['last_depth20_recovery_result'],'SUCCESS')

        self.assertEqual(stats['invalid_messages'],0)

