"""RC83 native recovery acceptance, including the cooldown/shard correction."""

import asyncio,json,logging,sys,time,unittest

from dataclasses import replace

from pathlib import Path

from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/'src/bybit_ws_sanity_v0_2'),str(ROOT/'src/arbitrage_dashboard_v0_1')]

import ws_price_qty_sanity as core

import bybit_public as api

from bybit_book_maintenance import BookMaintenance as NativeMaintenance

class BookMaintenance(NativeMaintenance):

    def request_invalid_many_for_test(self,symbols,now):

        return tuple(s for s in sorted(symbols) if self.request_invalid(s,'depth',now))



import dashboard



class RC83RecoveryTests(unittest.TestCase):

    def manager(self,count=10,stale=1,**config):

        symbols=[f'S{i:03}' for i in range(count)]

        books={s:core.BookTicker(1,10,2,10,70 if i<stale else 99.9) for i,s in enumerate(symbols)}

        depths={s:core.DepthBook(((1,10),),((2,10),),b.received_at) for s,b in books.items()}

        return BookMaintenance(symbols,config,books,depths,logging.getLogger('rc83'),started=0)



    def sent(self,m,symbols,now=20,generation=7,source='depth'):

        for op in ('unsubscribe','subscribe'):m.control_sent(op,symbols,source,op,generation,now)



    def ack(self,m,now=21):

        m.control_ack('unsubscribe',True,now);m.control_ack('subscribe',True,now)



    def test_depth_shard_recovery_cannot_bypass_symbol_backoff(self):

        m=self.manager(12,3,depth20_subscription_shard_size=5)

        m.next_allowed={s:80 for s in m.symbols[:3]};m.attempts={m.symbols[1]:2}

        m.poll(20,100);self.assertFalse(m.pending)

        m.next_allowed[m.symbols[1]]=40;m.poll(40,100)

        self.assertEqual(m.state['depth20_recovery_mode'],'INDIVIDUAL')

        self.assertEqual(m.pending,{m.symbols[1]})

        self.assertEqual(m.take(m.symbols),[m.symbols[1]]);self.assertEqual(m.take(m.symbols),[])

        self.assertEqual(m.next_allowed[m.symbols[0]],80)

        self.assertNotIn(m.symbols[6],m.pending)



    def test_exact_global_boundary_and_missing_books(self):

        for affected,mode in [(0,'NONE'),(4,'INDIVIDUAL'),(5,'BULK')]:

            m=self.manager(10,affected);m.poll(20,100)

            self.assertEqual(m.state['depth20_recovery_mode'],mode)

        m=self.manager(10,0);m.depths.pop(m.symbols[0]);m.poll(20,100)

        self.assertEqual(m.pending,{m.symbols[0]})





    def test_ack_alone_and_old_generation_never_complete(self):

        m=self.manager();m.poll(20,100);s=m.take(m.symbols);self.sent(m,s)

        self.assertFalse(m.snapshot_received(s[0],20.5,7))

        self.ack(m);self.assertNotIn(s[0],m.depths)

        self.assertFalse(m.snapshot_received(s[0],22,6));self.assertTrue(m.pending)

        self.assertTrue(m.snapshot_received(s[0],22,7));self.assertFalse(m.pending)

        self.assertEqual(m.state['last_depth20_recovery_result'],'SUCCESS')



    def test_both_control_acks_required(self):

        m=self.manager();m.poll(20,100);s=m.take(m.symbols);self.sent(m,s)

        m.control_ack('subscribe',True,21)

        self.assertFalse(m.snapshot_received(s[0],22,7))

        m.control_ack('unsubscribe',True,22)

        self.assertTrue(m.snapshot_received(s[0],23,7))



    def test_timeout_backoff_prevents_candidate_and_maintenance_churn(self):

        m=self.manager();m.poll(20,100);s=m.take(m.symbols);self.sent(m,s)

        m.poll(25,100)

        self.assertEqual(m.state['last_depth20_recovery_result'],'TIMEOUT_BACKOFF')

        self.assertEqual(m.attempts[s[0]],1);self.assertEqual(m.next_allowed[s[0]],85)

        self.assertEqual(m.request_invalid_many_for_test(s,30),())

        m.poll(40,100);self.assertFalse(m.pending)

        m.poll(86,100);self.assertTrue(m.pending)

        self.assertEqual([core.depth20_recovery_backoff_seconds(n,60,300) for n in range(1,6)],[60,120,240,300,300])



    def test_negative_ack_records_failure_and_backoff(self):

        m=self.manager();m.poll(20,100);s=m.take(m.symbols);self.sent(m,s)

        m.control_ack('subscribe',False,21);m.poll(22,100)

        self.assertEqual(m.state['depth20_control_ack_failed'],1)

        self.assertEqual(m.state['depth20_recovery_state'],'ERROR')

        self.assertEqual(m.state['last_depth20_recovery_result'],'CONTROL_ACK_FAILED')

        self.assertFalse(m.pending);self.assertGreater(m.next_allowed[s[0]],22)



    def test_one_bounded_batch_across_all_scopes_and_sources(self):

        m=self.manager(60,0);m.request_invalid_many_for_test(m.symbols,1)

        first=m.take(m.symbols[:30]);self.assertEqual(len(first),10)

        self.assertFalse(m.take(m.symbols[30:]));self.assertFalse(m.take(m.symbols,'ticker'))

        self.sent(m,first,1);m.poll(6,100)

        self.assertEqual(len(m.take(m.symbols)),10)

        self.assertEqual(len(m.pending),15)



    def test_hourly_metrics_and_targets_are_independent(self):

        m=self.manager(10,0)

        m.books.pop(m.symbols[0]);m.next_check=4000;m.poll(3599,100);self.assertFalse(m.ticker_pending)

        m.poll(3600,100)

        self.assertEqual(m.state['depth20_recovery_mode'],'HOURLY_BULK')

        self.assertEqual(m.state['last_preventive_book_ticker_stale_percent'],10)

        self.assertEqual(m.state['last_preventive_depth20_stale_percent'],0)

        self.assertEqual(m.ticker_pending,set(m.symbols));self.assertFalse(m.pending)



    def test_gate_stale_does_not_select_bulk_and_initialized_is_separate(self):

        m=self.manager(10,0)

        context=dict(state='READY',connection_generation=1)

        depths={s:replace(b,received_at=98,connection_generation=1,source_update_id=5) for s,b in m.depths.items()}

        h=core.websocket_order_book_health(m.symbols,depths,depths,100,context,3000,1000,20,.4)

        self.assertEqual(h['depth20']['stale_percent'],100);self.assertEqual(h['depth20']['management_stale_books'],0)

        self.assertEqual(h['depth20']['initialized_percent'],100)

        m.depths=depths;m.poll(20,100);self.assertFalse(m.pending)



    def test_native_top_and_depth_update_independently(self):

        books={};depths={};stats=dict(messages=0,depth_messages=0,invalid_messages=0)

        payload=dict(type='snapshot',topic='orderbook.1000.A',ts=int(time.time()*1000),data=dict(s='A',u=7,seq=8,b=[['1','10']],a=[['2','10']]))

        api.consume_book(payload,{'A'},books,depths,stats,1,{},independent_top=True)

        self.assertFalse(books);old=depths['A']

        payload['topic']='orderbook.1.A';payload['data']['u']=9

        api.consume_book(payload,{'A'},books,depths,stats,1,{},depth_levels=1,independent_top=True)

        self.assertEqual(books['A'].source_update_id,9);self.assertIs(depths['A'],old)

        self.assertEqual(stats['depth_messages'],1)



    def test_config_keys_reject_unsafe_values_and_two_agents_preserved(self):

        original=json.loads((ROOT/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

        for key in ['depth20_recovery_update_timeout_seconds','depth20_recovery_retry_initial_seconds','depth20_recovery_retry_max_seconds','depth20_maintenance_interval_seconds']:

            with self.subTest(key=key),self.assertRaises(ValueError):api.validate_config(dict(original,**{key:0}))

        api.validate_config(original);self.assertEqual(len(original['execution_agent_ws_urls']),2)



    def test_dashboard_exposes_real_recovery_controls(self):

        m=self.manager();m.poll(20,100)

        c=json.loads((ROOT/'src/bybit_ws_sanity_v0_2/config.example.json').read_text())

        h=core.websocket_order_book_health(m.symbols,m.books,m.depths,100,dict(state='READY'),3000,1000,20,.4,m.state)

        out=dashboard.format_order_book_health(dict(scanner_state=dict(order_book_health=h)))

        for text in ['Initialized','max age','Selection affected','Recovery cause','backoff','Control ACKs','Last recovery']:self.assertIn(text,out)

        out=dashboard.format_order_book_configuration(dict(ws_config=c))

        for text in ['max 10 topics/message','5 s','60','300','affected symbols only','1000 ms']:self.assertIn(text,out)

        self.assertNotIn('shard recovery',out)



    def test_hourly_recovery_waits_for_current_batch_without_losing_request(self):

        m=self.manager(10,0);m.request_invalid_many_for_test([m.symbols[0]],1)

        m.poll(3600,100)

        self.assertEqual(m.hourly_due,{'depth'})

        self.assertEqual(len(m.pending),1)

        m.take(m.symbols);self.sent(m,[m.symbols[0]],3600)

        self.ack(m,3600);m.snapshot_received(m.symbols[0],3601,7)

        m.poll(3620,100)

        self.assertEqual(m.state['depth20_recovery_mode'],'HOURLY_BULK')

        self.assertEqual(m.pending,set(m.symbols))



    def test_ticker_timeout_does_not_backoff_candidate_depth(self):

        m=self.manager(10,0);m._start([],m.symbols[:1],'HOURLY_BULK',1,'ticker')

        m.take(m.symbols,'ticker');self.sent(m,m.symbols[:1],1,source='ticker');m.poll(6,100)

        self.assertFalse(m.next_allowed);self.assertTrue(m.ticker_next_allowed)

        self.assertEqual(m.request_invalid_many_for_test(m.symbols[:1],7),tuple(m.symbols[:1]))



    def test_native_sequence_and_snapshot_reset_rules(self):

        b=api.OrderBook();data=dict(s='A',u=5,seq=10,b=[['1','2']],a=[['2','2']])

        b.apply(dict(type='snapshot',data=data))

        with self.assertRaises(ValueError):b.apply(dict(type='delta',data=dict(data,u=6,seq=9)))

        # Native IDs are monotonic, not necessarily consecutive.

        b.apply(dict(type='delta',data=dict(data,u=9,seq=15)))

        b.apply(dict(type='snapshot',data=dict(data,u=1,seq=1)))

        self.assertEqual((b.u,b.seq),(1,1))



    def test_per_symbol_health_preserves_native_sequence_and_age(self):

        b=core.DepthBook(((1,1),),((2,1),),99,source_update_id=5,exchange_sequence=8,connection_generation=7)

        h=core.websocket_order_book_health(['A','B'],{},dict(A=b),100,dict(state='READY',connection_generation=7),3000,1000,20,.4)

        rows=h['depth20']['book_states']

        self.assertEqual(rows['A']['exchange_sequence'],8);self.assertEqual(rows['A']['age_ms'],1000)

        self.assertEqual(rows['B']['state'],'MISSING')



    def test_native_recovery_and_hourly_values_use_shared_schema_keys(self):

        m=self.manager();m.poll(20,100);symbols=m.take(m.symbols);self.sent(m,symbols);self.ack(m)

        m.snapshot_received(symbols[0],22,7)

        m.state['last_preventive_depth20_stale_percent']=13

        data=dict(scanner_state=dict(order_book_health=dict(management=m.state)))

        text=dashboard.format_order_book_health(data)

        self.assertIn('last SUCCESS',text)

        self.assertIn('depth1000 13.00%',text)



    def test_incomplete_ws_rest_buy_price_units_are_quote_per_base(self):

        rest=dict(side='BUY',asset_in='USDT',asset_out='ETH')

        self.assertEqual(dashboard.comparison_market_price_unit({}, {}, rest),'USDT per ETH')

        self.assertEqual(dashboard.comparison_market_price_unit(dict(asset_in='USDT',asset_out='ETH'), {}, rest),'USDT per ETH')

        self.assertEqual(dashboard.comparison_market_price_unit(dict(side='NOT_EVALUATED',asset_in='USDT',asset_out='ETH'), {}, rest),'USDT per ETH')

        self.assertEqual(dashboard.comparison_market_price_unit({}, {}, dict(side='SELL',asset_in='ETH',asset_out='USDT')),'USDT per ETH')

        self.assertEqual(dashboard.comparison_market_price_unit({}, {}, {}),'')



    def test_gate3_without_ws_lineage_displays_authoritative_rest(self):

        from dashboard_data import gate3_order_book_health

        lineage=[dict(result='GATE2_NOT_AVAILABLE_REST_AUTHORITATIVE') for _ in range(3)]

        gate=dict(gate_event='REST_EXECUTION_GATE',status='PASS',depth=1000,progressive_attempts=[dict(lineage=lineage)])

        health=gate3_order_book_health([dict(rest_execution_gate=gate)],{})

        self.assertIn('3/3 fresh REST authoritative',health['freshness'])

        self.assertNotIn('0/3 >= WS',health['freshness'])

        gate['progressive_attempts'][0]['lineage'][0]['result']='PASS'

        health=gate3_order_book_health([dict(rest_execution_gate=gate)],{})

        self.assertIn('1/1 >= WS',health['freshness']);self.assertIn('2/3 fresh REST',health['freshness'])





class RC83TransportShutdownTests(unittest.IsolatedAsyncioTestCase):

    async def test_cancelled_transport_reaps_heartbeat_and_receiver(self):

        from execution_transport import PersistentExecutionClient

        import types

        client=PersistentExecutionClient('ws://example.invalid','live','test')

        children=[];running=asyncio.Event();closed=asyncio.Event()

        async def receive(ws):

            children.append(asyncio.current_task());running.set();await asyncio.Event().wait()

        async def heartbeat(ws):

            children.append(asyncio.current_task())

            await closed.wait()

            raise OSError('controlled close-time heartbeat failure')

        class Socket:

            async def send(self,message):pass

            async def close(self):closed.set()

        class Context:

            async def __aenter__(self):return Socket()

            async def __aexit__(self,*args):pass

        client._receive_loop=receive;client._heartbeat_loop=heartbeat

        with patch.dict(sys.modules,{'websockets':types.SimpleNamespace(connect=lambda *a,**k:Context())}):

            try:

                await client.start();await asyncio.wait_for(running.wait(),1)

                await asyncio.sleep(0)

                await client.close()

                self.assertEqual(len(children),2)

                self.assertTrue(all(t.done() for t in children))

                self.assertFalse(client.ready.is_set());self.assertIsNone(client.websocket)

            finally:

                for t in children:

                    if not t.done():t.cancel()

                await asyncio.gather(*children,return_exceptions=True)

