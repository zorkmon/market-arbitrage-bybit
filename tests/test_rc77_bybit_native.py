"""Native combined-stream recovery and bounded REST-budget regression matrix."""

import logging,tempfile,time,unittest

from dataclasses import replace

from unittest.mock import patch

import test_rc52_bybit as legacy

from bybit_book_maintenance import BookMaintenance as NativeMaintenance

class BookMaintenance(NativeMaintenance):

    def request_invalid_many_for_test(self,symbols,now):

        return tuple(s for s in sorted(symbols) if self.request_invalid(s,'depth',now))



import bybit_public as api

import ws_price_qty_sanity as core



def complete_recovery(manager,symbol,now):

    manager.controls.clear()

    manager.control_sent(('test',symbol),[symbol],'depth','subscribe',7,now-.1)

    manager.control_ack(('test',symbol),True,now-.05)

    manager.snapshot_received(symbol,now,7)





class NativeRC77Tests(unittest.TestCase):

    fresh_payload=legacy.RC52BybitTests.fresh_payload

    engine=legacy.RC52BybitTests.engine



    def test_rest_retry_requests_only_next_three_calls_and_stops_on_denial(self):

        payload,books=self.fresh_payload()

        payload.update(execution_rest_weight_budget=3,execution_validation_mode='DEEP_REST_REQUIRED')

        requested=[]

        def deny(weight):requested.append(weight);return {'granted':False,'reason':'EXECUTOR_RATE_LIMITED'}

        with tempfile.TemporaryDirectory() as tmp:

            engine=self.engine(tmp)

            with patch.object(api,'fetch_depth_observed',side_effect=lambda env,s,limit,timeout:(replace(books[s],source_update_id=9),200,{})) as fetch:

                result=engine.process(payload,{},deny)

        self.assertEqual(requested,[3]);self.assertEqual(fetch.call_count,3)

        self.assertEqual(result['reason'],'REST_WEIGHT_LIMIT')

        self.assertEqual(result['rest_request_weight'],3);self.assertEqual(result['orders_submitted'],0)



    def test_initial_weight_denial_makes_no_rest_calls(self):

        payload,_=self.fresh_payload()

        payload.update(execution_rest_weight_budget=0,execution_validation_mode='DEEP_REST_REQUIRED')

        with tempfile.TemporaryDirectory() as tmp:

            engine=self.engine(tmp)

            with patch.object(api,'fetch_depth_observed',side_effect=AssertionError('denied REST must not run')):

                result=engine.process(payload,{},lambda weight:{'granted':False,'reason':'REST_WEIGHT_LIMIT'})

        self.assertEqual(result['rest_request_weight'],0);self.assertEqual(result['reason'],'REST_WEIGHT_LIMIT')



    def test_native_targeted_requests_are_capped_coalesced_and_resume(self):

        symbols=[f'S{i:02}' for i in range(40)]

        manager=BookMaintenance(symbols,{}, {},{},logging.getLogger('test'),started=0)

        first=manager.request_invalid_many_for_test(symbols,1)

        self.assertEqual(len(first),25);self.assertEqual(len(manager.pending),25)

        self.assertEqual(manager.request_invalid_many_for_test(symbols,2),())

        sent=manager.take(symbols);self.assertEqual(len(sent),10)

        self.assertEqual(manager.request_invalid_many_for_test(sent,3),())

        complete_recovery(manager,sent[0],4)

        self.assertEqual(len(manager.request_invalid_many_for_test(symbols[25:],5)),1)

        self.assertEqual(len(manager.pending),25)



    def test_native_bulk_suppresses_candidate_pressure_until_snapshots_complete(self):

        symbols=['A','B'];books={};depths={}

        manager=BookMaintenance(symbols,{},books,depths,logging.getLogger('test'),started=0)

        manager.poll(21,100)

        self.assertEqual(manager.state['depth20_recovery_mode'],'BULK')

        self.assertEqual(manager.request_invalid_many_for_test(symbols,22),())

        self.assertEqual(manager.take(symbols),symbols)

        complete_recovery(manager,'A',23)

        self.assertEqual(manager.state['depth20_recovery_state'],'RUNNING')

        complete_recovery(manager,'B',24)

        self.assertEqual(manager.state['last_depth20_recovery_result'],'SUCCESS')



    def test_current_books_require_each_bybit_scope_generation_and_update_id(self):

        _,books=self.fresh_payload()

        context=dict(state='READY',connection_generation=1,scope_generations={'g1':1000001,'g2':2000001})

        depths={s:replace(b,connection_scope='g1',connection_generation=1000001) for s,b in books.items()}

        self.assertEqual(core.current_generation_depth_symbols(depths,depths,context),set(depths))

        first=next(iter(depths));depths[first]=replace(depths[first],connection_generation=1)

        self.assertNotIn(first,core.current_generation_depth_symbols(depths,depths,context))





