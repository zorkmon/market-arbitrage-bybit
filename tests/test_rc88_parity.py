import copy,json,tempfile,threading,time,unittest

from pathlib import Path

import sys

from unittest.mock import patch

CORE=Path(__file__).resolve().parents[1]/'src/bybit_ws_sanity_v0_2';sys.path.insert(0,str(CORE))

import ws_price_qty_sanity as core

import async_audit_writer as audit

import bybit_public as api

from bybit_book_maintenance import BookMaintenance



class RC88ParityTests(unittest.TestCase):

    def test_bybit_sequence_comparison_handles_update_id_reset(self):

        sys.path.insert(0,str(CORE.parent/'bybit_execution_agent_v0_2'))

        from business_engine import native_lineage_status

        self.assertEqual(native_lineage_status(900,1,1000,1001),'PASS')

        self.assertEqual(native_lineage_status(900,999,1000,999),'REST_OLDER_THAN_WS')

        self.assertEqual(native_lineage_status(900,999,1000,None),'REST_SEQUENCE_MISSING')

        self.assertEqual(native_lineage_status(None,999,None,2000),'GATE2_NOT_AVAILABLE_REST_AUTHORITATIVE')

        self.assertEqual(native_lineage_status(900,900),'PASS')

        self.assertEqual(native_lineage_status(900,899),'REST_OLDER_THAN_WS')

    def test_invalid_ticker_and_depth_recover_independently_without_reconnect(self):

        import logging

        m=BookMaintenance(['A','B'],{}, {},{},logging.getLogger('invalid'),started=0)

        self.assertTrue(m.request_invalid('A','ticker',1));self.assertEqual(m.ticker_pending,{'A'})

        self.assertFalse(m.request_invalid('A','ticker',2))

        self.assertTrue(m.request_invalid('A','depth',2));self.assertEqual(m.pending,{'A'})

        m._failed(('ticker','A'),3)

        self.assertFalse(m.request_invalid('A','ticker',4))

    def test_gate2_missing_source_never_leaks_numeric_sentinel(self):

        for reason in ('MISSING_DEPTH1000','MISSING_DEPTH1000:ETHBTC','STALE_DEPTH1000:BTCUSDT','GATE2_REFRESH_TIMEOUT:MIXED_WS_GENERATION','RECOVERY_BUSY'):

            value,status=core.gate2_reporting_fields(False,reason,(),-100,1000,.5,5)

            self.assertIsNone(value);self.assertTrue(status.startswith('INCONCLUSIVE'))

            self.assertEqual(core.gate2_qualification_basis(core.DEEP_REST_REQUIRED,reason),'GATE2_SOURCE_INTEGRITY_EXECUTOR_REST_RECHECK')



    def test_complete_negative_profit_keeps_sign(self):

        profit,status=core.gate2_reporting_fields(True,'READY',(),-.25,1000,.5,5)

        self.assertEqual(profit,-.25);self.assertIn('TARGET_PROFIT_NOT_MET',status)



    def test_gate2_summary_does_not_mutate_earlier_calculations(self):

        record={'calculations':{'BOOK_TICKER':{'final_amount':1005,'net_profit':5,'profit_percent':.5}},'executive_summary':{}}

        frozen=copy.deepcopy(record['calculations'])

        core.apply_gate2_audit_summary(record,(),core.DEEP_REST_REQUIRED,'RECOVERY_BUSY')

        self.assertEqual(record['calculations'],frozen)

        self.assertEqual(record['executive_summary']['failed_stage'],'GATE_2_SOURCE_INTEGRITY')

        self.assertIsNone(record['executive_summary']['failed_leg'])



    def test_refresh_clock_interval_is_high_resolution(self):

        self.assertEqual(core.perf_counter_elapsed_ms(1000000000,4141000000),3141)

        self.assertEqual(core.perf_counter_elapsed_ms(10,1),0)



    def test_bulk_partial_preserves_recovered_books_and_only_targets_unresolved(self):

        import logging

        books={};depths={};m=BookMaintenance(['A','B','C'],{},books,depths,logging.getLogger('partial'),started=0)

        m._start(['A','B','C'],[],'BULK',0,'test')

        preserved=core.DepthBook(((1,10),),((2,10),),1000,source_update_id=1,connection_generation=1)

        depths['A']=preserved;m.pending.discard('A');m.commands.discard('A')

        m._failed(('depth','B'),5);m._failed(('depth','C'),5);m.poll(6,1000)

        self.assertIs(depths['A'],preserved);self.assertGreaterEqual(m.bulk_next_allowed,3606)

        m.commands.clear();m.poll(70,1000)

        self.assertEqual(m.pending,{'B','C'});self.assertIs(depths['A'],preserved)

        self.assertEqual(m.state['depth20_recovery_mode'],'INDIVIDUAL')



    def test_native_header_budget_is_not_binance_weight(self):

        monitor=api.PublicRequestMonitor(local_weight_limit=60,max_concurrent_requests=3)

        self.assertTrue(monitor.acquire(1,now=1).allowed)

        monitor.complete(200,{'X-Bapi-Limit':'10','X-Bapi-Limit-Status':'0','X-Bapi-Limit-Reset-Timestamp':str((time.time()+2)*1000)},now=1)

        self.assertFalse(monitor.acquire(1,now=1.1).allowed)

        state=monitor.snapshot(now=1.1)

        self.assertEqual(state['observed_ip_weight'],0)

        self.assertEqual(state['bybit_endpoint_headers']['x-bapi-limit-status'],'0')



    def test_bybit_403_blocks_ten_minutes_without_binance_418_state(self):

        monitor=api.PublicRequestMonitor(local_weight_limit=60,max_concurrent_requests=3)

        monitor.acquire(1,now=1);monitor.complete(403,now=1)

        self.assertFalse(monitor.acquire(1,now=600).allowed)

        self.assertTrue(monitor.acquire(1,now=602).allowed)

        self.assertFalse(monitor.snapshot(now=602)['hard_stopped'])

        self.assertEqual(monitor.snapshot(now=602)['http_429'],0)

        self.assertEqual(monitor.snapshot(now=602)['bybit_http403'],1)



class AsyncAuditWriterTests(unittest.TestCase):

    def test_fifo_immutable_payload_and_flush(self):

        output=[];writer=audit.AsyncAuditWriter(10);value={'id':'a','gate':{'profit':1}}

        writer.submit(output.append,value);value['gate']['profit']=-2

        writer.submit(output.append,{'id':'b'});writer.close()

        self.assertEqual([x['id'] for x in output],['a','b'])

        self.assertEqual(output[0]['gate']['profit'],1);self.assertEqual(writer.written,2)



    def test_bounded_overflow_is_explicit_without_blocking(self):

        entered=threading.Event();release=threading.Event();writer=audit.AsyncAuditWriter(1)

        def slow():entered.set();release.wait(2)

        writer.submit(slow);self.assertTrue(entered.wait(1));writer.submit(lambda:None)

        with self.assertRaisesRegex(RuntimeError,'AUDIT_QUEUE_OVERFLOW'):writer.submit(lambda:None)

        self.assertEqual(writer.snapshot()['overflows'],1);release.set();writer.close()



    def test_write_failure_exposed_and_shutdown_fails(self):

        writer=audit.AsyncAuditWriter(1)

        def fail():raise OSError('controlled disk failure')

        writer.submit(fail);writer.queue.join()

        self.assertEqual(writer.snapshot()['write_failures'],1)

        with self.assertRaisesRegex(RuntimeError,'AUDIT_WRITE_FAILED'):writer.close()



    def test_atomic_json_result_and_ledger_same_id_after_flush(self):

        with tempfile.TemporaryDirectory() as folder:

            root=Path(folder);audit.start()

            try:

                value={'opportunity_id':'same','status':'FAIL'}

                core.write_scanner_state(root/'same.result.json',value)

                audit.append_jsonl(root/'terminal_ledger.jsonl',value)

            finally:audit.close()

            self.assertEqual(json.loads((root/'same.result.json').read_text()),json.loads((root/'terminal_ledger.jsonl').read_text()))

