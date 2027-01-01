"""RC90 real scanner-loop/native lineage, background recovery and UI acceptance."""
import asyncio,copy,json,logging,sys,tempfile,time,unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
R=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(R/'src/bybit_ws_sanity_v0_2'),str(R/'src/bybit_execution_agent_v0_2'),str(R/'src/arbitrage_dashboard_v0_1'),str(R/'tests')]
import bybit_public as api
import ws_price_qty_sanity as core
from bybit_book_maintenance import BookMaintenance
from test_bybit_bridge import MARKETS,fixture
import test_rc52_bybit as legacy
from dashboard import format_order_book_configuration,format_profit_percent,market_data_lineage_rows
from dashboard_data import apply_execution_outcomes,scanner_state_checks
from validation_audit import attach_validation

OBSOLETE={'gate2_candidate_refresh_timeout_ms','depth20_subscription_shard_size','depth20_shard_stale_ratio_for_recovery','depth20_recovery_attempts_before_shard','gate2_max_targeted_depth_recoveries'}

class ImmediateGate2Tests(unittest.TestCase):
    def exercise(self,mode):
        config=json.loads((R/'src/bybit_ws_sanity_v0_2/config.example.json').read_text(encoding='utf-8'))
        config.update(test_duration_seconds=.35,scanner_state_interval_seconds=.02,evaluation_interval_seconds=.01,
                      trade_amount=100,symbols=['USDT','AAA','BBB'],discover_all_spot_assets=False,depth20_maintenance_interval_seconds=20)
        _,fixture_books=fixture();handoffs=[];maintenance_requests=[];events=[]
        class Pool:
            def __init__(self,*a,**kw):pass
            async def start(self):pass
            async def close(self):pass
            async def wait_ready(self,*a):return True
            async def probe(self,*a):return {'status':'PASS'}
            def health(self):return {}
            async def submit(self,payload):
                handoffs.append(copy.deepcopy(payload));events.append(time.perf_counter())
                return SimpleNamespace(ack={'agent_id':'executor-1'})
        async def discover():return list(MARKETS)
        async def stream(symbols,books,depths,stop,stats,logger,reconnect,context,maintenance):
            context.update(state='READY',connection_generation=1,scope_generations={'bybit-group-0':1})
            now=time.time()
            for symbol in symbols:
                depth=replace(fixture_books[symbol],received_at=now,exchange_event_at_ms=int(now*1000),source_update_id=42,
                              exchange_sequence=91,connection_generation=1,connection_scope='bybit-group-0')
                depths[symbol]=depth
                # Gate 1 intentionally uses different indicative prices from Gate 2.
                top=fixture_books[symbol]
                books[symbol]=core.BookTicker(*top.bids[0],*top.asks[0],now,source_update_id=40,
                                             connection_generation=1,connection_scope='bybit-group-0')
            key=MARKETS[0].symbol
            if mode=='stale':depths[key]=replace(depths[key],received_at=now-5)
            if mode=='missing':depths.pop(key)
            if mode=='invalid':depths[key]=replace(depths[key],bids=())
            if mode=='crossed':depths[key]=replace(depths[key],bids=((11,100000),),asks=((10,100000),))
            if mode=='skew':depths[key]=replace(depths[key],received_at=now-.8)
            if mode=='mixed':depths[key]=replace(depths[key],connection_generation=2)
            if mode=='missing_seq':depths[key]=replace(depths[key],exchange_sequence=None)
            if mode=='fresh':
                depths[key]=replace(depths[key],bids=((9.8,100000),),asks=((9.9,100000),))
            stats['messages']+=3;stats['depth_messages']+=3;events.append(time.perf_counter())
            await stop.wait()
            maintenance_requests.extend(maintenance.pending)
        provider=SimpleNamespace(validate_config=api.validate_config,valid_depths=api.valid_depths,
            discover_markets=discover,stream_snapshots=stream,fetch_depth_observed=lambda *a,**kw:(_ for _ in ()).throw(AssertionError('Scanner REST forbidden')),
            PublicRequestMonitor=api.PublicRequestMonitor,software_version='OFFLINE_RC90',depth_description='OFFLINE',paper_bridge_status=lambda:{'mode':'DISABLED'})
        with tempfile.TemporaryDirectory() as tmp,patch('urllib.request.urlopen',side_effect=AssertionError('network forbidden')),patch('execution_transport.ExecutionClientPool',Pool):
            path=Path(tmp)/'config.json';path.write_text(json.dumps(config))
            try:self.assertEqual(asyncio.run(core.run(path,market_data=provider)),0)
            finally:logging.shutdown()
            text='\n'.join(p.read_text(encoding='utf-8') for p in path.parent.glob('logs/*.log'))
            audits=[json.loads(l) for l in (path.parent/'logs/opportunity_transaction_audit.jsonl').read_text(encoding='utf-8').splitlines()]
            self.assertTrue(handoffs);self.assertEqual(len(handoffs),1)
            self.assertLess(events[1]-events[0],.25,'Gate2 candidate-time wait detected')
            self.assertEqual(maintenance_requests,[]);self.assertNotIn('GATE2 REFRESH',text)
            payload=handoffs[0];audit=audits[0]
            self.assertNotIn('gate2_refresh_status',audit)
            g1=audit['calculations']['ws_book_ticker_top']
            self.assertAlmostEqual(g1['net_amount'],g1['final_amount']-100) if 'net_amount' in g1 else None
            if mode=='fresh':
                self.assertEqual(payload['execution_validation_mode'],'WS_FAST_PATH')
                self.assertEqual(set(payload['gate2_update_ids']),{m.symbol for m in MARKETS})
                self.assertEqual(set(payload['gate2_sequences']),set(payload['gate2_update_ids']))
                self.assertNotEqual(g1['final_amount'],audit['calculations']['ws_depth20_executable']['final_amount'])
            else:
                self.assertEqual(payload['execution_validation_mode'],'DEEP_REST_REQUIRED')
                self.assertEqual(payload['gate2_update_ids'],{});self.assertEqual(payload['gate2_sequences'],{})
                self.assertTrue(audit['gate2_reason']);self.assertNotIn('TIMEOUT',audit['gate2_reason'])
                self.assertIsNone(audit['calculations']['ws_depth20_executable']['profit_percent'])
                self.assertIn('INCONCLUSIVE',payload['scanner_ws_depth_result'])
                self.assertIsNone(payload['scanner_ws_depth_profit_percent'])
                view=attach_validation(apply_execution_outcomes([audit],{}),Path(tmp)/'no-results')[0]
                self.assertEqual(view['websocket_result'],'INCONCLUSIVE')
                self.assertEqual(view['ws_depth_check'],'INCONCLUSIVE — NOT CALCULATED')
                self.assertEqual(view['ws_depth_reason'],audit['gate2_reason'])
            return payload,audit
    def test_fresh_immediate_fast_path_and_independent_gate1(self):self.exercise('fresh')
    def test_stale_immediate_gate3(self):self.exercise('stale')
    def test_missing_immediate_gate3(self):self.exercise('missing')
    def test_invalid_immediate_gate3(self):self.exercise('invalid')
    def test_crossed_immediate_gate3(self):self.exercise('crossed')
    def test_skew_immediate_gate3(self):self.exercise('skew')
    def test_mixed_generation_immediate_gate3(self):self.exercise('mixed')
    def test_missing_native_sequence_immediate_gate3(self):self.exercise('missing_seq')
    def test_removed_candidate_api_and_no_partial_lineage(self):
        for name in ('gate2_candidate_refresh_action','request_gate2_depth_refresh','gate2_timeout_retry_ready'):
            self.assertFalse(hasattr(core,name))
        self.assertFalse(hasattr(BookMaintenance,'request_candidate'))
        self.assertEqual(core.gate2_lineage_update_ids(False,MARKETS,{}),{})
        with self.assertRaises(KeyError):core.gate2_lineage_update_ids(True,MARKETS,{})
    def test_gate1_missing_invalid_rejected_but_old_valid_indicative(self):
        now=time.time();books={m.symbol:core.BookTicker(1,10,2,10,now-20) for m in MARKETS}
        args=(MARKETS,books,{'state':'READY','connection_generation':1},now,3000,1000)
        self.assertTrue(core.gate1_source_readiness(*args)[0]);books.pop(MARKETS[0].symbol)
        self.assertFalse(core.gate1_source_readiness(*args)[0]);books[MARKETS[0].symbol]=core.BookTicker(float('nan'),1,2,1,now)
        self.assertFalse(core.gate1_source_readiness(*args)[0])

class NativeGate3AndConfiguration(unittest.TestCase):
    def test_no_gate2_lineage_allows_independent_rest_pass_and_reject(self):
        payload,books=legacy.RC52BybitTests().fresh_payload();payload.update(gate2_update_ids={},gate2_sequences={},execution_validation_mode='DEEP_REST_REQUIRED',execution_rest_weight_budget=3)
        now=time.time();books={s:replace(b,received_at=now,exchange_event_at_ms=int(now*1000),source_update_id=1,exchange_sequence=1) for s,b in books.items()}
        for bad in (False,True):
            current=dict(books)
            if bad:
                first=payload['symbols'][0] if 'symbols' in payload else MARKETS[0].symbol
                current[first]=replace(current[first],bids=((9,1),),asks=((10,1),))
            with tempfile.TemporaryDirectory() as tmp:
                engine=legacy.RC52BybitTests().engine(tmp)
                with patch.object(api,'fetch_depth_observed',side_effect=lambda env,s,limit,timeout:(current[s],200,{})):
                    result=engine.process(payload,{})
            self.assertEqual(result['orders_submitted'],0)
            self.assertEqual(result['success'],not bad,result)
            self.assertTrue(all(x['result']=='GATE2_NOT_AVAILABLE_REST_AUTHORITATIVE' for x in result['progressive_attempts'][0]['lineage']))
    def test_configs_and_ui_remove_active_obsolete_features(self):
        for path in (R/'src/bybit_ws_sanity_v0_2/config.example.json',R/'runtime/bybit_public/bybit_ws_sanity_v0_2/config.json'):
            c=json.loads(path.read_text());self.assertFalse(OBSOLETE.intersection(c));api.validate_config(c)
            self.assertEqual(len(c['execution_agent_ws_urls']),2)
            out=format_order_book_configuration(dict(ws_config=c))
            self.assertIn('immediate Gate 3 REST fallback',out)
            self.assertNotIn('refresh timeout',out);self.assertNotIn('shard size',out);self.assertNotIn('shard recovery',out)
        self.assertEqual(format_profit_percent(None),'N/A')
    def test_recent_widget_and_lineage_never_fabricate_gate2_failure_or_dependency(self):
        rows=scanner_state_checks({'recent_checks':[dict(triangle='A>B>C',timestamp_utc='2026-10-27T00:00:00Z',websocket_result='INCONCLUSIVE · STALE_DEPTH1000',top_projected_profit_percent=.6,ws_projected_profit_percent=None,result='EXECUTOR_REST_PENDING')]})
        self.assertEqual(rows[0]['websocket_result'],'INCONCLUSIVE');self.assertEqual(rows[0]['ws_profit_percent'],'N/A')
        record=dict(gate2_decision='DEEP_REST_REQUIRED',gate2_reason='STALE_DEPTH1000',source_snapshots=[dict(source='WS_DEPTH20',symbol='A',leg=1,source_update_id=42)])
        lineage=market_data_lineage_rows(record)[0]
        self.assertEqual(lineage['gate2_update_id'],'N/A');self.assertEqual(lineage['lineage'],'INFORMATIONAL — NO REST DEPENDENCY')
        record['gate2_reason']='TARGET_PROFIT_NOT_MET'
        self.assertEqual(market_data_lineage_rows(record)[0]['gate2_update_id'],42)
    def test_gate3_pass_remains_pass_after_order_failure_fixture(self):
        gate={'status':'PASS','profit_percent':.6,'final_amount':1006,'legs':[]}
        row={'opportunity_id':'x','calculations':{'ws_book_ticker_top':{'final_amount':1007},'ws_depth20_executable':{'profit_percent':None}}}
        before=copy.deepcopy(row)
        result=apply_execution_outcomes([row],{'x':dict(trade_outcome='EXECUTION FAILED',trade_stage='EXECUTION',trade_reason='fixture only',orders_submitted=1,rest_execution_gate=gate)})[0]
        self.assertEqual(result['rest_execution_gate'],gate);self.assertEqual(result['calculations'],before['calculations'])
        self.assertEqual(result['purchase_rest_gate_result'],'PASS');self.assertNotEqual(result['execution_result'],'PASS')

if __name__=='__main__':unittest.main()
