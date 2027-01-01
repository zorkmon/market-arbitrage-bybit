import copy

import json

import socket

import tempfile

import unittest

from pathlib import Path

from unittest.mock import patch

from test_bybit_bridge import fixture, INDEX, NOW, MARKETS

import bybit_bridge as bridge

from bybit_paper_execution import simulate



def rules_fixture():

    return {m.symbol:dict(symbol=m.symbol,status='Trading',baseCoin=m.base,quoteCoin=m.quote,

        lotSizeFilter=dict(basePrecision='0.000001',minOrderAmt='0.01',maxLimitOrderQty='1000000'),

        priceFilter=dict(tickSize='0.000001')) for m in MARKETS}



class PaperExecutionTests(unittest.TestCase):

    def test_monitor_write_recovers_from_windows_reader_lock(self):

        from rest_depth_call_monitor import write_monitor_state, RestDepthCallMonitor

        original=Path.replace

        attempts=[]

        def locked_once(source,target):

            attempts.append(source)

            if len(attempts)==1:raise PermissionError('temporary Windows reader lock')

            return original(source,target)

        with tempfile.TemporaryDirectory() as tmp:

            path=Path(tmp)/'state.json'

            with patch.object(Path,'replace',locked_once):

                write_monitor_state(path,RestDepthCallMonitor(),feature_enabled=True,recent_checks=[])

            self.assertTrue(json.loads(path.read_text())['feature_enabled'])

            self.assertEqual(len(attempts),2)

            self.assertEqual(list(Path(tmp).glob('*.tmp')),[])

    def setUp(self):

        self.payload,self.books=fixture()

        self.rules=rules_fixture()

        self.policy=dict(bridge.POLICY,paper_execution_enabled=True)

    def run_bridge(self,outcomes=None):

        return bridge.recheck(self.payload,INDEX,self.policy,self.books.__getitem__,lambda:NOW,self.rules,outcomes)

    def test_file_handoff_to_three_fills_and_dedup_without_network(self):

        with tempfile.TemporaryDirectory() as tmp, patch.object(socket.socket,'connect',side_effect=AssertionError('network forbidden')):

            root=Path(tmp);(root/'inbox').mkdir();p=root/'inbox/paper.json';p.write_text(json.dumps(self.payload))

            result=bridge.process_one(p,root,INDEX,self.policy,self.books.__getitem__,lambda:NOW,self.rules)

            self.assertEqual(result['status'],'PAPER_COMPLETED')

            paper=result['paper_execution']

            self.assertEqual(len(paper['simulated_orders']),3)

            self.assertGreater(float(paper['profit_usdt']),3)

            self.assertEqual(result['orders_submitted'],0)

            self.assertFalse(result['executor_invoked'])

            self.assertTrue(all(float(x)>=0 for x in paper['balances'].values()))

            p.write_text(json.dumps(self.payload))

            self.assertEqual(bridge.process_one(p,root,INDEX,self.policy,self.books.__getitem__,lambda:NOW,self.rules)['status'],'DUPLICATE')

    def test_every_leg_failure_halts_without_next_leg(self):

        for stage in range(3):

            for failure in ('PARTIAL','REJECTED','UNKNOWN'):

                with self.subTest(stage=stage,failure=failure):

                    outcomes=['FILLED']*3;outcomes[stage]=failure

                    result=self.run_bridge(outcomes)['paper_execution']

                    self.assertEqual(len(result['simulated_orders']),stage+1)

                    self.assertNotEqual(result['status'],'PAPER_COMPLETED')

                    self.assertNotIn('profit_usdt',result)

                    self.assertEqual(result['orders_submitted'],0)

    def test_limits_minimum_and_missing_rules_reject_before_simulation(self):

        for key,value in [('minOrderAmt','10000'),('maxLimitOrderQty','0.00001'),('basePrecision','1000')]:

            rules=copy.deepcopy(self.rules);rules['AAAUSDT']['lotSizeFilter'][key]=value

            result=simulate(self.payload,MARKETS,self.books,rules,self.policy)

            self.assertEqual(result['status'],'PAPER_PREFLIGHT_REJECTED')

            self.assertEqual(result['simulated_orders'],[])

    def test_rounding_never_overspends_and_fees_reconcile(self):

        result=self.run_bridge()['paper_execution']

        from decimal import Decimal

        balances={'USDT':Decimal('100')}

        for event in result['simulated_orders']:

            balances[event['asset_in']]-=Decimal(event['actual_spent'])

            balances[event['asset_out']]=balances.get(event['asset_out'],Decimal(0))+Decimal(event['actual_received'])

            self.assertEqual(Decimal(event['actual_fee']),Decimal(event['gross_received'])*Decimal('.001'))

        self.assertEqual({k:str(v) for k,v in balances.items()},result['balances'])

    def test_execution_cannot_be_enabled(self):

        for key,value in [('execute',True),('dry_run',False),('scanner_only',False)]:

            with self.assertRaises(ValueError):simulate(self.payload,MARKETS,self.books,self.rules,dict(self.policy,**{key:value}))



    def test_preflight_has_plans_without_fills_or_actual_balances(self):

        from bybit_paper_execution import preflight

        result=preflight(self.payload,MARKETS,self.books,self.rules,self.policy)

        self.assertEqual(result['status'],'PREFLIGHT_PASSED')

        self.assertEqual(len(result['order_plans']),3)

        for key in ('simulated_orders','balances','balances_are_confirmed','profit_usdt'):

            self.assertNotIn(key,result)

        self.assertEqual(result['orders_submitted'],0)



    def test_integrated_preflight_rejects_market_limits_without_simulator(self):

        policy=dict(self.policy,paper_execution_enabled=False,preflight_required=True)

        self.rules['AAAUSDT']['lotSizeFilter']['minOrderAmt']='10000'

        with patch('bybit_paper_execution.simulate',side_effect=AssertionError('simulation forbidden')):

            result=bridge.recheck(self.payload,INDEX,policy,self.books.__getitem__,lambda:NOW,self.rules)

        self.assertEqual(result['status'],'PREFLIGHT_REJECTED')

        self.assertEqual(result['reason'],'BELOW_MINIMUM_NOTIONAL')

        self.assertNotIn('paper_execution',result)



    def test_negative_target_requires_explicit_test_payload(self):

        self.payload['min_profit_percent'] = -0.75

        self.policy['min_profit_percent'] = -0.75

        result = simulate(self.payload,MARKETS,self.books,self.rules,self.policy)

        self.assertEqual(result['reason'],'NEGATIVE_TARGET_REQUIRES_TEST_PAYLOAD')

        self.payload['test_only'] = True

        result = simulate(self.payload,MARKETS,self.books,self.rules,self.policy)

        self.assertEqual(result['status'],'PAPER_COMPLETED')

        self.assertEqual(result['orders_submitted'],0)



if __name__=='__main__':unittest.main()

