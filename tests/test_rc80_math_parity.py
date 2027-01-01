"""Cross-project Gate-1/2 math with explicit rounded-depth divergence."""

import importlib.util,json,sys,unittest

from pathlib import Path

R=Path(__file__).resolve().parents[1];sys.path.insert(0,str(R/'src/bybit_ws_sanity_v0_2'))

import ws_price_qty_sanity as native

spec=importlib.util.spec_from_file_location('frozen_rc80_math',R/'tests/fixtures/rc80_shared_math.py');up=importlib.util.module_from_spec(spec);sys.modules[spec.name]=up;spec.loader.exec_module(up)

class RC80SharedCalculationTests(unittest.TestCase):

    def triangle(self,module):

        return (module.Market('AAAUSDT','AAA','USDT',quantity_step='.01'),module.Market('AAABBB','AAA','BBB',quantity_step='.01'),module.Market('BBBUSDT','BBB','USDT',quantity_step='.01'))

    def books(self,module,thin=False):

        return {'AAAUSDT':module.DepthBook(((9.9,1000),),((10,1 if thin else 1000),),1),

                'AAABBB':module.DepthBook(((2,1000),),((2.1,1000),),1),

                'BBBUSDT':module.DepthBook(((5.2,1000),),((5.3,1000),),1)}

    def test_gate1_prices_fees_steps_and_both_directions_match_rc80(self):

        for reverse in (False,True):

            outputs=[]

            for m in (up,native):

                books={k:m.BookTicker(v.bids[0][0],v.bids[0][1],v.asks[0][0],v.asks[0][1],1) for k,v in self.books(m).items()}

                triangle=self.triangle(m);triangle=tuple(reversed(triangle)) if reverse else triangle

                out=m.evaluate_triangle(triangle,books,'USDT',100,.5,.1)

                outputs.append(out)

            self.assertAlmostEqual(outputs[0].final_amount,outputs[1].final_amount,places=8)

            self.assertAlmostEqual(outputs[0].profit_percent,outputs[1].profit_percent,places=8)

            for a,b in zip(outputs[0].legs,outputs[1].legs):self.assertAlmostEqual(a.qty_out,b.qty_out,places=8)

    def test_gate2_profit_threshold_pass_and_fail_match_rc80(self):

        for target in (.5,10):

            a=up.evaluate_depth_triangle(self.triangle(up),self.books(up),'USDT',100,target,.1,.3,5)

            b=native.evaluate_depth_triangle(self.triangle(native),self.books(native),'USDT',100,target,.1,.3,5)

            self.assertEqual(a[0],b[0]);self.assertAlmostEqual(a[1],b[1],places=8)

    def test_gate2_incomplete_quantity_failures_match_rc80(self):

        values=[m.evaluate_depth_triangle(self.triangle(m),self.books(m,thin=True),'USDT',100,.5,.1,.3,5) for m in (up,native)]

        self.assertFalse(values[0][0]);self.assertFalse(values[1][0]);self.assertEqual(up.depth_leg_result(values[0][2][0]),native.depth_leg_result(values[1][2][0]))

    def test_native_rule_reject_matches_with_exchange_reason_prefix_only(self):

        for qty,price in ((.001,10),(1,0),(1,10)):

            a=up.gate2_trading_rule_check(up.Market('XUSDT','X','USDT',min_qty='.1',min_price='1'),qty,price)

            b=native.gate2_trading_rule_check(native.Market('XUSDT','X','USDT',min_qty='.1',min_price='1'),qty,price)

            self.assertEqual(a[0],b[0]);self.assertEqual((a[1] or '').replace('BINANCE','EXCHANGE'),(b[1] or '').replace('BYBIT','EXCHANGE'))

    def test_round_step_and_dust_relevant_quantities_match_rc80(self):

        for qty,step in ((1.23456,'.01'),(.123456,'.0001'),(100,'1'),(0,'.01')):

            self.assertEqual(up.floor_quantity_to_step(qty,step),native.floor_quantity_to_step(qty,step))

    def test_documented_multi_level_rounding_difference_preserves_exact_consumed_fills(self):

        values=[]

        for m in (up,native):

            market=m.Market('AAAUSDT','AAA','USDT',quantity_step='.1')

            depth=m.DepthBook(((10,1),(9,1)),((11,10),),1)

            leg=m.depth_conversion_leg(market,depth,'AAA',1.25,.1,20,0)

            values.append(leg)

        self.assertAlmostEqual(values[0].qty_out,11.74824,places=8)

        self.assertAlmostEqual(values[1].qty_out,11.7882,places=8)

        self.assertAlmostEqual(values[1].qty_out,sum(f.quote_value for f in values[1].fills)*.999,places=8)

        self.assertNotAlmostEqual(values[0].qty_out,values[1].qty_out,places=8)

