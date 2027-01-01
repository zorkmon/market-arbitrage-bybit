"""Phase A evidence only: proposed v0.7 behavior is implemented in this test harness, not production."""



import asyncio

import json

import time

import unittest

from pathlib import Path



from ws_price_qty_sanity import (

    DepthBook,

    Market,

    confirm_depth20_candidate,

    depth_conversion_leg,

    evaluate_depth_triangle,

)





WEIGHTS = {100: 5, 500: 25, 1000: 50}





def levels(price, qty, count):

    return tuple((float(price), float(qty)) for _ in range(count))





TRIANGLE = (

    Market("AAAUSDT", "AAA", "USDT"),

    Market("AAABBB", "AAA", "BBB"),

    Market("BBBUSDT", "BBB", "USDT"),

)





def books(level_count=20, qty=10.0, buy_price=10.0, middle_price=2.0, final_price=6.0):

    return {

        "AAAUSDT": DepthBook(levels(9.9, 100, level_count), levels(buy_price, qty, level_count), 1),

        "AAABBB": DepthBook(levels(middle_price, qty, level_count), levels(2.1, 100, level_count), 1),

        "BBBUSDT": DepthBook(levels(final_price, 100, level_count), levels(6.1, 100, level_count), 1),

    }





def progressive_all_three(fetcher, requested_limits=(100, 500, 1000), slippage=3.0):

    calls = []

    for limit in requested_limits:

        stage = {}

        for market in TRIANGLE:

            calls.append((market.symbol, limit))

            stage[market.symbol] = fetcher(market.symbol, limit)

        passed, profit, legs = evaluate_depth_triangle(

            TRIANGLE, stage, "USDT", 100, 1, 0, slippage, 0,

        )

        if passed or not any(leg.depth_inconclusive for leg in legs):

            return passed, profit, legs, calls, limit

    return False, profit, legs, calls, requested_limits[-1]





class RateGuardHarness:

    def __init__(self, limit=6000, headroom=0.75):

        self.limit = limit

        self.headroom = headroom

        self.used = 0

        self.deferred_until = 0.0

        self.hard_banned = False



    def observe(self, headers):

        values = [int(v) for k, v in headers.items() if k.upper().startswith("X-MBX-USED-WEIGHT-")]

        if values:

            self.used = max(values)



    def permit(self, weight, now=0.0):

        return (not self.hard_banned and now >= self.deferred_until

                and self.used + weight <= self.limit * self.headroom)



    def response(self, status, headers, now=0.0):

        self.observe(headers)

        if status == 429:

            self.deferred_until = now + float(headers.get("Retry-After", 60))

        elif status == 418:

            self.hard_banned = True

            self.deferred_until = float("inf")





class DepthFallbackPhaseATests(unittest.TestCase):

    def test_t1_ws20_sufficient_zero_rest_requests(self):

        passed, _, legs = evaluate_depth_triangle(TRIANGLE, books(), "USDT", 100, 1, 0, 3, 0)

        self.assertTrue(passed)

        self.assertEqual(len(legs), 3)

        self.assertFalse(any(leg.depth_inconclusive for leg in legs))



    def test_t2_single_leg_inconclusive_rest100_matches_full_calculation(self):

        ws = books(qty=0.45)

        ws["AAABBB"] = books()["AAABBB"]

        _, _, legs = evaluate_depth_triangle(TRIANGLE, ws, "USDT", 100, 1, 0, 3, 0)

        deep_leg1 = books(level_count=25, qty=0.45)["AAAUSDT"]

        result = asyncio.run(confirm_depth20_candidate(

            "testnet", TRIANGLE, ws, legs, "USDT", 100, 1, 0, 3, 0,

            lambda *_: deep_leg1,

        ))

        expected = evaluate_depth_triangle(TRIANGLE, {**ws, "AAAUSDT": deep_leg1}, "USDT", 100, 1, 0, 3, 0)

        self.assertEqual(result[0], expected[0])

        self.assertAlmostEqual(result[1], expected[1])



    def test_t3_current_v06_reproduces_multiple_leg_false_negative(self):

        ws = books(qty=0.45)

        ws["BBBUSDT"] = books()["BBBUSDT"]

        _, _, first_legs = evaluate_depth_triangle(TRIANGLE, ws, "USDT", 100, 1, 0, 3, 0)

        deep = books(level_count=25, qty=0.45)

        current = asyncio.run(confirm_depth20_candidate(

            "testnet", TRIANGLE, ws, first_legs, "USDT", 100, 1, 0, 3, 0,

            lambda _, symbol, __: deep[symbol],

        ))

        full = evaluate_depth_triangle(TRIANGLE, deep, "USDT", 100, 1, 0, 3, 0)

        self.assertFalse(current[0], "v0.6 unexpectedly resolved the later inconclusive leg")

        self.assertTrue(full[0], "all-three-symbol REST100 should resolve this scenario")



    def test_t4_rest100_inconclusive_requires_escalation(self):

        by_limit = {100: books(100, 0.09), 500: books(125, 0.09), 1000: books(125, 0.09)}

        passed, _, _, calls, resolved_at = progressive_all_three(lambda s, n: by_limit[n][s])

        self.assertTrue(passed)

        self.assertEqual(resolved_at, 500)

        self.assertIn(("AAAUSDT", 500), calls)



    def test_t5_rest500_resolves_complete_triangle(self):

        by_limit = {100: books(100, 0.09), 500: books(125, 0.09), 1000: books(125, 0.09)}

        passed, profit, legs, _, resolved_at = progressive_all_three(lambda s, n: by_limit[n][s])

        self.assertTrue(passed)

        self.assertGreater(profit, 1)

        self.assertEqual((resolved_at, len(legs)), (500, 3))



    def test_t6_rest1000_resolves_complete_triangle(self):

        by_limit = {100: books(100, 0.09), 500: books(500, 0.019), 1000: books(600, 0.019)}

        passed, _, _, _, resolved_at = progressive_all_three(lambda s, n: by_limit[n][s])

        self.assertTrue(passed)

        self.assertEqual(resolved_at, 1000)



    def test_t7_depth1000_true_insufficient_stops(self):

        by_limit = {100: books(100, 0.01), 500: books(500, 0.01), 1000: books(1000, 0.009)}

        passed, _, legs, calls, resolved_at = progressive_all_three(lambda s, n: by_limit[n][s])

        self.assertFalse(passed)

        self.assertEqual(resolved_at, 1000)

        self.assertTrue(any(leg.depth_inconclusive for leg in legs))

        self.assertEqual(len(calls), 9)



    def test_t8_weighted_price_uses_consumed_levels_only(self):

        leg = depth_conversion_leg(Market("AAAUSDT", "AAA", "USDT"),

                                   DepthBook((), ((10, 5), (11, 5), (99, 999)), 1),

                                   "USDT", 75, 0, 1000, 0)

        self.assertAlmostEqual(leg.weighted_price, 75 / (5 + 25 / 11))



    def test_t9_worst_prices_are_consumed_boundaries(self):

        buy = depth_conversion_leg(Market("AAAUSDT", "AAA", "USDT"),

                                   DepthBook((), ((10, 5), (11, 5), (99, 999)), 1),

                                   "USDT", 75, 0, 1000, 0)

        sell = depth_conversion_leg(Market("AAAUSDT", "AAA", "USDT"),

                                    DepthBook(((12, 5), (10, 5), (1, 999)), (), 1),

                                    "AAA", 7, 0, 1000, 0)

        self.assertEqual((buy.worst_price, sell.worst_price), (11, 10))



    def test_t10_deeper_liquidity_outside_slippage_rejects(self):

        bad = books(25, 0.45)

        bad["AAAUSDT"] = DepthBook((), levels(10, 0.45, 20) + ((10.2, 100),), 1)

        passed, _, legs = evaluate_depth_triangle(TRIANGLE, bad, "USDT", 100, 1, 0, 0.3, 0)

        self.assertFalse(passed)

        self.assertFalse(legs[0].depth_inconclusive)



    def test_t11_progressive_request_weight_is_240(self):

        per_stage = {limit: 3 * weight for limit, weight in WEIGHTS.items()}

        self.assertEqual(per_stage, {100: 15, 500: 75, 1000: 150})

        self.assertEqual(sum(per_stage.values()), 240)



    def test_t12_rate_headers_429_and_418_open_circuits(self):

        guard = RateGuardHarness(limit=6000)

        guard.observe({"X-MBX-USED-WEIGHT-1M": "4300"})

        self.assertFalse(guard.permit(240))

        guard.response(429, {"Retry-After": "30"}, now=10)

        self.assertFalse(guard.permit(5, now=39))

        guard.response(418, {"Retry-After": "120"}, now=40)

        self.assertTrue(guard.hard_banned)

        self.assertFalse(guard.permit(5, now=1000))



    def test_t13_each_stage_fetches_each_symbol_exactly_once(self):

        by_limit = {100: books(100, 0.09), 500: books(125, 0.09), 1000: books(125, 0.09)}

        _, _, _, calls, _ = progressive_all_three(lambda s, n: by_limit[n][s])

        for limit in (100, 500):

            stage = [symbol for symbol, requested in calls if requested == limit]

            self.assertEqual(sorted(stage), sorted(m.symbol for m in TRIANGLE))

            self.assertEqual(len(stage), len(set(stage)))



    def test_t14_existing_fee_quantity_propagation_unchanged(self):

        passed, _, legs = evaluate_depth_triangle(TRIANGLE, books(), "USDT", 100, 1, 1, 3, 0)

        self.assertTrue(passed)

        self.assertAlmostEqual(legs[1].qty_in, legs[0].qty_out)

        self.assertAlmostEqual(legs[2].qty_in, legs[1].qty_out)



    def test_t15_live_order_submission_remains_blocked(self):

        rest_config = Path(__file__).resolve().parents[2] / "runtime/bybit_public/bybit_rest_triangle_purchase_v0_1/config.json"
        config = json.loads(rest_config.read_text(encoding="utf-8"))

        self.assertTrue(config["scanner_only"])
        self.assertFalse((Path(__file__).resolve().parents[1] / "bybit_rest_triangle_purchase_v0_1/rest_triangle_purchase.py").exists())
        if config["environment"] == "live":

            self.assertFalse(config["execute"])

            self.assertTrue(config["dry_run"])

        else:

            self.assertEqual(config["environment"], "testnet")

            bridge_config = json.loads((rest_config.parent / "bridge_config.json").read_text(encoding="utf-8"))

            self.assertEqual(bridge_config["max_executor_attempts_per_run"], 0)





if __name__ == "__main__":

    unittest.main()

