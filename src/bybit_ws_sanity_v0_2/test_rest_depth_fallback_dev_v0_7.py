import asyncio
import threading
import unittest

from rest_depth_call_monitor import RestDepthCallMonitor
from rest_depth_fallback_dev import progressive_depth_confirmation
from test_depth_fallback_phase_a_v0_7 import TRIANGLE, books
from ws_price_qty_sanity import evaluate_depth_triangle


def run(ws, by_limit, *, enabled=True, top=True, monitor=None, confirmation_required=None):
    _, _, ws_legs = evaluate_depth_triangle(TRIANGLE, ws, "USDT", 100, 1, 0, 3, 0)
    calls = []
    def fetch(symbol, limit):
        calls.append((symbol, limit))
        return by_limit[limit][symbol], 200, {"X-MBX-USED-WEIGHT-1M": "100"}
    result = asyncio.run(progressive_depth_confirmation(
        feature_enabled=enabled, top_price_profitable=top, triangle=TRIANGLE, ws_legs=ws_legs,
        base_currency="USDT", trade_amount=100, min_profit_percent=1,
        fee_percent=0, slippage_budget_percent=3, quantity_buffer_percent=0,
        stages=(100, 500, 1000),
        monitor=monitor or RestDepthCallMonitor(max_concurrent_requests=3), fetcher=fetch,
        confirmation_required=confirmation_required,
    ))
    return result, calls


class RestDepthFallbackDevTests(unittest.TestCase):
    def test_feature_off_blocks_all_rest_calls(self):
        result, calls = run(books(qty=.45), {100: books(100, .45)}, enabled=False)
        self.assertEqual((result.status, calls), ("FEATURE_DISABLED", []))

    def test_no_rest_when_ws_quantity_is_sufficient(self):
        result, calls = run(books(), {100: books()})
        self.assertEqual((result.status, calls), ("NOT_TRIGGERED_WS_CONCLUSIVE", []))

    def test_explicit_confirmation_rechecks_conclusive_ws_rejection_from_level_one(self):
        ws_reject = books(middle_price=1.5)
        result, calls = run(
            ws_reject, {100: books()}, confirmation_required=True,
        )
        self.assertTrue(result.passed)
        self.assertEqual(result.resolved_depth, 100)
        self.assertEqual(calls, [(market.symbol, 100) for market in TRIANGLE])
        self.assertEqual(len(result.attempts), 1)
        self.assertEqual(len(result.attempts[0]["legs"]), 3)
        self.assertEqual(set(result.attempts[0]["books"]), {m.symbol for m in TRIANGLE})

    def test_no_rest_when_top_price_is_not_profitable(self):
        result, calls = run(books(qty=.45), {100: books(100, .45)}, top=False)
        self.assertEqual((result.status, calls), ("NOT_TRIGGERED_TOP_PRICE", []))

    def test_explicit_rule_rechecks_even_when_websocket_profit_fails(self):
        result, calls = run(
            books(qty=.45), {100: books(100, .45)},
            top=False, confirmation_required=True,
        )
        self.assertTrue(result.passed)
        self.assertEqual(result.resolved_depth, 100)
        self.assertEqual(calls, [(market.symbol, 100) for market in TRIANGLE])

    def test_depth100_resolves_and_stops_without_500_or_1000(self):
        deep = books(100, .45)
        result, calls = run(books(qty=.45), {100: deep})
        self.assertTrue(result.passed)
        self.assertEqual(result.resolved_depth, 100)
        self.assertEqual(calls, [(m.symbol, 100) for m in TRIANGLE])

    def test_progresses_only_while_quantity_remains_inconclusive(self):
        by_limit = {100: books(100, .09), 500: books(125, .09)}
        result, calls = run(books(qty=.45), by_limit)
        self.assertTrue(result.passed)
        self.assertEqual(result.resolved_depth, 500)
        self.assertEqual(len(calls), 6)

    def test_monitor_blocks_call_before_fetcher_is_invoked(self):
        monitor = RestDepthCallMonitor(local_weight_limit=10, max_concurrent_requests=3)
        result, calls = run(books(qty=.45), {100: books(100, .45)}, monitor=monitor)
        self.assertEqual(result.status, "PAUSED_LOCAL_WEIGHT_LIMIT")
        self.assertEqual(len(calls), 0)
        self.assertEqual(monitor.snapshot()["deferred_local_weight"], 1)

    def test_three_legs_are_fetched_concurrently_and_return_in_triangle_order(self):
        _, _, ws_legs = evaluate_depth_triangle(
            TRIANGLE, books(qty=.45), "USDT", 100, 1, 0, 3, 0,
        )
        barrier = threading.Barrier(3)
        observed = []

        def fetch(symbol, limit):
            observed.append(symbol)
            barrier.wait(timeout=1)
            return books(100, .45)[symbol], 200, {}

        result = asyncio.run(progressive_depth_confirmation(
            feature_enabled=True, top_price_profitable=True, triangle=TRIANGLE,
            ws_legs=ws_legs, base_currency="USDT", trade_amount=100,
            min_profit_percent=1, fee_percent=0, slippage_budget_percent=3,
            quantity_buffer_percent=0, stages=(100,),
            monitor=RestDepthCallMonitor(max_concurrent_requests=3), fetcher=fetch,
        ))
        self.assertTrue(result.passed)
        self.assertCountEqual(observed, [market.symbol for market in TRIANGLE])
        self.assertEqual([symbol for symbol, _, _ in result.calls],
                         [market.symbol for market in TRIANGLE])

    def test_weighted_and_worst_match_old_book_walk_intent(self):
        stage = books(100, .45)
        result, _ = run(books(qty=.45), {100: stage})
        leg = result.legs[0]
        self.assertAlmostEqual(leg.weighted_price, 10.0)
        self.assertEqual(leg.worst_price, 10.0)
        self.assertAlmostEqual(leg.qty_out, 10.0)

    def test_config_backout_stops_new_calls_without_resetting_monitor_history(self):
        monitor = RestDepthCallMonitor(max_concurrent_requests=3)
        enabled_result, enabled_calls = run(books(qty=.45), {100: books(100, .45)}, monitor=monitor)
        before = monitor.snapshot()["completed"]
        disabled_result, disabled_calls = run(books(qty=.45), {100: books(100, .45)},
                                              enabled=False, monitor=monitor)
        after = monitor.snapshot()["completed"]
        self.assertTrue(enabled_result.passed)
        self.assertEqual(len(enabled_calls), 3)
        self.assertEqual((disabled_result.status, disabled_calls), ("FEATURE_DISABLED", []))
        self.assertEqual((before, after), (3, 3))


if __name__ == "__main__":
    unittest.main()
