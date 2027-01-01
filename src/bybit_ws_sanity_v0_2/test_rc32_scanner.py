import asyncio

import json

import tempfile

import unittest

from pathlib import Path

from unittest.mock import patch



from ws_price_qty_sanity import (

    BookTicker, DepthBook, Market, conversion_leg, evaluate_depth_triangle,

    evaluate_triangle, evaluate_depth_top_triangle, resolve_triangle_allowlist, consider_near_opportunity,

    resolve_triangle_trade_amount,

    configured_triangle_sweep, prioritized_triangle_sweep, confirm_depth20_candidate, depth_conversion_leg,

    record_recent_check, build_triangle_catalog, final_depth_decision,

    complete_sweep_timestamp,

    accumulate_sweep_coverage, sweep_blockers,

    depth_legs_state, format_depth_legs, depth_leg_result, rest_depth_recheck_required,

    should_attempt_rest_verification,

    scanner_rest_disposition,

    should_enter_rest_candidate_pipeline,

    load_release_identity,

    build_triangle_audit_record,

    validate_handoff_freshness,

    scanner_handoff_decision,

    validate_rest_execution_freshness,

    should_log_handoff_rejection,

    write_scanner_state,

    build_opportunity_payload, build_price_signal_opportunity_payload,

    validate_config,

    rank_prioritized_rest_candidates, select_prioritized_rest_candidate,

    select_prioritized_rest_candidates,

    process_stream_payload, source_snapshot_row, freeze_candidate_ws_source_snapshots,

    rest_request_timeline_rows,

    select_loop_best, refresh_book_tickers_safely,

    resolve_automatic_minimum_net_profit,

)





def book(bid, bid_qty, ask, ask_qty):

    return BookTicker(bid, bid_qty, ask, ask_qty, 1.0)





class TriangleFilterTests(unittest.TestCase):

    def test_rest_ranked_candidates_are_evaluated_first_without_losing_sweep_coverage(self):

        other = (

            Market("CCCUSDT", "CCC", "USDT"),

            Market("CCCBBB", "CCC", "BBB"),

            Market("BBBUSDT", "BBB", "USDT"),

        )

        third = (

            Market("DDDUSDT", "DDD", "USDT"),

            Market("DDDBBB", "DDD", "BBB"),

            Market("BBBUSDT", "BBB", "USDT"),

        )

        sweep = prioritized_triangle_sweep(

            [self.triangle, other, third],

            [tuple(m.symbol for m in third), tuple(m.symbol for m in self.triangle)],

        )

        self.assertEqual(

            [tuple(m.symbol for m in triangle) for triangle in sweep],

            [tuple(m.symbol for m in third), tuple(m.symbol for m in self.triangle),

             tuple(m.symbol for m in other)],

        )

        self.assertEqual(len(sweep), 3)



    def test_automatic_minimum_net_profit_tracks_amount_and_target(self):

        config = {

            "trade_amount": 1000.0,

            "min_profit_percent": 0.5,

            "minimum_net_profit_usdt": "AUTO",

        }

        self.assertEqual(resolve_automatic_minimum_net_profit(config), 5.0)

        config["trade_amount"] = 2000.0

        self.assertEqual(resolve_automatic_minimum_net_profit(config), 10.0)



    def test_automatic_minimum_net_profit_uses_route_capped_amount(self):

        config = {

            "trade_amount": 1000.0,

            "min_profit_percent": 0.5,

            "minimum_net_profit_usdt": 5.0,

            "_minimum_net_profit_auto": True,

        }

        self.assertEqual(resolve_automatic_minimum_net_profit(config, 200.0), 1.0)

        self.assertEqual(resolve_automatic_minimum_net_profit(config, 150.0), 0.75)

        self.assertEqual(resolve_automatic_minimum_net_profit(config, 1000.0), 5.0)



    def test_explicit_minimum_net_profit_remains_supported(self):

        config = {

            "trade_amount": 1000.0,

            "min_profit_percent": 0.5,

            "minimum_net_profit_usdt": 7.5,

        }

        self.assertEqual(resolve_automatic_minimum_net_profit(config), 7.5)



    def test_source_snapshot_reports_freshness_against_reference(self):

        snapshot = source_snapshot_row(

            source="WS_DEPTH20", symbol="AAAUSDT", leg=1,

            book=book(9.9, 100, 10, 100), candidate_wall_time=10.0,

            freshness_reference_ms=3000,

        )

        self.assertEqual(snapshot["book_age_ms_at_candidate"], 9000)

        self.assertEqual(snapshot["freshness_reference_ms"], 3000)

        self.assertTrue(snapshot["stale_at_candidate"])



    def test_candidate_ws_snapshot_lineage_is_frozen_before_live_caches_change(self):

        candidate_wall = 100.0

        books = {

            market.symbol: BookTicker(

                9.9, 100, 10.0, 100, 96.0 + index,

                f"2026-09-25T00:00:0{index}.000Z", f"book-old-{index}",

                connection_generation=7,

            )

            for index, market in enumerate(self.triangle)

        }

        depths = {

            market.symbol: DepthBook(

                ((9.9, 100),), ((10.0, 100),), 95.0 + index,

                f"2026-09-25T00:00:1{index}.000Z", f"depth-old-{index}",

                connection_generation=7,

            )

            for index, market in enumerate(self.triangle)

        }

        snapshots, ticker_ages, depth_ages = freeze_candidate_ws_source_snapshots(

            self.triangle, books, depths, candidate_wall, 3000,

        )



        # Simulate fresh messages arriving while an awaited REST fallback runs.

        for index, market in enumerate(self.triangle):

            books[market.symbol] = BookTicker(

                10.9, 999, 11.0, 999, 101.0,

                "2026-09-25T00:00:20.000Z", f"book-new-{index}",

                connection_generation=8,

            )

            depths[market.symbol] = DepthBook(

                ((10.9, 999),), ((11.0, 999),), 101.0,

                "2026-09-25T00:00:20.000Z", f"depth-new-{index}",

                connection_generation=8,

            )



        self.assertEqual(

            [row["source_update_id"] for row in snapshots if row["source"] == "WS_BOOK_TICKER"],

            ["book-old-0", "book-old-1", "book-old-2"],

        )

        self.assertEqual(

            [row["source_update_id"] for row in snapshots if row["source"] == "WS_DEPTH20"],

            ["depth-old-0", "depth-old-1", "depth-old-2"],

        )

        self.assertEqual(ticker_ages, [4000, 3000, 2000])

        self.assertEqual(depth_ages, [5000, 4000, 3000])

        self.assertEqual(

            [row["stale_at_candidate"] for row in snapshots if row["source"] == "WS_BOOK_TICKER"],

            [True, False, False],

        )

        self.assertTrue(all(row["connection_generation"] == 7 for row in snapshots))



    def test_live_launcher_does_not_override_configured_amount_or_target(self):

        launcher = (

            Path(__file__).parents[2] / "deploy" / "example_deployment"

            / "start_live_dry_run_24h.sh"

        ).read_text(encoding="utf-8")

        for override in ("--trade-amount", "--min-profit", "--environment", "--duration"):

            self.assertNotIn(override, launcher)

        self.assertNotIn("519000", launcher)



    def test_optional_book_refresh_failure_does_not_stop_scanner(self):

        async def fail(*_args, **_kwargs):

            raise TimeoutError("handshake timeout")



        with patch("ws_price_qty_sanity.refresh_book_tickers_ws", fail):

            refreshed = asyncio.run(refresh_book_tickers_safely(

                "wss://test.invalid", {"AAAUSDT"}, {},

                __import__("logging").getLogger("test"),

            ))

        self.assertEqual(refreshed, 0)



    def test_loop_best_selects_highest_even_when_all_results_are_negative(self):

        weak = evaluate_triangle(self.triangle, {

            "AAAUSDT": book(9.9, 100, 10, 100),

            "AAABBB": book(1.8, 100, 2.1, 100),

            "BBBUSDT": book(4.5, 100, 4.6, 100),

        }, "USDT", 100, 1, 0.075)

        better = evaluate_triangle(self.triangle, {

            "AAAUSDT": book(9.9, 100, 10, 100),

            "AAABBB": book(1.9, 100, 2.1, 100),

            "BBBUSDT": book(5.0, 100, 5.1, 100),

        }, "USDT", 100, 1, 0.075)

        selected = select_loop_best(None, ("WEAK1", "WEAK2", "WEAK3"), weak, 100, "USDT")

        selected = select_loop_best(selected, ("BEST1", "BEST2", "BEST3"), better, 100, "USDT")

        self.assertEqual(selected["triangle"], "BEST1>BEST2>BEST3")

        self.assertLess(selected["profit_percent"], 0)

        self.assertAlmostEqual(selected["profit_amount"], better.final_amount - 100)



    def test_loop_best_has_no_cross_loop_state(self):

        result = evaluate_triangle(self.triangle, {

            "AAAUSDT": book(9.9, 100, 10, 100),

            "AAABBB": book(1.9, 100, 2.1, 100),

            "BBBUSDT": book(5.0, 100, 5.1, 100),

        }, "USDT", 100, 1, 0.075)

        first = select_loop_best(None, ("A", "B", "C"), result, 100, "USDT")

        second = select_loop_best(None, ("D", "E", "F"), result, 100, "USDT")

        self.assertEqual(first["triangle"], "A>B>C")

        self.assertEqual(second["triangle"], "D>E>F")



    def test_periodic_status_includes_complete_loop_best_audit_fields(self):

        source = Path(__file__).with_name("ws_price_qty_sanity.py").read_text(encoding="utf-8")

        for field in (

            "loop_best_triangle=%s", "loop_best_profit=%.6f%%",

            "loop_best_profit_amount=%.8f %s", "loop_best_final=%.8f",

        ):

            self.assertIn(field, source)



    def test_release_identity_comes_from_immutable_artifact_metadata(self):

        with tempfile.TemporaryDirectory() as directory:

            root = Path(directory)

            (root / "DEPLOYED_VERSION.txt").write_text("v-test-release\n", encoding="utf-8")

            (root / "RELEASE_MANIFEST.json").write_text(

                json.dumps({"built_utc": "2026-09-18T00:00:00Z"}),

                encoding="utf-8",

            )

            self.assertEqual(

                load_release_identity(root),

                ("v-test-release", "2026-09-18T00:00:00Z"),

            )



    def test_rest_candidate_pipeline_requires_book_ticker_target(self):

        self.assertTrue(should_enter_rest_candidate_pipeline(True))

        self.assertFalse(should_enter_rest_candidate_pipeline(False))



    def test_rest_depth_recheck_trigger_table(self):

        for reason in (

            "DEPTH20_INCONCLUSIVE", "REJECT_QTY", "REJECT_QTY_BUFFER", "REJECT_SLIPPAGE_BOUNDARY",

            "REST_DEPTH_INCONCLUSIVE", "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT",

            "REJECT_QUANTITY_BUFFER_NOT_MET", "REJECT_PRICE_SLIPPAGE_LIMIT",

            "INSUFFICIENT_WS_DEPTH", "STALE_BOOK", "STALE_OR_SKEWED_BOOKS",

        ):

            with self.subTest(reason=reason):

                self.assertTrue(rest_depth_recheck_required(reason))

        for reason in ("REJECT_PROFIT", "TARGET_PROFIT_NOT_MET", "PASS"):

            with self.subTest(reason=reason):

                self.assertFalse(rest_depth_recheck_required(reason))



    def test_production_profit_rejects_enter_controlled_rest_queue_when_enabled(self):

        # Reproduces the policy gap observed in production for U/ZEC, SOPH,

        # REZ, SYN and SAGA candidates: their complete WS calculation missed

        # target and the old rule recorded REST NOT CALLED.

        for reason in ("REJECT_PROFIT", "TARGET_PROFIT_NOT_MET"):

            with self.subTest(reason=reason):

                self.assertTrue(should_attempt_rest_verification(reason, True))



    def test_production_profit_rejects_preserve_legacy_behavior_when_disabled(self):

        for reason in ("REJECT_PROFIT", "TARGET_PROFIT_NOT_MET"):

            with self.subTest(reason=reason):

                self.assertFalse(should_attempt_rest_verification(reason, False))



    def test_production_insufficient_qty_case_remains_rest_eligible(self):

        # Reproduces USDC/COTI: WS depth could not fill the required quantity.

        self.assertTrue(should_attempt_rest_verification(

            "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT", False,

        ))



    def test_handoff_preserves_triangle_audit_opportunity_id(self):

        passed, profit_percent, legs = evaluate_depth_triangle(

            self.triangle,

            {

                "AAAUSDT": DepthBook(asks=((10.0, 100.0),), bids=((9.9, 100.0),), received_at=1.0),

                "AAABBB": DepthBook(asks=((2.1, 100.0),), bids=((2.0, 100.0),), received_at=1.0),

                "BBBUSDT": DepthBook(asks=((6.1, 100.0),), bids=((6.0, 100.0),), received_at=1.0),

            },

            "USDT", 100.0, 0.0, 0.0, 0.0, 0.0,

        )

        self.assertTrue(passed)

        payload = build_opportunity_payload(

            self.triangle, legs,

            {"fee_percent": 0.0, "base_currency": "USDT", "trade_amount": 100.0,

             "min_profit_percent": 0.1},

            "testnet", profit_percent, opportunity_id="audit-and-order-id",

        )

        self.assertEqual(payload["opportunity_id"], "audit-and-order-id")



    def test_executor_direct_payload_is_route_complete_when_ws_depth_rejects(self):

        result = evaluate_triangle(

            self.triangle, self.profitable_books, "USDT", 100.0, 1.0, 0.0,

        )

        payload = build_price_signal_opportunity_payload(

            self.triangle, result,

            {"fee_percent": 0.0, "base_currency": "USDT", "trade_amount": 100.0,

             "min_profit_percent": 1.0},

            "testnet", opportunity_id="direct-rest-1",

        )

        self.assertEqual(payload["opportunity_id"], "direct-rest-1")

        self.assertEqual(payload["scanner_qualification_basis"],

                         "GATE2_TOP1000_EXHAUSTED_EXECUTOR_REST_REQUIRED")

        self.assertEqual(len(payload["legs"]), 3)

        self.assertEqual([leg["side"] for leg in payload["legs"]], ["BUY", "SELL", "SELL"])

        self.assertTrue(all(leg["price_source"] == "WS_BOOK_TICKER_SIGNAL_ONLY"

                            for leg in payload["legs"]))

        self.assertGreaterEqual(payload["planned_profit_percent"], payload["min_profit_percent"])



    def test_executor_direct_bypasses_scanner_rest_for_ws_pass_and_reject(self):

        for websocket_depth_passed in (True, False):

            with self.subTest(websocket_depth_passed=websocket_depth_passed):

                scanner_rest_allowed, status = scanner_rest_disposition(

                    gate1_qualified=True,

                    executor_direct=True,

                    websocket_depth_passed=websocket_depth_passed,

                )

                self.assertFalse(scanner_rest_allowed)

                self.assertEqual(status, "BYPASSED_TO_EXECUTION_AGENT")



    def test_legacy_mode_retains_scanner_rest_routing(self):

        scanner_rest_allowed, status = scanner_rest_disposition(

            gate1_qualified=True,

            executor_direct=False,

            websocket_depth_passed=False,

        )

        self.assertTrue(scanner_rest_allowed)

        self.assertIsNone(status)



    def test_executor_direct_mode_requires_persistent_websocket_transport(self):

        config_path = Path(__file__).with_name("config.example.json")

        config = json.loads(config_path.read_text(encoding="utf-8"))

        config['websocket_depth_levels'] = 20  # exchange-neutral validation below

        config.pop('execution_rest_ip_weight_per_minute',None)

        config["scanner_rest_rescue_mode"] = "executor_direct"

        config["execution_transport_mode"] = "file"

        with self.assertRaisesRegex(ValueError, "requires websocket execution transport"):

            validate_config(config)

        config["execution_transport_mode"] = "websocket"

        with self.assertRaisesRegex(ValueError, "execution_rest_ip_weight_per_minute"):

            validate_config(config)

        config.update({

            "execution_rest_ip_weight_per_minute": 480,

            "execution_rest_weight_per_opportunity": 15,

            "execution_rest_weight_window_seconds": 60,

        })

        validate_config(config)



    def test_scanner_state_retries_transient_windows_replace_lock(self):

        with tempfile.TemporaryDirectory() as value:

            target = Path(value) / "scanner_state.json"

            original_replace = Path.replace

            calls = []



            def transient_lock(source, destination):

                calls.append((source, destination))

                if len(calls) < 3:

                    raise PermissionError(5, "temporary Windows file lock")

                return original_replace(source, destination)



            with patch.object(Path, "replace", transient_lock), patch("ws_price_qty_sanity.time.sleep"):

                write_scanner_state(target, {"run_id": "test"})



            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"run_id": "test"})

            self.assertEqual(len(calls), 3)

            self.assertEqual(list(target.parent.glob("*.tmp")), [])



    def setUp(self):

        self.triangle = (

            Market("AAAUSDT", "AAA", "USDT"),

            Market("AAABBB", "AAA", "BBB"),

            Market("BBBUSDT", "BBB", "USDT"),

        )

        self.profitable_books = {

            "AAAUSDT": book(9.9, 100, 10, 100),

            "AAABBB": book(2, 100, 2.1, 100),

            "BBBUSDT": book(6, 100, 6.1, 100),

        }



    def evaluate(self, books=None, fee=0):

        return evaluate_triangle(

            self.triangle, books or self.profitable_books, "USDT", 100, 1, fee

        )



    def test_profitable_and_sufficient_passes(self):

        result = self.evaluate()

        self.assertTrue(result.profitable)

        self.assertTrue(result.sufficient)

        self.assertAlmostEqual(result.final_amount, 120)



    def test_profitable_but_insufficient_rejects(self):

        books = dict(self.profitable_books)

        books["AAABBB"] = book(2, 9.99, 2.1, 100)

        result = self.evaluate(books)

        self.assertTrue(result.profitable)

        self.assertFalse(result.sufficient)



    def test_unprofitable_rejects(self):

        books = dict(self.profitable_books)

        books["BBBUSDT"] = book(4, 100, 4.1, 100)

        result = self.evaluate(books)

        self.assertFalse(result.profitable)



    def test_buy_uses_ask_and_ask_quantity(self):

        market = Market("AAAUSDT", "AAA", "USDT")

        result = conversion_leg(market, book(8, 999, 10, 9, ), "USDT", 100, 0)

        self.assertEqual(result.side, "BUY")

        self.assertEqual(result.price, 10)

        self.assertEqual(result.available_base_qty, 9)

        self.assertFalse(result.sufficient)



    def test_sell_uses_bid_and_bid_quantity(self):

        market = Market("AAAUSDT", "AAA", "USDT")

        result = conversion_leg(market, book(8, 9, 10, 999), "AAA", 10, 0)

        self.assertEqual(result.side, "SELL")

        self.assertEqual(result.price, 8)

        self.assertEqual(result.available_base_qty, 9)

        self.assertFalse(result.sufficient)



    def test_all_three_legs_propagate_post_fee_quantity(self):

        result = self.evaluate(fee=1)

        self.assertAlmostEqual(result.legs[0].qty_out, 9.9)

        self.assertAlmostEqual(result.legs[1].qty_in, 9.9)

        self.assertAlmostEqual(result.legs[1].qty_out, 19.602)

        self.assertAlmostEqual(result.legs[2].qty_in, 19.602)

        self.assertAlmostEqual(result.final_amount, 116.43588)



    def test_reversed_market_orientation_uses_correct_sides(self):

        triangle = (

            Market("USDTAAA", "USDT", "AAA"),

            Market("BBBAAA", "BBB", "AAA"),

            Market("USDTBBB", "USDT", "BBB"),

        )

        books = {

            "USDTAAA": book(0.099, 1000, 0.1, 1000),

            "BBBAAA": book(0.49, 100, 0.5, 100),

            "USDTBBB": book(0.16, 1000, 1 / 6, 1000),

        }

        result = evaluate_triangle(triangle, books, "USDT", 100, 1, 0)

        self.assertEqual([x.side for x in result.legs], ["SELL", "BUY", "BUY"])

        self.assertAlmostEqual(result.final_amount, 118.8)



    def test_websocket_depth_combines_levels_and_applies_buffer(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 6), (10.005, 5)), 1),

            "AAABBB": DepthBook(((2, 20),), ((2.1, 20),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        passed, profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0, 0.3, 5

        )

        self.assertTrue(passed)

        self.assertGreater(profit, 19)

        self.assertTrue(all(x.filled_with_buffer for x in legs))

        self.assertGreater(legs[0].weighted_price, 10)

        self.assertAlmostEqual(legs[0].worst_price, 10.005)



    def test_buy_weighted_and_worst_ignore_unused_asks(self):

        leg = depth_conversion_leg(

            Market("AAAUSDT", "AAA", "USDT"),

            DepthBook((), ((10, 5), (11, 5), (99, 500)), 1),

            "USDT", 75, 0, 1000, 0,

        )

        self.assertAlmostEqual(leg.qty_out, 5 + 25 / 11)

        self.assertAlmostEqual(leg.weighted_price, 75 / (5 + 25 / 11))

        self.assertEqual(leg.worst_price, 11)

        self.assertEqual(len(leg.fills), 2)

        self.assertEqual([fill.level for fill in leg.fills], [1, 2])

        self.assertEqual([fill.price for fill in leg.fills], [10, 11])

        self.assertAlmostEqual(sum(fill.quote_value for fill in leg.fills), 75)

        self.assertAlmostEqual(sum(fill.consumed_base_qty for fill in leg.fills), leg.qty_out)



    def test_sell_weighted_and_worst_ignore_unused_bids(self):

        leg = depth_conversion_leg(

            Market("AAAUSDT", "AAA", "USDT"),

            DepthBook(((12, 5), (10, 5), (1, 500)), (), 1),

            "AAA", 7, 0, 1000, 0,

        )

        self.assertEqual(leg.qty_out, 80)

        self.assertAlmostEqual(leg.weighted_price, 80 / 7)

        self.assertEqual(leg.worst_price, 10)

        self.assertEqual(len(leg.fills), 2)

        self.assertEqual([fill.price for fill in leg.fills], [12, 10])

        self.assertEqual([fill.consumed_base_qty for fill in leg.fills], [5, 2])

        self.assertEqual([fill.quote_value for fill in leg.fills], [60, 20])



    def test_depth20_exhaustion_is_inconclusive_and_deeper_rest_can_pass(self):

        shallow = {

            "AAAUSDT": DepthBook(((9.9, 100),), tuple((10, 0.45) for _ in range(20)), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        passed, _, legs = evaluate_depth_triangle(self.triangle, shallow, "USDT", 100, 1, 0, 3, 0)

        self.assertFalse(passed)

        self.assertTrue(legs[0].depth_inconclusive)

        deep = DepthBook(((9.9, 100),), tuple((10, 0.45) for _ in range(20)) + ((10.01, 5),), 1)

        def fetcher(environment, symbol, limit):

            self.assertEqual((environment, symbol, limit), ("testnet", "AAAUSDT", 1000))

            return deep

        confirmed, profit, confirmed_legs = asyncio.run(confirm_depth20_candidate(

            "testnet", self.triangle, shallow, legs, "USDT", 100, 1, 0, 3, 0, fetcher

        ))

        self.assertTrue(confirmed)

        self.assertGreater(profit, 1)

        self.assertFalse(confirmed_legs[0].depth_inconclusive)



    def test_deeper_rest_levels_outside_slippage_reject(self):

        shallow = {

            "AAAUSDT": DepthBook(((9.9, 100),), tuple((10, 0.45) for _ in range(20)), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, _, legs = evaluate_depth_triangle(self.triangle, shallow, "USDT", 100, 1, 0, 0.3, 0)

        deep = DepthBook(((9.9, 100),), tuple((10, 0.45) for _ in range(20)) + ((10.2, 50),), 1)

        passed, _, _ = asyncio.run(confirm_depth20_candidate(

            "testnet", self.triangle, shallow, legs, "USDT", 100, 1, 0, 0.3, 0,

            lambda *_: deep,

        ))

        self.assertFalse(passed)



    def test_complete_sweep_contains_every_configured_triangle_once(self):

        reverse = tuple(reversed(self.triangle))

        sweep = configured_triangle_sweep([self.triangle, reverse])

        self.assertEqual(len(sweep), 2)

        self.assertEqual({tuple(m.symbol for m in t) for t in sweep}, {

            tuple(m.symbol for m in self.triangle), tuple(m.symbol for m in reverse)

        })



    def test_rest_priority_rotates_to_next_best_until_recent_timer_expires(self):

        best = ("BEST1", "BEST2", "BEST3")

        second = ("NEXT1", "NEXT2", "NEXT3")

        third = ("THIRD1", "THIRD2", "THIRD3")

        candidates = [(third, 0.8), (best, 1.5), (second, 1.1), (best, 1.4)]

        self.assertEqual(select_prioritized_rest_candidate(

            candidates, {}, now=100, recently_tried_seconds=60,

        ), best)

        self.assertEqual(select_prioritized_rest_candidate(

            candidates, {best: 100}, now=130, recently_tried_seconds=60,

        ), second)

        self.assertEqual(select_prioritized_rest_candidate(

            candidates, {best: 100, second: 130}, now=161, recently_tried_seconds=60,

        ), best)



    def test_rest_priority_places_above_target_candidate_ahead_of_lower_and_negative_profit(self):

        above_target = ("ABOVE1", "ABOVE2", "ABOVE3")

        below_target = ("BELOW1", "BELOW2", "BELOW3")

        negative = ("NEG1", "NEG2", "NEG3")

        candidates = [(negative, -0.25), (below_target, 0.99), (above_target, 1.01)]

        self.assertEqual(select_prioritized_rest_candidate(

            candidates, {}, now=100, recently_tried_seconds=60,

        ), above_target)

        self.assertEqual(select_prioritized_rest_candidate(

            candidates, {above_target: 100}, now=130, recently_tried_seconds=60,

        ), below_target)

        self.assertEqual(select_prioritized_rest_candidate(

            candidates, {above_target: 100}, now=161, recently_tried_seconds=60,

        ), above_target)



    def test_rest_priority_coalesces_duplicates_and_skips_all_recent(self):

        key = ("AAA", "BBB", "CCC")

        self.assertIsNone(select_prioritized_rest_candidate(

            [(key, 1.0), (key, 2.0)], {key: 10},

            now=20, recently_tried_seconds=60,

        ))



    def test_burst_ranking_is_auditable_and_retry_expiry_restores_best_candidate(self):

        best = ("FDUSDUSDT", "APTFDUSD", "APTUSDT")

        second = ("UUSDT", "APTU", "APTUSDT")

        third = ("USDCUSDT", "XPLUSDC", "XPLUSDT")

        burst = [(third, 2.57), (second, 3.32), (best, 4.19), (best, 4.10)]

        ranked = rank_prioritized_rest_candidates(

            burst, {}, now=1000, recently_tried_seconds=600,

        )

        self.assertEqual(ranked, [(4.19, best), (3.32, second), (2.57, third)])

        ranked_during_retry = rank_prioritized_rest_candidates(

            burst, {best: 900, second: 900}, now=1000,

            recently_tried_seconds=600,

        )

        self.assertEqual(ranked_during_retry, [(2.57, third)])

        ranked_after_retry = rank_prioritized_rest_candidates(

            burst, {best: 900, second: 900}, now=1500,

            recently_tried_seconds=600,

        )

        self.assertEqual(ranked_after_retry[0], (4.19, best))



    def test_burst_selects_bounded_batch_then_rotates_to_untried(self):

        first = ("A1", "A2", "A3")

        second = ("B1", "B2", "B3")

        third = ("C1", "C2", "C3")

        fourth = ("D1", "D2", "D3")

        burst = [(third, 3.0), (first, 5.0), (fourth, 2.0), (second, 4.0)]

        selected = select_prioritized_rest_candidates(

            burst, {}, now=100, recently_tried_seconds=60, maximum=3,

        )

        self.assertEqual(selected, (first, second, third))

        rotated = select_prioritized_rest_candidates(

            burst, {key: 100 for key in selected}, now=101,

            recently_tried_seconds=60, maximum=3,

        )

        self.assertEqual(rotated, (fourth,))



    def test_handoff_freshness_rejects_mixed_websocket_generations(self):

        mixed = {

            market.symbol: DepthBook(

                ((1, 10),), ((1, 10),), 10.0,

                connection_generation=index,

            )

            for index, market in enumerate(self.triangle, 1)

        }

        passed, reason, _ = validate_handoff_freshness(

            self.triangle, mixed, 10_000, 1000, 1000,

        )

        self.assertFalse(passed)

        self.assertEqual(reason, "MIXED_WS_GENERATION")



    def test_nonblocking_scanner_handoff_submits_mixed_generation_candidate(self):

        mixed = {

            market.symbol: DepthBook(

                ((1, 10),), ((1, 10),), received / 1000,

                connection_generation=generation,

            )

            for market, received, generation in zip(

                self.triangle, (9900, 2000, 1500), (27, 26, 26),

            )

        }

        passed, reason, ages, warning = scanner_handoff_decision(

            self.triangle, mixed, now_ms=10_000,

            freshness_blocking=False, max_age_ms=3000, max_skew_ms=1000,

        )

        self.assertTrue(passed)

        self.assertEqual(reason, "EXECUTOR_REST_GATE_REQUIRED")

        self.assertEqual(ages, [100, 8000, 8500])

        self.assertEqual(warning, "MIXED_WS_GENERATION")



    def test_blocking_scanner_handoff_still_rejects_mixed_generation_candidate(self):

        mixed = {

            market.symbol: DepthBook(

                ((1, 10),), ((1, 10),), 9.9,

                connection_generation=index,

            )

            for index, market in enumerate(self.triangle, 1)

        }

        passed, reason, ages, warning = scanner_handoff_decision(

            self.triangle, mixed, now_ms=10_000,

            freshness_blocking=True, max_age_ms=3000, max_skew_ms=1000,

        )

        self.assertFalse(passed)

        self.assertEqual(reason, "MIXED_WS_GENERATION")

        self.assertEqual(ages, [])

        self.assertIsNone(warning)



    def test_recent_state_keeps_bounded_actual_evaluations_in_order(self):

        state = []

        for index in range(12):

            record_recent_check(state, {

                "evaluation_id": f"eval-{index}",

                "symbols": ["AAA", "BBB", "CCC"],

            }, limit=10)

        self.assertEqual(len(state), 10)

        self.assertEqual(state[0]["evaluation_id"], "eval-2")

        self.assertEqual(state[-1]["evaluation_id"], "eval-11")

        self.assertEqual(len({tuple(row["symbols"]) for row in state}), 1)



    def test_negative_profit_is_not_a_websocket_pass_even_when_all_legs_fill(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 100),), 1),

            "AAABBB": DepthBook(((1.9, 100),), ((2, 100),), 1),

            "BBBUSDT": DepthBook(((4.9, 100),), ((5, 100),), 1),

        }

        passed, profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0.075, 0.65, 0,

        )

        self.assertFalse(passed)

        self.assertLess(profit, 0)

        self.assertTrue(all(depth_leg_result(leg) == "PASS" for leg in legs))



    def test_catalog_translates_percent_to_usdt_and_lists_route(self):

        cfg = {"base_currency": "USDT", "trade_amount": 500, "min_profit_percent": 2,

               "minimum_net_profit_usdt": 10, "fee_percent": 0.075,

               "quantity_safety_buffer_percent": 5, "websocket_depth_levels": 20}

        catalog = build_triangle_catalog([self.triangle], cfg, "live", "run-1")

        row = catalog["triangles"][0]

        self.assertEqual(row["assets"], "USDT -> AAA -> BBB -> USDT")

        self.assertEqual(row["target_profit_usdt"], 10)

        self.assertEqual(row["trade_amount_usdt"], 500)



    def test_websocket_depth_rejects_price_outside_slippage_budget(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 5), (10.2, 100)), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        passed, _, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0, 0.3, 5

        )

        self.assertFalse(passed)

        self.assertFalse(legs[0].filled_with_buffer)



    def test_explicit_shard_resolves_each_triangle_once(self):

        markets = list(self.triangle)

        resolved, rejected = resolve_triangle_allowlist(

            [["AAAUSDT", "AAABBB", "BBBUSDT"],

             ["AAAUSDT", "AAABBB", "BBBUSDT"]],

            markets, "USDT",

        )

        self.assertEqual(len(resolved), 1)

        self.assertEqual(rejected, 1)



    def test_explicit_shard_rejects_broken_or_missing_triangle(self):

        resolved, rejected = resolve_triangle_allowlist(

            [["AAAUSDT", "BBBUSDT", "AAABBB"],

             ["AAAUSDT", "MISSING", "BBBUSDT"]],

            list(self.triangle), "USDT",

        )

        self.assertEqual(resolved, [])

        self.assertEqual(rejected, 2)



    def test_near_opportunity_keeps_highest_below_target_only(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 100),), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, _, legs = evaluate_depth_triangle(self.triangle, depths, "USDT", 100, 50, 0, 1, 0)

        best = consider_near_opportunity(None, self.triangle, 1.2, 500, 2, legs)

        self.assertEqual(best["profit_amount"], 6)

        self.assertIs(consider_near_opportunity(best, self.triangle, 1.1, 500, 2, legs), best)

        self.assertIs(consider_near_opportunity(best, self.triangle, 2.1, 500, 2, legs), best)



    def test_commodity_default_caps_requested_amount(self):

        triangle = (Market("PAXGUSDT", "PAXG", "USDT"),

                    Market("PAXGBTC", "PAXG", "BTC"),

                    Market("BTCUSDT", "BTC", "USDT"))

        cfg = {"trade_amount": 500, "asset_class_priority": ["commodity"],

               "asset_classes": {"commodity": ["PAXG", "XAUT"]},

               "trade_limits": {"default": {"minimum_trade_amount_usdt": 100,

                                               "maximum_trade_amount_usdt": 1000},

                                "commodity": {"minimum_trade_amount_usdt": 25,

                                              "maximum_trade_amount_usdt": 250}}}

        result = resolve_triangle_trade_amount(triangle, cfg)

        self.assertTrue(result["eligible"])

        self.assertEqual(result["resolved_amount_usdt"], 250)

        self.assertEqual(result["asset_class"], "commodity")



    def test_symbol_override_tightens_limits_and_never_increases_request(self):

        cfg = {"trade_amount": 80,

               "trade_limits": {"default": {"minimum_trade_amount_usdt": 50,

                                               "maximum_trade_amount_usdt": 1000}},

               "symbol_trade_limit_overrides": {"AAABBB": {"minimum_trade_amount_usdt": 60,

                                                              "maximum_trade_amount_usdt": 70}}}

        result = resolve_triangle_trade_amount(self.triangle, cfg)

        self.assertEqual(result["resolved_amount_usdt"], 70)

        self.assertTrue(result["eligible"])

        cfg["trade_amount"] = 50

        self.assertFalse(resolve_triangle_trade_amount(self.triangle, cfg)["eligible"])



    def test_final_result_passes_percentage_and_minimum_net_profit(self):

        self.assertEqual(final_depth_decision(True, 2.5, 500, 10), (True, "PASS"))



    def test_final_result_rejects_when_minimum_net_profit_fails(self):

        self.assertEqual(final_depth_decision(True, 2.5, 200, 10),

                         (False, "REJECT_MIN_NET_PROFIT"))



    def test_final_result_preserves_earlier_rejection(self):

        self.assertEqual(final_depth_decision(False, 1.0, 500, 10), (False, "REJECT"))



    def test_final_result_minimum_net_profit_equality_is_inclusive(self):

        self.assertEqual(final_depth_decision(True, 2.0, 500, 10), (True, "PASS"))



    def test_final_result_rejects_capped_commodity_trade(self):

        self.assertEqual(final_depth_decision(True, 2.5, 250, 10),

                         (False, "REJECT_MIN_NET_PROFIT"))



    def test_complete_sweep_updates_timestamp(self):

        self.assertEqual(complete_sweep_timestamp("old", 410, 410, "new"), "new")



    def test_partial_sweep_preserves_timestamp(self):

        self.assertEqual(complete_sweep_timestamp("old", 410, 409, "new"), "old")



    def test_multiple_skips_preserve_timestamp(self):

        self.assertEqual(complete_sweep_timestamp("old", 410, 390, "new"), "old")



    def test_complete_sweep_recovers_after_partial_sweep(self):

        after_partial = complete_sweep_timestamp("old", 410, 409, "partial")

        self.assertEqual(complete_sweep_timestamp(after_partial, 410, 410, "recovered"),

                         "recovered")



    def test_lifetime_coverage_is_independent_of_current_partial_sweep(self):

        lifetime_coverage = {f"triangle-{index}" for index in range(410)}

        timestamp = complete_sweep_timestamp("old", 410, 409, "new")

        self.assertEqual(len(lifetime_coverage), 410)

        self.assertEqual(timestamp, "old")



    def test_empty_expected_collection_does_not_claim_complete_sweep(self):

        self.assertEqual(complete_sweep_timestamp("old", 0, 0, "new"), "old")



    def test_accumulated_sweep_completes_across_multiple_iterations(self):

        expected = {("A", "B", "C"), ("D", "E", "F"), ("G", "H", "I")}

        timestamp, covered, completed = accumulate_sweep_coverage(

            expected, set(), [("A", "B", "C")], "old", "first",

        )

        self.assertEqual(timestamp, "old")

        self.assertFalse(completed)

        timestamp, covered, completed = accumulate_sweep_coverage(

            expected, covered, [("D", "E", "F"), ("G", "H", "I")], timestamp, "second",

        )

        self.assertEqual(timestamp, "second")

        self.assertTrue(completed)

        self.assertEqual(covered, set())



    def test_accumulated_sweep_does_not_double_count_or_accept_unknown_triangle(self):

        expected = {("A", "B", "C"), ("D", "E", "F")}

        timestamp, covered, completed = accumulate_sweep_coverage(

            expected, {("A", "B", "C")}, [("A", "B", "C"), ("X", "Y", "Z")], "old", "new",

        )

        self.assertEqual(timestamp, "old")

        self.assertEqual(covered, {("A", "B", "C")})

        self.assertFalse(completed)



    def test_sweep_blockers_identify_missing_and_stale_books(self):

        expected = {("AAA", "BBB", "CCC"), ("DDD", "EEE", "FFF")}

        books = {

            "AAA": book(1, 1, 1, 1),

            "BBB": book(1, 1, 1, 1),

            "DDD": BookTicker(1, 1, 1, 1, 90.0),

            "EEE": BookTicker(1, 1, 1, 1, 99.0),

            "FFF": BookTicker(1, 1, 1, 1, 99.0),

        }

        blockers = sweep_blockers(expected, set(), books, 100.0, 5.0)

        by_triangle = {item["triangle"]: item for item in blockers}

        self.assertEqual(by_triangle["AAA>BBB>CCC"]["reason"], "MISSING_BOOK")

        self.assertEqual(by_triangle["AAA>BBB>CCC"]["missing_symbols"], ["CCC"])

        self.assertEqual(by_triangle["DDD>EEE>FFF"]["reason"], "STALE_BOOK")

        self.assertEqual(by_triangle["DDD>EEE>FFF"]["stale_symbols"][0]["symbol"], "DDD")



    def test_development_config_enables_controlled_rest_depth_fallback(self):

        config = json.loads(Path(__file__).with_name("config.example.json").read_text(encoding="utf-8"))

        self.assertIs(config["advanced_rest_depth_fallback_enabled"], True)

        self.assertEqual(config["rest_depth_fallback_stages"], [1000])

        self.assertIs(config["rest_execution_confirmation_required"], True)

        self.assertIs(config["scanner_handoff_freshness_blocking"], False)

        self.assertEqual(config["rest_execution_max_book_age_ms"], 3000)

        self.assertEqual(config["rest_execution_max_book_skew_ms"], 1000)



    def test_rest_execution_gate_accepts_three_fresh_books(self):

        books = {

            market.symbol: DepthBook(((1, 1),), ((1, 1),), received / 1000)

            for market, received in zip(self.triangle, (9900, 9700, 9500))

        }

        passed, reason, ages = validate_rest_execution_freshness(

            self.triangle, books, now_ms=10000, max_age_ms=3000, max_skew_ms=1000,

        )

        self.assertTrue(passed)

        self.assertEqual(reason, "FRESH_REST_EXECUTION_BOOKS")

        self.assertEqual(ages, [100, 300, 500])



    def test_rest_execution_gate_rejects_stale_leg_and_reports_all_ages(self):

        books = {

            market.symbol: DepthBook(((1, 1),), ((1, 1),), received / 1000)

            for market, received in zip(self.triangle, (3900, 8625, 8618))

        }

        passed, reason, ages = validate_rest_execution_freshness(

            self.triangle, books, now_ms=9907, max_age_ms=3000, max_skew_ms=1000,

        )

        self.assertFalse(passed)

        self.assertEqual(reason, "STALE_REST_EXECUTION_BOOK")

        self.assertEqual(ages, [6007, 1282, 1289])



    def test_rest_execution_gate_rejects_missing_leg(self):

        books = {

            self.triangle[0].symbol: DepthBook(((1, 1),), ((1, 1),), 9.9),

            self.triangle[1].symbol: DepthBook(((1, 1),), ((1, 1),), 9.8),

        }

        passed, reason, ages = validate_rest_execution_freshness(

            self.triangle, books, now_ms=10000, max_age_ms=3000, max_skew_ms=1000,

        )

        self.assertFalse(passed)

        self.assertEqual(reason, "REST_EXECUTION_BOOK_MISSING")

        self.assertEqual(ages, [])



    def test_handoff_freshness_accepts_recent_coherent_books(self):

        depths = {

            market.symbol: DepthBook(((1, 1),), ((1, 1),), received / 1000)

            for market, received in zip(self.triangle, (9900, 9700, 9500))

        }

        passed, reason, ages = validate_handoff_freshness(

            self.triangle, depths, now_ms=10000, max_age_ms=1000, max_skew_ms=500,

        )

        self.assertTrue(passed)

        self.assertEqual(reason, "FRESH")

        self.assertEqual(ages, [100, 300, 500])



    def test_handoff_freshness_rejects_old_leg_without_affecting_others(self):

        depths = {

            market.symbol: DepthBook(((1, 1),), ((1, 1),), received / 1000)

            for market, received in zip(self.triangle, (9900, 7000, 9800))

        }

        passed, reason, ages = validate_handoff_freshness(

            self.triangle, depths, now_ms=10000, max_age_ms=1000, max_skew_ms=500,

        )

        self.assertFalse(passed)

        self.assertEqual(reason, "STALE_HANDOFF_BOOK")

        self.assertEqual(ages, [100, 3000, 200])



    def test_handoff_freshness_rejects_skew_even_when_each_book_is_recent(self):

        depths = {

            market.symbol: DepthBook(((1, 1),), ((1, 1),), received / 1000)

            for market, received in zip(self.triangle, (9900, 9400, 9800))

        }

        passed, reason, _ = validate_handoff_freshness(

            self.triangle, depths, now_ms=10000, max_age_ms=1000, max_skew_ms=250,

        )

        self.assertFalse(passed)

        self.assertEqual(reason, "SKEWED_HANDOFF_BOOKS")



    def test_handoff_rejection_warning_is_throttled_per_triangle(self):

        state = {}

        first = ("A", "B", "C")

        second = ("D", "E", "F")

        self.assertTrue(should_log_handoff_rejection(state, first, 100.0, 60.0))

        self.assertFalse(should_log_handoff_rejection(state, first, 159.9, 60.0))

        self.assertTrue(should_log_handoff_rejection(state, second, 101.0, 60.0))

        self.assertTrue(should_log_handoff_rejection(state, first, 160.0, 60.0))



    def test_depth_audit_exposes_all_three_legs_and_fulfilment_facts(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 6), (10.005, 5)), 1),

            "AAABBB": DepthBook(((2, 20),), ((2.1, 20),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, _, legs = evaluate_depth_triangle(self.triangle, depths, "USDT", 100, 1, 0, 0.3, 5)

        state = depth_legs_state(legs)

        text = format_depth_legs(legs)

        self.assertEqual(len(state), 3)

        self.assertIn("LEG1 symbol=AAAUSDT side=BUY result=PASS", text)

        self.assertIn("best_price=10.00000000", text)

        self.assertIn("effective_fill_price=", text)

        self.assertIn("worst_price=", text)

        self.assertIn("required_input=", text)

        self.assertIn("consumed_input=", text)

        self.assertIn("buffered_required=", text)

        self.assertTrue(state[0]["qty_filled"])

        self.assertTrue(state[0]["buffer_filled"])

        self.assertEqual(state[0]["levels_used"], 2)

        self.assertEqual(len(state[0]["fills"]), 2)

        self.assertAlmostEqual(

            sum(fill["consumed_qty_percent"] for fill in state[0]["fills"]), 100.0,

        )

        self.assertEqual(state[0]["best_price"], 10)

        self.assertEqual(state[0]["worst_price"], 10.005)

        self.assertGreater(state[0]["best_to_worst_percent"], 0)



    def test_depth_audit_reports_explicit_failing_leg_reason(self):

        leg = depth_conversion_leg(

            Market("AAAUSDT", "AAA", "USDT"),

            DepthBook((), ((10, 5), (10.2, 100)), 1),

            "USDT", 100, 0, 0.1, 5,

        )

        self.assertEqual(depth_leg_result(leg), "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT")



    def test_required_quantity_filled_but_safety_buffer_missing_has_distinct_reason(self):

        leg = depth_conversion_leg(

            Market("AAAUSDT", "AAA", "USDT"),

            DepthBook((), ((10, 10), (10.2, 100)), 1),

            "USDT", 100, 0, 0.1, 5,

        )

        self.assertTrue(leg.input_filled)

        self.assertFalse(leg.buffer_filled)

        self.assertEqual(depth_leg_result(leg), "REJECT_QUANTITY_BUFFER_NOT_MET")



    def test_exhausted_returned_depth_without_crossing_price_limit_is_inconclusive(self):

        leg = depth_conversion_leg(

            Market("AAAUSDT", "AAA", "USDT"),

            DepthBook((), ((10, 5),), 1),

            "USDT", 100, 0, 0.1, 5,

        )

        self.assertFalse(leg.stopped_by_slippage)

        self.assertEqual(depth_leg_result(leg), "REST_DEPTH_INCONCLUSIVE")



    def test_leg2_slippage_rejection_marks_leg3_not_evaluated(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 100),), 1),

            "AAABBB": DepthBook(((2, 5), (1.9, 100)), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        passed, profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0.075, 0.1, 5,

        )

        record = build_triangle_audit_record(

            opportunity_id="leg2-boundary", timestamp_utc="2026-09-13T03:14:56Z",

            triangle=self.triangle, base_currency="USDT", trade_amount=100,

            target_profit_percent=1, minimum_net_profit=1, fee_percent=0.075,

            top_profit_percent=1.1, ws_profit_percent=profit, ws_legs=legs,

            final_profit_percent=profit, final_legs=legs,

            final_source="WEBSOCKET_DEPTH20", decision="REJECT",

            rest_selection={

                "policy": "HIGHEST_BOOK_TICKER_PROFIT_ELIGIBLE_THIS_SWEEP",

                "candidate_rank": 2, "candidate_profit_percent": 1.1,

                "selected": False, "selected_triangle": "X>Y>Z",

                "selected_profit_percent": 2.2,

            },

        )

        self.assertFalse(passed)

        self.assertEqual(record["executive_summary"]["failed_leg"], 2)

        self.assertEqual(

            record["executive_summary"]["failure_reason"],

            "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT",

        )

        self.assertEqual(

            record["executive_summary"]["leg_statuses"],

            ["PASS", "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT", "NOT_EVALUATED"],

        )

        self.assertEqual(record["rest_selection"]["candidate_rank"], 2)

        self.assertEqual(record["rest_selection"]["selected_triangle"], "X>Y>Z")



    def test_triangle_audit_reconciles_fill_ledger_and_identifies_failed_leg(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 6), (10.005, 5)), 1),

            "AAABBB": DepthBook(((2, 20),), ((2.1, 20),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 25, 0.075, 0.3, 5,

        )

        top_legs = evaluate_triangle(

            self.triangle,

            {

                "AAAUSDT": book(9.9, 100, 10, 100),

                "AAABBB": book(2, 100, 2.1, 100),

                "BBBUSDT": book(6, 100, 6.1, 100),

            },

            "USDT", 100, 25, 0.075,

        ).legs

        record = build_triangle_audit_record(

            opportunity_id="audit-1", timestamp_utc="2026-09-12T00:00:00Z",

            triangle=self.triangle, base_currency="USDT", trade_amount=100,

            target_profit_percent=25, minimum_net_profit=25, fee_percent=0.075,

            top_profit_percent=20, ws_profit_percent=profit, ws_legs=legs,

            final_profit_percent=profit, final_legs=legs,

            final_source="WEBSOCKET_DEPTH20", decision="REJECT_MINIMUM_PROFIT",

            recomputed_top_profit_percent=19.5,

            book_ticker_ages_ms=[1, 2, 3],

            websocket_book_ages_ms=[10, 20, 30],

            top_legs=top_legs,

        )

        summary = record["executive_summary"]

        self.assertAlmostEqual(summary["final_amount"], 100 * (1 + profit / 100))

        self.assertAlmostEqual(summary["net_profit"], summary["final_amount"] - 100)

        self.assertIsNone(summary["failed_leg"])

        self.assertEqual(summary["failed_stage"], "FINAL_PROFIT_CHECK")

        self.assertEqual(summary["failure_reason"], "TARGET_PROFIT_NOT_MET")

        self.assertIsNone(record["top_of_book"]["recomputed_profit_percent"])

        self.assertIsNone(record["top_of_book"]["profit_delta_percent"])

        self.assertEqual(record["top_of_book"]["book_ticker_ages_ms"], [1, 2, 3])

        self.assertEqual(record["top_of_book"]["depth_book_ages_ms"], [10, 20, 30])

        self.assertEqual(

            [leg["book_age_ms"] for leg in record["top_of_book"]["legs"]],

            [1, 2, 3],

        )

        first = record["final_legs"][0]

        self.assertEqual(first["asset_in"], "USDT")

        self.assertEqual(first["asset_out"], "AAA")

        self.assertAlmostEqual(

            sum(fill["quote_value"] for fill in first["fills"]),

            first["fill_reconciliation"]["quote_value"],

        )



    def test_triangle_audit_money_always_comes_from_final_leg_ledger(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 100),), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, actual_profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0.075, 3, 5,

        )

        record = build_triangle_audit_record(

            opportunity_id="ledger-truth", timestamp_utc="2026-09-13T00:00:00Z",

            triangle=self.triangle, base_currency="USDT", trade_amount=100,

            target_profit_percent=1, minimum_net_profit=1, fee_percent=0.075,

            top_profit_percent=20, ws_profit_percent=actual_profit, ws_legs=legs,

            final_profit_percent=0.0, final_legs=legs,

            final_source="WEBSOCKET_DEPTH20", decision="PASS",

            rest_status="REST_ERROR",

        )

        expected_final = legs[-1].qty_out

        self.assertAlmostEqual(record["executive_summary"]["final_amount"], expected_final)

        self.assertAlmostEqual(record["executive_summary"]["net_profit"], expected_final - 100)

        self.assertAlmostEqual(

            record["executive_summary"]["net_profit_percent"],

            (expected_final / 100 - 1) * 100,

        )



    def test_incomplete_triangle_reports_no_profit_instead_of_minus_one_hundred(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 1),), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0.075, 0.3, 5,

        )

        record = build_triangle_audit_record(

            opportunity_id="incomplete", timestamp_utc="2026-09-12T00:00:00Z",

            triangle=self.triangle, base_currency="USDT", trade_amount=100,

            target_profit_percent=1, minimum_net_profit=1, fee_percent=0.075,

            top_profit_percent=2, ws_profit_percent=profit, ws_legs=legs,

            final_profit_percent=profit, final_legs=legs,

            final_source="REST_DEPTH100", decision="REJECT",

        )

        summary = record["executive_summary"]

        self.assertFalse(summary["calculation_complete"])

        self.assertIsNone(summary["final_amount"])

        self.assertIsNone(summary["net_profit"])

        self.assertIsNone(summary["net_profit_percent"])

        self.assertEqual(summary["leg_statuses"][1:], ["NOT_EVALUATED", "NOT_EVALUATED"])

        self.assertEqual(len(record["calculations"]["final"]["legs"]), 1)

        self.assertIsNone(record["calculations"]["final"]["final_amount"])



    def test_triangle_audit_persists_scanner_gate_timing(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 100),), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0.075, 3, 0,

        )

        timing = {

            "evaluation_started_at_utc": "2026-09-25T00:00:00.000Z",

            "book_ticker_completed_at_utc": "2026-09-25T00:00:00.001Z",

            "book_ticker_calculation_ms": 1.0,

            "ws_depth_started_at_utc": "2026-09-25T00:00:00.001Z",

            "ws_depth_completed_at_utc": "2026-09-25T00:00:00.003Z",

            "ws_depth_calculation_ms": 2.0,

            "rest_fallback_started_at_utc": "2026-09-25T00:00:00.003Z",

            "rest_fallback_completed_at_utc": "2026-09-25T00:00:00.103Z",

            "rest_fallback_total_ms": 100.0,

            "scanner_total_ms": 104.0,

        }

        record = build_triangle_audit_record(

            opportunity_id="timed", timestamp_utc="2026-09-25T00:00:00.104Z",

            triangle=self.triangle, base_currency="USDT", trade_amount=100,

            target_profit_percent=1, minimum_net_profit=1, fee_percent=0.075,

            top_profit_percent=2, ws_profit_percent=profit, ws_legs=legs,

            final_profit_percent=profit, final_legs=legs,

            final_source="REST_DEPTH100", decision="REJECT",

            scanner_stage_timing=timing,

        )

        for key, value in timing.items():

            self.assertEqual(record["timeline"][key], value)



    def test_rest_global_cooldown_has_no_rest_leg_or_level_evidence(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 1),), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0.075, 0.3, 5,

        )

        record = build_triangle_audit_record(

            opportunity_id="cooldown", timestamp_utc="2026-09-12T00:00:00Z",

            triangle=self.triangle, base_currency="USDT", trade_amount=100,

            target_profit_percent=1, minimum_net_profit=1, fee_percent=0.075,

            top_profit_percent=2, ws_profit_percent=profit, ws_legs=legs,

            final_profit_percent=profit, final_legs=legs,

            final_source="WEBSOCKET_DEPTH20", decision="REJECT",

            rest_status="REST_DEPTH_GLOBAL_COOLDOWN", rest_attempts=[],

        )

        self.assertEqual(record["rest"]["status"], "REST_DEPTH_GLOBAL_COOLDOWN")

        self.assertFalse(record["rest"]["evaluated"])

        self.assertEqual(record["rest"]["legs"], [])

        self.assertEqual(record["rest_attempts"], [])



    def test_recomputed_depth_top_profit_uses_three_depth_level_one_prices(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 100),), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        result = evaluate_depth_top_triangle(self.triangle, depths, "USDT", 100, 0)

        self.assertAlmostEqual(result.final_amount, 120)

        self.assertAlmostEqual(result.profit_percent, 20)



    def test_schema_v2_labels_independent_profit_sources(self):

        depths = {

            "AAAUSDT": DepthBook(((9.9, 100),), ((10, 100),), 1),

            "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

            "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

        }

        _, profit, legs = evaluate_depth_triangle(

            self.triangle, depths, "USDT", 100, 1, 0.075, 3, 0,

        )

        record = build_triangle_audit_record(

            opportunity_id="sources", timestamp_utc="2026-09-17T00:00:01.000Z",

            triangle=self.triangle, base_currency="USDT", trade_amount=100,

            target_profit_percent=1, minimum_net_profit=1, fee_percent=0.075,

            top_profit_percent=1.5, recomputed_top_profit_percent=-1.0,

            ws_profit_percent=profit, ws_legs=legs,

            final_profit_percent=profit, final_legs=legs,

            final_source="WEBSOCKET_DEPTH20", decision="REJECT",

            candidate_created_at_utc="2026-09-17T00:00:00.000Z",

            candidate_to_final_decision_ms=1000.0,

            ws_connection_context={

                "state": "CONNECTING", "connection_generation": 7,

                "candidate_during_recovery": True,

                "last_disconnect_reason": "test reconnect",

            },

            top_legs=evaluate_triangle(self.triangle, {

                "AAAUSDT": book(9.9, 100, 10, 100),

                "AAABBB": book(2, 100, 2.1, 100),

                "BBBUSDT": book(6, 100, 6.1, 100),

            }, "USDT", 100, 1, 0.075).legs,

            depth_top_legs=evaluate_depth_top_triangle(

                self.triangle, depths, "USDT", 100, 0.075,

            ).legs,

        )

        self.assertEqual(record["schema_version"], 2)

        self.assertAlmostEqual(

            record["calculations"]["ws_book_ticker_top"]["profit_percent"],

            record["calculations"]["ws_book_ticker_top"]["net_profit"],

        )

        self.assertAlmostEqual(

            record["calculations"]["ws_depth20_level1"]["profit_percent"],

            record["calculations"]["ws_depth20_level1"]["net_profit"],

        )

        self.assertEqual(record["top_of_book"]["upstream_reported_profit_percent"], 1.5)

        self.assertEqual(record["calculations"]["ws_book_ticker_top"]["source"], "WS_BOOK_TICKER")

        self.assertEqual(record["timeline"]["candidate_to_final_decision_ms"], 1000.0)

        self.assertTrue(record["ws_connection_context"]["candidate_during_recovery"])

        self.assertEqual(record["ws_connection_context"]["connection_generation"], 7)

        for stage in ("ws_book_ticker_top", "ws_depth20_level1", "ws_depth20_executable", "final"):

            calculation = record["calculations"][stage]

            self.assertEqual(len(calculation["legs"]), 3)

            self.assertIsNotNone(calculation["final_amount"])

            self.assertAlmostEqual(

                calculation["net_profit"], calculation["final_amount"] - 100,

            )

        self.assertEqual(record["calculations"]["rest_depth_executable"]["legs"], [])

        self.assertIsNone(record["calculations"]["rest_depth_executable"]["final_amount"])



    def test_stream_snapshot_preserves_update_id_receive_time_and_generation(self):

        books, depths = {}, {}

        stats = {"messages": 0, "depth_messages": 0, "invalid_messages": 0}

        process_stream_payload(

            {"stream": "aaausdt@depth20@100ms", "data": {

                "lastUpdateId": 123, "bids": [["9.9", "2"]],

                "asks": [["10", "3"]],

            }}, books, depths, stats, {"connection_generation": 7},

        )

        snapshot = source_snapshot_row(

            source="WS_DEPTH20", symbol="AAAUSDT", leg=1,

            book=depths["AAAUSDT"], candidate_wall_time=depths["AAAUSDT"].received_at,

        )

        self.assertEqual(snapshot["source_update_id"], 123)

        self.assertEqual(snapshot["connection_generation"], 7)

        self.assertIsNotNone(snapshot["local_received_at_utc"])

        self.assertIsNone(snapshot["exchange_event_at_utc"])



    def test_rest_timeline_uses_observed_request_metadata(self):

        observed = DepthBook(

            ((9.9, 1),), ((10, 1),), 1,

            source_update_id=55,

            request_started_at_utc="2026-09-17T00:00:00.000Z",

            response_received_at_utc="2026-09-17T00:00:00.020Z",

            parsed_at_utc="2026-09-17T00:00:00.021Z",

            request_rtt_ms=21.0, http_status=200,

        )

        rows = rest_request_timeline_rows([{"depth": 100, "books": {"AAAUSDT": observed}}])

        self.assertEqual(rows[0]["source_update_id"], 55)

        self.assertEqual(rows[0]["rtt_ms"], 21.0)

        self.assertEqual(rows[0]["http_status"], 200)





if __name__ == "__main__":

    unittest.main()

