import asyncio

import json

import tempfile

import types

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

    select_loop_best, refresh_book_tickers_safely, schedule_stale_book_refresh,

    projected_profit_log_values,

    gate1_source_readiness,

    gate2_source_readiness, classify_gate2_decision,

    executor_direct_gate2_route,

    WS_FAST_PATH, DEEP_REST_REQUIRED, DROP_SOURCE_UNHEALTHY, DROP_NET_BELOW_TARGET,

    DROP_QUANTITY_BUFFER_NOT_MET,

    EXECUTOR_DIRECT_HANDOFF, EXECUTOR_DIRECT_TERMINAL, LEGACY_SCANNER_PATH,

    resolve_automatic_minimum_net_profit,

    stream_book_tickers,

)





def book(bid, bid_qty, ask, ask_qty):

    return BookTicker(bid, bid_qty, ask, ask_qty, 1.0)





class RC52UpstreamTests(unittest.TestCase):
    def setUp(self):
        self.triangle = (Market('AAAUSDT','AAA','USDT'), Market('AAABBB','AAA','BBB'), Market('BBBUSDT','BBB','USDT'))
        self.profitable_books = {'AAAUSDT':book(9.9,100,10,100),'AAABBB':book(2,100,2.1,100),'BBBUSDT':book(6,100,6.1,100)}
    def test_executor_direct_terminal_gate2_never_enters_legacy_scanner_rest(self):

            self.assertEqual(

                executor_direct_gate2_route(True, DROP_SOURCE_UNHEALTHY),

                EXECUTOR_DIRECT_TERMINAL,

            )

            self.assertEqual(

                executor_direct_gate2_route(True, WS_FAST_PATH),

                EXECUTOR_DIRECT_HANDOFF,

            )

            self.assertEqual(

                executor_direct_gate2_route(True, DEEP_REST_REQUIRED),

                EXECUTOR_DIRECT_HANDOFF,

            )

            self.assertEqual(

                executor_direct_gate2_route(False, DROP_SOURCE_UNHEALTHY),

                LEGACY_SCANNER_PATH,

            )



    def test_stale_book_refresh_normalizes_symbol_set_to_json_array(self):

            captured = {}

    

            async def capture(_endpoint, symbols, _books, _generation):

                captured["symbols"] = symbols

                return len(symbols)

    

            with patch("ws_price_qty_sanity.refresh_book_tickers_ws", capture):

                refreshed = asyncio.run(refresh_book_tickers_safely(

                    "wss://test.invalid", {"BBBUSDT", "AAAUSDT"}, {},

                    __import__("logging").getLogger("test"), 7,

                ))

            self.assertEqual(refreshed, 2)

            self.assertEqual(captured["symbols"], ["AAAUSDT", "BBBUSDT"])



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



    def test_gate2_enforces_ready_generation_age_skew_and_lineage(self):

            now = 100.0

            depths = {

                market.symbol: DepthBook(

                    bids=((1.0, 1000.0),), asks=((1.01, 1000.0),),

                    received_at=now - 0.05, source_update_id=10 + index,

                    connection_generation=4,

                )

                for index, market in enumerate(self.triangle)

            }

            context = {"state": "READY", "connection_generation": 4}

            self.assertEqual(

                gate2_source_readiness(self.triangle, depths, context, now, 1000, 500),

                (True, "READY", [50, 50, 50]),

            )

            bad = dict(depths)

            original = bad[self.triangle[1].symbol]

            bad[self.triangle[1].symbol] = DepthBook(

                original.bids, original.asks, original.received_at,

                source_update_id=None, connection_generation=4,

            )

            self.assertEqual(

                gate2_source_readiness(self.triangle, bad, context, now, 1000, 500)[1],

                "MISSING_DEPTH_UPDATE_ID",

            )



    def test_gate2_routes_top20_input_exhaustion_and_buffer_failure_to_rest(self):

            market = Market("AAAUSDT", "AAA", "USDT", "0.001")

            exhausted = depth_conversion_leg(

                market,

                DepthBook(bids=((0.9, 1.0),), asks=((1.0, 10.0),), received_at=1),

                "USDT", 100.0, 0.0, 1.0, 0.0,

            )

            mode, reason = classify_gate2_decision(

                True, "READY", (exhausted,), -100.0, 100.0, 0.5, 0.0,

            )

            self.assertEqual((mode, reason),

                             (DEEP_REST_REQUIRED, "TOP1000_EXHAUSTED_BEFORE_REQUIRED_QTY"))

    

            buffer_only = depth_conversion_leg(

                market,

                DepthBook(bids=((0.9, 1.0),), asks=((1.0, 100.5),), received_at=1),

                "USDT", 100.0, 0.0, 1.0, 1.0,

            )

            mode, _ = classify_gate2_decision(

                True, "READY", (buffer_only,), -100.0, 100.0, 0.5, 0.0,

            )

            self.assertEqual(mode, DEEP_REST_REQUIRED)



    def test_complete_gate2_profit_failure_uses_fresh_rest_recheck(self):

            passed, profit, legs = evaluate_depth_triangle(

                self.triangle,

                {

                    "AAAUSDT": DepthBook(asks=((10, 100),), bids=((9.9, 100),), received_at=1),

                    "AAABBB": DepthBook(asks=((2.1, 100),), bids=((2, 100),), received_at=1),

                    "BBBUSDT": DepthBook(asks=((5.1, 100),), bids=((5, 100),), received_at=1),

                },

                "USDT", 100, 10.0, 0.0, 1.0, 0.0,

            )

            self.assertFalse(passed)

            mode, reason = classify_gate2_decision(

                True, "READY", legs, profit, 100, 10.0, 0.0,

            )

            self.assertEqual((mode, reason), (DEEP_REST_REQUIRED, "TARGET_PROFIT_NOT_MET"))



    def test_market_websocket_keepalive_config_must_be_positive(self):
            import bybit_public
            config = json.loads(Path(__file__).with_name("config.example.json").read_text(encoding="utf-8"))
            config["websocket_ping_interval_seconds"] = 0

            with self.assertRaisesRegex(ValueError, "ping_interval"):

                validate_config(config, bybit_public)
            config["websocket_ping_interval_seconds"] = 20

            config["websocket_ping_timeout_seconds"] = 0

            with self.assertRaisesRegex(ValueError, "ping_timeout"):

                validate_config(config, bybit_public)


    def test_scanner_state_publishes_shared_execution_agent_pool_health(self):

            source = Path(__file__).with_name("ws_price_qty_sanity.py").read_text(

                encoding="utf-8"

            )

            self.assertIn('"execution_agent_pool": (', source)

            self.assertIn("execution_transport.health() if execution_transport else {}", source)



    def test_terminal_handoff_paths_are_coalesced_before_scanner_continues(self):

            source = Path(__file__).with_name("ws_price_qty_sanity.py").read_text(encoding="utf-8")

            freshness_block = source.split("if not handoff_ok:", 1)[1].split(

                'audit_record["handoff_status"] = "PENDING"', 1

            )[0]

            unavailable_block = source.split("except Exception as exc:", 1)[1].split(

                "else:\n                                outbox_path", 1

            )[0]

            self.assertIn("seen_opportunities.add(key)", freshness_block)

            self.assertIn("seen_opportunities.add(key)", unavailable_block)



    def test_incomplete_depth_route_is_reported_as_not_available(self):

            depths = {

                "AAAUSDT": DepthBook(((9.9, 100),), ((10, 1),), 1),

                "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

                "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

            }

            _, profit, legs = evaluate_depth_triangle(

                (Market("AAAUSDT", "AAA", "USDT"),

                 Market("AAABBB", "AAA", "BBB"),

                 Market("BBBUSDT", "BBB", "USDT")),

                depths, "USDT", 100, 1, 0.075, 0.3, 5,

            )

            self.assertEqual(projected_profit_log_values(legs, profit, 100), ("N/A", "N/A"))

