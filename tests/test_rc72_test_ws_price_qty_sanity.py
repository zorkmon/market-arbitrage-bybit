import unittest, sys, asyncio, types, json, tempfile

from unittest.mock import patch

from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(ROOT/"src/arbitrage_dashboard_v0_1"),str(ROOT/"src/bybit_ws_sanity_v0_2")]

import dashboard

from dashboard import nonnegative_timing_values, calculation_integrity_errors

from dashboard_data import *

from ws_price_qty_sanity import *

from verify_transaction_audits import verify_record



def book(bid, bid_qty, ask, ask_qty):

    return BookTicker(bid, bid_qty, ask, ask_qty, 0)



class RC72TriangleFilterTests(unittest.IsolatedAsyncioTestCase):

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



    def test_bounded_audit_retains_indexed_rotations(self):

        with tempfile.TemporaryDirectory() as value:

            path = Path(value) / "audit.jsonl"

            for index in range(8):

                append_bounded_audit(

                    path,

                    {"opportunity_id": f"op-{index}", "executive_summary": {

                        "decision": "REJECT", "calculation_complete": True,

                    }},

                    max_bytes=1,

                    max_backups=3,

                )

            self.assertTrue(path.exists())

            self.assertTrue(path.with_suffix(".jsonl.1").exists())

            self.assertTrue(path.with_suffix(".jsonl.2").exists())

            self.assertTrue(path.with_suffix(".jsonl.3").exists())

            retained = []

            for candidate in [path] + [path.with_suffix(f".jsonl.{i}") for i in range(1, 4)]:

                retained.extend(json.loads(line)["opportunity_id"]

                                for line in candidate.read_text(encoding="utf-8").splitlines())

            self.assertEqual(retained, ["op-7", "op-6", "op-5", "op-4"])



    def test_depth20_bulk_branch_exposes_the_ratio_used_by_logging(self):

        mode, ratio = depth20_recovery_decision(41, 100, 0.4)

        self.assertEqual(mode, "BULK")

        self.assertAlmostEqual(ratio, 0.41)



    def test_executor_direct_inconclusive_gate2_hands_off_to_gate3_rest(self):

        self.assertEqual(

            executor_direct_gate2_route(True, DROP_SOURCE_UNHEALTHY),

            EXECUTOR_DIRECT_TERMINAL,

        )

        mode, reason = classify_gate2_decision(

            False, "GATE2_REFRESH_TIMEOUT:STALE_DEPTH20", (), -100.0,

            1000.0, 0.1, 1.0,

        )

        self.assertEqual(mode, DEEP_REST_REQUIRED)

        self.assertEqual(reason, "GATE2_REFRESH_TIMEOUT:STALE_DEPTH20")

        self.assertEqual(

            executor_direct_gate2_route(True, mode),

            EXECUTOR_DIRECT_HANDOFF,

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





    def test_book_refresh_failure_storm_is_coalesced_behind_backoff(self):

        async def exercise():

            calls = []



            async def fail(*_args, **_kwargs):

                calls.append(1)

                raise RuntimeError("HTTP 403")



            state = {

                "retry_initial_seconds": 60.0,

                "retry_max_seconds": 60.0,

                "warning_cooldown_seconds": 300.0,

            }

            with patch("ws_price_qty_sanity.refresh_book_tickers_ws", fail):

                results = await asyncio.gather(*[

                    refresh_book_tickers_safely(

                        "wss://test.invalid", {"AAAUSDT"}, {},

                        __import__("logging").getLogger("test"), 7, state,

                    )

                    for _ in range(5)

                ])

            self.assertEqual(results, [0, 0, 0, 0, 0])

            self.assertEqual(len(calls), 1)

            self.assertEqual(state["consecutive_failures"], 1)

            self.assertEqual(state["suppressed_attempts"], 4)



        asyncio.run(exercise())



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



    def test_every_complete_gate_calculation_reconciles_amount_net_and_percent(self):

        top_result = evaluate_triangle(self.triangle, {

            "AAAUSDT": book(9.9, 100, 10, 100),

            "AAABBB": book(2, 100, 2.1, 100),

            "BBBUSDT": book(6, 100, 6.1, 100),

        }, "USDT", 100, 1, 0.075)

        flow = calculation_flow(top_leg_flow_rows(top_result.legs), 100)

        self.assertEqual(calculation_flow_errors(flow, 100), [])

        self.assertAlmostEqual(flow["net_profit"], flow["final_amount"] - 100)

        self.assertAlmostEqual(flow["profit_percent"], flow["net_profit"])





    def test_release_audit_verifier_rejects_production_mixed_snapshot_shape(self):

        malformed = {

            "opportunity_id": "production-regression",

            "executive_summary": {"starting_amount": 1000.0},

            "calculations": {"ws_book_ticker_top": {

                "final_amount": 994.07890124,

                "net_profit": -5.92109876,

                "profit_percent": 0.607985,

            }},

            "rest": {"evaluated": False, "legs": []},

            "rest_attempts": [],

            "final_legs": [],

        }

        failures = verify_record(malformed, 1)

        self.assertTrue(any("profit_percent" in failure for failure in failures))





class RC72ProjectedProfitLogValueTests(unittest.IsolatedAsyncioTestCase):

    def test_execution_handoff_failure_preserves_structured_pool_reason(self):

        self.assertEqual(

            execution_handoff_failure_reason(

                "EXECUTOR_RATE_LIMITED: shared REST IP-weight budget used=390"

            ),

            "EXECUTOR_RATE_LIMITED",

        )

        self.assertEqual(

            execution_handoff_failure_reason("ws://executor-2=EXECUTOR_BUSY"),

            "EXECUTOR_BUSY",

        )

        self.assertEqual(

            execution_handoff_failure_reason("connection closed"),

            "EXECUTOR_UNAVAILABLE",

        )



