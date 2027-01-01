import sys,unittest

from pathlib import Path

R=Path(__file__).resolve().parents[1]

sys.path.insert(0,str(R/'src/bybit_ws_sanity_v0_2'))

from ws_price_qty_sanity import (DepthBook,Market,evaluate_depth_triangle,gate2_summary_failure_fields,DEEP_REST_REQUIRED,WS_FAST_PATH)



class RC78Gate2SummaryTests(unittest.TestCase):

    def test_executor_rest_fallback_text_retains_gate2_leg_failure(self):

            depths = {

                "AAAUSDT": DepthBook(((9.9, 100),), ((10, 1),), 1),

                "AAABBB": DepthBook(((2, 100),), ((2.1, 100),), 1),

                "BBBUSDT": DepthBook(((6, 100),), ((6.1, 100),), 1),

            }

            _, _, legs = evaluate_depth_triangle(

                (Market("AAAUSDT", "AAA", "USDT"),

                 Market("AAABBB", "AAA", "BBB"),

                 Market("BBBUSDT", "BBB", "USDT")),

                depths, "USDT", 100, 1, 0.075, 0.3, 5,

            )

            self.assertEqual(

                gate2_summary_failure_fields(

                    legs, DEEP_REST_REQUIRED,

                    "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT",

                ),

                ("LEG_1", "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT"),

            )



    def test_executor_fast_path_text_has_no_gate2_failure(self):

            self.assertEqual(

                gate2_summary_failure_fields((), WS_FAST_PATH, "ALL_GATE2_CHECKS_PASSED"),

                ("NONE", "NONE"),

            )



    def test_executor_rest_fallback_text_retains_profit_failure(self):

            self.assertEqual(

                gate2_summary_failure_fields(

                    (), DEEP_REST_REQUIRED, "TARGET_PROFIT_NOT_MET",

                ),

                ("FINAL_PROFIT_CHECK", "TARGET_PROFIT_NOT_MET"),

            )

