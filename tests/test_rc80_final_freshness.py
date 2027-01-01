import sys,unittest

from pathlib import Path

from unittest.mock import patch

R=Path(__file__).resolve().parents[1];sys.path.insert(0,str(R/'src/bybit_ws_sanity_v0_2'))

from test_bybit_bridge import fixture,INDEX,NOW

import bybit_bridge as bridge

import ws_price_qty_sanity as core

class RC80FinalFreshnessTests(unittest.TestCase):

    def test_future_local_receipt_is_rejected_even_with_current_exchange_time(self):

        from dataclasses import replace

        payload,books=fixture();books['AAAUSDT']=replace(books['AAAUSDT'],received_at=(NOW+1)/1000)

        result=bridge.recheck(payload,INDEX,fetcher=books.__getitem__,now_ms=lambda:NOW)

        self.assertEqual(result['status'],'REJECTED');self.assertEqual(result['reason'],'FUTURE_REST_EXECUTION_BOOK')

        self.assertEqual(result['rest_book_ages_ms'][0],-1)

    def test_books_expiring_during_calculation_cannot_pass_final_gate(self):

        payload,books=fixture();clock=[NOW];original=core.evaluate_depth_triangle

        def slow(*args,**kwargs):

            value=original(*args,**kwargs);clock[0]=NOW+4001;return value

        with patch.object(core,'evaluate_depth_triangle',side_effect=slow):

            result=bridge.recheck(payload,INDEX,fetcher=books.__getitem__,now_ms=lambda:clock[0])

        self.assertEqual(result['status'],'REJECTED');self.assertEqual(result['reason'],'STALE_OR_FUTURE_REST_EXCHANGE_BOOK')

        self.assertEqual(result['rest_book_ages_ms'],[4001]*3);self.assertEqual(result['orders_submitted'],0)

    def test_fresh_final_decision_preserves_pass_without_extra_fetches(self):

        payload,books=fixture();calls=[]

        def fetch(symbol):calls.append(symbol);return books[symbol]

        result=bridge.recheck(payload,INDEX,fetcher=fetch,now_ms=lambda:NOW)

        self.assertEqual(result['status'],'FINAL_REST_PASSED_EXECUTION_DISABLED');self.assertEqual(len(calls),3);self.assertEqual(result['rest_book_ages_ms'],[0]*3)

    def test_skipped_or_failed_quantity_result_is_not_upgraded_by_freshness(self):

        from dataclasses import replace

        payload,books=fixture();books['AAABBB']=replace(books['AAABBB'],bids=((2,.001),))

        result=bridge.recheck(payload,INDEX,fetcher=books.__getitem__,now_ms=lambda:NOW)

        self.assertEqual(result['status'],'REST_RECHECK_REJECTED');self.assertIn('L2',result['reason']);self.assertEqual(result['orders_submitted'],0)

