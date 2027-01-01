"""Native REST authority policy, with actual Bybit preflight and no orders."""

from test_rc52_bybit import RC52BybitTests

from unittest.mock import patch

from dataclasses import replace

import tempfile

import bybit_public as api



class RC72BybitLineageTests(RC52BybitTests):

    def check_lineage(self, frozen, rest_id, expected, success):

        payload,books=self.fresh_payload()

        payload.update(gate2_update_ids=frozen,execution_validation_mode='DEEP_REST_REQUIRED',

                       planned_profit_percent=-99)

        with tempfile.TemporaryDirectory() as tmp:

            engine=self.engine(tmp)

            with patch.object(api,'fetch_depth_observed',side_effect=lambda env,s,limit,timeout:(replace(books[s],source_update_id=rest_id),200,{})) as fetch:

                result=engine.process(payload,{})

        self.assertEqual(result['success'],success)

        self.assertEqual(fetch.call_count,3)

        self.assertEqual(result['orders_submitted'],0)

        self.assertEqual(result['progressive_attempts'][0]['lineage'][0]['result'],expected)



    def test_missing_gate2_reference_allows_authoritative_fresh_rest(self):

        self.check_lineage({},10,'GATE2_NOT_AVAILABLE_REST_AUTHORITATIVE',True)



    def test_rest_missing_own_id_rejected_even_without_gate2(self):

        self.check_lineage({},None,'REST_UPDATE_ID_MISSING',False)

