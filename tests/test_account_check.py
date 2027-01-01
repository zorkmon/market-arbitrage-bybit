import hashlib

import hmac

import io

import sys

import unittest

from pathlib import Path

from unittest.mock import Mock

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))

import check_bybit_account as account





class AccountCheckTests(unittest.TestCase):

    def test_signed_get_matches_exact_wire_query(self):

        opener=Mock()

        opener.open.return_value=io.BytesIO(b'{"retCode":0,"result":{"list":[]}}')

        account.request('test-key','test-secret','/v5/account/fee-rate',

                        {'symbol':'BTCUSDT','category':'spot'},opener,12345)

        req=opener.open.call_args.args[0]

        self.assertEqual(req.get_method(),'GET')

        self.assertEqual(req.full_url,'https://api.bybit.com/v5/account/fee-rate?category=spot&symbol=BTCUSDT')

        expected=hmac.new(b'test-secret',b'12345test-key5000category=spot&symbol=BTCUSDT',hashlib.sha256).hexdigest()

        self.assertEqual(req.get_header('X-bapi-sign'),expected)



    def test_order_endpoint_rejected_before_network(self):

        opener=Mock()

        with self.assertRaisesRegex(ValueError,'READ_ONLY_ENDPOINT_REQUIRED'):

            account.request('key','secret','/v5/order/create',{},opener)

        opener.open.assert_not_called()



    def test_redirect_and_server_message_not_exposed(self):

        with self.assertRaisesRegex(ValueError,'REDIRECT_REFUSED'):

            account.NoRedirect().redirect_request(None,None,302,'',{},'https://example.com')

        opener=Mock()

        opener.open.return_value=io.BytesIO(b'{"retCode":10003,"retMsg":"sensitive text"}')

        with self.assertRaisesRegex(ValueError,'^BYBIT_RETURN_CODE_10003$'):

            account.request('key','secret','/v5/account/fee-rate',{},opener)

