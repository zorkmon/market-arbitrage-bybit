import json

import sys

import unittest

import logging

import time

from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src/bybit_ws_sanity_v0_2'))

import bybit_public as api



def message(kind='snapshot', u=10, seq=100, bids=None, asks=None):

    return {'type': kind, 'data': {'u': u, 'seq': seq, 'b': bids if bids is not None else [['10', '2']], 'a': asks if asks is not None else [['11', '3']]}}



class BookTests(unittest.TestCase):

    def test_configured_timeout_reaches_http_transport(self):

        from unittest.mock import patch

        with patch.object(api.urllib.request, 'urlopen', side_effect=TimeoutError) as request:

            with self.assertRaises(TimeoutError):

                api.fetch_depth_observed('live', 'BTCUSDT', 1000, timeout=3)

        self.assertEqual(request.call_args.kwargs['timeout'], 3)



    def test_shared_log_timestamp_is_really_utc(self):

        import ws_price_qty_sanity as core

        formatter = core.log_formatter()

        record = logging.LogRecord('test', logging.INFO, '', 0, 'test', (), None)

        record.created = 0

        record.msecs = 0

        record.run_id, record.environment = 'test', 'live'

        self.assertTrue(formatter.format(record).startswith('1970-01-01 00:00:00.000Z'))



    def test_insert_update_delete_and_nonconsecutive_ids(self):

        book = api.OrderBook()

        book.apply(message())

        bids, asks = book.apply(message('delta', 15, 110, [['10','0'], ['9','4']], [['11','8'], ['12','2']]))

        self.assertEqual(bids, ((9.,4.),))

        self.assertEqual(asks, ((11.,8.),(12.,2.)))



    def test_snapshot_and_restart_replace_every_level(self):

        book = api.OrderBook()

        book.apply(message())

        book.apply(message(u=1, seq=1, bids=[['8','2']], asks=[['9','1']]))

        self.assertEqual(book.bids, {8.:2.})

        self.assertEqual(book.asks, {9.:1.})



    def test_delta_without_snapshot_and_regression_rejected(self):

        book = api.OrderBook()

        with self.assertRaises(ValueError):

            book.apply(message('delta'))

        book.apply(message())

        with self.assertRaises(ValueError):

            book.apply(message('delta', 9, 101))



    def test_invalid_and_crossed_books_rejected_atomically(self):

        book = api.OrderBook()

        book.apply(message())

        for bad in ([['12','1']], [['10','NaN']], [['10','-1']]):

            with self.assertRaises(ValueError):

                book.apply(message('delta', 11, 101, bad, []))

            self.assertEqual(book.bids, {10.:2.})



    def test_fiat_and_special_zones_excluded_mantle_allowed(self):

        rows = [{'symbol': b+q, 'baseCoin': b, 'quoteCoin': q, 'status': 'Trading', 'symbolType': zone} for b,q,zone in [('BTC','USDT',''),('USDT','EUR',''),('MNT','USDT',''),('ABC','USDT','adventure'),('NVDAx','USDT','xstocks')]]

        self.assertEqual([m.symbol for m in api.normalize_instruments(rows)], ['BTCUSDT','MNTUSDT'])



    def test_no_private_requests(self):

        with self.assertRaises(ValueError):

            api.public_get('order/create')



    def test_fee_and_scanner_only_guards(self):

        config = dict(exchange='bybit', environment='live', execute=False, dry_run=True, scanner_only=True, base_currency='USDT', fee_percent=.1, websocket_depth_levels=1000)

        api.validate_config(config)

        for key, value in [('execute', True), ('fee_percent', .05), ('base_currency','EUR')]:

            with self.assertRaises(ValueError):

                api.validate_config(dict(config, **{key:value}))



if __name__ == '__main__':

    unittest.main()

