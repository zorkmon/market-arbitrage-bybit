import hashlib

import sys

import unittest

from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/arbitrage_dashboard_v0_1'))

from dashboard_auth import verify_password



class DashboardAuthTests(unittest.TestCase):

    def test_password_acceptance_and_rejection(self):

        salt='fixture-salt'

        digest=hashlib.pbkdf2_hmac('sha256',b'fixture-password',salt.encode(),600000).hex()

        encoded='pbkdf2_sha256:600000:'+salt+':'+digest

        self.assertTrue(verify_password('fixture-password',encoded))

        self.assertFalse(verify_password('wrong-password',encoded))

        self.assertFalse(verify_password('',encoded))



    def test_malformed_hash_fails_closed(self):

        for value in ('', 'plaintext', 'pbkdf2_sha256:0:salt:hash',None):

            self.assertFalse(verify_password('fixture-password',value))

