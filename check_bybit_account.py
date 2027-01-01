"""One-shot authenticated GET checks. No order transport or persistent credentials."""
import getpass
import hashlib
import hmac
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ALLOWED = {'/v5/account/wallet-balance', '/v5/account/fee-rate'}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError('REDIRECT_REFUSED')


def request(key, secret, path, params, opener=None, now_ms=None):
    if path not in ALLOWED:
        raise ValueError('READ_ONLY_ENDPOINT_REQUIRED')
    timestamp = str(int(time.time()*1000) if now_ms is None else now_ms)
    query = urllib.parse.urlencode(sorted(params.items()))
    signature = hmac.new(secret.encode(), (timestamp+key+'5000'+query).encode(), hashlib.sha256).hexdigest()
    req = urllib.request.Request('https://api.bybit.com'+path+'?'+query, method='GET',
        headers={'X-BAPI-API-KEY':key, 'X-BAPI-TIMESTAMP':timestamp,
                 'X-BAPI-RECV-WINDOW':'5000', 'X-BAPI-SIGN':signature})
    opener = opener or urllib.request.build_opener(NoRedirect())
    with opener.open(req, timeout=15) as response:
        result = json.load(response)
    if result.get('retCode') != 0:
        # Never echo server text, request headers or credentials.
        raise ValueError('BYBIT_RETURN_CODE_'+str(int(result.get('retCode', -1))))
    return result['result']


def main():
    root = Path(__file__).resolve().parent
    config = json.loads((root/'runtime/bybit_public/bybit_ws_sanity_v0_2/config.json').read_text())
    if config.get('execute') is not False or config.get('dry_run') is not True:
        raise SystemExit('Dry-run configuration required')
    key = os.environ.get('BYBIT_API_KEY') or getpass.getpass('Bybit API key (hidden): ')
    secret = os.environ.get('BYBIT_API_SECRET') or getpass.getpass('Bybit API secret (hidden): ')
    if not key or not secret:
        raise SystemExit('Both credentials are required')
    report = dict(execute=False, dry_run=True, orders_submitted=0,
                  checked_at_ms=int(time.time()*1000), authenticated_checks_passed=False)
    try:
        wallet = request(key, secret, '/v5/account/wallet-balance', {'accountType':'UNIFIED'})
        report['wallet_query_passed'] = isinstance(wallet.get('list'), list) and bool(wallet['list'])
        fees = request(key, secret, '/v5/account/fee-rate', {'category':'spot','symbol':'BTCUSDT'})
        report['fee_query_passed'] = bool(fees.get('list'))
        report['fee_sample'] = [{k: row.get(k) for k in ('symbol','makerFeeRate','takerFeeRate')} for row in fees.get('list', [])]
        report['fee_scope'] = 'BTCUSDT sample only; scanner fees unchanged'
        report['authenticated_checks_passed'] = report['wallet_query_passed'] and report['fee_query_passed']
    except urllib.error.HTTPError as exc:
        report['error'] = 'HTTP_'+str(exc.code)
    except Exception as exc:
        report['error'] = str(exc) if isinstance(exc, ValueError) and str(exc).startswith('BYBIT_RETURN_CODE_') else type(exc).__name__
    destination = root/'runtime/bybit_account_check.json'
    destination.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    return 0 if report['authenticated_checks_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
