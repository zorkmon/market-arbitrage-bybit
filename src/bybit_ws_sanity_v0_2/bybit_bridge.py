"""Validation-only opportunity bridge. Public REST recheck; NO order executor."""

import argparse

import concurrent.futures

import hashlib

import json

import math

import time

import urllib.error

from datetime import datetime, timezone

from pathlib import Path

import bybit_public as api

import ws_price_qty_sanity as core



POLICY = dict(execute=False, dry_run=True, scanner_only=True,

              max_opportunity_age_ms=5000, max_book_age_ms=3000,

              max_book_skew_ms=1000, max_trade_amount=1000,

              min_profit_percent=0.5, fee_percent=0.1,

              slippage_budget_percent=0.325, quantity_buffer_percent=5.0)



def enforce_no_execution(policy):

    if policy.get('execute') is not False or policy.get('dry_run') is not True or policy.get('scanner_only') is not True:

        raise ValueError('BRIDGE_EXECUTION_PROHIBITED')

    if policy.get('fee_percent') != 0.1:

        raise ValueError('FEE_POLICY_MISMATCH')



def finite_number(value):

    if isinstance(value, bool):

        raise ValueError('INVALID_NUMBER')

    result = float(value)

    if not math.isfinite(result):

        raise ValueError('INVALID_NUMBER')

    return result



def validate_payload(payload, markets, policy, now_ms):

    enforce_no_execution(policy)

    if payload.get('dev_canary_until') and time.time() >= float(payload['dev_canary_until']):

        raise ValueError('DEV_CANARY_EXPIRED')

    if (payload.get('exchange') != 'bybit' or

            payload.get('environment') != policy.get('environment', 'live') or

            payload.get('environment') not in ('live', 'demo') or payload.get('base_currency') != 'USDT'):

        raise ValueError('WRONG_EXCHANGE_OR_BASE')

    identity = payload.get('opportunity_id')

    if not isinstance(identity, str) or not 1 <= len(identity) <= 128:

        raise ValueError('INVALID_OPPORTUNITY_ID')

    age = now_ms - finite_number(payload['detected_at_ms'])

    if age < 0 or age > policy['max_opportunity_age_ms']:

        raise ValueError('EXPIRED_OR_FUTURE_OPPORTUNITY')

    amount = finite_number(payload['trade_amount'])

    if not 0 < amount <= policy['max_trade_amount']:

        raise ValueError('TRADE_AMOUNT_OUTSIDE_POLICY')

    if finite_number(payload['fee_percent']) != policy['fee_percent']:

        raise ValueError('FEE_POLICY_MISMATCH')

    if finite_number(payload['min_profit_percent']) < policy['min_profit_percent']:

        raise ValueError('TARGET_BELOW_POLICY')

    legs = payload['legs']

    if not isinstance(legs, list) or len(legs) != 3:

        raise ValueError('THREE_LEGS_REQUIRED')

    held, triangle, assets, symbols = 'USDT', [], {'USDT'}, set()

    stamps = []

    for index, leg in enumerate(legs):

        market = markets.get(leg['symbol'])

        if market is None or market.base in api.FIAT or market.quote in api.FIAT:

            raise ValueError('INELIGIBLE_MARKET')

        if market.symbol in symbols:

            raise ValueError('REPEATED_MARKET')

        symbols.add(market.symbol)

        if held not in (market.base, market.quote):

            raise ValueError('BROKEN_ASSET_CHAIN')

        side = 'BUY' if held == market.quote else 'SELL'

        out = market.base if side == 'BUY' else market.quote

        if (leg['side'], leg['asset_in'], leg['asset_out'], leg['base_asset'], leg['quote_asset']) != (side, held, out, market.base, market.quote):

            raise ValueError('LEG_IDENTITY_MISMATCH')

        if index < 2 and out in assets:

            raise ValueError('NOT_A_TRIANGLE')

        assets.add(out)

        held = out

        for field in ('limit_price','weighted_price','planned_order_qty','planned_qty_out_after_fee'):

            if finite_number(leg[field]) <= 0:

                raise ValueError('NONPOSITIVE_LEG_VALUE')

        stamp = finite_number(leg['book_received_at_ms'])

        if not policy.get('websocket_screening_only') and not 0 <= now_ms - stamp <= policy['max_book_age_ms']:

            raise ValueError('STALE_OR_FUTURE_HANDOFF_BOOK')

        stamps.append(stamp)

        triangle.append(market)

    if held != 'USDT':

        raise ValueError('ROUTE_NOT_CLOSED')

    if not policy.get('websocket_screening_only') and max(stamps)-min(stamps) > policy['max_book_skew_ms']:

        raise ValueError('SKEWED_HANDOFF_BOOKS')

    return tuple(triangle)



def validate_fast_path(payload, markets, policy):

    """Validate the frozen Gate-2 handoff without network requests or orders."""

    now = int(time.time()*1000)

    result = dict(opportunity_id=payload.get('opportunity_id'), orders_submitted=0,

                  executor_invoked=False, decision_at_ms=now, legs=[], book_snapshots=[],

                  rest_fetch_ms=0, rest_total_ms=0, rest_started_at_ms=None)

    try:

        strict = dict(policy, websocket_screening_only=False)

        triangle = validate_payload(payload, markets, strict, now)

        if payload.get('scanner_ws_depth_passed') is not True:

            raise ValueError('GATE2_PASS_EVIDENCE_REQUIRED')

        ids = payload.get('gate2_update_ids', {})

        if any(ids.get(m.symbol) is None for m in triangle):

            raise ValueError('GATE2_LINEAGE_REQUIRED')

        final = finite_number(payload['planned_final_amount'])

        amount = finite_number(payload['trade_amount'])

        profit = (final / amount - 1)*100

        if profit < max(policy['min_profit_percent'], float(payload['min_profit_percent'])):

            raise ValueError('TARGET_PROFIT_NOT_MET')

        if abs(profit-finite_number(payload['planned_profit_percent'])) > 1e-6:

            raise ValueError('GATE2_PROFIT_MISMATCH')

        result.update(status='WS_FAST_PATH_PASSED_EXECUTION_DISABLED',reason='Gate 2 passed; no REST required; real orders blocked',

                      profit_percent=profit,final_amount=final,terminal_reason_code='GATE2_FAST_PATH_PASS')

    except (KeyError,ValueError,TypeError,OverflowError) as exc:

        result.update(status='REJECTED',reason=str(exc))

    return result





def finalize_rest_freshness(result, triangle, books, policy, decision_ms):

    """Measure ages at the authoritative decision, after calculation/preflight."""

    fresh, reason, _ = core.validate_rest_execution_freshness(

        triangle, books, decision_ms, policy['max_book_age_ms'], policy['max_book_skew_ms'])

    ages = [decision_ms - int(books[market.symbol].received_at * 1000) for market in triangle]

    result['rest_book_ages_ms'] = ages

    if result.get('status') != 'FINAL_REST_PASSED_EXECUTION_DISABLED':

        return result

    if any(book.exchange_event_at_ms is None or not

           0 <= decision_ms - book.exchange_event_at_ms <= policy['max_book_age_ms']

           for book in books.values()):

        result.update(status='REJECTED', reason='STALE_OR_FUTURE_REST_EXCHANGE_BOOK')

    elif any(age < 0 for age in ages):

        result.update(status='REJECTED', reason='FUTURE_REST_EXECUTION_BOOK')

    elif not fresh:

        result.update(status='REJECTED', reason=reason)

    return result





def recheck(payload, markets, policy=POLICY, fetcher=None, now_ms=None, rules=None, outcomes=None):

    """Ignore projected prices/profit and recalculate from three public books."""

    enforce_no_execution(policy)

    clock = now_ms or (lambda: int(time.time()*1000))

    result = dict(opportunity_id=payload.get('opportunity_id'), mode='VALIDATION_ONLY',

                  orders_submitted=0, executor_invoked=False, checked_at_ms=clock())

    try:

        triangle = validate_payload(payload, markets, policy, clock())

        rest_started = time.perf_counter()

        result['rest_started_at_ms'] = clock()

        result['depth'] = 1000

        fetcher = fetcher or (lambda symbol: api.fetch_depth('live', symbol, 1000))

        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:

            books = dict(zip((m.symbol for m in triangle), pool.map(fetcher, (m.symbol for m in triangle))))

        result['rest_fetch_ms'] = (time.perf_counter()-rest_started)*1000

        result['books_fetched_at_ms'] = clock()

        result['book_snapshots'] = [dict(

            leg=i, symbol=m.symbol, source='BYBIT_REST_DEPTH1000',

            received_at_ms=int(books[m.symbol].received_at*1000),

            received_at_utc=books[m.symbol].received_at_utc,

            request_started_at_ms=(int(datetime.fromisoformat(books[m.symbol].request_started_at_utc.replace('Z','+00:00')).timestamp()*1000)

                if books[m.symbol].request_started_at_utc else None),

            round_trip_ms=books[m.symbol].request_rtt_ms,

            exchange_event_at_ms=books[m.symbol].exchange_event_at_ms,

            source_update_id=books[m.symbol].source_update_id,source_exchange_sequence=books[m.symbol].exchange_sequence,

            bid_levels=len(books[m.symbol].bids),ask_levels=len(books[m.symbol].asks))

            for i,m in enumerate(triangle,1)]

        calculation_started = time.perf_counter()

        # Network time must not turn a previously valid queued item into a fresh one.

        validate_payload(payload, markets, policy, clock())

        now = clock()

        for book in books.values():

            if not book.bids or not book.asks or book.bids[0][0] >= book.asks[0][0]:

                raise ValueError('INVALID_REST_BOOK')

            stamp = book.exchange_event_at_ms

            if stamp is None or not 0 <= now - stamp <= policy['max_book_age_ms']:

                raise ValueError('STALE_OR_FUTURE_REST_EXCHANGE_BOOK')

        timestamps = [book.exchange_event_at_ms for book in books.values()]

        result['book_skew_ms'] = max(timestamps)-min(timestamps)

        if max(timestamps)-min(timestamps) > policy['max_book_skew_ms']:

            raise ValueError('SKEWED_REST_EXCHANGE_BOOKS')

        fresh, reason, ages = core.validate_rest_execution_freshness(triangle, books, now, policy['max_book_age_ms'], policy['max_book_skew_ms'])

        if not fresh:

            raise ValueError(reason)

        passed, profit, legs = core.evaluate_depth_triangle(triangle, books, 'USDT', float(payload['trade_amount']),

            max(policy['min_profit_percent'],float(payload['min_profit_percent'])),policy['fee_percent'],policy['slippage_budget_percent'],policy['quantity_buffer_percent'])

        result.update(status='FINAL_REST_PASSED_EXECUTION_DISABLED' if passed else 'REST_RECHECK_REJECTED', profit_percent=profit,

                      final_amount=legs[-1].qty_out if len(legs)==3 and all(l.input_filled for l in legs) else None,

                      rest_book_ages_ms=ages, legs=[dict(symbol=l.symbol,side=l.side,input=l.qty_in,output=l.qty_out,

                      quantity_pass=l.filled_with_buffer,reason=core.depth_leg_result(l)) for l in legs])

        result['legs'] = core.auditable_depth_legs(triangle, 'USDT', legs, policy['fee_percent'])

        held = result['legs'][-1]['asset_out'] if result['legs'] else 'USDT'

        for i in range(len(result['legs']), 3):

            market = triangle[i]

            side = 'BUY' if held == market.quote else 'SELL'

            asset_out = market.base if side == 'BUY' else market.quote

            book = books[market.symbol]

            best = book.asks[0][0] if side == 'BUY' else book.bids[0][0]

            result['legs'].append(dict(leg=i+1,symbol=market.symbol,side=side,

                asset_in=held,asset_out=asset_out,best_price=best,result='NOT_EVALUATED',

                reason='Previous leg failed; no output propagated'))

            held = asset_out

        result['rest_total_ms'] = (time.perf_counter()-rest_started)*1000

        if passed:

            result['reason']='Final REST check passed · execution disabled · no order submitted'

        else:

            failed = next(((i, leg) for i, leg in enumerate(legs, 1)

                           if core.depth_leg_result(leg) != 'PASS'), None)

            result['reason'] = (f'L{failed[0]} {failed[1].symbol}: {core.depth_leg_result(failed[1])}'

                                if failed else 'TARGET_PROFIT_OR_TOTAL_SLIPPAGE_NOT_MET')

        if passed and policy.get('preflight_required') is True:

            from bybit_paper_execution import preflight

            if rules is None:

                raise ValueError('INSTRUMENT_RULES_REQUIRED')

            result['preflight'] = preflight(payload, triangle, books, rules, policy)

            if result['preflight']['status'] != 'PREFLIGHT_PASSED':

                result.update(status='PREFLIGHT_REJECTED',reason=result['preflight']['reason'])

                passed = False

        if passed and policy.get('paper_execution_enabled') is True:

            from bybit_paper_execution import simulate

            if rules is None:

                raise ValueError('PAPER_INSTRUMENT_RULES_REQUIRED')

            result['paper_execution'] = simulate(payload, triangle, books, rules, policy, outcomes)

            result['status'] = result['paper_execution']['status']

    except (KeyError, ValueError, TypeError, OverflowError) as exc:

        result.update(status='REJECTED',reason=str(exc))

    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:

        result.update(status='REST_NETWORK_ERROR',reason=f'REST_NETWORK_ERROR: {exc}',terminal_reason_code='REST_NETWORK_ERROR',final_amount=None,profit_percent=None)

    except Exception as exc:

        result.update(status='PUBLIC_DATA_ERROR' ,reason=f'{type(exc).__name__}: {exc}')

    result['decision_at_ms'] = clock()

    if len(result.get('book_snapshots', [])) == 3:

        finalize_rest_freshness(result, triangle, books, policy, result['decision_at_ms'])

    if 'calculation_started' in locals():

        result['rest_local_calculation_ms'] = (time.perf_counter()-calculation_started)*1000

    return result



def process_one(path, directory, markets, policy=POLICY, fetcher=None, now_ms=None, rules=None, outcomes=None):

    """Atomic claim and persistent deduplication; accepts only its dedicated inbox."""

    enforce_no_execution(policy)

    directory = Path(directory).resolve()

    path = Path(path).resolve()

    if path.parent != directory / 'inbox' or path.suffix != '.json':

        raise ValueError('OUTSIDE_BRIDGE_INBOX')

    claimed = path.with_suffix('.json.processing')

    if claimed.exists():

        return {'status':'ALREADY_CLAIMED', 'orders_submitted':0}

    try:

        path.rename(claimed)

    except FileNotFoundError:

        return {'status':'NOT_CLAIMED','orders_submitted':0}

    try:

        payload = json.loads(claimed.read_text())

        if not isinstance(payload, dict):

            raise ValueError('OBJECT_REQUIRED')

        identity = payload.get('opportunity_id')

        digest = hashlib.sha256(str(identity).encode()).hexdigest()

        target = directory / 'results' / (digest + '.json')

        if target.exists():

            result = dict(status='DUPLICATE',orders_submitted=0,executor_invoked=False)

        else:

            result = recheck(payload, markets, policy, fetcher, now_ms, rules, outcomes)

            target.parent.mkdir(parents=True,exist_ok=True)

            temporary = target.with_suffix('.tmp')

            temporary.write_text(json.dumps(result,indent=2,allow_nan=False))

            temporary.replace(target)

    except (ValueError,TypeError) as exc:

        result = dict(status='MALFORMED',reason=str(exc),orders_submitted=0,executor_invoked=False)

    archive = directory / 'archive'

    archive.mkdir(parents=True,exist_ok=True)

    claimed.rename(archive / f'{time.time_ns()}-{path.name}')

    return result



if __name__ == '__main__':

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument('--directory',type=Path,required=True)

    parser.add_argument('--config',type=Path)

    args = parser.parse_args()

    policy = dict(POLICY)

    if args.config:

        policy.update(json.loads(args.config.read_text()))

    enforce_no_execution(policy)

    # Bounded one-shot operation; no background worker or execution switch exists.

    rows = api.public_get('instruments-info', {'category':'spot'})['list']

    markets = {m.symbol:m for m in api.normalize_instruments(rows)}

    rules = {r['symbol']:r for r in rows if r['symbol'] in markets}

    for path in sorted((args.directory / 'inbox').glob('*.json')):

        print(json.dumps(process_one(path,args.directory,markets,policy,rules=rules)))

