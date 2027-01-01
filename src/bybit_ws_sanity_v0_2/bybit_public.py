"""Bybit production PUBLIC spot data. No account, signing or order endpoints."""

import asyncio

import json

import math

import time

import urllib.request

import urllib.parse

import urllib.error

import threading

from datetime import datetime, timezone

from rest_depth_call_monitor import RestDepthCallMonitor



REST_ROOT = 'https://api.bybit.com'

WS_ROOT = 'wss://stream.bybit.com/v5/public/spot'

valid_depths = (50, 200, 1000)

WS_DEPTH = 1000

INSTRUMENT_RULES = {}

INSTRUMENT_RULES_FETCHED_AT = 0

PAPER_STATUS = {'mode':'DISABLED','processed':0,'orders_submitted':0}

_response_observation=threading.local()

software_version = 'v0.8.0-development-source'

from pathlib import Path

_release_version = Path(__file__).resolve().parent.parent / 'DEPLOYED_VERSION.txt'

if _release_version.is_file():

    software_version = _release_version.read_text().strip()

depth_description = 'Bybit spot depth 1000 snapshots/deltas at 200ms; REST depth up to 1000'

# Fiat codes excluded at either end. Stablecoins (including USDT) remain allowed.

FIAT = set('AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB BRL BSD BTN BWP BYN BZD CAD CDF CHF CLP CNY COP CRC CUP CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ GYD HKD HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW KRW KWD KYD KZT LAK LBP LKR LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP MRU MUR MVR MWK MXN MYR MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN PYG QAR RON RSD RUB RWF SAR SBD SCR SDG SEK SGD SHP SLE SLL SOS SRD SSP STN SVC SYP SZL THB TJS TMT TND TOP TRY TTD TWD TZS UAH UGX USD UYU UZS VES VND VUV WST XAF XCD XOF XPF YER ZAR ZMW ZWL'.split())

# Bybit MNT is the Mantle crypto token, not Mongolian fiat.

FIAT.remove('MNT')



def validate_config(config):

    limit=float(config.get('depth1000_max_targeted_recoveries',25))

    if not math.isfinite(limit) or limit<=0 or not limit.is_integer():

        raise ValueError('depth1000_max_targeted_recoveries must be a positive integer')

    for key,default in [('depth20_recovery_update_timeout_seconds',5),('depth20_recovery_retry_initial_seconds',60),('depth20_recovery_retry_max_seconds',300),('depth20_maintenance_interval_seconds',20)]:

        value=float(config.get(key,default))

        if not math.isfinite(value) or value<=0:

            raise ValueError(key+' must be positive and finite')

    if float(config.get('depth20_recovery_retry_max_seconds',300))<float(config.get('depth20_recovery_retry_initial_seconds',60)):

        raise ValueError('depth20_recovery_retry_max_seconds must be >= initial')

    if config.get('dev_canary_until'):

        import os

        if (os.name != 'nt' or os.environ.get('BYBIT_DEV_CANARY') != '1'

                or not time.time() < float(config['dev_canary_until']) <= time.time()+660):

            raise ValueError('Expired or non-DEV canary prohibited')

    if config.get('execution_transport_mode') == 'websocket':

        if config.get('execution_agent_ws_urls') != ['ws://127.0.0.1:8865','ws://127.0.0.1:8866']:

            raise ValueError('Exactly two Bybit execution agents required')

        if config.get('paper_bridge_enabled') or config.get('scanner_rest_rescue_mode') != 'executor_direct':

            raise ValueError('Persistent agents require executor-direct REST and no legacy bridge')

    if config.get('exchange') != 'bybit' or config.get('environment') not in ('live', 'demo'):

        raise ValueError('Bybit public live or demo configuration required')

    if config.get('execute') is not False or config.get('dry_run') is not True or config.get('scanner_only') is not True:

        raise ValueError('Scanner-only mode required')

    if config.get('base_currency') != 'USDT' or float(config.get('fee_percent', -1)) != 0.1:

        raise ValueError('USDT start/end and 0.10% taker fee required')

    if config.get('websocket_depth_levels') != WS_DEPTH:

        raise ValueError('Configured depth must match adapter depth 1000')

    if any(not 1 <= int(n) <= 1000 for n in config.get('rest_depth_fallback_stages', [])):

        raise ValueError('REST spot depth must be 1..1000')

    if config.get('paper_bridge_enabled'):

        from bybit_paper_bridge import policy_from_config

        policy_from_config(config)

        PAPER_STATUS['mode']='INTEGRATED_DRY_RUN'



def configure_environment(environment):

    """Demo uses native demo REST and mainnet PUBLIC WS (Bybit's documented model)."""

    global REST_ROOT

    if environment not in ('live', 'demo'):

        raise ValueError('Unsupported Bybit public environment')

    REST_ROOT = 'https://api-demo.bybit.com' if environment == 'demo' else 'https://api.bybit.com'



class PublicRequestMonitor(RestDepthCallMonitor):

    @staticmethod

    def request_weight(limit):

        if not 1 <= int(limit) <= 1000:

            raise ValueError('Spot depth must be 1..1000')

        return 1



    def complete(self, status, headers=None, *, now=None):

        # Bybit HTTP403 IP bans require at least ten minutes; never treat them

        # as Binance's permanent HTTP418 state or an endpoint header counter.

        super().complete(status,{'Retry-After':'60'} if status==429 else {},now=now)

        values={str(k).lower():str(v) for k,v in (headers or {}).items()}

        with self._lock:

            if status==403:

                self.bybit_http403=getattr(self,'bybit_http403',0)+1

                self._deferred_until=max(self._deferred_until,(time.monotonic() if now is None else now)+600)

            self.bybit_headers={k:values[k] for k in ('x-bapi-limit','x-bapi-limit-status','x-bapi-limit-reset-timestamp') if k in values}

            try:

                if int(values.get('x-bapi-limit-status','1'))<=0:

                    delay=max(0.0,min(60.0,float(values.get('x-bapi-limit-reset-timestamp',time.time()*1000+1000))/1000-time.time()))

                    self._deferred_until=max(self._deferred_until,(time.monotonic() if now is None else now)+delay)

            except (ValueError,TypeError):pass



    def snapshot(self,**kwargs):

        result=super().snapshot(**kwargs)

        result['bybit_endpoint_headers']=getattr(self,'bybit_headers',{})

        result['bybit_http403']=getattr(self,'bybit_http403',0)

        return result



def public_get(method, params=None, *, timeout=15):

    if method not in ('instruments-info', 'orderbook', 'time'):

        raise ValueError('Only allowlisted unsigned market endpoints permitted')

    url = REST_ROOT + '/v5/market/' + method + '?' + urllib.parse.urlencode(params or {})

    with urllib.request.urlopen(urllib.request.Request(url, headers={'User-Agent': 'BybitPublicScanner/0.1'}), timeout=timeout) as response:

        _response_observation.headers=dict(getattr(response,'headers',{}))

        payload = json.load(response)

    if payload.get('retCode') != 0:

        if payload.get('retCode')==10006:

            raise urllib.error.HTTPError(url,429,'Bybit endpoint rate limit',_response_observation.headers,None)

        raise RuntimeError(f'Bybit public error: {payload.get("retCode")} {payload.get("retMsg")}')

    return payload['result']



def normalize_instruments(rows):

    from ws_price_qty_sanity import Market

    result = []

    seen = set()

    for row in rows:

        symbol, base, quote = row['symbol'], row['baseCoin'], row['quoteCoin']

        if row.get('status') != 'Trading' or base in FIAT or quote in FIAT:

            continue

        # Exclude non-crypto zones with potentially different fees.

        if row.get('symbolType', '') not in ('', 'normal'):

            continue

        if base == quote or not base or not quote or symbol in seen:

            continue

        seen.add(symbol)

        step = row.get('lotSizeFilter', {}).get('basePrecision', '0')

        lot = row.get('lotSizeFilter', {})

        price = row.get('priceFilter', {})

        result.append(Market(symbol, base, quote, str(step),

            min_qty=str(lot.get('minOrderQty', '0')),

            max_qty=str(lot.get('maxLimitOrderQty', lot.get('maxOrderQty', '0'))),

            tick_size=str(price.get('tickSize', '0')),

            min_notional=str(lot.get('minOrderAmt', '0')),

            max_notional=str(lot.get('maxOrderAmt', '0'))))

    return result



async def discover_markets():

    global INSTRUMENT_RULES, INSTRUMENT_RULES_FETCHED_AT

    data = await asyncio.to_thread(public_get, 'instruments-info', {'category': 'spot'})

    INSTRUMENT_RULES={row['symbol']:row for row in data['list']}

    INSTRUMENT_RULES_FETCHED_AT=time.time()

    return normalize_instruments(data['list'])



def paper_bridge_status():

    return dict(PAPER_STATUS, rules_age_seconds=round(time.time()-INSTRUMENT_RULES_FETCHED_AT,1))



def process_paper_handoff(payload, config, books, directory, monitor):

    global INSTRUMENT_RULES, INSTRUMENT_RULES_FETCHED_AT

    from bybit_paper_bridge import process_confirmed

    if time.time()-INSTRUMENT_RULES_FETCHED_AT > 3600:

        permit=monitor.acquire(1)

        if not permit.allowed:

            return {'status':'PAPER_RULES_REFRESH_DEFERRED_'+permit.reason,'orders_submitted':0}

        status=0

        try:

            rows=public_get('instruments-info',{'category':'spot'})['list']

            status=200

            INSTRUMENT_RULES={r['symbol']:r for r in rows}

            INSTRUMENT_RULES_FETCHED_AT=time.time()

        except urllib.error.HTTPError as exc:

            status=exc.code

            return {'status':'PAPER_RULES_REFRESH_FAILED','orders_submitted':0}

        finally:

            monitor.complete(status)

    result=process_confirmed(payload,config,books,INSTRUMENT_RULES,directory)

    PAPER_STATUS.update(last_status=result['status'],last_opportunity_id=payload['opportunity_id'],processed=PAPER_STATUS['processed']+1)

    return result



def quiet_symbols(group, depths, last_requested, now):

    """Refresh from the exchange; heartbeat activity never refreshes book ages."""

    return [s for s in group if s in depths

            and now - depths[s].received_at >= 15

            and now - last_requested.get(s, 0) >= 15][:10]



class OrderBook:

    def __init__(self):

        self.bids, self.asks = {}, {}

        self.u = self.seq = None



    def apply(self, payload):

        data = payload['data']

        u, seq = int(data['u']), int(data['seq'])

        reset = payload['type'] == 'snapshot' or u == 1

        if payload['type'] not in ('snapshot', 'delta'):

            raise ValueError('Unknown book message type')

        if not reset and self.u is None:

            raise ValueError('Delta before snapshot')

        # Bybit does not promise consecutive IDs or provide a previous-ID field.

        if not reset and (u <= self.u or seq <= self.seq):

            raise ValueError('Regressed or duplicate delta sequence')

        bids, asks = ({}, {}) if reset else (self.bids.copy(), self.asks.copy())

        for key, side in (('b', bids), ('a', asks)):

            for price, qty in data[key]:

                price, qty = float(price), float(qty)

                if not math.isfinite(price) or not math.isfinite(qty) or price <= 0 or qty < 0:

                    raise ValueError('Invalid price or quantity')

                if qty == 0:

                    side.pop(price, None)

                else:

                    side[price] = qty

        if not bids or not asks or max(bids) >= min(asks):

            raise ValueError('Empty or crossed book')

        self.bids, self.asks, self.u, self.seq = bids, asks, u, seq

        return tuple(sorted(bids.items(), reverse=True)), tuple(sorted(asks.items()))



def consume_book(payload, allowed, books, depths, stats, generation, cache, *, depth_levels=WS_DEPTH, independent_top=False):

    from ws_price_qty_sanity import BookTicker, DepthBook

    symbol = payload.get('data', {}).get('s')

    if symbol not in allowed or payload.get('topic') != f'orderbook.{depth_levels}.{symbol}':

        return False

    try:

        now = time.time()

        stamp = int(payload['ts'])

        if now * 1000 - stamp > 20000 or stamp - now * 1000 > 5000:

            raise ValueError('Stale or future book timestamp')

        bids, asks = cache.setdefault(symbol, OrderBook()).apply(payload)

        utc = datetime.fromtimestamp(now, timezone.utc).isoformat()

        metadata = dict(received_at_utc=utc, source_update_id=payload['data']['u'], exchange_sequence=payload['data']['seq'], exchange_event_at_ms=stamp, connection_generation=generation, connection_scope=f'bybit-group-{generation // 1000000}')

        if depth_levels != 1:

            depths[symbol] = DepthBook(bids, asks, now, **metadata)

        if depth_levels == 1 or not independent_top:

            books[symbol] = BookTicker(*bids[0], *asks[0], now, **metadata)

        stats['messages'] += 1

        if depth_levels != 1:

            stats['depth_messages'] += 1

        kind = payload['type'] + '_messages'

        stats[kind] = stats.get(kind, 0) + 1

    except (KeyError, ValueError, TypeError, OverflowError):

        cache.pop(symbol, None)

        if depth_levels == 1 or not independent_top:

            books.pop(symbol, None)

        if depth_levels != 1:

            depths.pop(symbol, None)

        stats['invalid_messages'] += 1

        raise

    return True



async def stream_snapshots(symbols, books, depths, stop, stats, logger, reconnect_delay, context, maintenance=None):

    import websockets

    groups = [symbols[i:i+50] for i in range(0,len(symbols),50)]

    context.update(groups={},scope_generations={},requested_pairs=len(symbols),update_interval_ms=200,total_groups=len(groups))

    context['symbol_scopes']={s:f'bybit-group-{i}' for i,g in enumerate(groups) for s in g}

    async def receiver(index,group):

        generation=0;failures=0;connected=None;invalid_logged={}

        await asyncio.sleep(index*.3)

        while not stop.is_set():

            connected=None

            try:

                context['groups'][str(index)]='CONNECTING'

                async with websockets.connect(WS_ROOT,ping_interval=None,open_timeout=15,close_timeout=3,max_size=8*1024*1024) as ws:

                    generation+=1;current=index*1000000+generation

                    context['scope_generations'][f'bybit-group-{index}']=current

                    caches={'depth':{},'ticker':{}};initial={};acked=set();counter=0

                    # Independent native level-1 snapshots and level-1000 depth.

                    for source,level in [('depth',WS_DEPTH),('ticker',1)]:

                        for i in range(0,len(group),10):

                            req=f'init-{source}-{i}';batch=group[i:i+10]

                            initial[req]=(source,batch)

                            await ws.send(json.dumps(dict(op='subscribe',req_id=req,args=[f'orderbook.{level}.{x}' for x in batch])))

                            await asyncio.sleep(.1)

                    connected=time.monotonic();last_ping=connected-20;last_pong=connected

                    while not stop.is_set():

                        now=time.monotonic()

                        if initial and now-connected>15:raise TimeoutError('Missing initial subscription acknowledgements')

                        if now-last_pong>45:raise TimeoutError('Missing heartbeat pong')

                        if now-last_ping>=20:

                            await ws.send(json.dumps(dict(op='ping')));last_ping=now

                        if not initial and maintenance is not None:

                            for source,level in [('depth',WS_DEPTH),('ticker',1)]:

                                targets=maintenance.take(group,source)

                                if not targets:continue

                                counter+=1

                                for x in targets:

                                    acked.discard((source,x));caches[source].pop(x,None)

                                    (depths if source=='depth' else books).pop(x,None)

                                for operation,prefix in [('unsubscribe','unrefresh'),('subscribe','refresh')]:

                                    request=f'{prefix}-{source}-{counter}';identity=(index,current,request)

                                    maintenance.control_sent(identity,targets,source,operation,current,time.monotonic())

                                    await ws.send(json.dumps(dict(op=operation,req_id=request,args=[f'orderbook.{level}.{x}' for x in targets])))

                                    await asyncio.sleep(.1)

                                stats['snapshot_refresh_requests']=stats.get('snapshot_refresh_requests',0)+len(targets)

                        try:payload=json.loads(await asyncio.wait_for(ws.recv(),.2))

                        except asyncio.TimeoutError:continue

                        operation=payload.get('op');request=payload.get('req_id')

                        if operation in ('subscribe','unsubscribe'):

                            accepted=payload.get('success') is True

                            if request in initial:

                                source,batch=initial.pop(request)

                                if not accepted:raise RuntimeError('Initial subscription rejected')

                                acked.update((source,x) for x in batch)

                                if not initial:

                                    context['groups'][str(index)]='CONNECTED';stats['connections']+=1

                                    logger.info('Bybit group=%d subscribed pairs=%d independent_top=true',index,len(group))

                            elif maintenance is not None:

                                identity=(index,current,request)

                                control=maintenance.controls.get(identity)

                                keys=set(control['keys']) if control else set()

                                maintenance.control_ack(identity,accepted,time.monotonic())

                                if operation=='subscribe' and accepted:acked.update(keys)

                                if not accepted:logger.warning('BYBIT CONTROL ACK FAILED group=%d request=%s',index,request)

                        elif payload.get('ret_msg')=='pong' or operation=='pong':

                            last_pong=time.monotonic();stats['pongs']=stats.get('pongs',0)+1

                        else:

                            symbol=payload.get('data',{}).get('s');topic=payload.get('topic','')

                            source='ticker' if topic.startswith('orderbook.1.') else 'depth'

                            level=1 if source=='ticker' else WS_DEPTH

                            if (source,symbol) not in acked:continue

                            if maintenance is not None:

                                commands=maintenance.commands if source=='depth' else maintenance.ticker_commands

                                pending=maintenance.pending if source=='depth' else maintenance.ticker_pending

                                if symbol in commands:continue

                                if symbol in pending and payload.get('type')!='snapshot':continue

                            try:

                                consumed=consume_book(payload,set(group),books,depths,stats,current,caches[source],depth_levels=level,independent_top=True)

                            except (KeyError,ValueError,TypeError,OverflowError) as exc:

                                # One invalid book schedules targeted recovery, not a main-stream reconnect.

                                now=time.monotonic();key=(source,symbol)

                                if maintenance is not None:maintenance.request_invalid(symbol,source,now)

                                if now-invalid_logged.get(key,float('-inf'))>=60:

                                    logger.warning('BYBIT BOOK INVALID symbol=%s source=%s reason=%s recovery=TARGETED',symbol,source,exc)

                                    invalid_logged[key]=now

                                else:stats['invalid_warning_suppressed']=stats.get('invalid_warning_suppressed',0)+1

                                continue

                            if consumed and payload.get('type')=='snapshot' and maintenance is not None:

                                if maintenance.snapshot_received(symbol,time.monotonic(),current,source):

                                    stats['book_refreshes']=stats.get('book_refreshes',0)+1

                        context['connected_groups']=sum(v=='CONNECTED' for v in context['groups'].values())

                        context['state']='READY' if context['connected_groups']==len(groups) else 'PARTIAL'

                        context['connection_generation']=generation

                        context['last_message_at_utc']=datetime.now(timezone.utc).isoformat()

            except asyncio.CancelledError:raise

            except Exception as exc:

                if connected is not None and time.monotonic()-connected>=60:failures=0

                failures+=1

                stats['reconnects']+=1;context['last_disconnect_reason']=str(exc)

                context['unexpected_disconnect_count']=context.get('unexpected_disconnect_count',0)+1

                context['controlled_reconnect_count']=context.get('controlled_reconnect_count',0)

                context['last_disconnect_at_utc']=datetime.now(timezone.utc).isoformat()

                context['last_connection_lifetime_ms']=max(0,(time.monotonic()-connected)*1000) if connected else None

                logger.warning('Bybit group=%d reconnect: %s',index,exc)

            finally:

                for symbol in group:depths.pop(symbol,None)

                if maintenance is not None:

                    for key in list(maintenance.lease):

                        if key[1] in group:maintenance._failed(key,time.monotonic())

                context['groups'][str(index)]='DISCONNECTED'

                context['connected_groups']=sum(v=='CONNECTED' for v in context['groups'].values())

                context['state']='PARTIAL' if context['connected_groups'] else 'DISCONNECTED'

            delay=(max(reconnect_delay, min(300,2**min(failures,8))) if failures<2 else

                   max(3600 if maintenance is None else maintenance.interval,reconnect_delay))

            context.setdefault('group_reconnect_backoff_seconds',{})[str(index)]=delay

            try:await asyncio.wait_for(stop.wait(),delay)

            except asyncio.TimeoutError:pass

    tasks=[asyncio.create_task(receiver(i,g)) for i,g in enumerate(groups)]

    try:await asyncio.gather(*tasks)

    finally:

        for task in tasks:task.cancel()

        await asyncio.gather(*tasks,return_exceptions=True)





def fetch_depth(environment, symbol, limit=50, *, timeout=15):

    from ws_price_qty_sanity import DepthBook

    if environment not in ('live', 'demo') or not 1 <= int(limit) <= 1000:

        raise ValueError('Live/demo public spot depth 1..1000 only')

    started = time.perf_counter()

    started_utc = datetime.now(timezone.utc).isoformat()

    result = public_get('orderbook', {'category': 'spot', 'symbol': symbol, 'limit': limit}, timeout=timeout)

    bids, asks = OrderBook().apply({'type': 'snapshot', 'data': result})

    now = time.time()

    if abs(now * 1000 - int(result['ts'])) > 20000:

        raise ValueError('REST timestamp outside freshness bound')

    utc = datetime.fromtimestamp(now, timezone.utc).isoformat()

    return DepthBook(bids, asks, now, received_at_utc=utc, source_update_id=result['u'], exchange_sequence=result['seq'], exchange_event_at_ms=result['ts'], request_started_at_utc=started_utc, response_received_at_utc=utc, parsed_at_utc=utc, request_rtt_ms=(time.perf_counter()-started)*1000, http_status=200)



def fetch_depth_observed(environment, symbol, limit, timeout=15):

    _response_observation.headers={}

    try:

        book=fetch_depth(environment, symbol, limit, timeout=timeout)

        return book, 200, _response_observation.headers

    except urllib.error.HTTPError as exc:

        return None, exc.code, dict(exc.headers or {})

