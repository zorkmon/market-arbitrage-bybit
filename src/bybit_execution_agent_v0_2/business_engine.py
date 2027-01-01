"""Bybit final REST/preflight processor. Contains no private/order client."""

import hashlib

import json

import logging

from pathlib import Path

import sys

import time

import threading



CORE = Path(__file__).resolve().parents[1] / 'bybit_ws_sanity_v0_2'

sys.path.insert(0, str(CORE))

import bybit_public as api

import bybit_bridge as bridge

from bybit_paper_bridge import policy_from_config

from ws_price_qty_sanity import write_scanner_state

from rules_cache import RulesCache



def native_lineage_status(old_update,new_update,old_sequence=None,new_sequence=None):

    if new_update is None:return 'REST_UPDATE_ID_MISSING'

    if old_sequence is not None:

        if new_sequence is None:return 'REST_SEQUENCE_MISSING'

        return 'REST_OLDER_THAN_WS' if int(new_sequence)<int(old_sequence) else 'PASS'

    if old_update is None:return 'GATE2_NOT_AVAILABLE_REST_AUTHORITATIVE'

    return 'REST_OLDER_THAN_WS' if int(new_update)<int(old_update) else 'PASS'





class BybitExecutionEngine:

    def __init__(self, config_path, agent_id, logger=None):

        self.config_path = Path(config_path)

        self.config = json.loads(self.config_path.read_text())

        api.validate_config(self.config)

        api.configure_environment(self.config['environment'])

        self.agent_id = agent_id

        self.logger = logger or logging.getLogger(__name__)

        self.policy = policy_from_config(self.config)

        self.policy['websocket_screening_only'] = True

        self.monitor = api.PublicRequestMonitor(local_weight_limit=30, max_concurrent_requests=3)

        def fetch_rules():

            permit=self.monitor.acquire(1)

            if not permit.allowed:

                raise ValueError('RULES_REFRESH_DEFERRED_'+permit.reason)

            status=0

            try:

                rows=api.public_get('instruments-info', {'category': 'spot'}, timeout=3)['list']

                status=200

                return rows

            finally:

                self.monitor.complete(status)

        self.cache = RulesCache(self.config_path.parent/'state/instrument_rules.json', fetch_rules)

        self.cache.ensure()



    @property

    def rules_at(self):

        return time.monotonic() - (time.time() - self.cache.snapshot[2])



    def refresh_rules(self, allowed=lambda: True):

        started = time.monotonic()

        previous = self.cache.snapshot

        refreshed = self.cache.refresh(allowed)

        if refreshed:

            self.logger.info(

                'RULES CACHE REFRESH environment=%s elapsed_ms=%s source=BACKGROUND agent=%s',

                self.config['environment'], round((time.monotonic() - started) * 1000), self.agent_id,

            )

        elif self.cache.snapshot is not previous:

            self.logger.info(

                'RULES CACHE ADOPT environment=%s elapsed_ms=%s source=SHARED_CACHE agent=%s',

                self.config['environment'], round((time.monotonic() - started) * 1000), self.agent_id,

            )

        return refreshed



    def process(self, payload, transport_timing, rest_weight_authorizer=None):

        started = time.perf_counter()

        rules_started_at_ms = int(time.time()*1000)

        snapshot = self.cache.snapshot

        rules_lookup_ms = (time.perf_counter()-started)*1000

        rules_received_at_ms = int(time.time()*1000)

        # One immutable snapshot per opportunity; no refresh wait or age gate.

        if snapshot is None:

            result = dict(status='INSTRUMENT_RULES_UNAVAILABLE', reason='No valid instrument cache',

                          opportunity_id=payload.get('opportunity_id'), orders_submitted=0)

        else:

            request_count = 0

            request_lock=threading.Lock()

            def fetch(symbol):

                nonlocal request_count

                permit = self.monitor.acquire(1)

                if not permit.allowed:

                    raise ValueError('REST_SAFETY_' + permit.reason)

                status = 0

                headers = {}

                try:

                    with request_lock:request_count += 1

                    book, status, headers = api.fetch_depth_observed('live', symbol, 1000,

                        timeout=float(self.config['rest_depth_fallback_request_timeout_seconds']))

                    if book is None:

                        raise ValueError('REST_HTTP_' + str(status))

                    return book

                finally:

                    self.monitor.complete(status,headers)

            mode = payload.get('execution_validation_mode', 'DEEP_REST_REQUIRED')

            if mode == 'WS_FAST_PATH':

                result = bridge.validate_fast_path(payload, snapshot[0], self.policy)

            elif mode == 'DEEP_REST_REQUIRED':

                attempts = []

                remaining_authorized = max(0, int(payload.get('execution_rest_weight_budget') or 0))

                for attempt in range(2):

                    needed = max(0, 3 - remaining_authorized)

                    remaining_authorized = max(0, remaining_authorized - 3)

                    if needed and rest_weight_authorizer is not None:

                        authorization = rest_weight_authorizer(needed)

                        if not authorization.get('granted'):

                            result = dict(status='REJECTED', reason='REST_WEIGHT_LIMIT',

                                rest_weight_reason=authorization.get('reason'), orders_submitted=0,

                                opportunity_id=payload.get('opportunity_id'), legs=[], book_snapshots=[],

                                final_amount=None, profit_percent=None)

                            attempts.append(dict(depth=1000, lineage=[], result='REST_WEIGHT_LIMIT',

                                status='REST_DEPTH_1000_WEIGHT_DENIED',request_weight=0))

                            break

                    previous_request_count = request_count

                    result = bridge.recheck(payload, snapshot[0], self.policy,

                        fetcher=fetch, rules=snapshot[1])

                    comparisons = []

                    frozen = payload.get('gate2_update_ids') or {}

                    for book in result.get('book_snapshots', []):

                        old = frozen.get(book['symbol'])

                        new = book.get('source_update_id')

                        old_seq=(payload.get('gate2_sequences') or {}).get(book['symbol'])

                        new_seq=book.get('source_exchange_sequence')

                        status=native_lineage_status(old,new,old_seq,new_seq)

                        comparisons.append(dict(symbol=book['symbol'],gate2_update_id=old,rest_last_update_id=new,

                            gate2_sequence=old_seq,rest_sequence=new_seq,lineage_method='BYBIT_SEQ' if old_seq is not None else 'BYBIT_U_LEGACY',result=status))

                    failure = ('REST_UPDATE_ID_MISSING' if any(x['result']=='REST_UPDATE_ID_MISSING' for x in comparisons)

                               else 'REST_SEQUENCE_MISSING' if any(x['result']=='REST_SEQUENCE_MISSING' for x in comparisons)

                               else 'REST_OLDER_THAN_WS' if any(x['result']=='REST_OLDER_THAN_WS' for x in comparisons) else None)

                    if result.get('status') == 'FINAL_REST_PASSED_EXECUTION_DISABLED' and len(comparisons) != 3:

                        failure = 'REST_UPDATE_ID_MISSING' 

                    attempts.append(dict(depth=1000,lineage=comparisons,result=failure or result['status'],

                        status=failure or result['status'],request_weight=request_count-previous_request_count))

                    if failure == 'REST_OLDER_THAN_WS' and attempt == 0:

                        continue

                    if failure:

                        result.update(status='REJECTED',reason=failure,profit_percent=None,final_amount=None)

                    break

                result.update(progressive_attempts=attempts,terminal_reason_code=result.get('reason') or result['status'])

            else:

                result = dict(status='REJECTED',reason='UNKNOWN_EXECUTION_VALIDATION_MODE',orders_submitted=0,opportunity_id=payload.get('opportunity_id'))

            result.update(execution_validation_mode=mode,rest_request_weight=request_count)

        result.setdefault('rest_request_weight', 0)

        result['bybit_rest_capacity']=self.monitor.snapshot()

        result['success'] = result['status'] in {'FINAL_REST_PASSED_EXECUTION_DISABLED','WS_FAST_PATH_PASSED_EXECUTION_DISABLED'}

        result['execution_agent_id'] = self.agent_id

        result.update(rest_rules_lookup_ms=rules_lookup_ms,rules_started_at_ms=rules_started_at_ms,

                      rules_received_at_ms=rules_received_at_ms,test_only=bool(payload.get('test_only')))

        result['pipeline_timing'] = dict(transport_timing,

            scanner_final_decision_at_ms=payload.get('scanner_final_decision_at_ms'),

            validation_duration_ms=(time.perf_counter()-started)*1000,

            scanner_stage_timing=payload.get('scanner_stage_timing',{}))

        result['updated_at_ms'] = int(time.time()*1000)

        identity = hashlib.sha256(str(payload['opportunity_id']).encode()).hexdigest()

        write_scanner_state(self.config_path.parent/'paper_bridge/results'/(identity+'.json'),result)

        return result

