"""Join real final-REST/preflight results to scanner audits, without trade claims."""

import hashlib

import json

import re

from datetime import datetime





def is_rest_capacity_reason(reason):

    """HTTP codes need explicit context; arbitrary numeric values are not codes."""

    reason = str(reason).upper().strip()

    named = ('DEFER', 'COOLDOWN', 'CONCURRENCY', 'WEIGHT', 'RATE_LIMIT',

             'TOO MANY REQUESTS', 'RETRY')

    return (reason in {'418', '429'} or any(marker in reason for marker in named)

            or re.search(r'\b(?:HTTP(?:\s+STATUS)?|STATUS|CODE|ERROR)\s*[:=_-]?\s*(?:418|429)(?![\w.])', reason) is not None)





def gate2_refresh_evidence(row):

    """Derive display state only from Gate 2's own immutable failure evidence."""

    status = str(row.get('gate2_refresh_status') or '').upper().strip()

    reason = str(row.get('gate2_refresh_reason') or row.get('gate2_reason') or '')

    summary = row.get('executive_summary') or {}

    stage = str(summary.get('failed_stage') or '').upper()

    if not reason and stage.startswith(('GATE_2', 'GATE2')):

        reason = str(summary.get('failure_reason') or '')

    if not status and reason.upper().startswith('GATE2_REFRESH_TIMEOUT'):

        status = 'GATE2_REFRESH_TIMEOUT'

    return status, reason





def gate2_inconclusive_evidence(row):

    """Source incompleteness is independent of financial rejection and order status."""

    status, reason = gate2_refresh_evidence(row)

    source_failure = str(reason).upper().startswith((

        'MISSING_DEPTH', 'INVALID_DEPTH', 'INVALID_EMPTY_DEPTH', 'STALE_DEPTH',

        'SKEWED_DEPTH', 'MIXED_WS_GENERATION', 'WS_CONNECTION_NOT_READY:',

        'GATE2_REFRESH_TIMEOUT',

    ))

    return status == 'GATE2_REFRESH_TIMEOUT' or source_failure, reason





def canonical_rest_leg(leg):

    """Map the scanner's audit schema to the shared execution REST widgets."""

    row = dict(leg)

    row.setdefault('output_after_fee', row.get('net_output', {}).get('quantity'))

    row.setdefault('output_asset', row.get('asset_out'))

    row.setdefault('reason', row.get('result', 'NOT EVALUATED'))

    required, available = row.get('required_input_qty'), row.get('available_input_qty')

    if required and available is not None:

        row.setdefault('quantity_coverage_percent', 100*available/required)

    buffered = row.get('buffered_required_input_qty')

    if buffered and available is not None:

        row.setdefault('buffer_coverage_percent', 100*available/buffered)

    return row



def attach_validation(rows, directory):

    for row in rows:

        # Gate 2 evidence outranks the generic handoff/execution lifecycle.

        # Apply even without an agent result (for example EXECUTOR_BUSY).

        ws_legs = row.get('websocket', {}).get('legs', [])

        if gate2_inconclusive_evidence(row)[0]:

            row['websocket_result'] = 'INCONCLUSIVE'

        elif row.get('gate2_decision') == 'DEEP_REST_REQUIRED':

            row['websocket_result'] = 'FAIL'

        elif ws_legs and any(leg.get('result') != 'PASS' for leg in ws_legs):

            row['websocket_result'] = 'FAIL'

        row.setdefault('handoff_failure_category', 'N/A')

        for field in ('execution_rest_projected_percent','execution_rest_result','execution_rest_reason'):

            row.setdefault(field, 'N/A')

        identity=row.get('opportunity_id')

        if not identity:

            continue

        path=directory/(hashlib.sha256(str(identity).encode()).hexdigest()+'.json')

        try:

            result=json.loads(path.read_text())

        except (OSError,ValueError):

            continue

        if result.get('opportunity_id') != identity or result.get('status','').startswith('PAPER_'):

            continue

        # Reconciled exchange outcomes outrank a later transport/validation failure.

        if row.get('ledger_terminal_authoritative') or row.get('execution_events'):

            continue

        fast = result.get('execution_validation_mode') == 'WS_FAST_PATH'

        passed=result.get('status') in {'FINAL_REST_PASSED_EXECUTION_DISABLED','WS_FAST_PATH_PASSED_EXECUTION_DISABLED'}

        timing = dict(result.get('pipeline_timing', {}))

        if timing.get('scanner_final_decision_at_ms') is None:

            stamp = row.get('timeline', {}).get('final_decision_at_utc')

            if stamp:

                try:

                    timing['scanner_final_decision_at_ms'] = round(datetime.fromisoformat(stamp.replace('Z','+00:00')).timestamp()*1000)

                except (ValueError, TypeError):

                    pass

        if result.get('execution_agent_id'):

            timing['transport'] = 'persistent_websocket'

            # The transport ACK is persisted independently of the business result.

            agent_id = result['execution_agent_id']

            if row.get('executor_ack_at_ms') is not None:

                timing['executor_ack_at_ms'] = row['executor_ack_at_ms']

            if agent_id in ('executor-1', 'executor-2') and str(identity).isalnum() and len(directory.parents) > 2:

                receipt = directory.parents[2]/'bybit_execution_agent_v0_2/audit'/agent_id/(str(identity)+'.received.json')

                try:

                    ack = json.loads(receipt.read_text()).get('ack', {})

                    timing['executor_ack_at_ms'] = ack.get('ack_at_ms')

                except (OSError, ValueError):

                    pass

        row.update(validation_result=result,trade_outcome='DRY RUN VALIDATED' if passed else 'DRY RUN REJECTED',

            trade_stage='DRY RUN', trade_reason=result.get('reason',result.get('status','UNKNOWN')),

            final_classification='DRY RUN VALIDATED' if passed else 'DRY RUN REJECTED',

            orders_submitted=0,pipeline_timing=timing)

        row.update(execution_agent_id=result.get('execution_agent_id', row.get('execution_agent_id','N/A')),

            execution_rest_projected_percent=(f"{result['profit_percent']:+.6f}%" if result.get('final_amount') is not None and result.get('profit_percent') is not None else 'N/A'),

            execution_rest_result='PASS' if passed else 'FAIL',

            execution_rest_reason=result.get('reason',result['status']),

            purchase_rest_gate_result='PASS' if passed else 'FAIL',

            execution_result='REAL ORDERS BLOCKED', final_source='EXECUTION_AGENT_REST_PROJECTION',

            actual_final_usdt='N/A',actual_net_usdt='N/A',actual_net_percent='N/A',

            rest_execution_gate=dict(status='PASS' if passed else 'FAIL',

                reason=result.get('reason',result['status']),legs=[canonical_rest_leg(l) for l in result.get('legs',[])],

                profit_percent=result.get('profit_percent') if result.get('final_amount') is not None else None,final_amount=result.get('final_amount'),

                book_ages_ms=result.get('rest_book_ages_ms',[]),rest_fetch_ms=result.get('rest_fetch_ms')))

        for key in ('execution_validation_mode','terminal_reason_code','progressive_attempts','rest_request_weight','depth','book_skew_ms','book_snapshots','rest_started_at_ms','books_fetched_at_ms',

                    'decision_at_ms','rest_rules_lookup_ms','rest_local_calculation_ms','rules_started_at_ms','rules_received_at_ms'):

            if key in result:

                row['rest_execution_gate'][key] = result[key]

        row['rest_execution_gate']['validation_mode'] = result.get('execution_validation_mode')

        row['rest_execution_gate']['gate_event'] = 'GATE2_FAST_PATH' if fast else 'REST_EXECUTION_GATE'

        if fast:

            row['final_source'] = 'GATE2_WS_PROJECTION'

            row['execution_rest_result'] = 'NOT REQUIRED'

            row['execution_rest_projected_percent'] = 'N/A'

            row['purchase_rest_gate_result'] = 'NOT REQUIRED'

        elif not passed and is_rest_capacity_reason(result.get('reason', '')):

            # Capacity denial is not an evaluated financial rejection or an order.

            row.update(trade_outcome='NOT EXECUTED', trade_stage='REST SAFETY GATE',

                       final_classification='QUALIFIED — REST PENDING',

                       execution_rest_result='DEFERRED', purchase_rest_gate_result='DEFERRED',

                       execution_result='NOT STARTED')

            row['rest_execution_gate']['status'] = 'DEFERRED'

        row['test_only'] = result.get('test_only', False)

        if row['test_only']:

            target = row.get('executive_summary', {}).get('target_profit_percent')

            if target is None:

                target = row.get('target_profit_percent')

            label = f'DEV CANARY · target {float(target):+.2f}%' if target is not None else 'DEV CANARY · temporary test target'

            row['trade_reason'] = f"{label} · {row['trade_reason']}"

            row['execution_rest_reason'] = f"{label} · {row['execution_rest_reason']}"

    return rows



def performance_row(record):

    result=record['validation_result']

    timing=result.get('pipeline_timing',{})

    scanner=timing.get('scanner_stage_timing',{})

    duration=timing.get('validation_duration_ms')

    row=dict(timestamp=record.get('timestamp',''),opportunity_id=record.get('opportunity_id'),

        execution_agent_id=result.get('execution_agent_id','N/A'),

        triangle=record.get('triangle','N/A'),reached='FINAL REST / PREFLIGHT Â· ORDERS DISABLED',

        profit_transition='N/A',profit_impact='PROJECTED ONLY',delay_assessment='No order submitted',

        performance='MEASURED' if duration is not None else 'NOT MEASURED',

        slow_reason='Bridge time includes validation and audit persistence; REST time includes scanner calculation',

        outcome=record.get('trade_outcome'),reason=record.get('trade_reason'),_record=record)

    for key in ('queue_ms','startup_ms','setup_ms','rules_ms','local_ms','total_gate_ms'):

        row[key]='N/A'

    row['bridge_ms']='N/A' if result.get('execution_agent_id') else round(duration,2) if duration is not None else 'N/A'

    rest=result.get('rest_fetch_ms',scanner.get('rest_fallback_total_ms'))

    row['depth_ms']=round(rest,2) if rest is not None else 'N/A'

    if result.get('execution_agent_id'):

        row['total_gate_ms']=round(duration,2) if duration is not None else 'N/A'

        row['slow_reason']='Persistent agent validation duration; no process startup or legacy bridge'

        joined = record.get('pipeline_timing', timing)

        gate = record.get('rest_execution_gate', {})

        def elapsed(start, end):

            return round(end-start, 3) if isinstance(start, (int,float)) and isinstance(end, (int,float)) and end >= start else 'N/A'

        scanner_decision = joined.get('scanner_final_decision_at_ms') or joined.get('gate1_passed_at_ms')

        received = joined.get('executor_received_at_ms')

        row['queue_ms'] = elapsed(scanner_decision, joined.get('scanner_sent_at_ms'))

        row['bridge_ms'] = elapsed(joined.get('scanner_sent_at_ms'), received)

        row['startup_ms'] = elapsed(received, joined.get('executor_ack_at_ms'))

        row['setup_ms'] = elapsed(received, gate.get('rest_started_at_ms'))

        row['total_gate_ms'] = elapsed(scanner_decision, gate.get('decision_at_ms'))

    for column, field in (('rules_ms','rest_rules_lookup_ms'),('local_ms','rest_local_calculation_ms')):

        if result.get(field) is not None:

            row[column] = round(result[field],3)

    slow=[]

    for column,limit in (('depth_ms',2000),('rules_ms',50),('local_ms',50),('total_gate_ms',3000)):

        value=row[column]

        if isinstance(value,(int,float)) and value>limit:

            slow.append(f'{column} {value:.0f}>{limit} ms')

    if slow:

        row['performance']='SLOW'

        row['slow_reason']='; '.join(slow)

    row['orders_ms']='Not measured â€” execution disabled'

    profit=result.get('preflight',{}).get('projected_profit_percent')

    if profit is not None:

        row['profit_transition']=f'Final rounded projection {float(profit):+.6f}%'

    return row

