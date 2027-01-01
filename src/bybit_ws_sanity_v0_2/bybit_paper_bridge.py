"""Integrated paper handoff using the scanner's already-budgeted final REST books."""
import json
import time
from pathlib import Path
import bybit_bridge as bridge
import ws_price_qty_sanity as core

def policy_from_config(config):
    policy=dict(bridge.POLICY,paper_execution_enabled=False,preflight_required=True,
                environment=config.get('environment', 'live'))
    for key in ('execute','dry_run','scanner_only','fee_percent','min_profit_percent'):
        policy[key]=config[key]
    policy['max_book_age_ms']=config['rest_execution_max_book_age_ms']
    policy['max_book_skew_ms']=config['rest_execution_max_book_skew_ms']
    policy['slippage_budget_percent']=min(abs(config['min_profit_percent'])*config['slippage_budget_fraction_of_target'],config['slippage_budget_cap_percent'])
    policy['quantity_buffer_percent']=config['quantity_safety_buffer_percent']
    bridge.enforce_no_execution(policy)
    if config.get('rest_execution_confirmation_required') is not True:
        raise ValueError('PAPER_REQUIRES_FINAL_REST_GATE')
    return policy

def process_confirmed(payload, config, books, rules, directory, clock=None):
    """No network. Caller must supply complete books from its final REST check."""
    started_ms=int(time.time()*1000)
    started=time.perf_counter()
    policy=policy_from_config(config)
    from bybit_public import normalize_instruments
    markets={m.symbol:m for m in normalize_instruments(list(rules.values()))}
    directory=Path(directory)
    inbox=directory/'inbox';inbox.mkdir(parents=True,exist_ok=True)
    # Keep the standard scanner payload and bridge claiming/dedup path.
    import hashlib
    identity=hashlib.sha256(str(payload['opportunity_id']).encode()).hexdigest()
    path=inbox/(identity+'.json')
    core.write_scanner_state(path,payload)
    result=bridge.process_one(path,directory,markets,policy,books.__getitem__,clock,rules)
    result['rest_source']='SHARED_SCANNER_FINAL_GATE'
    result['additional_rest_calls']=0
    result['updated_at_ms']=int(time.time()*1000)
    result['pipeline_timing'] = dict(validation_started_at_ms=started_ms,
        validation_completed_at_ms=result['updated_at_ms'],
        validation_duration_ms=(time.perf_counter()-started)*1000,
        scanner_stage_timing=payload.get('scanner_stage_timing',{}))
    if result.get('opportunity_id') == payload['opportunity_id']:
        core.write_scanner_state(directory/'results'/(identity+'.json'),result)
    core.write_scanner_state(directory/'latest.json',result)
    return result
