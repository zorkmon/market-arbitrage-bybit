"""Only reconciled exchange events can establish actual completed-trade profit."""
import math

def attach_actual_results(row):
    if row.get('final_source') == 'EXCHANGE_FILLS':
        row.pop('final_source')
    row.pop('actual_final_amount', None)
    row.pop('actual_profit_percent', None)
    row.update(actual_final_usdt='N/A',actual_net_usdt='N/A',actual_net_percent='N/A')
    events = row.get('execution_events', [])
    legs = sorted((e for e in events if e.get('event') == 'LEG'), key=lambda e: e.get('leg',0))
    if (row.get('trade_outcome') != 'SUCCESSFUL TRADE' or len(legs) != 3
            or [e.get('leg') for e in legs] != [1,2,3]
            or any(e.get('status') != 'FILLED' for e in legs)
            or any(e.get('event') == 'BACKOUT' for e in events)):
        return row
    try:
        initial = float(row['executive_summary']['starting_amount'])
        outputs = [float(e['output']['quantity']) for e in legs]
        if initial <= 0 or not all(math.isfinite(n) and n > 0 for n in [initial,*outputs]):
            return row
        if legs[-1]['output']['asset'] != 'USDT':
            return row
        final = outputs[-1]
        net = final-initial
        percent = 100*net/initial
    except (KeyError, TypeError, ValueError):
        return row
    row.update(actual_final_amount=final,actual_profit_percent=percent,
        actual_final_usdt=f'{final:.8f}', actual_net_usdt=f'{net:+.8f}',
        actual_net_percent=f'{percent:+.6f}%',final_source='EXCHANGE_FILLS')
    return row
