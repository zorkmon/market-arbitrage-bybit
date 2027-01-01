"""Pure offline execution simulator. No HTTP client, credentials or order transport."""
from decimal import Decimal, ROUND_DOWN, ROUND_UP

def number(value, signed=False):
    value = Decimal(str(value))
    if not value.is_finite() or (not signed and value <= 0):
        raise ValueError('NONPOSITIVE_OR_NONFINITE_VALUE')
    return value

def rounded(value, step, up=False):
    return (value / step).to_integral_value(rounding=ROUND_UP if up else ROUND_DOWN) * step

def fill(levels, quantity, limit, buy):
    left, cost = quantity, Decimal(0)
    for price, available in levels:
        price, available = number(price), number(available)
        if (buy and price > limit) or (not buy and price < limit):
            break
        take = min(left, available)
        cost += take * price
        left -= take
        if not left:
            break
    if left:
        raise ValueError('INSUFFICIENT_DEPTH_WITHIN_LIMIT')
    return cost

def preflight(payload, triangle, books, rules, policy):
    """Validate rounded order plans only. Never generate fill events or actual balances."""
    return _evaluate(payload, triangle, books, rules, policy, plan_only=True)


def simulate(payload, triangle, books, rules, policy, outcomes=None):
    """Offline fixture entrypoint; not used by the integrated production bridge."""
    return _evaluate(payload, triangle, books, rules, policy, outcomes)


def _evaluate(payload, triangle, books, rules, policy, outcomes=None, plan_only=False):
    """Plan all legs, then simulate fills. Uncertain/partial fills halt the route.

    outcomes is an offline fault fixture: FILLED, PARTIAL, REJECTED, or UNKNOWN.
    No outcome can cause an external action. Fees are charged on received assets.
    """
    if policy.get('execute') is not False or policy.get('dry_run') is not True or policy.get('scanner_only') is not True:
        raise ValueError('LIVE_EXECUTION_UNAVAILABLE')
    if policy.get('fee_percent') != 0.1:
        raise ValueError('FEE_POLICY_MISMATCH')
    outcomes = outcomes or ['FILLED'] * 3
    if len(outcomes) != 3 or any(o not in ('FILLED','PARTIAL','REJECTED','UNKNOWN') for o in outcomes):
        raise ValueError('INVALID_SIMULATION_OUTCOMES')
    initial = number(payload['trade_amount'])
    if initial > number(policy['max_trade_amount']) or len(triangle) != 3:
        raise ValueError('INVALID_ROUTE_OR_AMOUNT')
    fee = number(policy['fee_percent']) / 100
    balances, plans, held = {'USDT': initial}, [], 'USDT'
    result = dict(mode='PAPER_ONLY', orders_submitted=0, live_executor_invoked=False,
                  simulated_orders=[], balances={'USDT':str(initial)})
    try:
        for market in triangle:
            row = rules[market.symbol]
            if row['status'] != 'Trading' or (row['baseCoin'],row['quoteCoin']) != (market.base,market.quote):
                raise ValueError('INVALID_INSTRUMENT_RULES')
            lot = row['lotSizeFilter']
            step, tick = number(lot['basePrecision']), number(row['priceFilter']['tickSize'])
            buy = held == market.quote
            if held not in (market.base,market.quote):
                raise ValueError('BROKEN_ROUTE')
            out = market.base if buy else market.quote
            levels = books[market.symbol].asks if buy else books[market.symbol].bids
            best = number(levels[0][0])
            slip = number(policy['slippage_budget_percent'], signed=True) / 300
            limit = rounded(best * (1 + slip if buy else 1 - slip),tick,up=not buy)
            available = balances.get(held, Decimal(0))
            # Use the same rounded, consumed-level plan as the scanner/final gate.
            from dataclasses import replace
            from ws_price_qty_sanity import depth_conversion_leg
            planned = depth_conversion_leg(replace(market, quantity_step=str(step)),
                books[market.symbol], held, float(available), policy['fee_percent'],
                policy['slippage_budget_percent']/3, policy['quantity_buffer_percent'])
            qty = number(planned.rounded_order_qty)
            limit = rounded(number(planned.worst_price), tick, up=buy)
            if qty <= 0 or qty > number(lot['maxLimitOrderQty']):
                raise ValueError('QUANTITY_OUTSIDE_RULES')
            quote = fill(levels,qty,limit,buy)
            if min(qty*limit,quote) < number(lot['minOrderAmt']):
                raise ValueError('BELOW_MINIMUM_NOTIONAL')
            spent, gross = (quote,qty) if buy else (qty,quote)
            if spent > available:
                raise ValueError('INSUFFICIENT_PAPER_BALANCE')
            net = gross * (1-fee)
            balances[held] = available-spent
            balances[out] = balances.get(out,Decimal(0))+net
            plans.append(dict(symbol=market.symbol,side='BUY' if buy else 'SELL',asset_in=held,asset_out=out,
                quantity=str(qty),limit_price=str(limit),spent=str(spent),gross_received=str(gross),
                fee=str(gross*fee),net_received=str(net),rounded_order_qty=str(qty),
                input_dust=str(available-spent),order_type='LIMIT',time_in_force='IOC'))
            held = out
        if held != 'USDT':
            raise ValueError('ROUTE_NOT_CLOSED')
        projected_final = number(plans[-1]['net_received'])
        projected = (projected_final/initial-1)*100
        target = max(number(policy['min_profit_percent'], signed=True),
                     number(payload['min_profit_percent'], signed=True))
        if target < 0 and payload.get('test_only') is not True:
            raise ValueError('NEGATIVE_TARGET_REQUIRES_TEST_PAYLOAD')
        if projected < target:
            raise ValueError('ROUNDED_PROFIT_BELOW_TARGET')
    except (KeyError,ValueError,IndexError) as exc:
        if plan_only:
            return dict(mode='PRE_ORDER_VALIDATION',status='PREFLIGHT_REJECTED',reason=str(exc),orders_submitted=0)
        return dict(result,status='PAPER_PREFLIGHT_REJECTED',reason=str(exc))

    if plan_only:
        return dict(mode='PRE_ORDER_VALIDATION',status='PREFLIGHT_PASSED',
                    order_plans=plans,projected_profit_percent=str(projected),
                    projected_final_amount=str(projected_final),orders_submitted=0,
                    reason='Rounded plans validated; execution disabled; no order submitted')

    balances = {'USDT':initial}
    for index,(plan,outcome) in enumerate(zip(plans,outcomes),1):
        event=dict(plan,leg=index,status=outcome)
        if outcome == 'UNKNOWN':
            result['simulated_orders'].append(event)
            result.update(status='PAPER_RECONCILIATION_REQUIRED',unknown_leg=index,
                          balances_are_confirmed=False,reason='UNKNOWN_FILL_NO_RETRY_NO_NEXT_LEG')
            break
        ratio = Decimal('0.5') if outcome == 'PARTIAL' else Decimal(0) if outcome == 'REJECTED' else Decimal(1)
        spent, net = Decimal(plan['spent'])*ratio, Decimal(plan['net_received'])*ratio
        balances[plan['asset_in']] = balances.get(plan['asset_in'],Decimal(0))-spent
        balances[plan['asset_out']] = balances.get(plan['asset_out'],Decimal(0))+net
        event.update(actual_spent=str(spent),actual_received=str(net),actual_fee=str(Decimal(plan['fee'])*ratio))
        result['simulated_orders'].append(event)
        if outcome != 'FILLED':
            result.update(status='PAPER_HALTED_EXPOSURE',reason=f'LEG_{index}_{outcome}',balances_are_confirmed=True)
            break
    else:
        result.update(status='PAPER_COMPLETED',profit_usdt=str(balances['USDT']-initial),
                      profit_percent=str((balances['USDT']/initial-1)*100),balances_are_confirmed=True)
    result['balances']={asset:str(amount) for asset,amount in balances.items()}
    result['residual_assets']={asset:str(amount) for asset,amount in balances.items() if asset!='USDT' and amount}
    return result
