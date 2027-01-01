# Frozen calculation reference extracted from immutable Binance RC80.

# Source SHA256: f337d0c3398849744ecb273c98a8cc969c98cfdb3d441be9d02aa014db6347c1

from __future__ import annotations

import math

from dataclasses import dataclass

from decimal import Decimal,ROUND_DOWN

from typing import Any



@dataclass(frozen=True)

class Market:

    symbol: str

    base: str

    quote: str

    quantity_step: str = "0"

    min_qty: str = "0"

    max_qty: str = "0"

    tick_size: str = "0"

    min_price: str = "0"

    max_price: str = "0"

    min_notional: str = "0"

    max_notional: str = "0"



@dataclass(frozen=True)

class BookTicker:

    bid: float

    bid_qty: float

    ask: float

    ask_qty: float

    received_at: float

    received_at_utc: str | None = None

    source_update_id: int | str | None = None

    exchange_event_at_ms: int | None = None

    connection_generation: int | None = None



@dataclass(frozen=True)

class DepthBook:

    bids: tuple[tuple[float, float], ...]

    asks: tuple[tuple[float, float], ...]

    received_at: float

    received_at_utc: str | None = None

    source_update_id: int | str | None = None

    exchange_event_at_ms: int | None = None

    connection_generation: int | None = None

    request_started_at_utc: str | None = None

    response_received_at_utc: str | None = None

    parsed_at_utc: str | None = None

    request_rtt_ms: float | None = None

    http_status: int | None = None



@dataclass(frozen=True)

class DepthFill:

    """One consumed order-book level; the accounting source of truth."""

    level: int

    price: float

    available_base_qty: float

    consumed_base_qty: float

    quote_value: float



@dataclass(frozen=True)

class DepthLeg:

    symbol: str

    side: str

    qty_in: float

    qty_out: float

    filled_with_buffer: bool

    weighted_price: float

    worst_price: float

    slippage_percent: float

    depth_inconclusive: bool = False

    reference_price: float = 0.0

    required_input_qty: float = 0.0

    consumed_input_qty: float = 0.0

    available_input_qty: float = 0.0

    buffered_required_input_qty: float = 0.0

    input_filled: bool = False

    buffer_filled: bool = False

    stopped_by_slippage: bool = False

    fills: tuple[DepthFill, ...] = ()

    rounded_order_qty: float = 0.0

    input_dust: float = 0.0

    trading_rules_passed: bool = True

    trading_rule_reason: str | None = None



def gate2_trading_rule_check(

    market: Market, order_qty: float, price: float,

) -> tuple[bool, str | None]:

    """Apply the exchangeInfo rules frozen in the scanner's market cache."""

    qty = Decimal(str(order_qty))

    px = Decimal(str(price))

    values = {

        "min_qty": Decimal(market.min_qty), "max_qty": Decimal(market.max_qty),

        "min_price": Decimal(market.min_price), "max_price": Decimal(market.max_price),

        "min_notional": Decimal(market.min_notional),

        "max_notional": Decimal(market.max_notional),

    }

    notional = qty * px

    failures = []

    if values["min_qty"] > 0 and qty < values["min_qty"]: failures.append("MIN_QTY")

    if values["max_qty"] > 0 and qty > values["max_qty"]: failures.append("MAX_QTY")

    if values["min_price"] > 0 and px < values["min_price"]: failures.append("MIN_PRICE")

    if values["max_price"] > 0 and px > values["max_price"]: failures.append("MAX_PRICE")

    if values["min_notional"] > 0 and notional < values["min_notional"]:

        failures.append("MIN_NOTIONAL")

    if values["max_notional"] > 0 and notional > values["max_notional"]:

        failures.append("MAX_NOTIONAL")

    return (not failures, None if not failures else "BINANCE_RULE_" + "+".join(failures))



@dataclass(frozen=True)

class LegResult:

    symbol: str

    side: str

    asset_in: str

    asset_out: str

    qty_in: float

    qty_out: float

    price: float

    available_base_qty: float

    required_base_qty: float

    sufficient: bool

    rounded_order_qty: float = 0.0

    input_dust: float = 0.0



@dataclass(frozen=True)

class TriangleResult:

    profitable: bool

    sufficient: bool

    final_amount: float

    profit_percent: float

    legs: tuple[LegResult, LegResult, LegResult]



def floor_quantity_to_step(quantity: float, step: str | float) -> float:

    """Floor a base-asset order quantity exactly as Binance LOT_SIZE requires."""

    value = Decimal(str(quantity))

    increment = Decimal(str(step))

    if increment <= 0:

        return float(value)

    return float((value / increment).to_integral_value(rounding=ROUND_DOWN) * increment)



def conversion_leg(

    market: Market,

    book: BookTicker,

    held_asset: str,

    amount: float,

    fee_percent: float,

    check_quantity: bool = True,

) -> LegResult:

    """Convert held_asset through market using Binance base/quote conventions."""

    fee_factor = 1.0 - fee_percent / 100.0

    if held_asset == market.quote:

        required_base = amount / book.ask

        rounded_order_qty = floor_quantity_to_step(required_base, market.quantity_step)

        input_dust = max(0.0, amount - rounded_order_qty * book.ask)

        sufficient = (required_base <= book.ask_qty) if check_quantity else True

        return LegResult(

            market.symbol, "BUY", held_asset, market.base, amount,

            rounded_order_qty * fee_factor, book.ask, book.ask_qty, required_base, sufficient,

            rounded_order_qty, input_dust,

        )

    if held_asset == market.base:

        required_base = amount

        rounded_order_qty = floor_quantity_to_step(required_base, market.quantity_step)

        input_dust = max(0.0, amount - rounded_order_qty)

        sufficient = (required_base <= book.bid_qty) if check_quantity else True

        return LegResult(

            market.symbol, "SELL", held_asset, market.quote, amount,

            rounded_order_qty * book.bid * fee_factor, book.bid, book.bid_qty,

            required_base, sufficient, rounded_order_qty, input_dust,

        )

    raise ValueError(f"{held_asset} is not traded by {market.symbol}")



def evaluate_triangle(

    triangle: tuple[Market, Market, Market],

    books: dict[str, BookTicker],

    base_currency: str,

    trade_amount: float,

    min_profit_percent: float,

    fee_percent: float,

) -> TriangleResult:

    held = base_currency

    amount = trade_amount

    legs: list[LegResult] = []

    sufficient = True

    for market in triangle:

        leg = conversion_leg(market, books[market.symbol], held, amount, fee_percent)

        legs.append(leg)

        sufficient = sufficient and leg.sufficient

        held, amount = leg.asset_out, leg.qty_out

    if held != base_currency:

        raise ValueError("triangle does not return to the configured base currency")

    profit_percent = (amount / trade_amount - 1.0) * 100.0

    return TriangleResult(

        profitable=profit_percent >= min_profit_percent,

        sufficient=sufficient,

        final_amount=amount,

        profit_percent=profit_percent,

        legs=(legs[0], legs[1], legs[2]),

    )



def evaluate_depth_top_triangle(

    triangle: tuple[Market, Market, Market], depths: dict[str, DepthBook],

    base_currency: str, trade_amount: float, fee_percent: float,

) -> TriangleResult:

    """Independently recompute top profit from the depth snapshot's level one."""

    books = {}

    for market in triangle:

        depth = depths[market.symbol]

        bid, bid_qty = depth.bids[0]

        ask, ask_qty = depth.asks[0]

        books[market.symbol] = BookTicker(bid, bid_qty, ask, ask_qty, depth.received_at)

    return evaluate_triangle(

        triangle, books, base_currency, trade_amount,

        min_profit_percent=-1_000_000.0, fee_percent=fee_percent,

    )



def depth_conversion_leg(

    market: Market, depth: DepthBook, held_asset: str, amount: float,

    fee_percent: float, per_leg_slippage_percent: float,

    quantity_buffer_percent: float,

) -> DepthLeg:

    """Price the real amount and prove buffered capacity inside the slippage limit."""

    fee_factor = 1.0 - fee_percent / 100.0

    buffer_factor = 1.0 + quantity_buffer_percent / 100.0

    tolerance = max(1e-12, amount * 1e-12)

    if held_asset == market.quote:

        reference = depth.asks[0][0]

        limit = reference * (1 + per_leg_slippage_percent / 100)



        def fill(quote_amount: float) -> tuple[float, float, float, float, bool, tuple[DepthFill, ...]]:

            remaining = quote_amount

            base_filled = quote_spent = worst = 0.0

            stopped_by_slippage = False

            fills: list[DepthFill] = []

            for level, (price, available) in enumerate(depth.asks, start=1):

                if price > limit:

                    stopped_by_slippage = True

                    break

                take = min(available, remaining / price)

                if take <= 0:

                    continue

                base_filled += take

                quote_spent += take * price

                remaining -= take * price

                worst = price

                fills.append(DepthFill(level, price, available, take, take * price))

                if remaining <= max(1e-12, quote_amount * 1e-12):

                    break

            return base_filled, quote_spent, worst, remaining, stopped_by_slippage, tuple(fills)



        base_filled, quote_spent, worst, remaining, stopped, fills = fill(amount)

        _, _, _, buffered_remaining, buffer_stopped, _ = fill(amount * buffer_factor)

        weighted = quote_spent / base_filled if base_filled else 0.0

        inconclusive = ((remaining > tolerance and not stopped) or

                        (buffered_remaining > tolerance * buffer_factor and not buffer_stopped))

        available_input = sum(price * available for price, available in depth.asks if price <= limit)

        rounded_order_qty = floor_quantity_to_step(base_filled, market.quantity_step)

        input_dust = max(0.0, amount - rounded_order_qty * weighted) if weighted else amount

        rules_ok, rule_reason = gate2_trading_rule_check(

            market, rounded_order_qty, weighted or reference,

        )

        return DepthLeg(

            market.symbol, "BUY", amount, rounded_order_qty * fee_factor,

            remaining <= tolerance and buffered_remaining <= tolerance * buffer_factor,

            weighted, worst, ((weighted / reference) - 1) * 100 if weighted else 0.0,

            inconclusive, reference, amount, quote_spent, available_input,

            amount * buffer_factor, remaining <= tolerance,

            buffered_remaining <= tolerance * buffer_factor, stopped or buffer_stopped, fills,

            rounded_order_qty, input_dust, rules_ok, rule_reason,

        )

    if held_asset == market.base:

        reference = depth.bids[0][0]

        limit = reference * (1 - per_leg_slippage_percent / 100)



        def fill(base_amount: float) -> tuple[float, float, float, float, bool, tuple[DepthFill, ...]]:

            remaining = base_amount

            base_sold = quote_received = worst = 0.0

            stopped_by_slippage = False

            fills: list[DepthFill] = []

            for level, (price, available) in enumerate(depth.bids, start=1):

                if price < limit:

                    stopped_by_slippage = True

                    break

                take = min(available, remaining)

                if take <= 0:

                    continue

                base_sold += take

                quote_received += take * price

                remaining -= take

                worst = price

                fills.append(DepthFill(level, price, available, take, take * price))

                if remaining <= max(1e-12, base_amount * 1e-12):

                    break

            return base_sold, quote_received, worst, remaining, stopped_by_slippage, tuple(fills)



        base_sold, quote_received, worst, remaining, stopped, fills = fill(amount)

        _, _, _, buffered_remaining, buffer_stopped, _ = fill(amount * buffer_factor)

        weighted = quote_received / base_sold if base_sold else 0.0

        inconclusive = ((remaining > tolerance and not stopped) or

                        (buffered_remaining > tolerance * buffer_factor and not buffer_stopped))

        available_input = sum(available for price, available in depth.bids if price >= limit)

        rounded_order_qty = floor_quantity_to_step(base_sold, market.quantity_step)

        adjusted_quote_received = (

            quote_received * rounded_order_qty / base_sold if base_sold else 0.0

        )

        input_dust = max(0.0, amount - rounded_order_qty)

        rules_ok, rule_reason = gate2_trading_rule_check(

            market, rounded_order_qty, weighted or reference,

        )

        return DepthLeg(

            market.symbol, "SELL", amount, adjusted_quote_received * fee_factor,

            remaining <= tolerance and buffered_remaining <= tolerance * buffer_factor,

            weighted, worst, (1 - weighted / reference) * 100 if weighted else 0.0,

            inconclusive, reference, amount, base_sold, available_input,

            amount * buffer_factor, remaining <= tolerance,

            buffered_remaining <= tolerance * buffer_factor, stopped or buffer_stopped, fills,

            rounded_order_qty, input_dust, rules_ok, rule_reason,

        )

    raise ValueError(f"{held_asset} is not traded by {market.symbol}")



def evaluate_depth_triangle(

    triangle: tuple[Market, Market, Market], depths: dict[str, DepthBook],

    base_currency: str, trade_amount: float, min_profit_percent: float,

    fee_percent: float, total_slippage_budget_percent: float,

    quantity_buffer_percent: float,

) -> tuple[bool, float, tuple[DepthLeg, ...]]:

    per_leg = total_slippage_budget_percent / 3.0

    held, amount = base_currency, trade_amount

    legs: list[DepthLeg] = []

    for market in triangle:

        leg = depth_conversion_leg(

            market, depths[market.symbol], held, amount, fee_percent,

            per_leg, quantity_buffer_percent,

        )

        legs.append(leg)

        if not leg.filled_with_buffer or not leg.trading_rules_passed:

            return False, -100.0, tuple(legs)

        held = market.base if held == market.quote else market.quote

        amount = leg.qty_out

    profit = (amount / trade_amount - 1) * 100

    total_slippage = sum(max(0.0, leg.slippage_percent) for leg in legs)

    passed = total_slippage <= total_slippage_budget_percent and profit >= min_profit_percent

    return passed, profit, tuple(legs)



def depth_leg_result(leg: DepthLeg) -> str:

    if not leg.trading_rules_passed:

        return leg.trading_rule_reason or "REJECT_BINANCE_TRADING_RULE"

    if leg.filled_with_buffer:

        return "PASS"

    if leg.depth_inconclusive:

        return "REST_DEPTH_INCONCLUSIVE"

    if leg.stopped_by_slippage:

        if not leg.input_filled:

            return "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT"

        if not leg.buffer_filled:

            return "REJECT_QUANTITY_BUFFER_NOT_MET"

        return "REJECT_PRICE_SLIPPAGE_LIMIT"

    if not leg.input_filled:

        return "REST_DEPTH_INCONCLUSIVE"

    if not leg.buffer_filled:

        return "REJECT_QUANTITY_BUFFER_NOT_MET"

    return "REJECT"

