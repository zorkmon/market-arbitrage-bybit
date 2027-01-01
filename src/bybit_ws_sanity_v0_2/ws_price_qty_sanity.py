"""Standalone Binance Spot WebSocket price + top-of-book quantity sanity tester."""



from __future__ import annotations

from decimal import Decimal, ROUND_DOWN



import argparse

import asyncio

import json

import logging

import math

from logging.handlers import TimedRotatingFileHandler

import os

import sys

import time

import uuid

import urllib.parse

import urllib.request

import urllib.error

from dataclasses import dataclass

from datetime import datetime, timezone

from pathlib import Path

from typing import Any, Iterable





WS_FAST_PATH = "WS_FAST_PATH"

DEEP_REST_REQUIRED = "DEEP_REST_REQUIRED"

DROP_SOURCE_UNHEALTHY = "DROP_SOURCE_UNHEALTHY"

DROP_NET_BELOW_TARGET = "DROP_NET_BELOW_TARGET"

DROP_MIN_NET_BELOW_TARGET = "DROP_MIN_NET_BELOW_TARGET"

DROP_PRICE_SLIPPAGE_LIMIT = "DROP_PRICE_SLIPPAGE_LIMIT"

DROP_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT = "DROP_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT"

DROP_QUANTITY_BUFFER_NOT_MET = "DROP_QUANTITY_BUFFER_NOT_MET"



EXECUTOR_DIRECT_HANDOFF = "EXECUTOR_DIRECT_HANDOFF"

EXECUTOR_DIRECT_TERMINAL = "EXECUTOR_DIRECT_TERMINAL"

LEGACY_SCANNER_PATH = "LEGACY_SCANNER_PATH"



GATE2_REFRESH_START = "GATE2_REFRESH_START"

GATE2_REFRESH_WAIT = "GATE2_REFRESH_WAIT"

GATE2_REFRESH_READY = "GATE2_REFRESH_READY"

GATE2_REFRESH_TIMEOUT = "GATE2_REFRESH_TIMEOUT"





class DepthRecoveryRequested(Exception):

    """Internal control signal requesting a clean stream resubscription."""





ENVIRONMENTS = {

    "live": {

        "api_ws": "wss://ws-api.binance.com:443/ws-api/v3",

        "stream_ws": "wss://data-stream.binance.vision/stream",

    },

    "testnet": {

        "api_ws": "wss://ws-api.testnet.binance.vision/ws-api/v3",

        "stream_ws": "wss://stream.testnet.binance.vision/stream",

    },

}



def load_release_identity(application_root: Path | None = None) -> tuple[str, str]:

    """Read immutable release identity; use an explicit DEV identity in source trees."""

    root = application_root or Path(__file__).resolve().parent.parent

    version_path = root / "DEPLOYED_VERSION.txt"

    manifest_path = root / "RELEASE_MANIFEST.json"

    if version_path.is_file() and manifest_path.is_file():

        try:

            version = version_path.read_text(encoding="utf-8-sig").strip()

            manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig"))

            build_utc = str(manifest.get("built_utc") or "").strip()

            if version and build_utc:

                return version, build_utc

        except (OSError, ValueError, TypeError):

            pass

    source_mtime = datetime.fromtimestamp(Path(__file__).stat().st_mtime, timezone.utc)

    return "v0.7e-development-source", source_mtime.strftime("%Y-%m-%dT%H:%M:%SZ")





SOFTWARE_VERSION, BUILD_UTC = load_release_identity()

REST_DATA_ENDPOINTS = {

    "live": "https://data-api.binance.vision",

    "testnet": "https://testnet.binance.vision",

}





def load_config(path: Path) -> dict[str, Any]:

    """Load config with an optional shallow `extends` base file."""

    payload = json.loads(path.read_text(encoding="utf-8"))

    extends = payload.pop("extends", None)

    if not extends:

        return payload

    base = load_config((path.parent / extends).resolve())

    base.update(payload)

    return base





def utc_now_iso() -> str:

    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")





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

    connection_scope: str | None = None

    exchange_sequence: int | None = None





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

    connection_scope: str | None = None

    exchange_sequence: int | None = None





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

    return (not failures, None if not failures else "BYBIT_RULE_" + "+".join(failures))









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

    """Floor a base-asset order quantity using the instrument base-quantity increment."""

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

        fills = rounded_depth_fills(fills, rounded_order_qty)

        quote_spent = sum(f.quote_value for f in fills)

        weighted = quote_spent / rounded_order_qty if rounded_order_qty else 0.0

        worst = fills[-1].price if fills else 0.0

        input_dust = max(0.0, amount - quote_spent)

        rules_ok, rule_reason = gate2_trading_rule_check(market, rounded_order_qty, weighted or reference)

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

        fills = rounded_depth_fills(fills, rounded_order_qty)

        adjusted_quote_received = sum(f.quote_value for f in fills)

        weighted = adjusted_quote_received / rounded_order_qty if rounded_order_qty else 0.0

        worst = fills[-1].price if fills else 0.0

        input_dust = max(0.0, amount - rounded_order_qty)

        rules_ok, rule_reason = gate2_trading_rule_check(market, rounded_order_qty, weighted or reference)

        return DepthLeg(

            market.symbol, "SELL", amount, adjusted_quote_received * fee_factor,

            remaining <= tolerance and buffered_remaining <= tolerance * buffer_factor,

            weighted, worst, (1 - weighted / reference) * 100 if weighted else 0.0,

            inconclusive, reference, amount, rounded_order_qty, available_input,

            amount * buffer_factor, remaining <= tolerance,

            buffered_remaining <= tolerance * buffer_factor, stopped or buffer_stopped, fills,

            rounded_order_qty, input_dust, rules_ok, rule_reason,

        )

    raise ValueError(f"{held_asset} is not traded by {market.symbol}")





def rounded_depth_fills(fills, quantity):

    """Trim consumed levels to the executable base quantity, preserving prices."""

    remaining = quantity

    result = []

    for fill in fills:

        take = min(remaining, fill.consumed_base_qty)

        if take <= 0:

            break

        result.append(DepthFill(fill.level, fill.price, fill.available_base_qty, take, take * fill.price))

        remaining -= take

    return tuple(result)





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

        return leg.trading_rule_reason or "REJECT_BYBIT_TRADING_RULE"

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





def rest_depth_recheck_required(ws_failure_reason: str) -> bool:

    """Return whether a WebSocket failure needs a deeper or fresher REST book."""

    return ws_failure_reason in {

        "DEPTH20_INCONCLUSIVE",

        "REST_DEPTH_INCONCLUSIVE",

        "REJECT_QTY",

        "REJECT_QTY_BUFFER",

        "REJECT_SLIPPAGE_BOUNDARY",

        "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT",

        "REJECT_QUANTITY_BUFFER_NOT_MET",

        "REJECT_PRICE_SLIPPAGE_LIMIT",

        "INSUFFICIENT_WS_DEPTH",

        "STALE_BOOK",

        "STALE_OR_SKEWED_BOOKS",

    }





def should_attempt_rest_verification(

    ws_failure_reason: str, recheck_any_websocket_failure: bool,

) -> bool:

    """Apply the configured REST verification policy to one WS outcome.



    The broad DEV policy deliberately includes conclusive WebSocket profit

    failures such as TARGET_PROFIT_NOT_MET. Binance REST is a fresh snapshot,

    while the existing ranked queue, cooldown and request-weight controls

    still decide when the eligible candidate may actually call REST.

    """

    return bool(

        recheck_any_websocket_failure

        or rest_depth_recheck_required(ws_failure_reason)

    )





def scanner_rest_disposition(

    *, gate1_qualified: bool, executor_direct: bool, websocket_depth_passed: bool,

) -> tuple[bool, str | None]:

    """Resolve scanner REST routing without changing trading calculations.



    Once Gate-1 qualifies a candidate in executor-direct mode, WebSocket depth

    remains audit evidence only. Both its PASS and REJECT outcomes bypass

    scanner REST and route to the execution agent's authoritative REST gate.

    """

    del websocket_depth_passed  # Routing is intentionally identical for both.

    bypass_to_executor = gate1_qualified and executor_direct

    return (not bypass_to_executor, (

        "BYPASSED_TO_EXECUTION_AGENT" if bypass_to_executor else None

    ))





def should_enter_rest_candidate_pipeline(book_ticker_profitable: bool) -> bool:

    """Only target-meeting book-ticker discoveries may consume REST capacity.



    Once admitted, ``rest_recheck_any_websocket_failure`` controls whether a

    subsequent Depth-20 quantity, slippage, or profit rejection is confirmed

    against the fresh public REST book.  It must not promote every below-target

    market evaluation into the ranked REST queue.

    """

    return bool(book_ticker_profitable)





def triangle_execution_summary(legs: tuple[DepthLeg, ...]) -> dict[str, Any]:

    """Plain-language completion facts; never presents an incomplete route as a loss."""

    statuses = [depth_leg_result(leg) for leg in legs]

    while len(statuses) < 3:

        statuses.append("NOT_EVALUATED")

    failed_index = next((index for index, status in enumerate(statuses, 1)

                         if status != "PASS"), None)

    failed_leg = legs[failed_index - 1] if failed_index and failed_index <= len(legs) else None

    fulfilled_percent = None

    if failed_leg and failed_leg.buffered_required_input_qty > 0:

        fulfilled_percent = min(

            100.0,

            failed_leg.available_input_qty / failed_leg.buffered_required_input_qty * 100.0,

        )

    complete = len(legs) == 3 and all(leg.input_filled for leg in legs)

    return {

        "complete": complete,

        "leg_statuses": statuses,

        "failed_leg": failed_index,

        "failure_reason": statuses[failed_index - 1] if failed_index else None,

        "failed_leg_fulfilled_percent": fulfilled_percent,

    }





def gate2_summary_failure_fields(

    legs: tuple[DepthLeg, ...], gate2_mode: str, gate2_reason: str,

) -> tuple[str, str]:

    """Return truthful Gate-2 failure fields for the operator text summary.



    A Gate-2 market rejection can still be handed to the execution agent for

    an authoritative Gate-3 REST recheck.  That routing decision must not erase

    the Gate-2 result from the plain-text audit trail.

    """

    summary = triangle_execution_summary(legs)

    if gate2_mode == WS_FAST_PATH:

        return "NONE", "NONE"

    if gate2_reason in {"TARGET_PROFIT_NOT_MET", "MIN_NET_PROFIT_NOT_MET"}:

        return "FINAL_PROFIT_CHECK", gate2_reason

    if gate2_source_failure_reason(gate2_reason) or not legs:

        return "GATE_2_SOURCE_INTEGRITY", gate2_reason or "INCOMPLETE_GATE2_CALCULATION"

    if summary["failed_leg"]:

        return (

            f"LEG_{summary['failed_leg']}",

            gate2_reason or summary["failure_reason"] or "GATE2_RECHECK_REQUIRED",

        )

    return "GATE_2_SOURCE_INTEGRITY", gate2_reason or "INCOMPLETE_GATE2_CALCULATION"





def gate2_source_failure_reason(reason: str | None) -> bool:

    """Return whether Gate 2 lacked authoritative source evidence."""

    value = str(reason or "").upper()

    return (

        not value

        or value.startswith("GATE2_REFRESH_TIMEOUT:")

        or value.startswith("WS_CONNECTION_NOT_READY:")

        or value.startswith(("MISSING_DEPTH1000:", "STALE_DEPTH1000:", "SKEWED_DEPTH1000:", "INVALID_EMPTY_DEPTH1000:"))

        or value in {

            "MISSING_DEPTH1000", "STALE_DEPTH1000", "SKEWED_DEPTH1000",

            "INVALID_EMPTY_DEPTH1000", "INVALID_DEPTH1000", "MIXED_WS_GENERATION",

            "MISSING_DEPTH_UPDATE_ID", "INVALID_DEPTH_UPDATE_ID",

            "MISSING_DEPTH_SEQUENCE", "INVALID_DEPTH_SEQUENCE",

            "INCOMPLETE_GATE2_CALCULATION", "RECOVERY_BUSY",

        }

    )





def gate2_reporting_fields(

    source_ready: bool, source_reason: str, legs: tuple[DepthLeg, ...],

    profit_percent: float, trade_amount: float,

    minimum_profit_percent: float, minimum_profit_amount: float,

) -> tuple[float | None, str]:

    """Return operator-facing Gate-2 values without leaking sentinels."""

    if not source_ready:

        return None, f"INCONCLUSIVE · {source_reason}"

    leg_failure = next(

        (depth_leg_result(leg) for leg in legs if depth_leg_result(leg) != "PASS"),

        None,

    )

    if leg_failure:

        return None, f"REJECT · {leg_failure}"

    if profit_percent < minimum_profit_percent:

        return profit_percent, "REJECT · TARGET_PROFIT_NOT_MET"

    if trade_amount * profit_percent / 100.0 < minimum_profit_amount:

        return profit_percent, "REJECT · MIN_NET_PROFIT_NOT_MET"

    return profit_percent, "PASS"





def gate2_qualification_basis(gate2_mode: str, gate2_reason: str) -> str:

    """Describe why an execution agent received the candidate."""

    if gate2_mode == WS_FAST_PATH:

        return "GATE2_WS_FAST_PATH"

    if gate2_source_failure_reason(gate2_reason):

        return "GATE2_SOURCE_INTEGRITY_EXECUTOR_REST_RECHECK"

    return "GATE2_MARKET_REJECT_EXECUTOR_REST_RECHECK"





def apply_gate2_audit_summary(

    record: dict[str, Any], legs: tuple[DepthLeg, ...],

    gate2_mode: str, gate2_reason: str,

) -> dict[str, Any]:

    """Keep the Gate-2 executive summary independent from Gate 1 and Gate 3."""

    failed_stage, failure_reason = gate2_summary_failure_fields(

        legs, gate2_mode, gate2_reason,

    )

    summary = record.setdefault("executive_summary", {})

    summary["failed_stage"] = None if failed_stage == "NONE" else failed_stage

    summary["failure_reason"] = None if failure_reason == "NONE" else failure_reason

    summary["failed_leg"] = (

        triangle_execution_summary(legs).get("failed_leg")

        if failed_stage.startswith("LEG_") else None

    )

    record["gate2_decision"] = gate2_mode

    record["gate2_reason"] = gate2_reason

    return record





def perf_counter_elapsed_ms(started_ns: int, completed_ns: int | None = None) -> float:

    """Measure one audit interval with the same high-resolution clock."""

    end_ns = time.perf_counter_ns() if completed_ns is None else int(completed_ns)

    return round(max(0, end_ns - int(started_ns)) / 1_000_000, 1)





def depth20_bulk_circuit_breaker_seconds(

    preventive_interval_seconds: float, retry_max_seconds: float,

) -> float:

    """Hold repeated full reconnects until the next preventive-maintenance window.



    Once a bulk reconnect has proved that most books can recover, repeatedly

    reconnecting the entire stream for the remaining quiet symbols creates

    churn without adding evidence.  Those missing symbols continue through

    targeted recovery; the hourly preventive check may retry the full stream.

    """

    return max(1.0, float(preventive_interval_seconds), float(retry_max_seconds))





def projected_profit_log_values(

    legs: tuple[DepthLeg, ...], profit_percent: float, trade_amount: float,

) -> tuple[str, str]:

    """Render financial results only when all three projected legs completed.



    ``evaluate_depth_triangle`` retains a negative sentinel internally for its

    boolean decision path. That sentinel is not a calculated loss and must not

    leak into operator-facing logs as a real profit or net value.

    """

    if not triangle_execution_summary(legs)["complete"]:

        return "N/A", "N/A"

    return f"{profit_percent:.6f}%", f"{trade_amount * profit_percent / 100.0:.8f}"





def format_depth_legs(legs: tuple[DepthLeg, ...]) -> str:

    return " | ".join(

        f"LEG{index} symbol={x.symbol} side={x.side} result="

        f"{depth_leg_result(x)} "

        f"input={x.qty_in:.8f} output_after_fee={x.qty_out:.8f} "

        f"best_price={x.reference_price:.8f} effective_fill_price={x.weighted_price:.8f} "

        f"worst_price={x.worst_price:.8f} slippage={x.slippage_percent:.6f}% "

        f"required_input={x.required_input_qty:.8f} consumed_input={x.consumed_input_qty:.8f} "

        f"available_input={x.available_input_qty:.8f} buffered_required={x.buffered_required_input_qty:.8f} "

        f"rounded_order_qty={x.rounded_order_qty:.8f} input_dust={x.input_dust:.8f} "

        f"qty_filled={x.input_filled} buffer_filled={x.buffer_filled} "

        f"slippage_boundary_hit={x.stopped_by_slippage} depth_inconclusive={x.depth_inconclusive}"

        for index, x in enumerate(legs, start=1)

    )





def depth_legs_state(legs: tuple[DepthLeg, ...]) -> list[dict[str, Any]]:

    """Serialize the same per-leg audit facts used by text logs for dashboard state."""

    return [{

        "leg": index, "symbol": leg.symbol, "side": leg.side,

        "result": depth_leg_result(leg),

        "input_qty": leg.qty_in, "output_qty_after_fee": leg.qty_out,

        "best_price": leg.reference_price,

        "effective_fill_price": leg.weighted_price,

        "weighted_price": leg.weighted_price,

        "worst_price": leg.worst_price, "slippage_percent": leg.slippage_percent,

        "best_to_worst_percent": (

            ((leg.worst_price / leg.reference_price) - 1.0) * 100.0

            if leg.side == "BUY" and leg.reference_price else

            ((leg.reference_price - leg.worst_price) / leg.reference_price) * 100.0

            if leg.reference_price else 0.0

        ),

        "required_input_qty": leg.required_input_qty,

        "consumed_input_qty": leg.consumed_input_qty,

        "available_input_qty": leg.available_input_qty,

        "buffered_required_input_qty": leg.buffered_required_input_qty,

        "rounded_order_qty": leg.rounded_order_qty,

        "input_dust": leg.input_dust,

        "qty_filled": leg.input_filled, "buffer_filled": leg.buffer_filled,

        "slippage_boundary_hit": leg.stopped_by_slippage,

        "depth_inconclusive": leg.depth_inconclusive,

        "levels_used": len(leg.fills),

        "fills": [{

            "level": fill.level,

            "price": fill.price,

            "available_base_qty": fill.available_base_qty,

            "consumed_base_qty": fill.consumed_base_qty,

            "quote_value": fill.quote_value,

            "consumed_qty_percent": (

                fill.consumed_base_qty / sum(x.consumed_base_qty for x in leg.fills) * 100.0

                if leg.fills else 0.0

            ),

        } for fill in leg.fills],

    } for index, leg in enumerate(legs, start=1)]





def auditable_depth_legs(

    triangle: tuple[Market, Market, Market], base_currency: str,

    legs: tuple[DepthLeg, ...], fee_percent: float,

) -> list[dict[str, Any]]:

    """Add human-readable assets, fees and reconciliation to raw depth legs."""

    held = base_currency

    fee_factor = 1.0 - fee_percent / 100.0

    rows = depth_legs_state(legs)

    for market, leg, row in zip(triangle, legs, rows):

        asset_out = market.base if held == market.quote else market.quote

        gross_output = leg.qty_out / fee_factor if fee_factor else leg.qty_out

        row.update({

            "asset_in": held,

            "asset_out": asset_out,

            "input": {"quantity": leg.qty_in, "asset": held},

            "gross_output": {"quantity": gross_output, "asset": asset_out},

            "fee": {"quantity": gross_output - leg.qty_out, "asset": asset_out,

                    "percent": fee_percent},

            "net_output": {"quantity": leg.qty_out, "asset": asset_out},

            "rounded_order_qty": leg.rounded_order_qty,

            "input_dust": leg.input_dust,

            "quantity_source": "ORDER_BOOK_SNAPSHOT",

            "fill_reconciliation": {

                "consumed_base_qty": sum(fill.consumed_base_qty for fill in leg.fills),

                "quote_value": sum(fill.quote_value for fill in leg.fills),

            },

        })

        held = asset_out

    return rows





def source_snapshot_row(

    *, source: str, symbol: str, leg: int,

    book: BookTicker | DepthBook, candidate_wall_time: float,

    freshness_reference_ms: int | None = None,

) -> dict[str, Any]:

    exchange_at = (

        datetime.fromtimestamp(book.exchange_event_at_ms / 1000, timezone.utc)

        .isoformat(timespec="milliseconds").replace("+00:00", "Z")

        if book.exchange_event_at_ms is not None else None

    )

    book_age_ms = max(0, int((candidate_wall_time - book.received_at) * 1000))

    return {

        "source": source,

        "symbol": symbol,

        "leg": leg,

        "source_update_id": book.source_update_id,

        "source_exchange_sequence": book.exchange_sequence,

        "exchange_event_at_utc": exchange_at,

        "local_received_at_utc": book.received_at_utc,

        "book_age_ms_at_candidate": book_age_ms,

        "connection_generation": book.connection_generation,

        "freshness_reference_ms": freshness_reference_ms,

        "stale_at_candidate": (

            book_age_ms > freshness_reference_ms

            if freshness_reference_ms is not None else None

        ),

    }





def freeze_candidate_ws_source_snapshots(

    triangle: tuple[Market, Market, Market],

    books: dict[str, BookTicker],

    depths: dict[str, DepthBook],

    candidate_wall_time: float,

    freshness_reference_ms: int,

) -> tuple[list[dict[str, Any]], list[int], list[int]]:

    """Freeze candidate-time WS lineage before any asynchronous REST work."""

    snapshots: list[dict[str, Any]] = []

    book_ticker_ages_ms: list[int] = []

    depth_ages_ms: list[int] = []

    for leg_index, market in enumerate(triangle, 1):

        ticker = books.get(market.symbol)

        if ticker is not None:

            row = source_snapshot_row(

                source="WS_BOOK_TICKER", symbol=market.symbol, leg=leg_index,

                book=ticker, candidate_wall_time=candidate_wall_time,

                freshness_reference_ms=freshness_reference_ms,

            )

            snapshots.append(row)

            book_ticker_ages_ms.append(row["book_age_ms_at_candidate"])

        depth = depths.get(market.symbol)

        if depth is not None:

            row = source_snapshot_row(

                source="WS_DEPTH20", symbol=market.symbol, leg=leg_index,

                book=depth, candidate_wall_time=candidate_wall_time,

                freshness_reference_ms=freshness_reference_ms,

            )

            snapshots.append(row)

            depth_ages_ms.append(row["book_age_ms_at_candidate"])

    return snapshots, book_ticker_ages_ms, depth_ages_ms





def rest_request_timeline_rows(

    attempts: list[dict[str, Any]] | None,

) -> list[dict[str, Any]]:

    rows: list[dict[str, Any]] = []

    for attempt in attempts or []:

        depth = attempt.get("depth")

        for symbol, book in attempt.get("books", {}).items():

            rows.append({

                "symbol": symbol,

                "depth": depth,

                "request_started_at_utc": book.request_started_at_utc,

                "response_received_at_utc": book.response_received_at_utc,

                "parsed_at_utc": book.parsed_at_utc,

                "rtt_ms": book.request_rtt_ms,

                "http_status": book.http_status,

                "source_update_id": book.source_update_id,

        "source_exchange_sequence": book.exchange_sequence,

            })

    return rows





def calculation_flow(

    legs: list[dict[str, Any]] | tuple[dict[str, Any], ...],

    trade_amount: float,

) -> dict[str, Any]:

    """Return the three-leg money flow used by the reconciliation UI."""

    flow_legs = []

    complete = len(legs) == 3 and all(row.get("result", "PASS") == "PASS" for row in legs)

    for row in legs[:3]:

        input_value = row.get("input", {})

        output_value = row.get("net_output", {})

        flow_legs.append({

            "input_quantity": input_value.get("quantity"),

            "input_asset": input_value.get("asset"),

            "output_quantity": output_value.get("quantity"),

            "output_asset": output_value.get("asset"),

        })

    final_amount = flow_legs[-1]["output_quantity"] if complete else None

    net_profit = final_amount - trade_amount if final_amount is not None else None

    profit_percent = (

        net_profit / trade_amount * 100.0

        if net_profit is not None and trade_amount else None

    )

    return {

        "legs": flow_legs,

        "final_amount": final_amount,

        "net_profit": net_profit,

        "profit_percent": profit_percent,

    }





def calculation_flow_errors(

    calculation: dict[str, Any], trade_amount: float, *, tolerance: float = 1e-9,

) -> list[str]:

    """Return reconciliation failures for one gate's serialized calculation.



    Every displayed amount and percentage must come from the same three-leg

    snapshot.  This validator deliberately treats an incomplete calculation as

    N/A rather than trying to combine it with a percentage captured elsewhere.

    """

    final_amount = calculation.get("final_amount")

    net_profit = calculation.get("net_profit")

    profit_percent = calculation.get("profit_percent")

    values = (final_amount, net_profit, profit_percent)

    if all(value is None for value in values):

        return []

    if any(value is None for value in values):

        return ["PARTIAL_FINANCIAL_RESULT"]

    expected_net = float(final_amount) - float(trade_amount)

    expected_percent = expected_net / float(trade_amount) * 100.0

    errors = []

    if not math.isclose(float(net_profit), expected_net, rel_tol=0.0, abs_tol=tolerance):

        errors.append("NET_PROFIT_MISMATCH")

    if not math.isclose(

        float(profit_percent), expected_percent, rel_tol=0.0, abs_tol=tolerance,

    ):

        errors.append("PROFIT_PERCENT_MISMATCH")

    return errors





def audit_calculation_errors(record: dict[str, Any]) -> list[str]:

    """Validate every Gate 1/2/3/final money-flow row before persistence."""

    trade_amount = float(record.get("executive_summary", {}).get("starting_amount") or 0.0)

    errors: list[str] = []

    for stage, calculation in record.get("calculations", {}).items():

        for error in calculation_flow_errors(calculation, trade_amount):

            errors.append(f"{stage}:{error}")

    return errors





def top_leg_flow_rows(legs: tuple[LegResult, ...] | None) -> list[dict[str, Any]]:

    return [{

        # Book-ticker and depth level-1 rows are price projections. Quantity

        # sufficiency is audited separately and must not hide their money flow.

        "result": "PASS",

        "input": {"quantity": leg.qty_in, "asset": leg.asset_in},

        "net_output": {"quantity": leg.qty_out, "asset": leg.asset_out},

    } for leg in (legs or ())]





def select_loop_best(

    current: dict[str, Any] | None,

    triangle_symbols: tuple[str, str, str],

    result: TriangleResult,

    trade_amount: float,

    base_currency: str,

) -> dict[str, Any]:

    """Select this sweep's best book-ticker evaluation, including negatives."""

    candidate = {

        "triangle": ">".join(triangle_symbols),

        "profit_percent": result.profit_percent,

        "profit_amount": result.final_amount - trade_amount,

        "final_amount": result.final_amount,

        "base_currency": base_currency,

    }

    if current is None or candidate["profit_percent"] > current["profit_percent"]:

        return candidate

    return current





def build_triangle_audit_record(

    *, opportunity_id: str, timestamp_utc: str,

    triangle: tuple[Market, Market, Market], base_currency: str,

    trade_amount: float, target_profit_percent: float,

    minimum_net_profit: float, fee_percent: float,

    top_profit_percent: float, ws_profit_percent: float,

    ws_legs: tuple[DepthLeg, ...], final_profit_percent: float,

    final_legs: tuple[DepthLeg, ...], final_source: str,

    decision: str, rest_attempts: list[dict[str, Any]] | None = None,

    recomputed_top_profit_percent: float | None = None,

    book_ticker_ages_ms: list[int] | None = None,

    websocket_book_ages_ms: list[int] | None = None,

    top_legs: tuple[LegResult, ...] | None = None,

    depth_top_legs: tuple[LegResult, ...] | None = None,

    rest_status: str | None = None,

    scanner_run_id: str | None = None,

    candidate_created_at_utc: str | None = None,

    candidate_to_final_decision_ms: float | None = None,

    source_snapshots: list[dict[str, Any]] | None = None,

    ws_connection_context: dict[str, Any] | None = None,

    rest_timeline: list[dict[str, Any]] | None = None,

    rest_selection: dict[str, Any] | None = None,

    scanner_stage_timing: dict[str, Any] | None = None,

    terminal_failure_reason: str | None = None,

) -> dict[str, Any]:

    """Create the single source-of-truth record used by logs and dashboard."""

    completion = triangle_execution_summary(final_legs)

    # The consumed-level ledger is the accounting source of truth.  Never

    # derive dashboard money from a separate status/profit variable which may

    # have been changed by a deferred or failed REST confirmation.

    final_amount = final_legs[-1].qty_out if completion["complete"] else None

    ledger_profit_percent = (

        (final_amount / trade_amount - 1.0) * 100.0

        if final_amount is not None and trade_amount else None

    )

    ws_completion = triangle_execution_summary(ws_legs)

    ws_ledger_profit_percent = (

        (ws_legs[-1].qty_out / trade_amount - 1.0) * 100.0

        if ws_completion["complete"] and trade_amount else None

    )

    route = [base_currency]

    held = base_currency

    for market in triangle:

        held = market.base if held == market.quote else market.quote

        route.append(held)

    final_rows = auditable_depth_legs(triangle, base_currency, final_legs, fee_percent)

    unevaluated_result = (

        "NOT_EVALUATED_GATE2_REFRESH_TIMEOUT"

        if final_source == GATE2_REFRESH_TIMEOUT

        else "NOT_EVALUATED_PREVIOUS_LEG_FAILED"

    )

    for index in range(len(final_rows), len(triangle)):

        final_rows.append({

            "leg": index + 1, "symbol": triangle[index].symbol,

            "side": "NOT_EVALUATED", "asset_in": route[index],

            "asset_out": route[index + 1],

            "result": unevaluated_result,

            "input": {"quantity": 0.0, "asset": route[index]},

            "gross_output": {"quantity": 0.0, "asset": route[index + 1]},

            "fee": {"quantity": 0.0, "asset": route[index + 1], "percent": fee_percent},

            "net_output": {"quantity": 0.0, "asset": route[index + 1]},

            "required_input_qty": 0.0, "consumed_input_qty": 0.0,

            "qty_filled": False, "buffer_filled": False,

            "best_price": 0.0, "worst_price": 0.0,

            "best_to_worst_percent": 0.0, "levels_used": 0, "fills": [],

        })

    failed = next((row for row in final_rows if row["result"] != "PASS"), None)

    if terminal_failure_reason:

        failure = {"leg": None, "stage": "GATE_2_REFRESH",

                   "reason": terminal_failure_reason}

    elif failed is None and ledger_profit_percent is not None and ledger_profit_percent < target_profit_percent:

        failure = {"leg": None, "stage": "FINAL_PROFIT_CHECK",

                   "reason": "TARGET_PROFIT_NOT_MET"}

    elif failed:

        failure = {"leg": failed["leg"], "stage": f"LEG_{failed['leg']}",

                   "reason": failed["result"]}

    else:

        failure = None

    resolved_rest_status = rest_status or "NOT_REQUIRED"

    rest_was_evaluated = bool(rest_attempts)

    ws_rows = auditable_depth_legs(triangle, base_currency, ws_legs, fee_percent)

    rest_rows = ((rest_attempts or [])[-1].get("legs", []) if rest_was_evaluated else [])

    top_flow = calculation_flow(top_leg_flow_rows(top_legs), trade_amount)

    depth_top_flow = calculation_flow(top_leg_flow_rows(depth_top_legs), trade_amount)

    ws_flow = calculation_flow(ws_rows, trade_amount)

    rest_flow = calculation_flow(rest_rows, trade_amount)

    # An incomplete route retains NOT_EVALUATED rows in ``final_legs`` for the

    # leg-status audit, but the money-flow table must not turn those missing

    # legs into a fictitious 0 -> 0 conversion.

    final_flow = calculation_flow(

        [row for row in final_rows if not str(row.get("result", "")).startswith("NOT_EVALUATED")],

        trade_amount,

    )

    return {

        "schema_version": 2,

        "scanner_run_id": scanner_run_id,

        "opportunity_id": opportunity_id,

        "timestamp_utc": timestamp_utc,

        "timeline": {

            "candidate_created_at_utc": candidate_created_at_utc,

            "final_decision_at_utc": timestamp_utc,

            "candidate_to_final_decision_ms": candidate_to_final_decision_ms,

            "rest_requests": rest_timeline or [],

            **(scanner_stage_timing or {}),

        },

        "ws_connection_context": ws_connection_context or {},

        "source_snapshots": source_snapshots or [],

        "route": route,

        "triangle": ">".join(market.symbol for market in triangle),

        "executive_summary": {

            "starting_amount": trade_amount,

            "final_amount": final_amount,

            "net_profit": final_amount - trade_amount if final_amount is not None else None,

            "net_profit_percent": ledger_profit_percent,

            "calculation_complete": completion["complete"],

            "leg_statuses": completion["leg_statuses"],

            "target_profit_percent": target_profit_percent,

            "minimum_net_profit": minimum_net_profit,

            "decision": decision,

            "failed_leg": failure["leg"] if failure else None,

            "failed_stage": failure["stage"] if failure else None,

            "failure_reason": failure["reason"] if failure else None,

        },

        "top_of_book": {

            "reported_profit_percent": top_flow["profit_percent"],

            "upstream_reported_profit_percent": top_profit_percent,

            "recomputed_profit_percent": (

                depth_top_flow["profit_percent"]

            ),

            "profit_delta_percent": (

                None if top_flow["profit_percent"] is None

                or depth_top_flow["profit_percent"] is None else

                top_flow["profit_percent"] - depth_top_flow["profit_percent"]

            ),

            "book_ticker_ages_ms": book_ticker_ages_ms or [],

            "depth_book_ages_ms": websocket_book_ages_ms or [],

            "legs": [{

                "leg": index,

                "symbol": leg.symbol,

                "side": leg.side,

                "asset_in": leg.asset_in,

                "asset_out": leg.asset_out,

                "input_quantity": leg.qty_in,

                "output_quantity_after_fee": leg.qty_out,

                "price": leg.price,

                "available_base_quantity": leg.available_base_qty,

                "required_base_quantity": leg.required_base_qty,

                "rounded_order_quantity": leg.rounded_order_qty,

                "input_dust": leg.input_dust,

                "quantity_sufficient_at_level_one": leg.sufficient,

                "book_age_ms": (book_ticker_ages_ms or [])[index - 1]

                if index <= len(book_ticker_ages_ms or []) else None,

            } for index, leg in enumerate(top_legs or (), 1)],

        },

        "calculations": {

            "ws_book_ticker_top": {

                "source": "WS_BOOK_TICKER",

                "fees_included": True,

                "multi_level_depth_included": False,

                **top_flow,

            },

            "ws_depth20_level1": {

                "source": "WS_DEPTH20_LEVEL1",

                "fees_included": True,

                "multi_level_depth_included": False,

                **depth_top_flow,

            },

            "ws_depth20_executable": {

                "profit_percent": ws_ledger_profit_percent,

                "source": "WS_DEPTH20",

                "fees_included": True,

                "multi_level_depth_included": True,

                **ws_flow,

            },

            "rest_depth_executable": {

                "profit_percent": ledger_profit_percent if rest_was_evaluated else None,

                "source": final_source if rest_was_evaluated else None,

                "fees_included": True if rest_was_evaluated else None,

                "multi_level_depth_included": True if rest_was_evaluated else None,

                **rest_flow,

            },

            "final": {

                "profit_percent": ledger_profit_percent,

                "source": final_source,

                "fees_included": True,

                "multi_level_depth_included": True,

                **final_flow,

            },

        },

        "websocket": {

            "profit_percent": ws_ledger_profit_percent,

            "reported_profit_percent": ws_profit_percent,

            "profit_delta_percent": (None if ws_ledger_profit_percent is None else

                                      ws_profit_percent - ws_ledger_profit_percent),

            "legs": ws_rows,

        },

        "rest_attempts": rest_attempts or [],

        "rest_status": resolved_rest_status,

        # REST evidence is deliberately independent from final_legs.  A safety

        # gate can defer REST while the WebSocket calculation remains the final

        # decision source; in that case there are no REST legs or fills.

        "rest": {

            "status": resolved_rest_status,

            "evaluated": rest_was_evaluated,

            "legs": rest_rows,

        },

        "rest_selection": rest_selection or {},

        "final_decision_source": final_source,

        "final_legs": final_rows,

    }





@__import__("async_audit_writer").asynchronous

def append_bounded_audit(path: Path, record: dict[str, Any], max_bytes: int = 10_000_000,

                         max_backups: int = 14) -> None:

    """Append one JSONL audit record while retaining bounded indexed history."""

    errors = audit_calculation_errors(record)

    if errors:

        raise ValueError("refusing incoherent audit record: " + ", ".join(errors))

    path.parent.mkdir(parents=True, exist_ok=True)

    if path.exists() and path.stat().st_size >= max_bytes:

        max_backups = max(1, int(max_backups))

        oldest = path.with_suffix(path.suffix + f".{max_backups}")

        if oldest.exists():

            oldest.unlink()

        for index in range(max_backups - 1, 0, -1):

            source = path.with_suffix(path.suffix + f".{index}")

            if source.exists():

                source.replace(path.with_suffix(path.suffix + f".{index + 1}"))

        path.replace(path.with_suffix(path.suffix + ".1"))

    with path.open("a", encoding="utf-8") as handle:

        handle.write(json.dumps(record, separators=(",", ":"), sort_keys=True) + "\n")





def record_recent_check(state: list[dict[str, Any]], row: dict[str, Any], limit: int = 500) -> None:

    """Keep a bounded chronological audit window of actual scanner evaluations."""

    state.append(row)

    if len(state) > limit:

        del state[:-limit]





def configured_triangle_sweep(triangles: Iterable[tuple[Market, Market, Market]]) -> tuple[tuple[Market, Market, Market], ...]:

    """Materialize one deterministic complete sweep and reject duplicate definitions."""

    sweep = tuple(triangles)

    keys = [tuple(m.symbol for m in triangle) for triangle in sweep]

    if len(keys) != len(set(keys)):

        raise ValueError("configured triangle sweep contains duplicates")

    return sweep





def prioritized_triangle_sweep(

    triangles: Iterable[tuple[Market, Market, Market]],

    ranked_keys: Iterable[tuple[str, str, str]],

) -> tuple[tuple[Market, Market, Market], ...]:

    """Evaluate ranked REST candidates first, then every remaining triangle once."""

    sweep = configured_triangle_sweep(triangles)

    by_key = {tuple(m.symbol for m in triangle): triangle for triangle in sweep}

    ordered_keys: list[tuple[str, str, str]] = []

    seen: set[tuple[str, str, str]] = set()

    for key in ranked_keys:

        if key in by_key and key not in seen:

            ordered_keys.append(key)

            seen.add(key)

    for triangle in sweep:

        key = tuple(m.symbol for m in triangle)

        if key not in seen:

            ordered_keys.append(key)

            seen.add(key)

    return tuple(by_key[key] for key in ordered_keys)





def rank_prioritized_rest_candidates(

    candidates: Iterable[tuple[tuple[str, str, str], float]],

    last_attempt: dict[tuple[str, str, str], float],

    *,

    now: float,

    recently_tried_seconds: float,

) -> list[tuple[float, tuple[str, str, str]]]:

    """Rank unique, currently eligible REST-rescue candidates best first."""

    unique: dict[tuple[str, str, str], float] = {}

    for key, projected_profit in candidates:

        unique[key] = max(float(projected_profit), unique.get(key, float("-inf")))

    return sorted([

        (profit, key) for key, profit in unique.items()

        if now - last_attempt.get(key, float("-inf")) >= recently_tried_seconds

    ], key=lambda item: (item[0], item[1]), reverse=True)





def select_prioritized_rest_candidate(

    candidates: Iterable[tuple[tuple[str, str, str], float]],

    last_attempt: dict[tuple[str, str, str], float],

    *,

    now: float,

    recently_tried_seconds: float,

) -> tuple[str, str, str] | None:

    """Choose the best unique candidate that was not tried recently."""

    ranked = rank_prioritized_rest_candidates(

        candidates, last_attempt, now=now,

        recently_tried_seconds=recently_tried_seconds,

    )

    return ranked[0][1] if ranked else None





def select_prioritized_rest_candidates(

    candidates: Iterable[tuple[tuple[str, str, str], float]],

    last_attempt: dict[tuple[str, str, str], float],

    *, now: float, recently_tried_seconds: float, maximum: int,

) -> tuple[tuple[str, str, str], ...]:

    """Select a bounded ranked batch so bursts drain without starving peers."""

    if maximum <= 0:

        return ()

    ranked = rank_prioritized_rest_candidates(

        candidates, last_attempt, now=now,

        recently_tried_seconds=recently_tried_seconds,

    )

    return tuple(key for _, key in ranked[:maximum])





@__import__("async_audit_writer").asynchronous

def write_scanner_state(path: Path, payload: dict[str, Any], attempts: int = 8) -> None:

    """Atomically publish state, tolerating short-lived Windows reader locks.



    Each write has its own temporary name so a stale file from an interrupted

    process cannot collide with the next publisher.  Windows can briefly deny

    ``os.replace`` while another process or security scanner has the destination

    open, so retry only that atomic replace for a small, bounded interval.

    """

    path.parent.mkdir(parents=True, exist_ok=True)

    temporary = path.with_name(

        f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"

    )

    try:

        with temporary.open("x", encoding="utf-8") as handle:

            handle.write(json.dumps(payload, indent=2) + "\n")

            handle.flush()

            os.fsync(handle.fileno())

        for attempt in range(attempts):

            try:

                temporary.replace(path)

                return

            except PermissionError:

                if attempt + 1 >= attempts:

                    raise

                time.sleep(0.05 * (attempt + 1))

    finally:

        temporary.unlink(missing_ok=True)





def build_triangle_catalog(

    triangles: Iterable[tuple[Market, Market, Market]], config: dict[str, Any],

    environment: str, run_id: str,

) -> dict[str, Any]:

    target = float(config["min_profit_percent"])

    rows = []

    for index, triangle in enumerate(triangles, start=1):

        resolution = resolve_triangle_trade_amount(triangle, config)

        amount = float(resolution["resolved_amount_usdt"])

        held = config["base_currency"].upper()

        route = [held]

        for market in triangle:

            held = market.base if held == market.quote else market.quote

            route.append(held)

        rows.append({

            "index": index,

            "triangle": ">".join(m.symbol for m in triangle),

            "assets": " -> ".join(route),

            "trade_amount_usdt": amount,

            "target_profit_percent": target,

            "target_profit_usdt": amount * target / 100.0,

            "minimum_net_profit_usdt": resolve_automatic_minimum_net_profit(

                config, amount

            ),

            "asset_class": resolution["asset_class"],

            "eligible": resolution["eligible"],

        })

    total_slippage = min(

        abs(target) * float(config.get("slippage_budget_fraction_of_target", 0.65)),

        float(config.get("slippage_budget_cap_percent", 0.60)),

    )

    return {

        "software_version": SOFTWARE_VERSION,

        "build_utc": BUILD_UTC,

        "environment": environment,

        "run_id": run_id,

        "strategy": {

            "base_currency": config["base_currency"].upper(),

            "requested_trade_amount_usdt": float(config["trade_amount"]),

            "target_profit_percent": target,

            "minimum_net_profit_usdt": float(config.get("minimum_net_profit_usdt", 0.0)),

            "fee_percent_each_leg": float(config["fee_percent"]),

            "fees_applied_per_triangle": 3,

            "total_slippage_budget_percent": total_slippage,

            "quantity_safety_buffer_percent": float(config.get("quantity_safety_buffer_percent", 5.0)),

            "websocket_depth_levels": int(config.get("websocket_depth_levels", 20)),

            "depth20_fallback": (

                "when WebSocket depth 20 cannot approve a triangle for any price, quantity, "

                "buffer, slippage or profit condition, retry from independent public REST "

                "depth 100 -> 500 -> 1000, subject to safety limits"

            ),

            "route": "USDT -> asset1 -> asset2 -> USDT; post-fee quantity propagated each leg",

        },

        "triangles": rows,

    }





def fetch_public_depth(environment: str, symbol: str, limit: int = 1000) -> DepthBook:

    query = urllib.parse.urlencode({"symbol": symbol, "limit": limit})

    url = f"{REST_DATA_ENDPOINTS[environment]}/api/v3/depth?{query}"

    with urllib.request.urlopen(url, timeout=10) as response:

        payload = json.load(response)

    return DepthBook(

        tuple((float(price), float(qty)) for price, qty in payload["bids"]),

        tuple((float(price), float(qty)) for price, qty in payload["asks"]),

        time.time(),

    )





def fetch_public_depth_observed(

    environment: str, symbol: str, limit: int, timeout_seconds: float,

):

    """Fetch public depth plus the HTTP status/headers required by the call monitor."""

    query = urllib.parse.urlencode({"symbol": symbol, "limit": limit})

    url = f"{REST_DATA_ENDPOINTS[environment]}/api/v3/depth?{query}"

    request_started_at_utc = utc_now_iso()

    request_started_ns = time.perf_counter_ns()

    try:

        with urllib.request.urlopen(url, timeout=timeout_seconds) as response:

            response_received_at_utc = utc_now_iso()

            payload = json.load(response)

            parsed_at_utc = utc_now_iso()

            headers = dict(response.headers.items())

            status = int(getattr(response, "status", 200))

    except urllib.error.HTTPError as exc:

        finished_at_utc = utc_now_iso()

        return DepthBook(

            (), (), time.time(), received_at_utc=finished_at_utc,

            request_started_at_utc=request_started_at_utc,

            response_received_at_utc=finished_at_utc, parsed_at_utc=finished_at_utc,

            request_rtt_ms=(time.perf_counter_ns() - request_started_ns) / 1_000_000,

            http_status=int(exc.code),

        ), int(exc.code), dict(exc.headers.items())

    received_at = time.time()

    return DepthBook(

        tuple((float(price), float(qty)) for price, qty in payload["bids"]),

        tuple((float(price), float(qty)) for price, qty in payload["asks"]),

        received_at, received_at_utc=parsed_at_utc,

        source_update_id=payload.get("lastUpdateId"),

        request_started_at_utc=request_started_at_utc,

        response_received_at_utc=response_received_at_utc,

        parsed_at_utc=parsed_at_utc,

        request_rtt_ms=(time.perf_counter_ns() - request_started_ns) / 1_000_000,

        http_status=status,

    ), status, headers





async def confirm_depth20_candidate(

    environment: str, triangle: tuple[Market, Market, Market], ws_depths: dict[str, DepthBook],

    initial_legs: tuple[DepthLeg, ...], base_currency: str, trade_amount: float,

    min_profit_percent: float, fee_percent: float, slippage_budget: float,

    qty_buffer: float, fetcher=fetch_public_depth,

) -> tuple[bool, float, tuple[DepthLeg, ...]]:

    """Resolve only DEPTH20_INCONCLUSIVE symbols with one deeper public REST snapshot."""

    confirmed = dict(ws_depths)

    symbols = {leg.symbol for leg in initial_legs if leg.depth_inconclusive}

    for symbol in symbols:

        confirmed[symbol] = await asyncio.to_thread(fetcher, environment, symbol, 1000)

    return evaluate_depth_triangle(

        triangle, confirmed, base_currency, trade_amount, min_profit_percent,

        fee_percent, slippage_budget, qty_buffer,

    )





def consider_near_opportunity(

    current: dict[str, Any] | None, triangle: tuple[Market, Market, Market],

    profit_percent: float, trade_amount: float, target_percent: float,

    legs: tuple[DepthLeg, ...],

) -> dict[str, Any] | None:

    if profit_percent >= target_percent or len(legs) != 3 or not all(x.filled_with_buffer for x in legs):

        return current

    if current is not None and profit_percent <= current["profit_percent"]:

        return current

    return {

        "symbols": tuple(m.symbol for m in triangle),

        "profit_percent": profit_percent,

        "profit_amount": trade_amount * profit_percent / 100.0,

        "final_amount": trade_amount * (1.0 + profit_percent / 100.0),

        "observed_at_ms": int(time.time() * 1000),

        "legs": legs,

    }





def final_depth_decision(

    depth_passed: bool,

    projected_profit_percent: float,

    trade_amount: float,

    minimum_net_profit: float,

) -> tuple[bool, str]:

    """Return one final eligibility decision for both display and handoff."""

    if not depth_passed:

        return False, "REJECT"

    projected_net_profit = trade_amount * projected_profit_percent / 100.0

    if projected_net_profit < minimum_net_profit:

        return False, "REJECT_MIN_NET_PROFIT"

    return True, "PASS"





def complete_sweep_timestamp(

    previous_timestamp: str | None,

    expected_this_sweep: int,

    evaluated_this_sweep: int,

    sweep_finished_utc: str,

) -> str | None:

    """Advance the timestamp only when this individual sweep is complete."""

    if expected_this_sweep > 0 and evaluated_this_sweep == expected_this_sweep:

        return sweep_finished_utc

    return previous_timestamp





def accumulate_sweep_coverage(

    expected: set[tuple[str, str, str]],

    covered: set[tuple[str, str, str]],

    evaluated_now: Iterable[tuple[str, str, str]],

    previous_timestamp: str | None,

    observed_utc: str,

) -> tuple[str | None, set[tuple[str, str, str]], bool]:

    """Accumulate fresh evaluations across iterations and close only a truthful sweep."""

    updated = set(covered)

    updated.update(key for key in evaluated_now if key in expected)

    if expected and updated == expected:

        return observed_utc, set(), True

    return previous_timestamp, updated, False





def sweep_blockers(

    expected: set[tuple[str, str, str]],

    covered: set[tuple[str, str, str]],

    books: dict[str, BookTicker],

    now_wall: float,

    max_age: float,

    connection_context: dict[str, Any] | None = None,

    max_skew_ms: int | None = None,

) -> list[dict[str, Any]]:

    """Explain every triangle still preventing the current accumulated sweep."""

    blockers = []

    for triangle in sorted(expected - covered):

        active_generation = (connection_context or {}).get("connection_generation")

        connection_ready = (

            connection_context is None or connection_context.get("state") == "READY"

        )

        missing = [symbol for symbol in triangle if symbol not in books]

        stale = [

            {"symbol": symbol, "age_seconds": round(max(0.0, now_wall - books[symbol].received_at), 3)}

            for symbol in triangle if symbol in books and now_wall - books[symbol].received_at > max_age

        ]

        wrong_generation = [

            symbol for symbol in triangle

            if connection_context is not None

            and symbol in books and not book_generation_is_current(books[symbol], connection_context)

        ]

        timestamps = [books[symbol].received_at for symbol in triangle if symbol in books]

        skew_ms = (

            int(round((max(timestamps) - min(timestamps)) * 1000))

            if len(timestamps) == len(triangle) else None

        )

        skewed = max_skew_ms is not None and skew_ms is not None and skew_ms > max_skew_ms

        reason = (

            "WS_CONNECTION_NOT_READY" if not connection_ready else

            "MISSING_BOOK" if missing else

            "STALE_BOOK" if stale else

            "MIXED_WS_GENERATION" if wrong_generation else

            "SKEWED_BOOK_TICKERS" if skewed else

            "PENDING_EVALUATION"

        )

        blockers.append({

            "triangle": ">".join(triangle),

            "missing_symbols": missing,

            "stale_symbols": stale,

            "wrong_generation_symbols": wrong_generation,

            "book_ticker_skew_ms": skew_ms,

            "connection_state": (connection_context or {}).get("state", "UNKNOWN"),

            "active_connection_generation": active_generation,

            "reason": reason,

        })

    return blockers





def book_generation_is_current(book: BookTicker, context: dict[str, Any]) -> bool:

    if book.connection_scope is not None:

        expected = context.get("scope_generations", {}).get(book.connection_scope)

    else:

        expected = context.get("connection_generation")

    return expected is not None and book.connection_generation == expected





def gate1_source_readiness(

    triangle: tuple[Market, Market, Market],

    books: dict[str, BookTicker],

    connection_context: dict[str, Any],

    now_wall: float,

    max_age_ms: int,

    max_skew_ms: int,

) -> tuple[bool, str, list[int]]:

    """Classify whether cached bookTicker data can support Gate 1 indication.



    Gate 1 is deliberately indicative: available, structurally valid cached

    books may be used even when they are stale, skewed, from an older stream

    generation, or observed while the stream is recovering.  Those conditions

    are returned as an explicit refresh requirement.  They can never authorize

    handoff; Gate 2 or the execution agent's Gate 3 REST check must prove a

    fresh coherent executable snapshot first.

    """

    missing = [market.symbol for market in triangle if market.symbol not in books]

    if missing:

        return False, f"MISSING_BOOK_TICKER:{','.join(missing)}", []

    invalid = [

        market.symbol for market in triangle

        if not all(math.isfinite(value) for value in (

            books[market.symbol].bid, books[market.symbol].bid_qty,

            books[market.symbol].ask, books[market.symbol].ask_qty,

        ))

        or books[market.symbol].bid <= 0

        or books[market.symbol].ask <= 0

        or books[market.symbol].bid_qty < 0

        or books[market.symbol].ask_qty < 0

    ]

    if invalid:

        return False, f"INVALID_BOOK_TICKER:{','.join(invalid)}", []

    state = str(connection_context.get("state") or "UNKNOWN").upper()

    active_generation = connection_context.get("connection_generation")

    generations = [books[market.symbol].connection_generation for market in triangle]

    ages_ms = [

        max(0, int(round((now_wall - books[market.symbol].received_at) * 1000)))

        for market in triangle

    ]

    refresh_reasons: list[str] = []

    if state != "READY":

        refresh_reasons.append(f"WS_CONNECTION_NOT_READY:{state}")

    if any(not book_generation_is_current(books[market.symbol], connection_context) for market in triangle):

        refresh_reasons.append("MIXED_WS_GENERATION")

    if any(age > max_age_ms for age in ages_ms):

        refresh_reasons.append("STALE_BOOK_TICKER")

    if max(ages_ms) - min(ages_ms) > max_skew_ms:

        refresh_reasons.append("SKEWED_BOOK_TICKERS")

    if refresh_reasons:

        return True, "INDICATIVE_REFRESH_REQUIRED:" + "|".join(refresh_reasons), ages_ms

    return True, "READY", ages_ms





def gate1_refresh_symbols(

    triangle: tuple[Market, Market, Market],

    books: dict[str, BookTicker],

    connection_context: dict[str, Any],

    now_wall: float,

    max_age_ms: int,

    max_skew_ms: int,

) -> tuple[str, ...]:

    """Return the Gate-1 legs that should be refreshed off the scan path."""

    state = str(connection_context.get("state") or "UNKNOWN").upper()

    active_generation = connection_context.get("connection_generation")

    ages = {

        market.symbol: max(0, int(round((now_wall - books[market.symbol].received_at) * 1000)))

        for market in triangle if market.symbol in books

    }

    refresh = {

        market.symbol for market in triangle

        if market.symbol not in books

        or ages.get(market.symbol, max_age_ms + 1) > max_age_ms

        or not book_generation_is_current(books[market.symbol], connection_context)

    }

    if state != "READY" or (

        len(ages) == len(triangle)

        and max(ages.values()) - min(ages.values()) > max_skew_ms

    ):

        refresh.update(market.symbol for market in triangle)

    return tuple(sorted(refresh))













































def current_generation_depth_symbols(

    required_symbols: Iterable[str],

    depths: dict[str, DepthBook],

    connection_context: dict[str, Any],

) -> set[str]:

    """Return books proven valid in the active WebSocket generation."""

    generation = connection_context.get("connection_generation")

    if str(connection_context.get("state") or "").upper() != "READY":

        return set()

    healthy: set[str] = set()

    for symbol in required_symbols:

        depth = depths.get(symbol)

        if depth is None or not book_generation_is_current(depth, connection_context):

            continue

        try:

            update_valid = depth.source_update_id is not None and int(depth.source_update_id) >= 0

        except (TypeError, ValueError):

            update_valid = False

        if update_valid and depth.bids and depth.asks:

            healthy.add(symbol)

    return healthy





def bulk_depth_recovery_complete(

    required_symbols: Iterable[str],

    depths: dict[str, DepthBook],

    connection_context: dict[str, Any],

    target_generation: int,

) -> bool:

    """A reconnect is complete only after every book has a valid new update."""

    required = set(required_symbols)

    try:

        generation_ready = int(connection_context.get("connection_generation", 0)) >= int(

            target_generation

        )

    except (TypeError, ValueError):

        generation_ready = False

    return (

        generation_ready

        and bool(required)

        and current_generation_depth_symbols(required, depths, connection_context) == required

    )





def gate2_source_readiness(

    triangle: tuple[Market, Market, Market],

    depths: dict[str, DepthBook],

    connection_context: dict[str, Any],

    now_wall: float,

    max_age_ms: int,

    max_skew_ms: int,

) -> tuple[bool, str, list[int]]:

    """Prove the frozen depth-20 view is authoritative before Gate 2 is used.



    Partial depth streams are self-contained snapshots, so lineage means a

    present, non-regressed update id from the active connection generation.

    They do not claim diff-depth gap continuity.

    """

    state = str(connection_context.get("state") or "UNKNOWN").upper()

    if state != "READY":

        return False, f"WS_CONNECTION_NOT_READY:{state}", []

    missing = [market.symbol for market in triangle if market.symbol not in depths]

    if missing:

        return False, f"MISSING_DEPTH1000:{','.join(missing)}", []

    active_generation = connection_context.get("connection_generation")

    if active_generation is None or any(

        not book_generation_is_current(depths[market.symbol], connection_context) for market in triangle

    ):

        return False, "MIXED_WS_GENERATION", []

    update_ids = [depths[market.symbol].source_update_id for market in triangle]

    if any(value is None for value in update_ids):

        return False, "MISSING_DEPTH_UPDATE_ID", []

    try:

        if any(int(value) < 0 for value in update_ids):

            return False, "INVALID_DEPTH_UPDATE_ID", []

    except (TypeError, ValueError):

        return False, "INVALID_DEPTH_UPDATE_ID", []

    for market in triangle:

        book = depths[market.symbol]

        if book.connection_scope and book.connection_scope.startswith("bybit-group-"):

            if book.exchange_sequence is None:

                return False, "MISSING_DEPTH_SEQUENCE", []

            try:

                if int(book.exchange_sequence) < 0:return False, "INVALID_DEPTH_SEQUENCE", []

            except (TypeError, ValueError):return False, "INVALID_DEPTH_SEQUENCE", []

    ages_ms = [

        max(0, int(round((now_wall - depths[market.symbol].received_at) * 1000)))

        for market in triangle

    ]

    if any(age > max_age_ms for age in ages_ms):

        return False, "STALE_DEPTH1000", ages_ms

    if max(ages_ms) - min(ages_ms) > max_skew_ms:

        return False, "SKEWED_DEPTH1000", ages_ms

    if any(not depths[market.symbol].bids or not depths[market.symbol].asks for market in triangle):

        return False, "INVALID_EMPTY_DEPTH1000", ages_ms

    for market in triangle:

        book = depths[market.symbol]

        if (book.bids[0][0] >= book.asks[0][0]

                or any(not math.isfinite(price) or not math.isfinite(quantity)

                       or price <= 0 or quantity <= 0 for price, quantity in (*book.bids, *book.asks))):

            return False, "INVALID_DEPTH1000", ages_ms

    return True, "READY", ages_ms





def classify_gate2_decision(

    source_ready: bool,

    source_reason: str,

    legs: tuple[DepthLeg, ...],

    profit_percent: float,

    trade_amount: float,

    target_profit_percent: float,

    minimum_net_profit: float,

) -> tuple[str, str]:

    """Return the corrected Gate-2 fast-path or fresh REST recheck transition.



    Any healthy Gate-2 market-data rejection may be stale by the time it is

    evaluated, so the execution agent receives it for a newer REST recheck.

    Source failure/incompleteness is inconclusive, so the execution agent must

    obtain a fresh authoritative REST snapshot and recalculate all three legs.

    """

    if not source_ready:

        return DEEP_REST_REQUIRED, source_reason

    failed = next((leg for leg in legs if not leg.filled_with_buffer), None)

    rules_failed = next((leg for leg in legs if not leg.trading_rules_passed), None)

    if rules_failed is not None:

        return DEEP_REST_REQUIRED, (

            rules_failed.trading_rule_reason or "REJECT_BYBIT_TRADING_RULE"

        )

    if failed is not None:

        if failed.stopped_by_slippage:

            if not failed.input_filled:

                return (DEEP_REST_REQUIRED,

                        "REJECT_INSUFFICIENT_QTY_WITHIN_PRICE_LIMIT")

            return DEEP_REST_REQUIRED, "REJECT_PRICE_SLIPPAGE_LIMIT"

        if failed.input_filled and not failed.buffer_filled:

            return DEEP_REST_REQUIRED, "REJECT_QUANTITY_BUFFER_NOT_MET"

        if not failed.input_filled and failed.depth_inconclusive:

            return DEEP_REST_REQUIRED, "TOP1000_EXHAUSTED_BEFORE_REQUIRED_QTY"

        return DEEP_REST_REQUIRED, "DEPTH1000_INCOMPLETE"

    if len(legs) != 3:

        return DEEP_REST_REQUIRED, "INCOMPLETE_GATE2_CALCULATION"

    if profit_percent < target_profit_percent:

        return DEEP_REST_REQUIRED, "TARGET_PROFIT_NOT_MET"

    if trade_amount * profit_percent / 100.0 < minimum_net_profit:

        return DEEP_REST_REQUIRED, "MIN_NET_PROFIT_NOT_MET"

    return WS_FAST_PATH, "ALL_GATE2_CHECKS_PASSED"





def gate2_lineage_update_ids(

    source_ready: bool,

    triangle: tuple[Market, Market, Market],

    depths: dict[str, DepthBook],

) -> dict[str, int | str | None]:

    """Expose Gate-2 lineage only for a complete authoritative snapshot.



    An inconclusive Gate 2 must not make Gate 3 compare fresh REST books with

    stale, partial, invalid, or mixed-generation WebSocket evidence.

    """

    if not source_ready:

        return {}

    return {

        market.symbol: depths[market.symbol].source_update_id

        for market in triangle

    }





def executor_direct_gate2_route(executor_direct_enabled: bool, gate2_mode: str) -> str:

    """Keep terminal Gate-2 failures out of the disabled scanner-REST path."""

    if not executor_direct_enabled:

        return LEGACY_SCANNER_PATH

    if gate2_mode in {WS_FAST_PATH, DEEP_REST_REQUIRED}:

        return EXECUTOR_DIRECT_HANDOFF

    return EXECUTOR_DIRECT_TERMINAL





def resolve_triangle_trade_amount(

    triangle: tuple[Market, Market, Market], config: dict[str, Any]

) -> dict[str, Any]:

    """Resolve class/symbol USDT limits without ever increasing requested risk."""

    requested = float(config["trade_amount"])

    limits = config.get("trade_limits", {})

    effective = dict(limits.get("default", {

        "minimum_trade_amount_usdt": 0,

        "maximum_trade_amount_usdt": requested,

    }))

    assets = {asset for market in triangle for asset in (market.base, market.quote)}

    selected_class = "default"

    classes = config.get("asset_classes", {})

    priority = config.get("asset_class_priority", list(classes))

    for class_name in priority:

        if assets.intersection({str(x).upper() for x in classes.get(class_name, [])}):

            effective.update(limits.get(class_name, {}))

            selected_class = class_name

            break

    minimums = [float(effective.get("minimum_trade_amount_usdt", 0))]

    maximums = [float(effective.get("maximum_trade_amount_usdt", requested))]

    applied_overrides = []

    for market in triangle:

        override = config.get("symbol_trade_limit_overrides", {}).get(market.symbol, {})

        if override:

            applied_overrides.append(market.symbol)

            if "minimum_trade_amount_usdt" in override:

                minimums.append(float(override["minimum_trade_amount_usdt"]))

            if "maximum_trade_amount_usdt" in override:

                maximums.append(float(override["maximum_trade_amount_usdt"]))

    minimum, maximum = max(minimums), min(maximums)

    amount = min(requested, maximum)

    return {"eligible": maximum >= minimum and amount >= minimum,

            "requested_amount_usdt": requested, "resolved_amount_usdt": amount,

            "minimum_amount_usdt": minimum, "maximum_amount_usdt": maximum,

            "asset_class": selected_class, "symbol_overrides": applied_overrides}





def build_opportunity_payload(

    triangle: tuple[Market, Market, Market], legs: tuple[DepthLeg, ...],

    config: dict[str, Any], environment: str, profit_percent: float,

    book_received_at_ms: dict[str, int] | None = None,

    opportunity_id: str | None = None,

    execution_validation_mode: str = WS_FAST_PATH,

    gate2_update_ids: dict[str, int | str | None] | None = None,

) -> dict[str, Any]:

    opportunity_id = opportunity_id or uuid.uuid4().hex

    fee_factor = 1.0 - float(config["fee_percent"]) / 100.0

    held = config["base_currency"].upper()

    payload_legs = []

    for market, leg in zip(triangle, legs):

        asset_out = market.base if held == market.quote else market.quote

        order_qty = leg.rounded_order_qty

        payload_legs.append({

            "symbol": market.symbol, "side": leg.side,

            "base_asset": market.base, "quote_asset": market.quote,

            "asset_in": held, "asset_out": asset_out,

            "limit_price": leg.worst_price,

            "weighted_price": leg.weighted_price,

            "planned_order_qty": order_qty,

            "rounded_order_qty": leg.rounded_order_qty,

            "input_dust": leg.input_dust,

            "planned_qty_out_after_fee": leg.qty_out,

            "slippage_percent": leg.slippage_percent,

            "book_received_at_ms": (book_received_at_ms or {}).get(market.symbol),

        })

        held = asset_out

    return {

        "opportunity_id": opportunity_id,

        "exchange": config.get("exchange", "binance"),

        "environment": environment,

        "detected_at_ms": int(time.time() * 1000),

        "base_currency": config["base_currency"].upper(),

        "trade_amount": float(config["trade_amount"]),

        "min_profit_percent": float(config["min_profit_percent"]),

        "fee_percent": float(config["fee_percent"]),

        "planned_final_amount": legs[-1].qty_out,

        "planned_profit_percent": profit_percent,

        "execution_validation_mode": execution_validation_mode,

        "gate2_update_ids": gate2_update_ids or {},

        "legs": payload_legs,

    }





def build_price_signal_opportunity_payload(

    triangle: tuple[Market, Market, Market], result: TriangleResult,

    config: dict[str, Any], environment: str,

    book_received_at_ms: dict[str, int] | None = None,

    opportunity_id: str | None = None,

    execution_validation_mode: str = DEEP_REST_REQUIRED,

    gate2_update_ids: dict[str, int | str | None] | None = None,

) -> dict[str, Any]:

    """Build a route-only handoff for authoritative execution-agent REST validation.



    The book-ticker prices are evidence that the route crossed the configured

    threshold; they are never used for orders.  The execution agent replaces

    them with its fresh REST depth calculation before any order can be sent.

    """

    return {

        "opportunity_id": opportunity_id or uuid.uuid4().hex,

        "environment": environment,

        "detected_at_ms": int(time.time() * 1000),

        "base_currency": config["base_currency"].upper(),

        "trade_amount": float(config["trade_amount"]),

        "min_profit_percent": float(config["min_profit_percent"]),

        "fee_percent": float(config["fee_percent"]),

        "planned_final_amount": result.final_amount,

        "planned_profit_percent": result.profit_percent,

        "execution_validation_mode": execution_validation_mode,

        "gate2_update_ids": gate2_update_ids or {},

        "scanner_qualification_basis": "GATE2_TOP1000_EXHAUSTED_EXECUTOR_REST_REQUIRED",

        "legs": [{

            "symbol": market.symbol,

            "side": leg.side,

            "base_asset": market.base,

            "quote_asset": market.quote,

            "asset_in": leg.asset_in,

            "asset_out": leg.asset_out,

            "limit_price": leg.price,

            "weighted_price": leg.price,

            "planned_order_qty": leg.rounded_order_qty or leg.required_base_qty,

            "rounded_order_qty": leg.rounded_order_qty,

            "input_dust": leg.input_dust,

            "planned_qty_out_after_fee": leg.qty_out,

            "slippage_percent": 0.0,

            "book_received_at_ms": (book_received_at_ms or {}).get(market.symbol),

            "price_source": "WS_BOOK_TICKER_SIGNAL_ONLY",

        } for market, leg in zip(triangle, result.legs)],

    }





def validate_handoff_freshness(

    triangle: tuple[Market, Market, Market], depths: dict[str, DepthBook],

    now_ms: int, max_age_ms: int, max_skew_ms: int,

) -> tuple[bool, str, list[int]]:

    """Require a recent, coherent three-book view immediately before handoff."""

    # Generations are local to each independently reconnecting socket.

    # Unscoped legacy feeds retain their single-connection check.

    scopes: dict[str | None, set] = {}

    for market in triangle:

        book = depths[market.symbol]

        scopes.setdefault(book.connection_scope, set()).add(book.connection_generation)

    if any(any(value is not None for value in values) and len(values) != 1

           for values in scopes.values()):

        return False, "MIXED_WS_GENERATION", []

    timestamps = [int(depths[market.symbol].received_at * 1000) for market in triangle]

    ages = [max(0, now_ms - timestamp) for timestamp in timestamps]

    if any(age > max_age_ms for age in ages):

        return False, "STALE_HANDOFF_BOOK", ages

    if max(timestamps) - min(timestamps) > max_skew_ms:

        return False, "SKEWED_HANDOFF_BOOKS", ages

    return True, "FRESH", ages





def scanner_handoff_decision(

    triangle: tuple[Market, Market, Market],

    depths: dict[str, DepthBook],

    now_ms: int,

    freshness_blocking: bool,

    max_age_ms: int,

    max_skew_ms: int,

    rest_gate_books: dict[str, DepthBook] | None = None,

) -> tuple[bool, str, list[int], str | None]:

    """Apply scanner handoff policy while preserving non-blocking diagnostics.



    WebSocket freshness, skew, and connection generation are screening evidence

    only when ``freshness_blocking`` is disabled.  The purchase agent owns the

    mandatory fresh REST execution gate, so an otherwise-qualified candidate

    must still be handed off.  The fourth return value records any informational

    WebSocket warning for the audit trail.

    """

    if freshness_blocking:

        passed, reason, ages = validate_handoff_freshness(

            triangle, depths, now_ms, max_age_ms, max_skew_ms,

        )

        return passed, reason, ages, None



    screening_books = rest_gate_books or depths

    if any(market.symbol not in screening_books for market in triangle):

        return False, "REST_EXECUTION_BOOK_MISSING", [], None



    timestamps = [

        int(screening_books[market.symbol].received_at * 1000)

        for market in triangle

    ]

    ages = [max(0, now_ms - value) for value in timestamps]

    informational_ok, informational_reason, _ = validate_handoff_freshness(

        triangle, depths, now_ms, max_age_ms, max_skew_ms,

    )

    warning = None if informational_ok else informational_reason

    return True, "EXECUTOR_REST_GATE_REQUIRED", ages, warning





def validate_rest_execution_freshness(

    triangle: tuple[Market, Market, Market], rest_books: dict[str, DepthBook],

    now_ms: int, max_age_ms: int, max_skew_ms: int,

) -> tuple[bool, str, list[int]]:

    """Gate execution using the three REST snapshots used for final pricing."""

    if any(market.symbol not in rest_books for market in triangle):

        return False, "REST_EXECUTION_BOOK_MISSING", []

    timestamps = [int(rest_books[market.symbol].received_at * 1000) for market in triangle]

    ages = [max(0, now_ms - timestamp) for timestamp in timestamps]

    if any(age > max_age_ms for age in ages):

        return False, "STALE_REST_EXECUTION_BOOK", ages

    if max(timestamps) - min(timestamps) > max_skew_ms:

        return False, "SKEWED_REST_EXECUTION_BOOKS", ages

    return True, "FRESH_REST_EXECUTION_BOOKS", ages





def should_log_handoff_rejection(

    last_logged: dict[tuple[str, str, str], float], triangle: tuple[str, str, str],

    now: float, cooldown_seconds: float,

) -> bool:

    previous = last_logged.get(triangle)

    if previous is not None and now - previous < cooldown_seconds:

        return False

    last_logged[triangle] = now

    return True





def execution_handoff_failure_reason(error: BaseException | str) -> str:

    """Preserve structured execution-pool safety outcomes in the audit."""

    detail = str(error).upper()

    if "EXECUTOR_RATE_LIMITED" in detail:

        return "EXECUTOR_RATE_LIMITED"

    if "EXECUTOR_BUSY" in detail:

        return "EXECUTOR_BUSY"

    if "DUPLICATE_OPPORTUNITY" in detail:

        return "DUPLICATE_OPPORTUNITY"

    return "EXECUTOR_UNAVAILABLE"





def write_opportunity_payload(config_path: Path, config: dict[str, Any], payload: dict[str, Any]) -> Path:

    outbox = config_path.parent / config.get("opportunity_outbox_dir", "outbox")

    outbox.mkdir(parents=True, exist_ok=True)

    destination = outbox / f"opportunity_{payload['opportunity_id']}.json"

    temporary = outbox / f".{destination.name}.tmp"

    temporary.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    temporary.replace(destination)

    return destination





def generate_triangles(

    base_currency: str, asset_whitelist: Iterable[str], markets: Iterable[Market]

) -> list[tuple[Market, Market, Market]]:

    """Generate Base -> coin1 -> coin2 -> Base paths using validated markets."""

    allowed = {asset.upper() for asset in asset_whitelist} | {base_currency.upper()}

    by_assets: dict[frozenset[str], Market] = {}

    for market in markets:

        if market.base in allowed and market.quote in allowed:

            by_assets[frozenset((market.base, market.quote))] = market



    base_coins = sorted(

        asset for pair in by_assets for asset in pair

        if base_currency in pair and asset != base_currency

    )

    triangles: list[tuple[Market, Market, Market]] = []

    for coin1 in base_coins:

        for coin2 in base_coins:

            if coin1 == coin2:

                continue

            first = by_assets.get(frozenset((base_currency, coin1)))

            middle = by_assets.get(frozenset((coin1, coin2)))

            third = by_assets.get(frozenset((coin2, base_currency)))

            if first and middle and third:

                triangles.append((first, middle, third))

    return triangles





def resolve_triangle_allowlist(

    configured_triangles: Iterable[Iterable[str]],

    markets: Iterable[Market],

    base_currency: str,

) -> tuple[list[tuple[Market, Market, Market]], int]:

    """Resolve explicit symbol triangles and reject unavailable or broken paths."""

    by_symbol = {market.symbol: market for market in markets}

    resolved: list[tuple[Market, Market, Market]] = []

    rejected = 0

    seen: set[tuple[str, str, str]] = set()

    for raw in configured_triangles:

        symbols = tuple(str(symbol).upper() for symbol in raw)

        if len(symbols) != 3 or symbols in seen or any(s not in by_symbol for s in symbols):

            rejected += 1

            continue

        held = base_currency

        path: list[Market] = []

        valid = True

        for symbol in symbols:

            market = by_symbol[symbol]

            if held == market.base:

                held = market.quote

            elif held == market.quote:

                held = market.base

            else:

                valid = False

                break

            path.append(market)

        if not valid or held != base_currency:

            rejected += 1

            continue

        seen.add(symbols)

        resolved.append((path[0], path[1], path[2]))

    return resolved, rejected





def validate_config(config: dict[str, Any], market_data=None) -> None:

    if market_data is not None:

        market_data.validate_config(config)

    required = {

        "environment", "test_duration_seconds", "status_log_interval_seconds",

        "base_currency", "symbols", "trade_amount", "min_profit_percent", "fee_percent",

        "minimum_net_profit_usdt", "slippage_budget_fraction_of_target",

        "slippage_budget_cap_percent", "quantity_safety_buffer_percent",

        "reconnect_delay_seconds", "max_data_age_seconds", "handoff_max_book_age_ms",

        "handoff_max_book_skew_ms", "stale_book_ratio_for_refresh", "log_retention_days",

        "websocket_depth_levels", "subscription_batch_size",

        "subscription_message_interval_seconds",

    }

    missing = sorted(required - config.keys())

    if missing:

        raise ValueError(f"missing config keys: {', '.join(missing)}")

    if config["environment"] not in ENVIRONMENTS and not (market_data is not None and config["environment"] == "demo"):

        raise ValueError("environment must be 'testnet' or 'live'")

    rescue_mode = str(config.get("scanner_rest_rescue_mode", "scanner_rest"))

    if rescue_mode not in {"scanner_rest", "executor_direct"}:

        raise ValueError("scanner_rest_rescue_mode must be scanner_rest or executor_direct")

    if rescue_mode == "executor_direct" and config.get("execution_transport_mode") != "websocket":

        raise ValueError("executor_direct REST rescue requires websocket execution transport")

    if rescue_mode == "executor_direct":

        for key in (

            "execution_rest_ip_weight_per_minute",

            "execution_rest_weight_per_opportunity",

            "execution_rest_weight_window_seconds",

        ):

            if key not in config or float(config[key]) <= 0:

                raise ValueError(f"executor_direct REST rescue requires positive {key}")

    if not config["symbols"] or not all(isinstance(x, str) and x.strip() for x in config["symbols"]):

        raise ValueError("symbols must be a non-empty asset list")

    for key in ("test_duration_seconds", "status_log_interval_seconds", "trade_amount"):

        if float(config[key]) <= 0:

            raise ValueError(f"{key} must be greater than zero")

    for key in ("min_profit_percent", "fee_percent"):

        if float(config[key]) < 0:

            if key == 'min_profit_percent' and market_data is not None and config.get('dev_canary_until'):

                continue  # Provider validates explicit DEV opt-in and expiry first.

            raise ValueError(f"{key} cannot be negative")

    if float(config["reconnect_delay_seconds"]) < 1:

        raise ValueError("reconnect_delay_seconds must be at least 1 second")

    if float(config["max_data_age_seconds"]) <= 0:

        raise ValueError("max_data_age_seconds must be greater than zero")

    if int(config["handoff_max_book_age_ms"]) <= 0:

        raise ValueError("handoff_max_book_age_ms must be greater than zero")

    if int(config["handoff_max_book_skew_ms"]) < 0:

        raise ValueError("handoff_max_book_skew_ms cannot be negative")

    if int(config.get("gate1_max_book_age_ms", config["handoff_max_book_age_ms"])) <= 0:

        raise ValueError("gate1_max_book_age_ms must be greater than zero")

    if int(config.get("gate1_max_book_skew_ms", config["handoff_max_book_skew_ms"])) < 0:

        raise ValueError("gate1_max_book_skew_ms cannot be negative")

    if int(config.get("gate2_depth_max_age_ms", 1000)) <= 0:

        raise ValueError("gate2_depth_max_age_ms must be greater than zero")

    if int(config.get("gate2_depth_max_skew_ms", 500)) < 0:

        raise ValueError("gate2_depth_max_skew_ms cannot be negative")

    if int(config.get("rest_fallback_max_weight_with_retry", 390)) <= 0:

        raise ValueError("rest_fallback_max_weight_with_retry must be greater than zero")

    if bool(config.get("rest_execution_confirmation_required", False)):

        if not bool(config.get("advanced_rest_depth_fallback_enabled", False)):

            raise ValueError(

                "rest_execution_confirmation_required requires advanced REST depth"

            )

        if int(config["rest_execution_max_book_age_ms"]) <= 0:

            raise ValueError("rest_execution_max_book_age_ms must be greater than zero")

        if int(config["rest_execution_max_book_skew_ms"]) < 0:

            raise ValueError("rest_execution_max_book_skew_ms cannot be negative")

    preventive_interval = float(config.get(

        "websocket_preventive_maintenance_interval_seconds", 3600

    ))

    if preventive_interval <= 0:

        raise ValueError(

            "websocket_preventive_maintenance_interval_seconds must be greater than zero"

        )

    preventive_ratio = float(config.get(

        "websocket_preventive_stale_ratio_for_full_recovery", 0.10

    ))

    if not 0 < preventive_ratio <= 1:

        raise ValueError(

            "websocket_preventive_stale_ratio_for_full_recovery must be greater than 0 and at most 1"

        )



    stale_ratio = float(config["stale_book_ratio_for_refresh"])

    if not 0 < stale_ratio <= 1:

        raise ValueError("stale_book_ratio_for_refresh must be greater than 0 and at most 1")

    if int(config["log_retention_days"]) < 1:

        raise ValueError("log_retention_days must be at least 1")

    valid_depths = market_data.valid_depths if market_data is not None else (5, 10, 20)

    if int(config["websocket_depth_levels"]) not in valid_depths:

        raise ValueError(f"websocket_depth_levels must be one of {valid_depths}")

    for key in ("slippage_budget_fraction_of_target", "slippage_budget_cap_percent", "quantity_safety_buffer_percent"):

        if float(config[key]) < 0:

            raise ValueError(f"{key} cannot be negative")

    if not 1 <= int(config["subscription_batch_size"]) <= 100:

        raise ValueError("subscription_batch_size must be between 1 and 100")

    if float(config["subscription_message_interval_seconds"]) < 0.25:

        raise ValueError("subscription_message_interval_seconds must be at least 0.25")

    if float(config.get("websocket_ping_interval_seconds", 20.0)) <= 0:

        raise ValueError("websocket_ping_interval_seconds must be greater than zero")

    if float(config.get("websocket_ping_timeout_seconds", 20.0)) <= 0:

        raise ValueError("websocket_ping_timeout_seconds must be greater than zero")





def resolve_automatic_minimum_net_profit(

    config: dict[str, Any], trade_amount: float | None = None,

) -> float:

    """Resolve AUTO from the effective route amount and percentage target."""

    configured = config["minimum_net_profit_usdt"]

    auto_mode = (

        bool(config.get("_minimum_net_profit_auto"))

        or configured is None

        or str(configured).strip().upper() == "AUTO"

    )

    if auto_mode:

        effective_amount = (

            float(trade_amount) if trade_amount is not None

            else float(config["trade_amount"])

        )

        return effective_amount * float(config["min_profit_percent"]) / 100.0

    return float(configured)





class RunContextFilter(logging.Filter):

    def __init__(self, run_id: str, environment: str) -> None:

        super().__init__()

        self.run_id = run_id

        self.environment = environment



    def filter(self, record: logging.LogRecord) -> bool:

        record.run_id = self.run_id

        record.environment = self.environment

        return True





def log_formatter() -> logging.Formatter:

    formatter = logging.Formatter(

        "%(asctime)s.%(msecs)03dZ - %(levelname)s - run=%(run_id)s - env=%(environment)s - %(message)s",

        "%Y-%m-%d %H:%M:%S",

    )

    formatter.converter = time.gmtime

    return formatter





def configure_logger(

    config_path: Path, config: dict[str, Any], run_id: str, environment: str

) -> logging.Logger:

    logger = logging.getLogger("binance_ws_sanity")

    logger.handlers.clear()

    logger.propagate = False

    logger.setLevel(logging.INFO)

    formatter = log_formatter()

    context_filter = RunContextFilter(run_id, environment)

    stream_handler = logging.StreamHandler(sys.stdout)

    stream_handler.setFormatter(formatter)

    stream_handler.addFilter(context_filter)

    logger.addHandler(stream_handler)

    log_path = config_path.parent / config.get("log_file", "logs/ws_price_qty_sanity.log")

    log_path.parent.mkdir(parents=True, exist_ok=True)

    file_handler = TimedRotatingFileHandler(

        log_path,

        when="midnight",

        interval=1,

        backupCount=int(config.get("log_retention_days", 14)),

        encoding="utf-8",

        utc=True,

    )

    file_handler.suffix = "%Y-%m-%d"

    file_handler.setFormatter(formatter)

    file_handler.addFilter(context_filter)

    logger.addHandler(file_handler)

    return logger





def configure_opportunity_logger(

    config_path: Path, config: dict[str, Any], run_id: str, environment: str

) -> logging.Logger:

    logger = logging.getLogger("binance_ws_opportunities")

    logger.handlers.clear()

    logger.propagate = False

    logger.setLevel(logging.INFO)

    formatter = log_formatter()

    context_filter = RunContextFilter(run_id, environment)

    log_path = config_path.parent / config.get(

        "opportunity_log_file", "logs/ws_arbitrage_opportunities.log"

    )

    log_path.parent.mkdir(parents=True, exist_ok=True)

    # Create the dedicated file only when the first opportunity is logged.

    handler = TimedRotatingFileHandler(

        log_path,

        when="midnight",

        interval=1,

        backupCount=int(config.get("log_retention_days", 14)),

        encoding="utf-8",

        utc=True,

        delay=True,

    )

    handler.suffix = "%Y-%m-%d"

    handler.setFormatter(formatter)

    handler.addFilter(context_filter)

    logger.addHandler(handler)

    return logger





def configure_near_opportunity_logger(

    config_path: Path, config: dict[str, Any], run_id: str, environment: str

) -> logging.Logger:

    logger = logging.getLogger("binance_ws_near_opportunities")

    logger.handlers.clear()

    logger.propagate = False

    logger.setLevel(logging.INFO)

    path = config_path.parent / config.get("near_opportunity_log_file", "logs/ws_best_below_target.log")

    path.parent.mkdir(parents=True, exist_ok=True)

    handler = TimedRotatingFileHandler(path, when="midnight", interval=1,

        backupCount=int(config.get("log_retention_days", 14)), encoding="utf-8", utc=True, delay=True)

    handler.suffix = "%Y-%m-%d"

    handler.setFormatter(log_formatter())

    handler.addFilter(RunContextFilter(run_id, environment))

    logger.addHandler(handler)

    return logger





def configure_audit_logger(

    config_path: Path, config: dict[str, Any], run_id: str, environment: str

) -> logging.Logger | None:

    audit_file = config.get("audit_log_file")

    if not audit_file:

        return None

    logger = logging.getLogger("binance_ws_calculation_audit")

    logger.handlers.clear()

    logger.propagate = False

    logger.setLevel(logging.INFO)

    path = config_path.parent / audit_file

    path.parent.mkdir(parents=True, exist_ok=True)

    handler = TimedRotatingFileHandler(

        path, when="midnight", interval=1,

        backupCount=int(config.get("log_retention_days", 14)),

        encoding="utf-8", utc=True,

    )

    handler.suffix = "%Y-%m-%d"

    handler.setFormatter(log_formatter())

    handler.addFilter(RunContextFilter(run_id, environment))

    logger.addHandler(handler)

    return logger





async def fetch_spot_markets_ws(url: str) -> list[Market]:

    """Validate symbols through Binance's public WebSocket API; no REST is used."""

    import websockets



    request_id = str(uuid.uuid4())

    # The full exchangeInfo response can exceed websockets' 1 MiB default.

    async with websockets.connect(

        url, open_timeout=15, close_timeout=5, max_size=32 * 1024 * 1024

    ) as ws:

        await ws.send(json.dumps({"id": request_id, "method": "exchangeInfo", "params": {}}))

        response = json.loads(await asyncio.wait_for(ws.recv(), timeout=20))

    if response.get("status") != 200:

        raise RuntimeError(f"exchangeInfo failed: {response}")

    result = response["result"]

    markets = []

    for item in result.get("symbols", []):

        if item.get("status") == "TRADING" and item.get("isSpotTradingAllowed", True):

            markets.append(Market(item["symbol"], item["baseAsset"], item["quoteAsset"]))

    return markets





async def refresh_book_tickers_ws(

    url: str, symbols: list[str], books: dict[str, BookTicker],

    connection_generation: int | None = None,

) -> int:

    """Initialize or refresh best books through the public WebSocket API."""

    import websockets



    request_id = str(uuid.uuid4())

    async with websockets.connect(

        url, open_timeout=15, close_timeout=5, max_size=8 * 1024 * 1024

    ) as ws:

        await ws.send(json.dumps({

            "id": request_id,

            "method": "ticker.book",

            "params": {"symbols": symbols},

        }))

        response = json.loads(await asyncio.wait_for(ws.recv(), timeout=20))

    if response.get("status") != 200:

        raise RuntimeError(f"ticker.book refresh failed: {response}")

    rows = response["result"]

    if isinstance(rows, dict):

        rows = [rows]

    received_at = time.time()

    refreshed = 0

    for data in rows:

        symbol = data["symbol"]

        bid = float(data["bidPrice"])

        ask = float(data["askPrice"])

        bid_qty = float(data["bidQty"])

        ask_qty = float(data["askQty"])

        if bid <= 0 or ask <= 0 or bid_qty < 0 or ask_qty < 0:

            continue

        books[symbol] = BookTicker(

            bid=bid, bid_qty=bid_qty, ask=ask, ask_qty=ask_qty,

            received_at=received_at, received_at_utc=utc_now_iso(),

            connection_generation=connection_generation,

        )

        refreshed += 1

    return refreshed





async def refresh_book_tickers_safely(

    endpoint: str, symbols: list[str] | set[str], books: dict[str, BookTicker], logger: logging.Logger,

    connection_generation: int | None = None,

    retry_state: dict[str, Any] | None = None,

) -> int:

    """Keep optional WS-API refresh failures off the scanner critical path."""

    state = retry_state

    now = time.monotonic()

    if state is not None and now < float(state.get("next_allowed_monotonic", 0.0)):

        state["suppressed_attempts"] = int(state.get("suppressed_attempts", 0)) + 1

        return 0

    lock = None

    if state is not None:

        lock = state.get("lock")

        if lock is None:

            lock = asyncio.Lock()

            state["lock"] = lock



    async def attempt() -> int:

        if state is not None:

            attempt_now = time.monotonic()

            if attempt_now < float(state.get("next_allowed_monotonic", 0.0)):

                state["suppressed_attempts"] = int(state.get("suppressed_attempts", 0)) + 1

                return 0

        try:

            symbol_list = sorted(set(symbols))

            refreshed = await refresh_book_tickers_ws(

                endpoint, symbol_list, books, connection_generation,

            )

            if state is not None:

                prior_failures = int(state.get("consecutive_failures", 0))

                state.update({

                    "consecutive_failures": 0,

                    "next_allowed_monotonic": 0.0,

                    "last_error": None,

                })

                if prior_failures:

                    logger.info(

                        "BOOK REFRESH RECOVERED refreshed=%d suppressed_attempts=%d",

                        refreshed, int(state.get("suppressed_attempts", 0)),

                    )

                state["suppressed_attempts"] = 0

            return refreshed

        except Exception as exc:

            if state is None:

                logger.warning("BOOK REFRESH FAILED; main stream remains active: %s", exc)

                return 0

            failure_count = int(state.get("consecutive_failures", 0)) + 1

            initial = max(0.1, float(state.get("retry_initial_seconds", 5.0)))

            maximum = max(initial, float(state.get("retry_max_seconds", 300.0)))

            delay = min(maximum, initial * (2 ** min(failure_count - 1, 20)))

            failure_now = time.monotonic()

            state.update({

                "consecutive_failures": failure_count,

                "next_allowed_monotonic": failure_now + delay,

                "last_error": str(exc),

            })

            warning_cooldown = max(

                0.0, float(state.get("warning_cooldown_seconds", 300.0))

            )

            last_warning = float(state.get("last_warning_monotonic", 0.0))

            if failure_count == 1 or failure_now - last_warning >= warning_cooldown:

                logger.warning(

                    "BOOK REFRESH FAILED; main stream remains active; "

                    "retry_in=%.1fs consecutive_failures=%d suppressed_attempts=%d: %s",

                    delay, failure_count, int(state.get("suppressed_attempts", 0)), exc,

                )

                state["last_warning_monotonic"] = failure_now

                state["suppressed_attempts"] = 0

            return 0



    if lock is None:

        return await attempt()

    async with lock:

        return await attempt()





def book_refresh_retry_ready(retry_state: dict[str, Any] | None) -> bool:

    """Avoid creating no-op background tasks during a refresh backoff."""

    return (

        retry_state is None

        or time.monotonic() >= float(retry_state.get("next_allowed_monotonic", 0.0))

    )





def schedule_stale_book_refresh(

    endpoint: str,

    symbols: list[str] | set[str],

    books: dict[str, BookTicker],

    logger: logging.Logger,

    now_wall: float,

    max_age_seconds: float,

    stale_ratio_threshold: float,

    connection_generation: int | None,

    current_task: asyncio.Task[int] | None = None,

    retry_state: dict[str, Any] | None = None,

) -> tuple[asyncio.Task[int] | None, int]:

    """Schedule, but never await, a bulk stale-book refresh.



    The scanner sweep remains the critical path.  A pending refresh is reused so

    reconnect/stale storms cannot create overlapping bulk refreshes.

    """

    symbol_list = list(symbols)

    stale_count = sum(

        1 for symbol in symbol_list

        if symbol not in books or now_wall - books[symbol].received_at > max_age_seconds

    )

    if (current_task is not None

            or not symbol_list

            or stale_count / len(symbol_list) <= stale_ratio_threshold

            or not book_refresh_retry_ready(retry_state)):

        return current_task, stale_count

    logger.warning(

        "BOOK STALE %d/%d (%.1f%%); scheduling background WebSocket API refresh",

        stale_count, len(symbol_list), stale_count / len(symbol_list) * 100,

    )

    return asyncio.create_task(refresh_book_tickers_safely(

        endpoint, symbol_list, books, logger, connection_generation,

        retry_state,

    )), stale_count





def websocket_order_book_health(

    required_symbols: list[str], books: dict[str, Any], depths: dict[str, Any],

    now_wall: float, connection_context: dict[str, Any],

    gate1_max_age_ms: int, gate2_max_age_ms: int,

    management_stale_age_seconds: float, refresh_trigger_ratio: float,

    refresh_state: dict[str, Any] | None = None,

) -> dict[str, Any]:

    """Build a cheap, serializable current-state view for dashboard readers."""

    generation = connection_context.get("connection_generation")

    connection_state = str(connection_context.get("state") or "DISCONNECTED").upper()



    def source(cache: dict[str, Any], max_age_ms: int, source_name: str) -> dict[str, Any]:

        ages = {

            symbol: max(0.0, (now_wall - cache[symbol].received_at) * 1000.0)

            for symbol in required_symbols if symbol in cache

        }

        current_generation = {

            symbol for symbol in ages

            if book_generation_is_current(cache[symbol], connection_context)

        }

        stale = set(required_symbols) - current_generation | {symbol for symbol, age in ages.items() if age > max_age_ms}

        healthy = current_generation - stale

        expected = len(required_symbols)

        if connection_state == "DISCONNECTED":

            state = "DISCONNECTED"

        elif connection_state != "READY" or len(healthy) < expected:

            state = "DEGRADED"

        else:

            state = "READY"

        management_stale = sum(

            1 for symbol in required_symbols

            if symbol not in current_generation

            or now_wall - cache[symbol].received_at > management_stale_age_seconds

        )

        return {

            "source": source_name,

            "connection_state": state,

            "healthy_books": len(healthy),

            "expected_books": expected,

            "initialized_percent": (len(current_generation) / expected * 100.0 if expected else 0.0),

            "stale_books": len(stale),

            "stale_percent": (len(stale) / expected * 100.0 if expected else 0.0),

            "missing_books": expected - len(ages),

            "max_current_age_ms": (round(max(ages.values()), 1) if ages else None),

            "stale_age_threshold_ms": max_age_ms,

            "management_stale_books": management_stale,

            "book_states": {

                symbol: {

                    "symbol": symbol,

                    "state": "MISSING" if symbol not in cache else (

                        "OLD_GENERATION" if symbol not in current_generation else

                        "STALE" if symbol in stale else "READY"),

                    "connection_generation": getattr(cache.get(symbol), "connection_generation", None),

                    "source_update_id": getattr(cache.get(symbol), "source_update_id", None),

                    "exchange_sequence": getattr(cache.get(symbol), "exchange_sequence", None),

                    "exchange_event_at_ms": getattr(cache.get(symbol), "exchange_event_at_ms", None),

                    "received_at_utc": getattr(cache.get(symbol), "received_at_utc", None),

                    "age_ms": round(ages[symbol], 1) if symbol in ages else None,

                } for symbol in required_symbols

            },

        }



    return {

        "book_ticker": source(books, gate1_max_age_ms, "Bybit orderbook.1 top of book WS"),

        "depth20": source(depths, gate2_max_age_ms, "Bybit depth1000@200ms WS"),

        "management": {

            **{key: connection_context.get(key) for key in ('last_disconnect_at_utc','last_disconnect_reason','last_connection_lifetime_ms')},

            'unexpected_disconnect_count': connection_context.get('unexpected_disconnect_count',0),

            'controlled_reconnect_count': connection_context.get('controlled_reconnect_count',0),

            "connection_generation": connection_context.get("scope_generations") or generation,

            "bulk_stale_age_threshold_ms": int(management_stale_age_seconds * 1000),

            "bulk_refresh_trigger_percent": refresh_trigger_ratio * 100.0,

            **(refresh_state or {}),

        },

    }





def stale_or_missing_symbols(

    required_symbols: list[str], cache: dict[str, Any], now_wall: float,

    max_age_seconds: float,

) -> list[str]:

    """Return deterministic per-symbol maintenance targets for one WS cache."""

    return [

        symbol for symbol in required_symbols

        if symbol not in cache

        or now_wall - cache[symbol].received_at > max_age_seconds

    ]





def depth20_recovery_mode(

    stale_count: int, expected_count: int, bulk_trigger_ratio: float,

) -> str:

    """Choose individual recovery up to the threshold; bulk only above it."""

    if stale_count <= 0 or expected_count <= 0:

        return "NONE"

    if stale_count / expected_count > bulk_trigger_ratio:

        return "BULK"

    return "INDIVIDUAL"





def depth20_recovery_decision(

    stale_count: int, expected_count: int, bulk_trigger_ratio: float,

) -> tuple[str, float]:

    """Return the recovery mode and the exact ratio used by its log/UI path."""

    ratio = stale_count / expected_count if expected_count > 0 else 0.0

    return depth20_recovery_mode(

        stale_count, expected_count, bulk_trigger_ratio,

    ), ratio









def depth20_recovery_backoff_seconds(

    attempts: int, initial_seconds: float, maximum_seconds: float,

) -> float:

    """Bound repeated targeted recovery for a symbol with exponential backoff."""

    initial = max(0.1, float(initial_seconds))

    maximum = max(initial, float(maximum_seconds))

    return min(maximum, initial * (2 ** max(0, int(attempts) - 1)))



def depth20_recovery_eligible_symbols(

    stale_symbols: Iterable[str], next_allowed: dict[str, float], now_monotonic: float,

) -> tuple[str, ...]:

    """Return stale symbols whose per-symbol recovery cooldown has elapsed."""

    return tuple(sorted(

        symbol for symbol in set(stale_symbols)

        if now_monotonic >= float(next_allowed.get(symbol, 0.0))

    ))



def preventive_full_recovery_required(

    stale_count: int, expected_count: int, trigger_ratio: float,

) -> bool:

    """Hourly preventive recovery is inclusive at its configured threshold."""

    return expected_count > 0 and stale_count / expected_count >= trigger_ratio





def process_stream_payload(

    payload: dict[str, Any], books: dict[str, BookTicker],

    depths: dict[str, DepthBook], stats: dict[str, int],

    connection_context: dict[str, Any] | None = None,

) -> None:

    data = payload.get("data", payload)

    stream_name = payload.get("stream", "")

    received_at = time.time()

    received_at_utc = utc_now_iso()

    generation = (connection_context or {}).get("connection_generation")

    exchange_event_at_ms = data.get("E") if isinstance(data.get("E"), int) else None

    if "@depth" in stream_name and {"bids", "asks"}.issubset(data):

        symbol = stream_name.split("@", 1)[0].upper()

        bids = tuple((float(p), float(q)) for p, q in data["bids"] if float(p) > 0 and float(q) > 0)

        asks = tuple((float(p), float(q)) for p, q in data["asks"] if float(p) > 0 and float(q) > 0)

        if bids and asks:

            depths[symbol] = DepthBook(

                bids, asks, received_at, received_at_utc=received_at_utc,

                source_update_id=data.get("lastUpdateId", data.get("u")),

                exchange_event_at_ms=exchange_event_at_ms,

                connection_generation=generation,

            )

            stats["depth_messages"] += 1

        return

    if not {"s", "b", "B", "a", "A"}.issubset(data):

        return

    bid, bid_qty = float(data["b"]), float(data["B"])

    ask, ask_qty = float(data["a"]), float(data["A"])

    if bid <= 0 or ask <= 0 or bid_qty < 0 or ask_qty < 0:

        stats["invalid_messages"] += 1

        return

    books[data["s"]] = BookTicker(

        bid, bid_qty, ask, ask_qty, received_at,

        received_at_utc=received_at_utc, source_update_id=data.get("u"),

        exchange_event_at_ms=exchange_event_at_ms,

        connection_generation=generation,

    )

    stats["messages"] += 1





async def stream_book_tickers(

    url: str,

    symbols: list[str],

    books: dict[str, BookTicker],

    depths: dict[str, DepthBook],

    stop: asyncio.Event,

    stats: dict[str, int],

    logger: logging.Logger,

    reconnect_delay: float,

    depth_levels: int,

    subscription_batch_size: int,

    subscription_interval: float,

    connection_context: dict[str, Any] | None = None,

    ping_interval_seconds: float = 20.0,

    ping_timeout_seconds: float = 20.0,

    depth_recovery_event: asyncio.Event | None = None,

    individual_depth_recovery_event: asyncio.Event | None = None,

    individual_depth_recovery_symbols: set[str] | None = None,

    individual_depth_recovery_inflight: set[str] | None = None,

) -> None:

    import websockets



    params = [f"{symbol.lower()}@bookTicker" for symbol in symbols]

    params += [f"{symbol.lower()}@depth{depth_levels}@100ms" for symbol in symbols]

    while not stop.is_set():

        try:

            if connection_context is not None:

                connection_context["state"] = "CONNECTING"

                connection_context["last_reconnect_started_at_utc"] = utc_now_iso()

            logger.info(

                "WS connecting: %d bookTicker + %d depth streams",

                len(symbols), len(symbols),

            )

            # Binance server pings are answered automatically. Client keepalive

            # additionally detects half-open/intermediary connections promptly so

            # the recovery barrier can reconnect before stale books accumulate.

            async with websockets.connect(

                url, open_timeout=15, close_timeout=5,

                ping_interval=ping_interval_seconds,

                ping_timeout=ping_timeout_seconds,

            ) as ws:

                batches = [params[i:i + subscription_batch_size] for i in range(0, len(params), subscription_batch_size)]

                for request_id, batch in enumerate(batches, start=1):

                    await ws.send(json.dumps({"method": "SUBSCRIBE", "params": batch, "id": request_id}))

                    if request_id < len(batches):

                        await asyncio.sleep(subscription_interval)

                pending_acks = set(range(1, len(batches) + 1))

                ack_deadline = time.monotonic() + 15

                while pending_acks:

                    remaining = ack_deadline - time.monotonic()

                    if remaining <= 0:

                        raise TimeoutError(f"missing subscription acknowledgements: {sorted(pending_acks)}")

                    ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=remaining))

                    ack_id = ack.get("id")

                    if ack_id in pending_acks:

                        if ack.get("result", object()) is not None:

                            raise RuntimeError(f"subscription rejected: {ack}")

                        pending_acks.remove(ack_id)

                    else:

                        process_stream_payload(ack, books, depths, stats, connection_context)

                stats["connections"] += 1

                if connection_context is not None:

                    connection_context["connection_generation"] = int(

                        connection_context.get("connection_generation", 0)

                    ) + 1

                    connection_context["state"] = "READY"

                    connection_context["connected_at_utc"] = utc_now_iso()

                    connection_context["connected_at_monotonic_ns"] = time.perf_counter_ns()

                logger.info("WS connected and subscribed in %d batches", len(batches))

                control_request_id = len(batches) + 1

                # Binance counts subscribe/unsubscribe frames (and protocol

                # ping/pong traffic) against the inbound control-message limit.

                # Pace every targeted recovery frame rather than only pacing

                # between batches, so coalesced candidate requests cannot create

                # a short burst that closes the shared market-data connection.

                control_message_interval = max(subscription_interval, 0.35)

                while not stop.is_set():

                    if depth_recovery_event is not None and depth_recovery_event.is_set():

                        depth_recovery_event.clear()

                        raise DepthRecoveryRequested("depth20 bulk stale trigger")

                    if (individual_depth_recovery_event is not None

                            and individual_depth_recovery_event.is_set()):

                        individual_depth_recovery_event.clear()

                        recovery_symbols = sorted(individual_depth_recovery_symbols or ())

                        if individual_depth_recovery_symbols is not None:

                            individual_depth_recovery_symbols.clear()

                        if recovery_symbols:

                            if individual_depth_recovery_inflight is not None:

                                individual_depth_recovery_inflight.update(recovery_symbols)

                            # A recovered book becomes healthy only after a new

                            # valid update arrives following the resubscription.

                            for symbol in recovery_symbols:

                                depths.pop(symbol, None)

                            depth_params = [

                                f"{symbol.lower()}@depth{depth_levels}@100ms"

                                for symbol in recovery_symbols

                            ]

                            for offset in range(0, len(depth_params), subscription_batch_size):

                                batch = depth_params[offset:offset + subscription_batch_size]

                                await ws.send(json.dumps({

                                    "method": "UNSUBSCRIBE", "params": batch,

                                    "id": control_request_id,

                                }))

                                control_request_id += 1

                                await asyncio.sleep(control_message_interval)

                                await ws.send(json.dumps({

                                    "method": "SUBSCRIBE", "params": batch,

                                    "id": control_request_id,

                                }))

                                control_request_id += 1

                                await asyncio.sleep(control_message_interval)

                            stats["depth_individual_resubscriptions"] = int(

                                stats.get("depth_individual_resubscriptions", 0)

                            ) + len(recovery_symbols)

                            logger.warning(

                                "DEPTH20 individual recovery resubscribed=%d without reconnect",

                                len(recovery_symbols),

                            )

                    try:

                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)

                    except asyncio.TimeoutError:

                        continue

                    payload = json.loads(raw)

                    process_stream_payload(payload, books, depths, stats, connection_context)

        except DepthRecoveryRequested as exc:

            stats["reconnects"] += 1

            if connection_context is not None:

                connection_context["state"] = "CONNECTING"

                connection_context["last_disconnect_at_utc"] = utc_now_iso()

                connection_context["last_disconnect_reason"] = str(exc)

            logger.warning("WS depth recovery requested; resubscribing without blocking scanner")

            continue

        except asyncio.CancelledError:

            raise

        except Exception as exc:

            stats["reconnects"] += 1

            if connection_context is not None:

                connection_context["state"] = "DISCONNECTED"

                connection_context["last_disconnect_at_utc"] = utc_now_iso()

                connection_context["last_disconnect_reason"] = (

                    f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__

                )

            logger.warning("WS error: %s; reconnecting in %.1fs", exc, reconnect_delay)

            try:

                await asyncio.wait_for(stop.wait(), timeout=reconnect_delay)

            except asyncio.TimeoutError:

                pass





def format_legs(legs: tuple[LegResult, ...]) -> str:

    return " | ".join(

        f"{leg.symbol} {leg.side} in={leg.qty_in:.8f} out={leg.qty_out:.8f} "

        f"price={leg.price:.8f} required_base={leg.required_base_qty:.8f} "

        f"available_base={leg.available_base_qty:.8f}"

        for leg in legs

    )





async def run(

    config_path: Path,

    environment_override: str | None = None,

    duration_override: float | None = None,

    min_profit_override: float | None = None,

    trade_amount_override: float | None = None,

    market_data=None,

) -> int:

    config = load_config(config_path)

    if environment_override is not None:

        config["environment"] = environment_override

    if duration_override is not None:

        config["test_duration_seconds"] = duration_override

    if min_profit_override is not None:

        config["min_profit_percent"] = min_profit_override

    if trade_amount_override is not None:

        config["trade_amount"] = trade_amount_override

    configured_minimum_net = config.get("minimum_net_profit_usdt")

    config["_minimum_net_profit_auto"] = (

        configured_minimum_net is None

        or str(configured_minimum_net).strip().upper() == "AUTO"

    )

    config["minimum_net_profit_usdt"] = resolve_automatic_minimum_net_profit(config)

    validate_config(config, market_data)

    external_data = market_data is not None

    from rest_depth_call_monitor import RestDepthCallMonitor, write_monitor_state

    from rest_depth_fallback_dev import progressive_depth_confirmation

    environment = config["environment"]

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]

    logger = configure_logger(config_path, config, run_id, environment)

    opportunity_logger = configure_opportunity_logger(

        config_path, config, run_id, environment

    )

    near_logger = configure_near_opportunity_logger(config_path, config, run_id, environment)

    audit_logger = configure_audit_logger(config_path, config, run_id, environment)

    execution_transport = None

    if config.get("execution_transport_mode", "file") == "websocket":

        from execution_transport import ExecutionClientPool, PersistentExecutionClient

        urls = config.get("execution_agent_ws_urls") or [config["execution_agent_ws_url"]]

        execution_transport = ExecutionClientPool([

            PersistentExecutionClient(

                str(url), environment, run_id,

                heartbeat_interval_seconds=float(config.get("execution_heartbeat_interval_seconds", 10)),

                heartbeat_timeout_seconds=float(config.get("execution_heartbeat_timeout_seconds", 30)),

                ack_timeout_seconds=float(config.get("execution_ack_timeout_seconds", 0.25)),

                reconnect_delay_seconds=float(config.get("execution_reconnect_delay_seconds", 0.5)),

                message_ttl_ms=int(config.get("execution_message_ttl_ms", 1000)),

                logger=logger,

            ) for url in urls

        ], config_path.parent / config.get(

            "execution_route_state_file", "state/execution_agent_routes.jsonl"

        ),

            rest_weight_limit_per_minute=int(

                config["execution_rest_ip_weight_per_minute"]

            ),

            rest_weight_per_opportunity=int(

                config["execution_rest_weight_per_opportunity"]

            ),

            rest_weight_window_seconds=float(

                config["execution_rest_weight_window_seconds"]

            ),

        )

        await execution_transport.start()

        if await execution_transport.wait_ready(

            float(config.get("execution_startup_ready_timeout_seconds", 5))

        ):

            probe = await execution_transport.probe(

                float(config.get("execution_test_timeout_seconds", 1))

            )

            logger.info(

                "EXECUTION AGENT HANDSHAKE status=%s agent=%s receive_ms=%s ack_ms=%s",

                probe.get("status"), probe.get("agent_id"),

                probe.get("received_at_ms"), probe.get("ack_at_ms"),

            )

        else:

            logger.error("EXECUTION AGENT UNAVAILABLE at startup url=%s; scanner remains fail-closed",

                         ",".join(str(url) for url in urls))

    endpoints = {} if external_data else ENVIRONMENTS[environment]

    whitelist = [x.upper() for x in config["symbols"]]

    base_currency = config["base_currency"].upper()

    fallback_enabled = bool(config.get("advanced_rest_depth_fallback_enabled", False))

    scanner_rest_rescue_mode = str(

        config.get("scanner_rest_rescue_mode", "scanner_rest")

    )

    executor_direct_rest_rescue = scanner_rest_rescue_mode == "executor_direct"

    recheck_any_ws_failure = bool(config.get("rest_recheck_any_websocket_failure", False))

    rest_execution_confirmation_required = bool(

        config.get("rest_execution_confirmation_required", False)

    )

    logger.info(

        "START environment=%s duration=%.1fs base=%s trade_amount=%.8f min_profit=%.4f%% fee_per_leg=%.4f%% slippage_budget=%.6f%% qty_buffer=%.2f%% REST_DEPTH_FALLBACK=%s REST_ORDERS=disabled",

        environment, config["test_duration_seconds"], base_currency, config["trade_amount"],

        config["min_profit_percent"], config["fee_percent"],

        min(float(config["min_profit_percent"]) * float(config.get("slippage_budget_fraction_of_target", 0.65)),

            float(config.get("slippage_budget_cap_percent", 0.60))),

        config.get("quantity_safety_buffer_percent", 5.0), "enabled" if fallback_enabled else "disabled",

    )



    markets = await market_data.discover_markets() if external_data else await fetch_spot_markets_ws(endpoints["api_ws"])

    if external_data and config.get("discover_all_spot_assets"):

        whitelist = sorted({m.base for m in markets} | {m.quote for m in markets})

    allowed = set(whitelist) | {base_currency}

    filtered = [m for m in markets if m.base in allowed and m.quote in allowed]

    explicit_triangles = config.get("triangle_allowlist")

    if explicit_triangles is not None:

        triangles, rejected_configured = resolve_triangle_allowlist(

            explicit_triangles, markets, base_currency

        )

        logger.info(

            "SHARD configured_triangles=%d resolved=%d rejected_or_unavailable=%d",

            len(explicit_triangles), len(triangles), rejected_configured,

        )

    else:

        triangles = generate_triangles(base_currency, whitelist, filtered)

    required_symbols = sorted({m.symbol for triangle in triangles for m in triangle})

    logger.info(

        "VALIDATION exchange_markets=%d filtered_pairs=%d valid_triangles=%d required_streams=%d",

        len(markets), len(filtered), len(triangles), len(required_symbols),

    )

    if audit_logger:

        audit_logger.info(

            "AUDIT UNIVERSE exchange_markets=%d filtered_pairs=%d pairs=%s",

            len(markets), len(filtered), ",".join(sorted(m.symbol for m in filtered)),

        )

        audit_logger.info(

            "AUDIT TRIANGLE_BUILD base=%s valid_triangles=%d required_pairs=%d",

            base_currency, len(triangles), len(required_symbols),

        )

        for index, triangle in enumerate(triangles, start=1):

            audit_logger.info(

                "AUDIT TRIANGLE_DEF index=%d path=%s",

                index, ">".join(m.symbol for m in triangle),

            )

    if not triangles:

        logger.error("No valid triangles for the configured environment and asset whitelist")

        return 2

    if not external_data and len(required_symbols) * 2 > 1024:

        logger.error("Required streams=%d exceeds Binance's 1024 streams/connection limit", len(required_symbols) * 2)

        return 2



    books: dict[str, BookTicker] = {}

    depths: dict[str, DepthBook] = {}

    stats = {"connections": 0, "reconnects": 0, "messages": 0, "depth_messages": 0, "invalid_messages": 0, "evaluations": 0,

             "price_opportunities": 0, "qty_rejections": 0, "price_qty_opportunities": 0,

             "book_refreshes": 0, "depth20_fallbacks": 0,

             "handoff_freshness_rejections": 0, "gate1_source_rejections": 0}

    candidate_stream_count = len(required_symbols)

    refreshed = 0 if external_data else await refresh_book_tickers_ws(endpoints["api_ws"], required_symbols, books)

    stats["book_refreshes"] += 1

    if external_data:

        logger.info("BOOK BOOTSTRAP waiting for subscribed snapshots; retained pairs=%d", len(required_symbols))

    else:

        logger.info("BOOK REFRESH initialized=%d/%d through public WebSocket API", refreshed, len(required_symbols))

    candidate_triangle_count = len(triangles)

    triangles = [

        triangle for triangle in triangles

        if external_data or all(market.symbol in books for market in triangle)

    ]

    required_symbols = sorted({m.symbol for triangle in triangles for m in triangle})

    logger.info(

        ("BOOK CATALOG retained_triangles=%d/%d subscribed_pairs=%d awaiting_books=%d" if external_data else

         "BOOK VALIDATION executable_triangles=%d/%d executable_streams=%d zero_or_unpriced_pairs_excluded=%d"),

        len(triangles), candidate_triangle_count, len(required_symbols), candidate_stream_count - refreshed,

    )

    if not triangles:

        logger.error("No triangles have valid non-zero bid/ask books")

        return 2

    catalog_path = config_path.parent / config.get("triangle_catalog_file", "state/triangle_catalog.json")

    catalog = build_triangle_catalog(triangles, config, environment, run_id)

    if external_data:

        catalog.update(exchange=config["exchange"], market_count=len(markets), required_pair_count=len(required_symbols))

        catalog["software_version"] = market_data.software_version

        catalog["strategy"]["depth20_fallback"] = market_data.depth_description

        catalog["strategy"]["fee_assumption"] = config.get("fee_assumption")

    write_scanner_state(catalog_path, catalog)

    stop = asyncio.Event()

    connection_context: dict[str, Any] = {

        "state": "STARTING", "connection_generation": 0,

        "connected_at_utc": None, "connected_at_monotonic_ns": None,

        "last_disconnect_at_utc": None, "last_disconnect_reason": None,

        "last_reconnect_started_at_utc": None,

    }

    from bybit_book_maintenance import BookMaintenance

    maintenance = BookMaintenance(required_symbols, config, books, depths, logger)

    depth_recovery_event = asyncio.Event()

    individual_depth_recovery_event = asyncio.Event()

    individual_depth_recovery_symbols: set[str] = set()

    individual_depth_recovery_inflight: set[str] = set()

    receiver = asyncio.create_task(market_data.stream_snapshots(

        required_symbols, books, depths, stop, stats, logger,

        float(config.get("reconnect_delay_seconds", 3)), connection_context, maintenance,

    ) if external_data else stream_book_tickers(

        endpoints["stream_ws"], required_symbols, books, depths, stop, stats, logger,

        float(config.get("reconnect_delay_seconds", 3)),

        int(config.get("websocket_depth_levels", 20)),

        int(config.get("subscription_batch_size", 100)),

        float(config.get("subscription_message_interval_seconds", 0.30)),

        connection_context,

        float(config.get("websocket_ping_interval_seconds", 20.0)),

        float(config.get("websocket_ping_timeout_seconds", 20.0)),

        depth_recovery_event,

        individual_depth_recovery_event,

        individual_depth_recovery_symbols,

        individual_depth_recovery_inflight,

    ))

    started = time.monotonic()

    deadline = started + float(config["test_duration_seconds"])

    next_status = started + float(config["status_log_interval_seconds"])

    eval_interval = float(config.get("evaluation_interval_seconds", 0.25))

    max_age = float(config.get("max_data_age_seconds", 5))

    stale_refresh_ratio = float(config.get("stale_book_ratio_for_refresh", 0.4))

    preventive_interval = float(config.get(

        "websocket_preventive_maintenance_interval_seconds", 3600

    ))

    preventive_ratio = float(config.get(

        "websocket_preventive_stale_ratio_for_full_recovery", 0.10

    ))

    next_stale_check = started + max_age

    next_preventive_check = started + preventive_interval

    book_refresh_task: asyncio.Task[int] | None = None

    book_refresh_started_monotonic: float | None = None

    book_refresh_retry_state: dict[str, Any] = {

        "retry_initial_seconds": float(config.get(

            "book_refresh_retry_initial_seconds", 5.0

        )),

        "retry_max_seconds": float(config.get(

            "book_refresh_retry_max_seconds", 300.0

        )),

        "warning_cooldown_seconds": float(config.get(

            "book_refresh_warning_cooldown_seconds", 300.0

        )),

        "consecutive_failures": 0,

        "next_allowed_monotonic": 0.0,

        "last_warning_monotonic": 0.0,

        "suppressed_attempts": 0,

        "last_error": None,

    }

    depth_recovery_started_monotonic: float | None = None

    depth_recovery_target_generation: int | None = None

    individual_depth_recovery_started_monotonic: float | None = None

    individual_depth_recovery_requested_wall: float | None = None

    individual_depth_recovery_pending: set[str] = set()

    refresh_state: dict[str, Any] = {

        "state": "IDLE", "source": None,

        "last_bulk_refresh_at_utc": None,

        "last_bulk_refresh_duration_ms": None,

        "last_bulk_refresh_result": None,

        "depth20_recovery_mode": "NONE",

        "depth20_recovery_state": "IDLE",

        "depth20_recovery_pending": 0,

        "last_depth20_recovery_at_utc": None,

        "last_depth20_recovery_duration_ms": None,

        "last_depth20_recovery_result": None,

        "preventive_interval_seconds": preventive_interval,

        "preventive_trigger_percent": preventive_ratio * 100.0,

        "last_preventive_check_at_utc": None,

        "last_preventive_book_ticker_stale_percent": None,

        "last_preventive_depth20_stale_percent": None,

        "last_preventive_actions": "N/A",

    }

    gate1_max_age_ms = int(config.get(

        "gate1_max_book_age_ms", config.get("handoff_max_book_age_ms", max_age * 1000)

    ))

    gate1_max_skew_ms = int(config.get(

        "gate1_max_book_skew_ms", config.get("handoff_max_book_skew_ms", 1000)

    ))

    candidate_book_refresh_tasks: dict[tuple[str, str, str], asyncio.Task[int]] = {}

    seen_opportunities: set[tuple[str, ...]] = set()

    best_near: dict[str, Any] | None = None

    evaluated_triangles: set[tuple[str, str, str]] = set()

    current_sweep_covered: set[tuple[str, str, str]] = set()

    recent_checks: list[dict[str, Any]] = []

    recent_check_limit = int(config.get("scanner_recent_evaluations_limit", 500))

    state_path = config_path.parent / config.get("scanner_state_file", "state/scanner_state.json")

    transaction_audit_path = config_path.parent / config.get(

        "transaction_audit_file", "logs/opportunity_transaction_audit.jsonl"

    )

    state_interval = float(config.get("scanner_state_interval_seconds", 5.0))

    next_state_write = started

    last_complete_sweep_utc: str | None = None

    fallback_last_attempt: dict[tuple[str, str, str], float] = {}

    fallback_cooldown = float(config.get("rest_depth_fallback_triangle_cooldown_seconds", 60.0))

    rest_priority_enabled = bool(config.get("rest_depth_priority_scheduler_enabled", True))

    rest_recently_tried_seconds = float(config.get(

        "rest_depth_priority_recently_tried_seconds", fallback_cooldown

    ))

    fallback_global_cooldown = float(config.get("rest_depth_fallback_global_cooldown_seconds", 30.0))

    fallback_global_last_attempt = 0.0

    fallback_global_started_utc: str | None = None

    fallback_global_ends_utc: str | None = None

    fallback_global_deferred_count = 0

    fallback_recent_checks: list[dict[str, Any]] = []

    handoff_rejection_last_log: dict[tuple[str, str, str], float] = {}

    handoff_rejection_log_cooldown = float(

        config.get("handoff_rejection_log_cooldown_seconds", 60.0)

    )

    fallback_state_path = config_path.parent / config.get(

        "rest_depth_fallback_state_file", "state/rest_depth_fallback_state.json"

    )

    monitor_class = market_data.PublicRequestMonitor if external_data else RestDepthCallMonitor

    fallback_monitor = monitor_class(

        header_utilization_limit_percent=float(config.get("rest_depth_fallback_ip_headroom_percent", 70)),

        local_weight_limit=int(config.get("rest_depth_fallback_local_weight_per_minute", 480)),

        max_concurrent_requests=int(config.get("rest_depth_fallback_max_concurrent_requests", 1)),

    )

    write_monitor_state(fallback_state_path, fallback_monitor,

                        feature_enabled=fallback_enabled, recent_checks=fallback_recent_checks,

                        global_cooldown={

                            "duration_seconds": fallback_global_cooldown,

                            "started_at_utc": fallback_global_started_utc,

                            "ends_at_utc": fallback_global_ends_utc,

                            "deferred_count": fallback_global_deferred_count,

                        })

    total_slippage_budget = min(

        abs(float(config["min_profit_percent"])) * float(config.get("slippage_budget_fraction_of_target", 0.65)),

        float(config.get("slippage_budget_cap_percent", 0.60)),

    )

    qty_buffer = float(config.get("quantity_safety_buffer_percent", 5.0))

    expected_triangle_keys = {

        tuple(m.symbol for m in triangle) for triangle in triangles

        if resolve_triangle_trade_amount(triangle, config)["eligible"]

    }

    expected_triangles_per_sweep = len(expected_triangle_keys)

    try:

        while time.monotonic() < deadline:

            await asyncio.sleep(eval_interval)

            now_wall = time.time()

            if external_data:

                maintenance.poll(time.monotonic(), now_wall)

                refresh_state = maintenance.state

            if book_refresh_task is not None and book_refresh_task.done():

                try:

                    refreshed = book_refresh_task.result()

                    logger.info("BOOK REFRESH completed=%d/%d", refreshed, len(required_symbols))

                except Exception as exc:

                    logger.warning("BOOK REFRESH task failed; stream remains authoritative: %s", exc)

                book_refresh_task = None

            if not external_data and time.monotonic() >= next_stale_check:

                refresh_generation = (

                    connection_context.get("connection_generation")

                    if connection_context.get("state") == "READY" else None

                )

                previous_refresh_task = book_refresh_task

                book_refresh_task, _ = schedule_stale_book_refresh(

                    endpoints["api_ws"], required_symbols, books, logger,

                    now_wall, max_age, stale_refresh_ratio, refresh_generation,

                    book_refresh_task,

                )

                if book_refresh_task is not None and book_refresh_task is not previous_refresh_task:

                    stats["book_refreshes"] += 1

                next_stale_check = time.monotonic() + max_age

            evaluated_this_sweep = 0

            evaluated_keys_this_iteration: set[tuple[str, str, str]] = set()

            rest_priority_candidates: list[tuple[tuple[str, str, str], float]] = []

            priority_now = time.monotonic()

            if fallback_enabled and rest_priority_enabled and not executor_direct_rest_rescue:

                for priority_triangle in configured_triangle_sweep(triangles):

                    priority_wall = time.time()

                    source_ready, _, _ = gate1_source_readiness(

                        priority_triangle, books, connection_context, priority_wall,

                        gate1_max_age_ms, gate1_max_skew_ms,

                    )

                    if not source_ready or any(

                        market.symbol not in depths

                        or priority_wall - depths[market.symbol].received_at > max_age

                        for market in priority_triangle

                    ):

                        continue

                    priority_trade = resolve_triangle_trade_amount(priority_triangle, config)

                    if not priority_trade["eligible"]:

                        continue

                    priority_amount = float(priority_trade["resolved_amount_usdt"])

                    priority_top = evaluate_triangle(

                        priority_triangle, books, base_currency, priority_amount,

                        float(config["min_profit_percent"]), float(config["fee_percent"]),

                    )

                    if not should_enter_rest_candidate_pipeline(priority_top.profitable):

                        continue

                    priority_passed, _, priority_legs = evaluate_depth_triangle(

                        priority_triangle, depths, base_currency, priority_amount,

                        float(config["min_profit_percent"]), float(config["fee_percent"]),

                        total_slippage_budget, qty_buffer,

                    )

                    priority_failure = (

                        "WS_PASS_REST_EXECUTION_CONFIRMATION_REQUIRED" if priority_passed else

                        next(

                            (depth_leg_result(leg) for leg in priority_legs

                             if depth_leg_result(leg) != "PASS"),

                            "REJECT_PROFIT",

                        )

                    )

                    if (rest_execution_confirmation_required

                            or should_attempt_rest_verification(

                                priority_failure, recheck_any_ws_failure

                            )):

                        rest_priority_candidates.append((

                            tuple(m.symbol for m in priority_triangle),

                            priority_top.profit_percent,

                        ))

            prioritized_rest_triangles = select_prioritized_rest_candidates(

                rest_priority_candidates, fallback_last_attempt,

                now=priority_now, recently_tried_seconds=rest_recently_tried_seconds,

                maximum=int(config.get("rest_depth_fallback_max_candidates_per_sweep", 1)),

            )

            prioritized_rest_triangle = (

                prioritized_rest_triangles[0] if prioritized_rest_triangles else None

            )

            unique_priority_candidates: dict[tuple[str, str, str], float] = {}

            for candidate_key, candidate_profit in rest_priority_candidates:

                unique_priority_candidates[candidate_key] = max(

                    float(candidate_profit),

                    unique_priority_candidates.get(candidate_key, float("-inf")),

                )

            eligible_priority_candidates = rank_prioritized_rest_candidates(

                rest_priority_candidates, fallback_last_attempt,

                now=priority_now, recently_tried_seconds=rest_recently_tried_seconds,

            )

            rest_priority_rank = {

                candidate_key: index

                for index, (_, candidate_key) in enumerate(eligible_priority_candidates, 1)

            }

            prioritized_rest_profit = (

                unique_priority_candidates.get(prioritized_rest_triangle)

                if prioritized_rest_triangle else None

            )

            selected_rest_triangles = [

                ">".join(candidate_key) for candidate_key in prioritized_rest_triangles

            ]

            rest_selection_limit = int(

                config.get("rest_depth_fallback_max_candidates_per_sweep", 1)

            )

            eligible_rest_candidate_count = len(eligible_priority_candidates)

            loop_best = None

            for triangle in prioritized_triangle_sweep(

                triangles, (key for _, key in eligible_priority_candidates)

            ):

                evaluation_wall = time.time()

                source_ready, source_reason, gate1_ages_ms = gate1_source_readiness(

                    triangle, books, connection_context, evaluation_wall,

                    gate1_max_age_ms, gate1_max_skew_ms,

                )

                if not source_ready:

                    stats["gate1_source_rejections"] += 1

                    continue

                trade_resolution = resolve_triangle_trade_amount(triangle, config)

                if not trade_resolution["eligible"]:

                    continue

                triangle_config = {**config, "trade_amount": trade_resolution["resolved_amount_usdt"]}

                trade_amount = float(triangle_config["trade_amount"])

                minimum_profit_amount = resolve_automatic_minimum_net_profit(

                    config, trade_amount

                )

                evaluation_started_ns = time.perf_counter_ns()

                evaluation_started_utc = datetime.now(timezone.utc).isoformat(

                    timespec="milliseconds"

                ).replace("+00:00", "Z")

                result = evaluate_triangle(

                    triangle, books, base_currency, trade_amount,

                    float(config["min_profit_percent"]), float(config["fee_percent"]),

                )

                book_ticker_completed_ns = time.perf_counter_ns()

                book_ticker_completed_utc = datetime.now(timezone.utc).isoformat(

                    timespec="milliseconds"

                ).replace("+00:00", "Z")

                loop_best = select_loop_best(

                    loop_best, tuple(m.symbol for m in triangle), result,

                    trade_amount, base_currency,

                )

                stats["evaluations"] += 1

                evaluated_this_sweep += 1

                triangle_symbols = tuple(m.symbol for m in triangle)

                evaluated_keys_this_iteration.add(triangle_symbols)

                evaluated_triangles.add(triangle_symbols)

                candidate_created_ns = book_ticker_completed_ns

                candidate_created_wall = time.time()

                gate1_result = result

                gate1_candidate_wall = candidate_created_wall

                gate1_candidate_created_ns = candidate_created_ns

                check_row = {

                    "evaluation_id": uuid.uuid4().hex,

                    "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),

                    "symbols": triangle_symbols, "triangle": ">".join(triangle_symbols),

                    "trade_amount": trade_amount, "base_currency": base_currency,

                    "projected_profit_percent": result.profit_percent,

                    "top_projected_profit_percent": result.profit_percent,

                    "ws_projected_profit_percent": None, "rest_projected_profit_percent": None,

                    "qty_depth_status": "NOT_REQUIRED_TOP_BELOW_TARGET" if not result.profitable else "DEPTH_PENDING",

                    "websocket_result": "REJECT · TOP_PRICE_TARGET_NOT_MET" if not result.profitable else "PENDING_DEPTH",

                    "rest_result": "NOT_CALLED", "result": "BELOW_TARGET" if not result.profitable else "TOP_PRICE_PASS",

                    "gate1_source_reason": source_reason, "gate1_book_ages_ms": gate1_ages_ms,

                }

                record_recent_check(recent_checks, check_row, recent_check_limit)

                if result.profit_percent > (best_near["profit_percent"] if best_near else -100.0) and all(

                    m.symbol in depths

                    and depths[m.symbol].bids and depths[m.symbol].asks

                    and candidate_created_wall - depths[m.symbol].received_at <= max_age

                    for m in triangle

                ):

                    _, near_profit, near_legs = evaluate_depth_triangle(

                        triangle, depths, base_currency, trade_amount,

                        float(config["min_profit_percent"]), float(config["fee_percent"]),

                        total_slippage_budget, qty_buffer,

                    )

                    updated = consider_near_opportunity(

                        best_near, triangle, near_profit, trade_amount,

                        float(config["min_profit_percent"]), near_legs,

                    )

                    if updated is not best_near:

                        best_near = updated

                        near_logger.info(

                            "NEW RUN BEST BELOW TARGET final_result=BELOW_TARGET profit=%.6f%% profit_amount=%.8f %s final=%.8f target=%.6f%% triangle=%s %s",

                            best_near["profit_percent"], best_near["profit_amount"], base_currency,

                            best_near["final_amount"], config["min_profit_percent"],

                            ">".join(best_near["symbols"]), format_depth_legs(best_near["legs"]),

                        )

                if should_enter_rest_candidate_pipeline(result.profitable):

                    opportunity_id = check_row["evaluation_id"]

                    check_row["opportunity_id"] = opportunity_id

                    check_row["rest_priority_rank"] = rest_priority_rank.get(triangle_symbols)

                    check_row["rest_eligible_candidate_count"] = eligible_rest_candidate_count

                    check_row["rest_selection_limit"] = rest_selection_limit

                    check_row["rest_selected_triangles"] = selected_rest_triangles

                    check_row["rest_selected_triangle"] = (

                        ">".join(prioritized_rest_triangle)

                        if prioritized_rest_triangle else None

                    )

                    check_row["rest_selected_profit_percent"] = prioritized_rest_profit

                    if result.profitable:

                        stats["price_opportunities"] += 1

                    triangle_key = tuple(m.symbol for m in triangle)

                    existing_book_refresh = candidate_book_refresh_tasks.get(triangle_key)

                    if existing_book_refresh is not None and existing_book_refresh.done():

                        candidate_book_refresh_tasks.pop(triangle_key, None)

                        existing_book_refresh = None

                    indicative_refresh_symbols = gate1_refresh_symbols(

                        triangle, books, connection_context, candidate_created_wall,

                        gate1_max_age_ms, gate1_max_skew_ms,

                    )

                    if not external_data and indicative_refresh_symbols and existing_book_refresh is None:

                        candidate_book_refresh_tasks[triangle_key] = asyncio.create_task(

                            refresh_book_tickers_safely(

                                endpoints["api_ws"], indicative_refresh_symbols, books, logger,

                                connection_context.get("connection_generation"),

                            )

                        )

                        logger.info(

                            "GATE1 INDICATIVE REFRESH queued triangle=%s symbols=%s reason=%s",

                            ">".join(triangle_symbols), ",".join(indicative_refresh_symbols),

                            source_reason,

                        )

                    ws_depth_started_ns = time.perf_counter_ns()

                    ws_depth_started_utc = datetime.now(timezone.utc).isoformat(

                        timespec="milliseconds"

                    ).replace("+00:00", "Z")

                    gate2_ready, gate2_source_reason, depth_book_ages_ms = gate2_source_readiness(

                        triangle, depths, connection_context, candidate_created_wall,

                        int(config.get("gate2_depth_max_age_ms", 1000)),

                        int(config.get("gate2_depth_max_skew_ms", 500)),

                    )

                    if not gate2_ready:

                        check_row.update(qty_depth_status="INCONCLUSIVE", websocket_result=f"INCONCLUSIVE · {gate2_source_reason}")

                        logger.info("GATE2 SOURCE INCONCLUSIVE opportunity_id=%s triangle=%s reason=%s route=GATE3_REST_IMMEDIATE",

                                    opportunity_id, ">".join(triangle_symbols), gate2_source_reason)

                    if gate2_ready:

                        depth_top_result = evaluate_depth_top_triangle(

                            triangle, depths, base_currency, trade_amount,

                            float(config["fee_percent"]),

                        )

                        depth_passed, depth_profit, depth_legs = evaluate_depth_triangle(

                            triangle, depths, base_currency, trade_amount,

                            float(config["min_profit_percent"]), float(config["fee_percent"]),

                            total_slippage_budget, qty_buffer,

                        )

                    else:

                        depth_top_result = result

                        depth_passed, depth_profit, depth_legs = False, -100.0, ()

                    ws_depth_completed_ns = time.perf_counter_ns()

                    ws_depth_completed_utc = datetime.now(timezone.utc).isoformat(

                        timespec="milliseconds"

                    ).replace("+00:00", "Z")

                    ws_depth_profit, ws_depth_legs = depth_profit, depth_legs

                    scanner_freshness_reference_ms = int(config["handoff_max_book_age_ms"])

                    if gate2_ready:

                        (

                            frozen_ws_source_snapshots,

                            book_ticker_ages_ms,

                            frozen_depth_ages_ms,

                        ) = freeze_candidate_ws_source_snapshots(

                            triangle, books, depths, candidate_created_wall,

                            scanner_freshness_reference_ms,

                        )

                    else:

                        (

                            frozen_ws_source_snapshots,

                            book_ticker_ages_ms,

                            frozen_depth_ages_ms,

                        ) = freeze_candidate_ws_source_snapshots(

                            triangle, books, depths, candidate_created_wall,

                            scanner_freshness_reference_ms,

                        )

                    # Both calculations and lineage are captured without an

                    # intervening await; these ages must therefore agree.

                    depth_book_ages_ms = frozen_depth_ages_ms

                    (check_row["ws_projected_profit_percent"], check_row["websocket_result"]) = gate2_reporting_fields(

                        gate2_ready, gate2_source_reason, ws_depth_legs, ws_depth_profit,

                        trade_amount, float(config["min_profit_percent"]), minimum_profit_amount,

                    )

                    confirmation = None

                    # In executor-direct mode every Gate-1-qualified candidate

                    # goes to the persistent agent pool. WebSocket depth remains

                    # screening/audit evidence, but scanner REST is never part

                    # of the live transport path, whether WS depth passes or

                    # rejects. The execution-agent REST gate is authoritative.

                    gate2_mode, gate2_reason = classify_gate2_decision(

                        gate2_ready, gate2_source_reason, depth_legs, depth_profit,

                        trade_amount, float(config["min_profit_percent"]), minimum_profit_amount,

                    )

                    executor_direct_route = executor_direct_gate2_route(

                        executor_direct_rest_rescue, gate2_mode,

                    )

                    executor_direct_candidate = (

                        executor_direct_route == EXECUTOR_DIRECT_HANDOFF

                    )

                    executor_direct_terminal = (

                        executor_direct_route == EXECUTOR_DIRECT_TERMINAL

                    )

                    executor_pending_status = (

                        "EXECUTOR_FAST_PATH_PENDING"

                        if gate2_mode == WS_FAST_PATH else "EXECUTOR_REST_PENDING"

                    )

                    scanner_rest_allowed = False

                    direct_rest_status = (

                        "BYPASSED_TO_EXECUTION_AGENT" if executor_direct_candidate else gate2_reason

                    )

                    check_row["gate2_decision"] = gate2_mode

                    check_row["gate2_reason"] = gate2_reason

                    if not gate2_ready:

                        check_row["websocket_result"] = f"INCONCLUSIVE · {gate2_reason}"

                    rest_fallback_started_ns = None

                    rest_fallback_started_utc = None

                    rest_fallback_completed_ns = None

                    rest_fallback_completed_utc = None

                    if executor_direct_candidate:

                        check_row["qty_depth_status"] = gate2_mode

                        check_row["rest_result"] = direct_rest_status

                    elif executor_direct_terminal:

                        # Gate 2 ended terminally before any handoff. Scanner

                        # REST is disabled in executor-direct mode and must not

                        # leak into the legacy ranked rescue pipeline.

                        depth_passed = False

                        check_row["qty_depth_status"] = gate2_mode

                        check_row["rest_result"] = "NOT_APPLICABLE"

                    elif not depth_passed or rest_execution_confirmation_required:

                        ws_failure = (

                            "WS_PASS_REST_EXECUTION_CONFIRMATION_REQUIRED" if depth_passed else

                            next(

                                (depth_leg_result(leg) for leg in depth_legs

                                 if depth_leg_result(leg) != "PASS"),

                                "REJECT_PROFIT",

                            )

                        )

                        check_row["qty_depth_status"] = f"WS_{ws_failure}"

                        rest_rescue_eligible = (

                            rest_execution_confirmation_required

                            or should_attempt_rest_verification(

                                ws_failure, recheck_any_ws_failure

                            )

                        )

                        if fallback_enabled and rest_rescue_eligible:

                            previous_fallback = fallback_last_attempt.get(triangle_symbols, 0.0)

                            if time.monotonic() - previous_fallback < rest_recently_tried_seconds:

                                check_row["qty_depth_status"] = "DEPTH20_WAIT_RETRY"

                                retry_remaining = max(

                                    0.0,

                                    rest_recently_tried_seconds - (time.monotonic() - previous_fallback),

                                )

                                check_row["rest_cooldown_until_utc"] = datetime.fromtimestamp(

                                    time.time() + retry_remaining, timezone.utc

                                ).isoformat(timespec="milliseconds").replace("+00:00", "Z")

                            elif rest_priority_enabled and triangle_symbols not in prioritized_rest_triangles:

                                check_row["qty_depth_status"] = "REST_DEPTH_PRIORITY_WAIT"

                            elif time.monotonic() - fallback_global_last_attempt < fallback_global_cooldown:

                                check_row["qty_depth_status"] = "REST_DEPTH_GLOBAL_COOLDOWN"

                                check_row["rest_cooldown_until_utc"] = fallback_global_ends_utc

                                fallback_global_deferred_count += 1

                            else:

                                fallback_global_last_attempt = time.monotonic()

                                fallback_started_wall = time.time()

                                fallback_global_started_utc = datetime.fromtimestamp(

                                    fallback_started_wall, timezone.utc

                                ).isoformat(timespec="milliseconds").replace("+00:00", "Z")

                                fallback_global_ends_utc = datetime.fromtimestamp(

                                    fallback_started_wall + fallback_global_cooldown, timezone.utc

                                ).isoformat(timespec="milliseconds").replace("+00:00", "Z")

                                fallback_last_attempt[triangle_symbols] = fallback_global_last_attempt

                                rest_fallback_started_ns = time.perf_counter_ns()

                                rest_fallback_started_utc = datetime.now(timezone.utc).isoformat(

                                    timespec="milliseconds"

                                ).replace("+00:00", "Z")

                                try:

                                    stats["depth20_fallbacks"] += 1

                                    confirmation = await progressive_depth_confirmation(

                                        feature_enabled=True,

                                        top_price_profitable=result.profitable,

                                        triangle=triangle, ws_legs=depth_legs,

                                        base_currency=base_currency, trade_amount=trade_amount,

                                        min_profit_percent=float(config["min_profit_percent"]),

                                        fee_percent=float(config["fee_percent"]),

                                        slippage_budget_percent=total_slippage_budget,

                                        quantity_buffer_percent=qty_buffer,

                                        stages=tuple(int(x) for x in config["rest_depth_fallback_stages"]),

                                        monitor=fallback_monitor,

                                        fetcher=lambda symbol, limit: (market_data.fetch_depth_observed if external_data else fetch_public_depth_observed)(

                                            environment, symbol, limit,

                                            float(config["rest_depth_fallback_request_timeout_seconds"]),

                                        ),

                                        confirmation_required=True,

                                    )

                                    depth_passed = confirmation.passed

                                    depth_profit = confirmation.profit_percent

                                    depth_legs = confirmation.legs

                                    check_row["rest_projected_profit_percent"] = (

                                        confirmation.profit_percent

                                        if confirmation.resolved_depth is not None else None

                                    )

                                    check_row["rest_result"] = confirmation.status

                                    check_row["qty_depth_status"] = confirmation.status

                                    observed_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

                                    completion = triangle_execution_summary(depth_legs)

                                    failed_leg = (depth_legs[completion["failed_leg"] - 1]

                                                  if completion["failed_leg"] else None)

                                    fallback_recent_checks.append({

                                        "opportunity_id": opportunity_id,

                                        "timestamp_utc": observed_at,

                                        "triangle": ">".join(triangle_symbols),

                                        "trigger": ws_failure,

                                        "stage": confirmation.resolved_depth,

                                        "books_fetched": len(confirmation.calls),

                                        "weight": sum(call[2] for call in confirmation.calls),

                                        "leg_statuses": completion["leg_statuses"],

                                        "failed_leg": completion["failed_leg"],

                                        "failure_reason": completion["failure_reason"],

                                        "fulfilled_percent": completion["failed_leg_fulfilled_percent"],

                                        "best_price": failed_leg.reference_price if failed_leg else None,

                                        "worst_price": failed_leg.worst_price if failed_leg else None,

                                        "profit_percent": depth_profit if completion["complete"] else None,

                                        "status": confirmation.status,

                                    })

                                    del fallback_recent_checks[:-50]

                                    logger.info(

                                        "REST DEPTH FALLBACK triangle=%s status=%s resolved_depth=%s calls=%d weight=%d",

                                        ">".join(triangle_symbols), confirmation.status,

                                        confirmation.resolved_depth, len(confirmation.calls),

                                        sum(call[2] for call in confirmation.calls),

                                    )

                                except Exception as exc:

                                    check_row["qty_depth_status"] = "REST_DEPTH_ERROR"

                                    check_row["rest_result"] = "REST_ERROR"

                                    logger.warning("DEPTH20 fallback failed triangle=%s error=%s", ">".join(triangle_symbols), exc)

                                finally:

                                    rest_fallback_completed_ns = time.perf_counter_ns()

                                    rest_fallback_completed_utc = datetime.now(timezone.utc).isoformat(

                                        timespec="milliseconds"

                                    ).replace("+00:00", "Z")

                    else:

                        check_row["qty_depth_status"] = "WS_DEPTH_PASS" if depth_passed else "WS_DEPTH_REJECT"

                    if (rest_execution_confirmation_required and confirmation is None

                            and not executor_direct_candidate):

                        # WebSocket screening is evidence only.  Without a fresh REST

                        # confirmation there is no executable decision or handoff.

                        depth_passed = False

                        check_row["result"] = "REST_CONFIRMATION_PENDING"

                    check_row["projected_profit_percent"] = depth_profit

                    depth_passed, check_row["result"] = final_depth_decision(

                        depth_passed, depth_profit, trade_amount, minimum_profit_amount,

                    )

                    if executor_direct_candidate:

                        check_row["result"] = executor_pending_status

                    elif executor_direct_terminal:

                        check_row["result"] = gate2_mode

                    check_row["projected_net_profit"] = trade_amount * depth_profit / 100.0

                    check_row["minimum_net_profit"] = minimum_profit_amount

                    check_row["legs"] = depth_legs_state(depth_legs)

                    final_decision_ns = time.perf_counter_ns()

                    audit_timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

                    rest_attempt_records = [] if confirmation is None else [{

                        "depth": attempt["depth"],

                        "passed": attempt["passed"],

                        "profit_percent": attempt["profit_percent"],

                        "legs": auditable_depth_legs(

                            triangle, base_currency, attempt["legs"], float(config["fee_percent"]),

                        ),

                    } for attempt in confirmation.attempts]

                    decision_source = (

                        ("EXECUTION_AGENT_WS_FAST_PATH_PENDING"

                         if gate2_mode == WS_FAST_PATH

                         else "EXECUTION_AGENT_REST_PENDING")

                        if executor_direct_candidate else

                        f"REST_DEPTH{confirmation.resolved_depth}"

                        if confirmation is not None and confirmation.resolved_depth else

                        "WEBSOCKET_DEPTH20"

                    )

                    source_snapshots = list(frozen_ws_source_snapshots)

                    rest_timeline = rest_request_timeline_rows(

                        None if confirmation is None else confirmation.attempts

                    )

                    if confirmation is not None:

                        for attempt in confirmation.attempts:

                            depth_label = attempt.get("depth")

                            for leg_index, market in enumerate(triangle, 1):

                                rest_book = attempt.get("books", {}).get(market.symbol)

                                if rest_book is not None:

                                    source_snapshots.append(source_snapshot_row(

                                        source=f"REST_DEPTH{depth_label}",

                                        symbol=market.symbol, leg=leg_index,

                                        book=rest_book,

                                        candidate_wall_time=candidate_created_wall,

                                    ))

                    current_generation = connection_context.get("connection_generation")

                    ws_generations = {

                        row.get("connection_generation") for row in source_snapshots

                        if row.get("source", "").startswith("WS_")

                    }

                    ws_context_for_audit = {

                        key: value for key, value in connection_context.items()

                        if key != "connected_at_monotonic_ns"

                    }

                    ws_context_for_audit["milliseconds_since_connected"] = (

                        (time.perf_counter_ns() - connection_context["connected_at_monotonic_ns"]) / 1_000_000

                        if connection_context.get("connected_at_monotonic_ns") else None

                    )

                    ws_context_for_audit["candidate_during_recovery"] = (

                        connection_context.get("state") != "READY"

                        or any(m.symbol not in books or not book_generation_is_current(books[m.symbol], connection_context) for m in triangle)

                    )

                    candidate_to_final_ms = (

                        final_decision_ns - gate1_candidate_created_ns

                    ) / 1_000_000

                    scanner_stage_timing = {

                        "evaluation_started_at_utc": evaluation_started_utc,

                        "book_ticker_completed_at_utc": book_ticker_completed_utc,

                        "book_ticker_calculation_ms": (book_ticker_completed_ns - evaluation_started_ns) / 1_000_000,

                        "ws_depth_started_at_utc": ws_depth_started_utc,

                        "ws_depth_completed_at_utc": ws_depth_completed_utc,

                        "ws_depth_calculation_ms": (

                            ws_depth_completed_ns - ws_depth_started_ns

                        ) / 1_000_000,

                        "rest_fallback_started_at_utc": rest_fallback_started_utc,

                        "rest_fallback_completed_at_utc": rest_fallback_completed_utc,

                        "rest_fallback_total_ms": (

                            (rest_fallback_completed_ns - rest_fallback_started_ns) / 1_000_000

                            if (rest_fallback_started_ns is not None

                                and rest_fallback_completed_ns is not None)

                            else None

                        ),

                        "scanner_total_ms": (

                            final_decision_ns - evaluation_started_ns

                        ) / 1_000_000,

                    }

                    if depth_passed or executor_direct_candidate:

                        key = triangle_key + (

                            ("executor_fast_path_pending" if gate2_mode == WS_FAST_PATH

                             else "executor_rest_pending")

                            if executor_direct_candidate else "pass",

                        )

                        if key not in seen_opportunities or confirmation is not None:

                            details = format_depth_legs(depth_legs)

                            audit_record = build_triangle_audit_record(

                                opportunity_id=opportunity_id,

                                timestamp_utc=audit_timestamp, triangle=triangle,

                                base_currency=base_currency, trade_amount=trade_amount,

                                target_profit_percent=float(config["min_profit_percent"]),

                                minimum_net_profit=minimum_profit_amount,

                                fee_percent=float(config["fee_percent"]),

                                top_profit_percent=gate1_result.profit_percent,

                                ws_profit_percent=ws_depth_profit, ws_legs=ws_depth_legs,

                                final_profit_percent=depth_profit, final_legs=depth_legs,

                                final_source=decision_source,

                                decision=(

                                    executor_pending_status

                                    if executor_direct_candidate else "PASS"

                                ),

                                rest_attempts=rest_attempt_records,

                                recomputed_top_profit_percent=depth_top_result.profit_percent,

                                book_ticker_ages_ms=book_ticker_ages_ms,

                                websocket_book_ages_ms=depth_book_ages_ms,

                                top_legs=gate1_result.legs,

                                depth_top_legs=depth_top_result.legs,

                                rest_status=(

                                    "BYPASSED_TO_EXECUTION_AGENT"

                                    if executor_direct_candidate else

                                    confirmation.status if confirmation else "NOT_REQUIRED"

                                ),

                                scanner_run_id=run_id,

                                candidate_created_at_utc=check_row["timestamp_utc"],

                                candidate_to_final_decision_ms=candidate_to_final_ms,

                                source_snapshots=source_snapshots,

                                ws_connection_context=ws_context_for_audit,

                                rest_timeline=rest_timeline,

                                scanner_stage_timing=scanner_stage_timing,

                                rest_selection={

                                    "policy": (

                                        "EXECUTOR_DIRECT_ROUND_ROBIN"

                                        if executor_direct_candidate else

                                        "HIGHEST_BOOK_TICKER_PROFIT_ELIGIBLE_THIS_SWEEP"

                                    ),

                                    "candidate_rank": rest_priority_rank.get(triangle_symbols),

                                    "candidate_profit_percent": gate1_result.profit_percent,

                                    "selected": triangle_symbols in prioritized_rest_triangles,

                                    "selected_triangle": (

                                        ">".join(prioritized_rest_triangle)

                                        if prioritized_rest_triangle else None

                                    ),

                                    "selected_profit_percent": prioritized_rest_profit,

                                    "eligible_candidate_count": eligible_rest_candidate_count,

                                    "selection_limit": rest_selection_limit,

                                    "selected_triangles": selected_rest_triangles,

                                    "selected_ranks": list(range(1, len(selected_rest_triangles) + 1)),

                                    "recently_tried_seconds": rest_recently_tried_seconds,

                                    "global_cooldown_seconds": fallback_global_cooldown,

                                },

                            )

                            if executor_direct_candidate:

                                audit_record['gate2_decision'] = gate2_mode

                                audit_record['gate2_reason'] = gate2_reason

                                apply_gate2_audit_summary(audit_record, ws_depth_legs, gate2_mode, gate2_reason)

                                audit_record["scanner_qualification_basis"] = gate2_qualification_basis(gate2_mode, gate2_reason)

                            handoff_now_ms = int(time.time() * 1000)

                            rest_gate_books = (

                                confirmation.attempts[-1].get("books", {})

                                if confirmation is not None and confirmation.attempts else {}

                            )

                            scanner_handoff_blocking = bool(

                                config.get("scanner_handoff_freshness_blocking", True)

                            )

                            if gate2_mode == DEEP_REST_REQUIRED:

                                handoff_ok = True

                                handoff_reason = "GATE3_REST_RECHECK_REQUIRED"

                                handoff_ages = depth_book_ages_ms

                                handoff_warning = gate2_reason

                            else:

                                handoff_ok, handoff_reason, handoff_ages, handoff_warning = (

                                    scanner_handoff_decision(

                                        triangle,

                                        depths,

                                        handoff_now_ms,

                                        scanner_handoff_blocking,

                                        int(config.get("handoff_max_book_age_ms", 1000)),

                                        int(config.get("handoff_max_book_skew_ms", 250)),

                                        rest_gate_books,

                                    )

                                )

                            audit_record["handoff_book_source"] = decision_source

                            audit_record["handoff_screening_warning"] = handoff_warning

                            if not handoff_ok:

                                audit_record["handoff_status"] = "SKIPPED"

                                audit_record["handoff_reason"] = handoff_reason

                                audit_record["handoff_book_ages_ms"] = handoff_ages

                                seen_opportunities.add(key)

                                append_bounded_audit(

                                    transaction_audit_path, audit_record,

                                    int(config.get("transaction_audit_max_bytes", 10_000_000)),

                                )

                                stats["handoff_freshness_rejections"] += 1

                                check_row["result"] = handoff_reason

                                warning_now = time.monotonic()

                                if should_log_handoff_rejection(

                                    handoff_rejection_last_log, triangle_symbols, warning_now,

                                    handoff_rejection_log_cooldown,

                                ):

                                    logger.warning(

                                        "OPPORTUNITY HANDOFF SKIPPED reason=%s triangle=%s ages_ms=%s; "

                                        "repeat warnings throttled %.1fs; sweep continues",

                                        handoff_reason, ">".join(triangle_symbols), handoff_ages,

                                        handoff_rejection_log_cooldown,

                                    )

                                continue

                            audit_record["handoff_status"] = "PENDING"

                            audit_record["handoff_reason"] = handoff_reason

                            audit_record["handoff_book_ages_ms"] = handoff_ages

                            execution_books = rest_gate_books or depths

                            frozen_gate2_update_ids = gate2_lineage_update_ids(gate2_ready, triangle, depths)

                            frozen_gate2_sequences = ({market.symbol: depths[market.symbol].exchange_sequence for market in triangle}

                                                     if gate2_ready else {})

                            if gate2_mode == DEEP_REST_REQUIRED:

                                payload = build_price_signal_opportunity_payload(

                                    triangle, gate1_result, triangle_config, environment,

                                    {row['symbol']: row.get('received_at_ms', int(candidate_created_wall * 1000))

                                     for row in frozen_ws_source_snapshots if row.get('source') == 'WS_BOOK_TICKER'},

                                    opportunity_id=opportunity_id,

                                    execution_validation_mode=gate2_mode,

                                    gate2_update_ids=frozen_gate2_update_ids,

                                )

                            else:

                                payload = build_opportunity_payload(

                                    triangle, depth_legs, triangle_config, environment, depth_profit,

                                    {m.symbol: int(execution_books[m.symbol].received_at * 1000)

                                     for m in triangle},

                                    opportunity_id=opportunity_id,

                                )

                            payload["execution_validation_mode"] = gate2_mode

                            payload["gate2_update_ids"] = frozen_gate2_update_ids

                            payload["gate2_sequences"] = frozen_gate2_sequences

                            payload["execution_rest_weight_budget"] = 0 if gate2_mode == WS_FAST_PATH else int(config.get("execution_rest_weight_per_opportunity", 3))

                            payload["gate2_decision"] = gate2_mode

                            payload["gate2_reason"] = gate2_reason

                            payload["scanner_ws_depth_passed"] = gate2_mode == WS_FAST_PATH

                            payload["scanner_ws_depth_result"] = check_row["websocket_result"]

                            payload["scanner_ws_depth_profit_percent"] = check_row["ws_projected_profit_percent"]

                            payload["scanner_ws_depth_leg_results"] = [depth_leg_result(leg) for leg in ws_depth_legs]

                            payload["exchange"] = config.get("exchange", "binance")

                            if config.get('dev_canary_until'):

                                payload['test_only'] = True

                                payload['dev_canary_until'] = config['dev_canary_until']

                            payload["scanner_stage_timing"] = scanner_stage_timing

                            payload["gate1_passed_at_ms"] = int(gate1_candidate_wall * 1000)

                            payload["scanner_final_decision_at_ms"] = int(time.time() * 1000)

                            if execution_transport is not None:

                                try:

                                    submission = await execution_transport.submit(payload)

                                    audit_record["handoff_status"] = "ACKNOWLEDGED"

                                    audit_record["handoff_reason"] = "EXECUTOR_ACKNOWLEDGED"

                                    audit_record["executor_received_at_ms"] = submission.ack.get(

                                        "executor_received_at_ms"

                                    )

                                    audit_record["executor_ack_at_ms"] = submission.ack.get("ack_at_ms")

                                    audit_record["execution_agent_id"] = submission.ack.get("agent_id")

                                    audit_record["executor_ack_message_sequence"] = submission.ack.get(

                                        "message_sequence"

                                    )

                                    outbox_path = "persistent-websocket"

                                except Exception as exc:

                                    rejection_reason = execution_handoff_failure_reason(exc)

                                    audit_record["handoff_status"] = "SKIPPED"

                                    audit_record["handoff_reason"] = rejection_reason

                                    audit_record["handoff_skip_code"] = (

                                        'ALL_EXECUTORS_BUSY' if rejection_reason=='EXECUTOR_BUSY' else

                                        'REST_CAPACITY_UNAVAILABLE' if rejection_reason=='EXECUTOR_RATE_LIMITED' else rejection_reason)

                                    audit_record["executor_error"] = str(exc)

                                    seen_opportunities.add(key)

                                    append_bounded_audit(

                                        transaction_audit_path, audit_record,

                                        int(config.get("transaction_audit_max_bytes", 10_000_000)),

                                    )

                                    log_method = (

                                        logger.warning

                                        if rejection_reason in {

                                            "EXECUTOR_RATE_LIMITED", "EXECUTOR_BUSY",

                                        }

                                        else logger.error

                                    )

                                    log_method(

                                        f"OPPORTUNITY HANDOFF REJECTED skip_code={audit_record['handoff_skip_code']} id=%s reason=%s error=%s",

                                        payload["opportunity_id"], rejection_reason, exc,

                                    )

                                    continue

                            else:

                                outbox_path = write_opportunity_payload(config_path, config, payload)

                                audit_record["handoff_status"] = "SUBMITTED"

                            append_bounded_audit(

                                transaction_audit_path, audit_record,

                                int(config.get("transaction_audit_max_bytes", 10_000_000)),

                            )

                            if external_data and config.get("paper_bridge_enabled"):

                                if not rest_gate_books:

                                    raise ValueError('Paper handoff requires final REST books')

                                try:

                                    paper_result = await asyncio.to_thread(

                                        market_data.process_paper_handoff, payload, triangle_config,

                                        rest_gate_books, config_path.parent / 'paper_bridge', fallback_monitor)

                                except Exception as exc:

                                    paper_result = {'status':'PAPER_HANDOFF_ERROR', 'orders_submitted':0}

                                    logger.exception('Paper handoff failed without execution: %s', exc)

                                check_row['paper_result'] = paper_result['status']

                                logger.info('PAPER BRIDGE result=%s orders_submitted=0 opportunity=%s',

                                            paper_result['status'], opportunity_id)

                            stats["price_qty_opportunities"] += 1

                            plain = triangle_execution_summary(depth_legs)

                            summary_decision = (

                                executor_pending_status if executor_direct_candidate else "PASS"

                            )

                            projected_profit_text, projected_net_text = projected_profit_log_values(

                                depth_legs, depth_profit, trade_amount,

                            )

                            summary_failed_stage, summary_failure_reason = (

                                gate2_summary_failure_fields(depth_legs, gate2_mode, gate2_reason)

                            )

                            summary_text = (

                                "TRIANGLE SUMMARY opportunity_id=%s decision=%s triangle=%s "

                                "legs=L1:%s,L2:%s,L3:%s failed_stage=%s reason=%s "

                                "rest=%s final_profit=%s orders_submitted=0"

                            )

                            summary_args = (

                                opportunity_id, summary_decision, ">".join(triangle_symbols),

                                *plain["leg_statuses"],

                                summary_failed_stage, summary_failure_reason,

                                (

                                    "BYPASSED_TO_EXECUTION_AGENT"

                                    if executor_direct_candidate else

                                    confirmation.status if confirmation else "NOT_REQUIRED"

                                ),

                                projected_profit_text,

                            )

                            logger.info(summary_text, *summary_args)

                            opportunity_logger.info(summary_text, *summary_args)

                            logger.info("WS DEPTH OPPORTUNITY final_result=%s actual_depth_profit=%s net_profit=%s minimum_net=%.8f %s", summary_decision, projected_profit_text, projected_net_text, minimum_profit_amount, details)

                            logger.info("OPPORTUNITY HANDOFF id=%s transport=%s", payload["opportunity_id"], outbox_path)

                            opportunity_logger.info("WS DEPTH OPPORTUNITY final_result=%s actual_depth_profit=%s net_profit=%s minimum_net=%.8f %s", summary_decision, projected_profit_text, projected_net_text, minimum_profit_amount, details)

                            seen_opportunities.add(key)

                    else:

                        stats["qty_rejections"] += 1

                        key = triangle_key + ("reject",)

                        if key not in seen_opportunities or confirmation is not None:

                            details = format_depth_legs(depth_legs)

                            plain = triangle_execution_summary(depth_legs)

                            failed_stage = (

                                "GATE_2_SOURCE_INTEGRITY"

                                if executor_direct_terminal else

                                f"LEG{plain['failed_leg']}"

                                if plain["failed_leg"] else "FINAL_PROFIT_CHECK"

                            )

                            reason = (

                                gate2_reason if executor_direct_terminal else

                                plain["failure_reason"] or (

                                    "TARGET_PROFIT_NOT_MET"

                                    if depth_profit < float(config["min_profit_percent"])

                                    else check_row["result"]

                                )

                            )

                            final_profit_text = (f"{depth_profit:.6f}%"

                                                 if plain["complete"] else "N/A")

                            summary_text = (

                                "TRIANGLE SUMMARY opportunity_id=%s decision=REJECT triangle=%s "

                                "legs=L1:%s,L2:%s,L3:%s failed_stage=%s reason=%s "

                                "failed_leg_fulfilled=%s rest=%s final_profit=%s orders_submitted=0"

                            )

                            fulfilled_text = (

                                "N/A" if plain["failed_leg_fulfilled_percent"] is None

                                else f"{plain['failed_leg_fulfilled_percent']:.2f}%"

                            )

                            summary_args = (

                                opportunity_id, ">".join(triangle_symbols),

                                *plain["leg_statuses"], failed_stage, reason, fulfilled_text,

                                confirmation.status if confirmation else check_row["qty_depth_status"],

                                final_profit_text,

                            )

                            logger.info(summary_text, *summary_args)

                            opportunity_logger.info(summary_text, *summary_args)

                            audit_record = build_triangle_audit_record(

                                opportunity_id=opportunity_id,

                                timestamp_utc=audit_timestamp, triangle=triangle,

                                base_currency=base_currency, trade_amount=trade_amount,

                                target_profit_percent=float(config["min_profit_percent"]),

                                minimum_net_profit=minimum_profit_amount,

                                fee_percent=float(config["fee_percent"]),

                                top_profit_percent=result.profit_percent,

                                ws_profit_percent=ws_depth_profit, ws_legs=ws_depth_legs,

                                final_profit_percent=depth_profit, final_legs=depth_legs,

                                final_source=decision_source, decision=check_row["result"],

                                rest_attempts=rest_attempt_records,

                                recomputed_top_profit_percent=depth_top_result.profit_percent,

                                book_ticker_ages_ms=book_ticker_ages_ms,

                                websocket_book_ages_ms=depth_book_ages_ms,

                                top_legs=result.legs,

                                depth_top_legs=depth_top_result.legs,

                                rest_status=(

                                    "NOT_APPLICABLE" if executor_direct_terminal else

                                    confirmation.status if confirmation else

                                    check_row["qty_depth_status"]

                                ),

                                scanner_run_id=run_id,

                                candidate_created_at_utc=check_row["timestamp_utc"],

                                candidate_to_final_decision_ms=candidate_to_final_ms,

                                source_snapshots=source_snapshots,

                                ws_connection_context=ws_context_for_audit,

                                rest_timeline=rest_timeline,

                                scanner_stage_timing=scanner_stage_timing,

                                rest_selection={

                                    "policy": (

                                        "EXECUTOR_DIRECT_TERMINAL_SOURCE_INTEGRITY"

                                        if executor_direct_terminal else

                                        "HIGHEST_BOOK_TICKER_PROFIT_ELIGIBLE_THIS_SWEEP"

                                    ),

                                    "candidate_rank": rest_priority_rank.get(triangle_symbols),

                                    "candidate_profit_percent": gate1_result.profit_percent,

                                    "selected": triangle_symbols in prioritized_rest_triangles,

                                    "selected_triangle": (

                                        ">".join(prioritized_rest_triangle)

                                        if prioritized_rest_triangle else None

                                    ),

                                    "selected_profit_percent": prioritized_rest_profit,

                                    "eligible_candidate_count": eligible_rest_candidate_count,

                                    "selection_limit": rest_selection_limit,

                                    "selected_triangles": selected_rest_triangles,

                                    "selected_ranks": list(range(1, len(selected_rest_triangles) + 1)),

                                    "recently_tried_seconds": rest_recently_tried_seconds,

                                    "global_cooldown_seconds": fallback_global_cooldown,

                                },

                            )

                            if executor_direct_terminal:

                                apply_gate2_audit_summary(audit_record,ws_depth_legs,gate2_mode,gate2_reason)

                                audit_record["scanner_qualification_basis"] = (

                                    "GATE2_SOURCE_INTEGRITY_TERMINAL"

                                )

                                audit_record["gate2_decision"] = gate2_mode

                                audit_record["gate2_reason"] = gate2_reason

                                audit_record["handoff_status"] = "NOT_APPLICABLE"

                                audit_record["handoff_reason"] = (

                                    "GATE2_SOURCE_INTEGRITY_TERMINAL"

                                )

                            append_bounded_audit(

                                transaction_audit_path, audit_record,

                                int(config.get("transaction_audit_max_bytes", 10_000_000)),

                            )

                            detail_profit = (f"{depth_profit:.6f}%" if plain["complete"] else "N/A")

                            detail_net = (f"{trade_amount * depth_profit / 100.0:.8f}"

                                          if plain["complete"] else "N/A")

                            logger.info("PRICE OPPORTUNITY REJECTED final_result=%s top_profit=%.6f%% actual_depth_profit=%s net_profit=%s minimum_net=%.8f %s", check_row["result"], result.profit_percent, detail_profit, detail_net, minimum_profit_amount, details)

                            opportunity_logger.info("PRICE OPPORTUNITY REJECTED final_result=%s top_profit=%.6f%% actual_depth_profit=%s net_profit=%s minimum_net=%.8f %s", check_row["result"], result.profit_percent, detail_profit, detail_net, minimum_profit_amount, details)

                            seen_opportunities.add(key)

            sweep_finished_utc = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

            last_complete_sweep_utc, current_sweep_covered, sweep_just_completed = accumulate_sweep_coverage(

                expected_triangle_keys, current_sweep_covered, evaluated_keys_this_iteration,

                last_complete_sweep_utc, sweep_finished_utc,

            )

            if time.monotonic() >= next_state_write:

                # Publish the sweep just completed, not the empty next-sweep

                # accumulator which would misleadingly report every route blocked.

                displayed_sweep_covered = expected_triangle_keys if sweep_just_completed else current_sweep_covered

                blockers = sweep_blockers(

                    expected_triangle_keys, displayed_sweep_covered, books, now_wall, gate1_max_age_ms / 1000,

                    connection_context, gate1_max_skew_ms,

                )

                write_scanner_state(state_path, {

                    "software_version": market_data.software_version if external_data else SOFTWARE_VERSION,

                    "build_utc": BUILD_UTC,

                    "environment": environment,

                    "config_path": str(config_path.resolve()),

                    "exchange": config.get("exchange", "binance"),

                    "scanner_only": bool(config.get("scanner_only")),

                    "market_count": len(markets),

                    "required_pair_count": len(required_symbols),

                    "initialized_pair_count": sum(s in depths and bool(depths[s].bids) and bool(depths[s].asks) for s in required_symbols),

                    "missing_required_symbols": sorted(s for s in required_symbols if s not in depths or not depths[s].bids or not depths[s].asks),

                    "ready_pair_count": sum(s in depths and time.time() - depths[s].received_at <= max_age for s in required_symbols),

                    "orders_submitted": 0,

                    "execution_agents": execution_transport.health() if execution_transport else {},

                    "paper_bridge": (market_data.paper_bridge_status()

                        if external_data and config.get('paper_bridge_enabled') else {'mode':'DISABLED'}),

                    "fee_assumption": config.get("fee_assumption"),

                    "invalid_book_reasons": stats.get("invalid_book_reasons", {}),

                    "market_data_stats": {key: stats.get(key, 0) for key in (

                        "connections", "reconnects", "invalid_messages", "messages",

                        "snapshot_messages", "delta_messages", "pongs",

                        "snapshot_refresh_requests", "book_refreshes")},

                    "run_id": run_id,

                    "updated_at_utc": sweep_finished_utc,

                    "configured_triangle_count": len(triangles),

                    "last_complete_sweep_utc": last_complete_sweep_utc,

                    "current_sweep_covered": len(displayed_sweep_covered),

                    "current_sweep_missing_count": len(blockers),

                    "current_sweep_blockers": blockers,

                    "unique_triangles_covered": len(evaluated_triangles),

                    "total_triangles": len(triangles),

                    "cumulative_evaluations": stats["evaluations"],

                    "depth20_fallbacks": stats["depth20_fallbacks"],

                    "audit_writer": __import__("async_audit_writer").snapshot(),

                    "websocket_connection": {

                        key: value for key, value in connection_context.items()

                        if key != "connected_at_monotonic_ns"

                    },

                    "execution_agent_pool": (

                        execution_transport.health() if execution_transport else {}

                    ),

                    "order_book_health": websocket_order_book_health(

                        required_symbols, books, depths, now_wall, connection_context,

                        gate1_max_age_ms,

                        int(config.get("gate2_depth_max_age_ms", 1000)),

                        max_age, stale_refresh_ratio, refresh_state,

                    ),

                    "recent_checks": list(reversed(recent_checks)),

                })

                write_monitor_state(

                    fallback_state_path, fallback_monitor,

                    feature_enabled=fallback_enabled,

                    recent_checks=fallback_recent_checks,

                    global_cooldown={

                        "duration_seconds": fallback_global_cooldown,

                        "started_at_utc": fallback_global_started_utc,

                        "ends_at_utc": fallback_global_ends_utc,

                        "deferred_count": fallback_global_deferred_count,

                    },

                )

                next_state_write = time.monotonic() + state_interval

            if time.monotonic() >= next_status:

                ready = sum(1 for symbol in required_symbols if symbol in books)

                depth_ready = sum(1 for symbol in required_symbols if symbol in depths)

                loop_best_values = loop_best or {

                    "triangle": "N/A", "profit_percent": float("nan"),

                    "profit_amount": float("nan"), "final_amount": float("nan"),

                    "base_currency": base_currency,

                }

                if stats["price_qty_opportunities"] == 0:

                    logger.info(

                        "STATUS no opportunity found elapsed=%.1fs books=%d/%d depths=%d/%d book_messages=%d depth_messages=%d evaluations=%d price_opportunities=%d depth_rejections=%d loop_best_triangle=%s loop_best_profit=%.6f%% loop_best_profit_amount=%.8f %s loop_best_final=%.8f",

                        time.monotonic() - started, ready, len(required_symbols), depth_ready, len(required_symbols), stats["messages"], stats["depth_messages"],

                        stats["evaluations"], stats["price_opportunities"], stats["qty_rejections"],

                        loop_best_values["triangle"], loop_best_values["profit_percent"],

                        loop_best_values["profit_amount"], loop_best_values["base_currency"],

                        loop_best_values["final_amount"],

                    )

                else:

                    logger.info(

                        "STATUS elapsed=%.1fs books=%d/%d messages=%d evaluations=%d price_qty_opportunities=%d loop_best_triangle=%s loop_best_profit=%.6f%% loop_best_profit_amount=%.8f %s loop_best_final=%.8f",

                        time.monotonic() - started, ready, len(required_symbols), stats["messages"],

                        stats["evaluations"], stats["price_qty_opportunities"],

                        loop_best_values["triangle"], loop_best_values["profit_percent"],

                        loop_best_values["profit_amount"], loop_best_values["base_currency"],

                        loop_best_values["final_amount"],

                    )

                next_status += float(config["status_log_interval_seconds"])

                if best_near is not None:

                    logger.info(

                        "STATUS BEST BELOW TARGET profit=%.6f%% profit_amount=%.8f %s final=%.8f target=%.6f%% triangle=%s",

                        best_near["profit_percent"], best_near["profit_amount"], base_currency,

                        best_near["final_amount"], config["min_profit_percent"],

                        ">".join(best_near["symbols"]),

                    )

                if audit_logger:

                    audit_logger.info(

                        "AUDIT COVERAGE unique_evaluated=%d total_triangles=%d complete=%s cumulative_evaluations=%d books=%d/%d depths=%d/%d",

                        len(evaluated_triangles), len(triangles),

                        len(evaluated_triangles) == len(triangles), stats["evaluations"],

                        ready, len(required_symbols), depth_ready, len(required_symbols),

                    )

                    sample_count = max(0, int(config.get("audit_triangle_sample_count", 5)))

                    for triangle in triangles[:sample_count]:

                        if any(m.symbol not in books for m in triangle):

                            continue

                        top = evaluate_triangle(

                            triangle, books, base_currency, float(config["trade_amount"]),

                            float(config["min_profit_percent"]), float(config["fee_percent"]),

                        )

                        audit_logger.info(

                            "AUDIT TOP_CALC triangle=%s start=%.8f final_after_3_fees=%.8f net_profit=%.8f net_profit_pct=%.6f%% target_pct=%.6f%% target_pass=%s fee_each_leg=%.6f%% %s",

                            ">".join(m.symbol for m in triangle), float(config["trade_amount"]),

                            top.final_amount, top.final_amount - float(config["trade_amount"]),

                            top.profit_percent, float(config["min_profit_percent"]),

                            top.profitable, float(config["fee_percent"]), format_legs(top.legs),

                        )

                        if all(m.symbol in depths for m in triangle):

                            depth_passed, depth_profit, depth_legs = evaluate_depth_triangle(

                                triangle, depths, base_currency, float(config["trade_amount"]),

                                float(config["min_profit_percent"]), float(config["fee_percent"]),

                                total_slippage_budget, qty_buffer,

                            )

                            depth_final = float(config["trade_amount"]) * (1 + depth_profit / 100)

                            audit_logger.info(

                                "AUDIT DEPTH_CALC triangle=%s start=%.8f final_after_3_fees=%.8f net_profit=%.8f net_profit_pct=%.6f%% target_pct=%.6f%% target_pass=%s total_slippage_budget=%.6f%% qty_buffer=%.2f%% %s",

                                ">".join(m.symbol for m in triangle), float(config["trade_amount"]),

                                depth_final, depth_final - float(config["trade_amount"]), depth_profit,

                                float(config["min_profit_percent"]), depth_passed,

                                total_slippage_budget, qty_buffer, format_depth_legs(depth_legs),

                            )

    finally:

        stop.set()

        receiver.cancel()

        if book_refresh_task is not None:

            book_refresh_task.cancel()

        for task in candidate_book_refresh_tasks.values():

            task.cancel()

        await asyncio.gather(

            receiver,

            *([book_refresh_task] if book_refresh_task is not None else []),

            *candidate_book_refresh_tasks.values(),

            return_exceptions=True,

        )

        if execution_transport is not None:

            await execution_transport.close()



    ready = sum(1 for symbol in required_symbols if symbol in books)

    depth_ready = sum(1 for symbol in required_symbols if symbol in depths)

    if stats["price_qty_opportunities"] == 0:

        logger.info("RESULT no opportunity found during completed run")

    logger.info(

        "SUMMARY environment=%s result=%s runtime=%.1fs triangles=%d evaluated_triangles=%d books=%d/%d depths=%d/%d book_refreshes=%d connections=%d reconnects=%d book_messages=%d depth_messages=%d evaluations=%d price_opportunities=%d depth_rejections=%d price_qty_opportunities=%d finished_utc=%s",

        environment, "PASS" if evaluated_triangles and stats["messages"] and stats["depth_messages"] else "FAIL",

        time.monotonic() - started, len(triangles), len(evaluated_triangles), ready, len(required_symbols), depth_ready, len(required_symbols), stats["book_refreshes"],

        stats["connections"], stats["reconnects"], stats["messages"], stats["depth_messages"], stats["evaluations"],

        stats["price_opportunities"], stats["qty_rejections"], stats["price_qty_opportunities"],

        datetime.now(timezone.utc).isoformat(),

    )

    return 0 if evaluated_triangles and stats["messages"] > 0 and stats["depth_messages"] > 0 else 1





def main() -> int:

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("config.json"))

    parser.add_argument("--environment", choices=sorted(ENVIRONMENTS), help="override config environment")

    parser.add_argument("--duration", type=float, help="override config test duration in seconds")

    parser.add_argument("--min-profit", type=float, help="override minimum net profit percent")

    parser.add_argument("--trade-amount", type=float, help="override starting base-currency amount")

    args = parser.parse_args()

    try:

        return asyncio.run(

            run(

                args.config.resolve(), args.environment, args.duration,

                args.min_profit, args.trade_amount,

            )

        )

    except KeyboardInterrupt:

        return 130

    except ModuleNotFoundError as exc:

        if exc.name == "websockets":

            print("Missing dependency. Run: python -m pip install -r requirements.txt")

            return 2

        raise

    except Exception as exc:

        logging.basicConfig(level=logging.INFO)

        logging.getLogger("binance_ws_sanity").exception("Fatal error: %s", exc)

        return 1





if __name__ == "__main__":

    raise SystemExit(main())

