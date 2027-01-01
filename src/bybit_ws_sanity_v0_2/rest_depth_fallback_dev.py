"""Isolated v0.7 REST-depth fallback prototype; not wired into production."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Callable, Mapping

from rest_depth_call_monitor import RestDepthCallMonitor
from ws_price_qty_sanity import DepthBook, DepthLeg, Market, evaluate_depth_triangle


Fetcher = Callable[[str, int], tuple[DepthBook, int, Mapping[str, str]]]


@dataclass
class FallbackResult:
    status: str
    passed: bool
    profit_percent: float
    legs: tuple[DepthLeg, ...]
    resolved_depth: int | None = None
    calls: list[tuple[str, int, int]] = field(default_factory=list)
    attempts: list[dict] = field(default_factory=list)


async def progressive_depth_confirmation(
    *,
    feature_enabled: bool,
    top_price_profitable: bool,
    triangle: tuple[Market, Market, Market],
    ws_legs: tuple[DepthLeg, ...],
    base_currency: str,
    trade_amount: float,
    min_profit_percent: float,
    fee_percent: float,
    slippage_budget_percent: float,
    quantity_buffer_percent: float,
    stages: tuple[int, ...],
    monitor: RestDepthCallMonitor,
    fetcher: Fetcher,
    confirmation_required: bool | None = None,
) -> FallbackResult:
    """Independently confirm a promising candidate when WS cannot approve it."""
    if not feature_enabled:
        return FallbackResult("FEATURE_DISABLED", False, 0.0, ws_legs)
    if not top_price_profitable and confirmation_required is not True:
        return FallbackResult("NOT_TRIGGERED_TOP_PRICE", False, 0.0, ws_legs)
    if confirmation_required is False:
        return FallbackResult("NOT_TRIGGERED_WS_APPROVED", False, 0.0, ws_legs)
    if confirmation_required is None and not any(leg.depth_inconclusive for leg in ws_legs):
        return FallbackResult("NOT_TRIGGERED_WS_CONCLUSIVE", False, 0.0, ws_legs)

    calls: list[tuple[str, int, int]] = []
    attempts: list[dict] = []
    last_profit = 0.0
    last_legs = ws_legs
    for limit in stages:
        stage_books: dict[str, DepthBook] = {}
        weight = monitor.request_weight(limit)
        permit = monitor.acquire_batch([weight] * len(triangle))
        if not permit.allowed:
            return FallbackResult(f"PAUSED_{permit.reason}", False, last_profit, last_legs,
                                  calls=calls, attempts=attempts)

        async def fetch_one(market: Market):
            try:
                result = await asyncio.to_thread(fetcher, market.symbol, limit)
            except Exception:
                monitor.complete(599)
                return market, None, 599, {}
            book, status, headers = result
            monitor.complete(status, headers)
            return market, book, status, headers

        results = await asyncio.gather(*(fetch_one(market) for market in triangle))
        for market, book, status, _headers in results:
            calls.append((market.symbol, limit, weight))
            if book is None:
                return FallbackResult("REST_ERROR", False, last_profit, last_legs,
                                      calls=calls, attempts=attempts)
            if status == 429:
                return FallbackResult("PAUSED_HTTP_429", False, last_profit, last_legs,
                                      calls=calls, attempts=attempts)
            if status == 418:
                return FallbackResult("HARD_STOP_HTTP_418", False, last_profit, last_legs,
                                      calls=calls, attempts=attempts)
            if status != 200:
                return FallbackResult(f"REST_HTTP_{status}", False, last_profit, last_legs,
                                      calls=calls, attempts=attempts)
            stage_books[market.symbol] = book

        passed, last_profit, last_legs = evaluate_depth_triangle(
            triangle, stage_books, base_currency, trade_amount, min_profit_percent,
            fee_percent, slippage_budget_percent, quantity_buffer_percent,
        )
        attempts.append({"depth": limit, "passed": passed,
                         "profit_percent": last_profit, "legs": last_legs,
                         "books": stage_books})
        if passed:
            return FallbackResult("PASS", True, last_profit, last_legs, limit, calls, attempts)
        if not any(leg.depth_inconclusive for leg in last_legs):
            return FallbackResult("REJECT_CONCLUSIVE", False, last_profit, last_legs,
                                  limit, calls, attempts)

    return FallbackResult(f"REJECT_DEPTH{stages[-1]}_INSUFFICIENT", False, last_profit, last_legs,
                          stages[-1], calls, attempts)
