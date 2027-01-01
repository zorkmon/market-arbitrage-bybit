"""Development-only request-weight monitor for the optional REST depth fallback.



This module is deliberately not wired into the production scanner yet.

"""



from __future__ import annotations



from collections import deque

from dataclasses import dataclass

from threading import Lock

from typing import Mapping

import json

import os

from pathlib import Path

import time

import uuid





@dataclass(frozen=True)

class Permit:

    allowed: bool

    reason: str





class RestDepthCallMonitor:

    """Hard gate for IP-weighted Binance public REST depth requests."""



    def __init__(

        self,

        *,

        exchange_weight_limit: int = 6000,

        header_utilization_limit_percent: float = 70.0,

        local_weight_limit: int = 480,

        window_seconds: float = 60.0,

        max_concurrent_requests: int = 1,

    ) -> None:

        if not 0 < header_utilization_limit_percent <= 100:

            raise ValueError("header_utilization_limit_percent must be in (0, 100]")

        if min(exchange_weight_limit, local_weight_limit, max_concurrent_requests) <= 0:

            raise ValueError("weight and concurrency limits must be positive")

        self.exchange_weight_limit = exchange_weight_limit

        self.header_fraction = header_utilization_limit_percent / 100.0

        self.local_weight_limit = local_weight_limit

        self.window_seconds = window_seconds

        self.max_concurrent_requests = max_concurrent_requests

        self._reservations: deque[tuple[float, int]] = deque()

        self._observed_ip_weight = 0

        self._observed_ip_weight_at = 0.0

        self._in_flight = 0

        self._deferred_until = 0.0

        self._hard_stopped = False

        self._lock = Lock()

        self._counts = {

            "permitted": 0, "completed": 0, "deferred_local_weight": 0,

            "deferred_ip_weight": 0, "deferred_concurrency": 0,

            "deferred_retry_after": 0, "http_429": 0, "http_418": 0,

        }



    def _prune(self, now: float) -> None:

        cutoff = now - self.window_seconds

        while self._reservations and self._reservations[0][0] <= cutoff:

            self._reservations.popleft()

        # Binance's header is an observation of its current interval, not a

        # lifetime counter. Expire a stale observation so the gate can resume.

        if self._observed_ip_weight and self._observed_ip_weight_at <= cutoff:

            self._observed_ip_weight = 0



    @staticmethod

    def request_weight(limit: int) -> int:

        if 1 <= limit <= 100:

            return 5

        if limit <= 500:

            return 25

        if limit <= 1000:

            return 50

        raise ValueError("fallback depth limit must be between 1 and 1000")



    def acquire(self, weight: int, *, now: float | None = None) -> Permit:

        now = time.monotonic() if now is None else now

        with self._lock:

            self._prune(now)

            if self._hard_stopped:

                return Permit(False, "HTTP_418_HARD_STOP")

            if now < self._deferred_until:

                self._counts["deferred_retry_after"] += 1

                return Permit(False, "RETRY_AFTER")

            if self._in_flight >= self.max_concurrent_requests:

                self._counts["deferred_concurrency"] += 1

                return Permit(False, "CONCURRENCY_LIMIT")

            local_used = sum(item_weight for _, item_weight in self._reservations)

            if local_used + weight > self.local_weight_limit:

                self._counts["deferred_local_weight"] += 1

                return Permit(False, "LOCAL_WEIGHT_LIMIT")

            header_ceiling = int(self.exchange_weight_limit * self.header_fraction)

            if self._observed_ip_weight + weight > header_ceiling:

                self._counts["deferred_ip_weight"] += 1

                return Permit(False, "IP_WEIGHT_HEADROOM")

            self._reservations.append((now, weight))

            self._in_flight += 1

            self._counts["permitted"] += 1

            return Permit(True, "PERMITTED")



    def acquire_batch(self, weights: list[int], *, now: float | None = None) -> Permit:

        """Atomically reserve a bounded group of concurrent requests."""

        if not weights:

            return Permit(True, "PERMITTED")

        now = time.monotonic() if now is None else now

        with self._lock:

            self._prune(now)

            if self._hard_stopped:

                return Permit(False, "HTTP_418_HARD_STOP")

            if now < self._deferred_until:

                self._counts["deferred_retry_after"] += 1

                return Permit(False, "RETRY_AFTER")

            if self._in_flight + len(weights) > self.max_concurrent_requests:

                self._counts["deferred_concurrency"] += 1

                return Permit(False, "CONCURRENCY_LIMIT")

            requested = sum(weights)

            local_used = sum(item_weight for _, item_weight in self._reservations)

            if local_used + requested > self.local_weight_limit:

                self._counts["deferred_local_weight"] += 1

                return Permit(False, "LOCAL_WEIGHT_LIMIT")

            header_ceiling = int(self.exchange_weight_limit * self.header_fraction)

            if self._observed_ip_weight + requested > header_ceiling:

                self._counts["deferred_ip_weight"] += 1

                return Permit(False, "IP_WEIGHT_HEADROOM")

            self._reservations.extend((now, weight) for weight in weights)

            self._in_flight += len(weights)

            self._counts["permitted"] += len(weights)

            return Permit(True, "PERMITTED")



    def complete(

        self,

        status: int,

        headers: Mapping[str, str] | None = None,

        *,

        now: float | None = None,

    ) -> None:

        now = time.monotonic() if now is None else now

        normalized = {str(k).upper(): str(v) for k, v in (headers or {}).items()}

        with self._lock:

            self._in_flight = max(0, self._in_flight - 1)

            self._counts["completed"] += 1

            weights = [int(v) for k, v in normalized.items() if k.startswith("X-MBX-USED-WEIGHT-")]

            if weights:

                self._observed_ip_weight = max(weights)

                self._observed_ip_weight_at = now

            retry_after = max(0.0, float(normalized.get("RETRY-AFTER", "60")))

            if status == 429:

                self._counts["http_429"] += 1

                self._deferred_until = max(self._deferred_until, now + retry_after)

            elif status == 418:

                self._counts["http_418"] += 1

                self._hard_stopped = True

                self._deferred_until = float("inf")



    def snapshot(self, *, now: float | None = None) -> dict[str, object]:

        now = time.monotonic() if now is None else now

        with self._lock:

            self._prune(now)

            return {

                **self._counts,

                "rolling_local_weight": sum(weight for _, weight in self._reservations),

                "observed_ip_weight": self._observed_ip_weight,

                "in_flight": self._in_flight,

                "deferred_seconds": max(0.0, self._deferred_until - now),

                "hard_stopped": self._hard_stopped,

            }





def write_monitor_state(

    path: Path,

    monitor: RestDepthCallMonitor,

    *,

    feature_enabled: bool,

    recent_checks: list[dict[str, object]],

    global_cooldown: dict[str, object] | None = None,

    now: float | None = None,

    attempts: int = 8,

) -> None:

    """Atomically persist dashboard state despite short Windows reader locks."""

    payload = {

        "feature_enabled": feature_enabled,

        "monitor": monitor.snapshot(now=now),

        "global_cooldown": global_cooldown or {},

        "recent_checks": recent_checks[-50:][::-1],

    }

    from ws_price_qty_sanity import write_scanner_state

    write_scanner_state(path,payload,attempts)

