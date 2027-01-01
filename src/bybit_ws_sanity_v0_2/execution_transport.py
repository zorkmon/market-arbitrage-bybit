"""Persistent scanner-to-execution-agent WebSocket transport."""



from __future__ import annotations



import asyncio

from collections import deque

import json

import logging

from pathlib import Path

import time

import uuid

from datetime import datetime, timezone

from dataclasses import dataclass

from typing import Any, Awaitable, Callable





LOGGER = logging.getLogger(__name__)





class ExecutorUnavailable(RuntimeError):

    """The persistent execution agent is not ready to accept an opportunity."""





@dataclass(frozen=True)

class Submission:

    opportunity_id: str

    ack: dict[str, Any]

    result: "asyncio.Future[dict[str, Any]]"





class PersistentExecutionClient:

    """Maintain one authenticated-by-loopback, heartbeat-monitored connection."""



    def __init__(

        self,

        uri: str,

        environment: str,

        scanner_id: str,

        *,

        heartbeat_interval_seconds: float = 10.0,

        heartbeat_timeout_seconds: float = 30.0,

        ack_timeout_seconds: float = 0.25,

        reconnect_delay_seconds: float = 0.5,

        message_ttl_ms: int = 1000,

        logger: logging.Logger | None = None,

        result_callback: Callable[[dict[str, Any]], Awaitable[None] | None] | None = None,

        rest_weight_request_callback: (

            Callable[[str, int], Awaitable[dict[str, Any]]] | None

        ) = None,

    ):

        self.uri = uri

        self.environment = environment

        self.scanner_id = scanner_id

        self.heartbeat_interval = heartbeat_interval_seconds

        self.heartbeat_timeout = heartbeat_timeout_seconds

        self.ack_timeout = ack_timeout_seconds

        self.reconnect_delay = reconnect_delay_seconds

        self.message_ttl_ms = int(message_ttl_ms)

        self.logger = logger or logging.getLogger(__name__)

        self.result_callback = result_callback

        self.rest_weight_request_callback = rest_weight_request_callback

        self.ready = asyncio.Event()

        self.closed = asyncio.Event()

        self.websocket = None

        self.runner: asyncio.Task | None = None

        self.sender_lock = asyncio.Lock()

        self.pending_ack: dict[str, asyncio.Future] = {}

        self.pending_result: dict[str, asyncio.Future] = {}

        self.last_heartbeat_ack_ms: int | None = None

        self.last_activity_ms: int | None = None

        self.last_sent_at_ms: int | None = None

        self.last_received_at_ms: int | None = None

        self.last_sent_message_type: str | None = None

        self.last_received_message_type: str | None = None

        self.agent_id: str | None = None

        self.inbound_activity = asyncio.Event()

        self.last_ready_ms: int | None = None

        self.connection_generation = 0

        self.message_sequence = 0

        self.last_received_sequence = 0



    def _sequence_fields(self) -> dict[str, Any]:

        self.message_sequence += 1

        sent_at_ms = int(time.time() * 1000)

        return {

            "message_sequence": self.message_sequence,

            "sent_at_ms": sent_at_ms,

            "sent_at_utc": datetime.fromtimestamp(sent_at_ms / 1000, timezone.utc)

                .isoformat(timespec="milliseconds").replace("+00:00", "Z"),

        }



    def _record_sent(self, message_type: str, sent_at_ms: int) -> None:

        self.last_sent_at_ms = sent_at_ms

        self.last_sent_message_type = message_type

        self.last_activity_ms = sent_at_ms



    def _record_received(self, message_type: str, received_at_ms: int) -> None:

        self.last_received_at_ms = received_at_ms

        self.last_received_message_type = message_type

        self.last_activity_ms = received_at_ms

        self.inbound_activity.set()



    async def start(self) -> None:

        if self.runner is None or self.runner.done():

            self.closed.clear()

            self.runner = asyncio.create_task(self._run(), name="execution-transport")



    async def close(self) -> None:

        self.closed.set()

        self.ready.clear()

        if self.websocket is not None:

            await self.websocket.close()

        if self.runner is not None:

            self.runner.cancel()

            await asyncio.gather(self.runner, return_exceptions=True)

        self._fail_pending("EXECUTOR_UNAVAILABLE: transport closed")



    async def wait_ready(self, timeout_seconds: float) -> bool:

        try:

            await asyncio.wait_for(self.ready.wait(), timeout_seconds)

            return True

        except asyncio.TimeoutError:

            return False



    def health(self) -> dict[str, Any]:

        now_ms = int(time.time() * 1000)

        return {

            "state": "READY" if self.ready.is_set() else "UNAVAILABLE",

            "agent_id": self.agent_id,

            "uri": self.uri,

            "connection_generation": self.connection_generation,

            "last_ready_at_ms": self.last_ready_ms,

            "last_heartbeat_ack_at_ms": self.last_heartbeat_ack_ms,

            "last_activity_at_ms": self.last_activity_ms,

            "last_sent_at_ms": self.last_sent_at_ms,

            "last_sent_message_type": self.last_sent_message_type,

            "last_received_at_ms": self.last_received_at_ms,

            "last_received_message_type": self.last_received_message_type,

            "heartbeat_age_ms": (

                None if self.last_heartbeat_ack_ms is None

                else now_ms - self.last_heartbeat_ack_ms

            ),

        }



    async def submit(self, payload: dict[str, Any]) -> Submission:

        opportunity_id = str(payload.get("opportunity_id") or "")

        if not opportunity_id:

            raise ValueError("opportunity_id is required")

        if not self.ready.is_set() or self.websocket is None:

            raise ExecutorUnavailable("EXECUTOR_UNAVAILABLE: execution agent is not ready")

        loop = asyncio.get_running_loop()

        ack_future = loop.create_future()

        result_future = loop.create_future()

        self.pending_ack[opportunity_id] = ack_future

        self.pending_result[opportunity_id] = result_future

        try:

            async with self.sender_lock:

                sequence_fields = self._sequence_fields()

                self._record_sent("OPPORTUNITY", sequence_fields["sent_at_ms"])

                message = {

                    "type": "OPPORTUNITY", "protocol_version": 1,

                    "correlation_id": opportunity_id, "scanner_id": self.scanner_id,

                    "environment": self.environment, "payload": payload,

                    "expires_at_ms": sequence_fields["sent_at_ms"] + self.message_ttl_ms,

                    "expires_at_utc": datetime.fromtimestamp(

                        (sequence_fields["sent_at_ms"] + self.message_ttl_ms) / 1000,

                        timezone.utc,

                    ).isoformat(timespec="milliseconds").replace("+00:00", "Z"),

                    **sequence_fields,

                }

                await self.websocket.send(json.dumps(message, separators=(",", ":")))

            ack = await asyncio.wait_for(ack_future, self.ack_timeout)

        except Exception as exc:

            self.pending_ack.pop(opportunity_id, None)

            self.pending_result.pop(opportunity_id, None)

            if not result_future.done():

                result_future.cancel()

            raise ExecutorUnavailable(f"EXECUTOR_UNAVAILABLE: ACK failed: {exc}") from exc

        if ack.get("status") != "ACCEPTED":

            self.pending_result.pop(opportunity_id, None)

            if not result_future.done():

                result_future.set_result({

                    "type": "RESULT", "correlation_id": opportunity_id,

                    "status": "REJECTED", "reason": ack.get("reason"),

                })

        return Submission(opportunity_id, ack, result_future)



    async def probe(self, timeout_seconds: float = 1.0) -> dict[str, Any]:

        if not self.ready.is_set() or self.websocket is None:

            raise ExecutorUnavailable("EXECUTOR_UNAVAILABLE: execution agent is not ready")

        correlation_id = "test-" + uuid.uuid4().hex

        loop = asyncio.get_running_loop()

        future = loop.create_future()

        self.pending_ack[correlation_id] = future

        async with self.sender_lock:

            sequence_fields = self._sequence_fields()

            self._record_sent("TEST", sequence_fields["sent_at_ms"])

            await self.websocket.send(json.dumps({

                "type": "TEST", "protocol_version": 1,

                "correlation_id": correlation_id,

                "scanner_id": self.scanner_id,

                "environment": self.environment,

                **sequence_fields,

            }, separators=(",", ":")))

        return await asyncio.wait_for(future, timeout_seconds)



    async def _run(self) -> None:

        import websockets



        while not self.closed.is_set():

            workers = ()

            try:

                async with websockets.connect(

                    self.uri,

                    open_timeout=self.heartbeat_timeout,

                    close_timeout=2,

                    ping_interval=None,

                    max_size=2 * 1024 * 1024,

                ) as websocket:

                    self.websocket = websocket

                    self.connection_generation += 1

                    # Message ordering is scoped to one WebSocket connection.

                    # A restarted agent begins its outbound sequence at 1; do

                    # not compare that new stream with the prior process or

                    # connection's final sequence number.

                    self.last_received_sequence = 0

                    async with self.sender_lock:

                        sequence_fields = self._sequence_fields()

                        self._record_sent("HELLO", sequence_fields["sent_at_ms"])

                        await websocket.send(json.dumps({

                            "type": "HELLO", "protocol_version": 1,

                            "scanner_id": self.scanner_id,

                            "environment": self.environment,

                            **sequence_fields,

                        }, separators=(",", ":")))

                    receiver = asyncio.create_task(self._receive_loop(websocket))

                    heartbeat = asyncio.create_task(self._heartbeat_loop(websocket))

                    workers = (receiver, heartbeat)

                    done, pending = await asyncio.wait(

                        (receiver, heartbeat), return_when=asyncio.FIRST_EXCEPTION,

                    )

                    for task in pending:

                        task.cancel()

                    await asyncio.gather(*pending, return_exceptions=True)

                    for task in done:

                        error = task.exception()

                        if error:

                            raise error

            except asyncio.CancelledError:

                raise

            except Exception as exc:

                self.logger.warning("Execution transport disconnected: %s", exc)

            finally:

                # Cancellation can interrupt asyncio.wait before its normal

                # cleanup. Always reap both children, including one that raised

                # while the peer was closing, so no task exception is orphaned.

                for task in workers:

                    if not task.done():

                        task.cancel()

                await asyncio.gather(*workers, return_exceptions=True)

                self.ready.clear()

                self.websocket = None

                self._fail_pending("EXECUTOR_UNAVAILABLE: connection lost")

            if not self.closed.is_set():

                try:

                    await asyncio.wait_for(self.closed.wait(), self.reconnect_delay)

                except asyncio.TimeoutError:

                    pass



    async def _receive_loop(self, websocket) -> None:

        async for raw in websocket:

            received_at_ms = int(time.time() * 1000)

            message = json.loads(raw)

            incoming_sequence = int(message.get("message_sequence") or 0)

            if incoming_sequence <= self.last_received_sequence:

                raise ExecutorUnavailable("execution-agent message sequence is not increasing")

            self.last_received_sequence = incoming_sequence

            kind = message.get("type")

            self._record_received(str(kind or "UNKNOWN"), received_at_ms)

            correlation_id = str(message.get("correlation_id") or "")

            if kind == "READY":

                if message.get("environment") != self.environment:

                    raise ExecutorUnavailable("execution-agent environment mismatch")

                self.last_ready_ms = received_at_ms

                self.last_heartbeat_ack_ms = received_at_ms

                self.agent_id = str(message.get("agent_id") or "") or None

                self.ready.set()

            elif kind in {"ACK", "TEST_ACK"}:

                future = self.pending_ack.pop(correlation_id, None)

                if future is not None and not future.done():

                    future.set_result(message)

            elif kind == "HEARTBEAT_ACK":

                self.last_heartbeat_ack_ms = received_at_ms

            elif kind == "RESULT":

                future = self.pending_result.pop(correlation_id, None)

                if future is not None and not future.done():

                    future.set_result(message)

                if self.result_callback is not None:

                    outcome = self.result_callback(message)

                    if asyncio.iscoroutine(outcome):

                        await outcome

            elif kind == "REST_WEIGHT_REQUEST":

                request_id = str(message.get("request_id") or "")

                requested_weight = int(message.get("requested_weight") or 0)

                if (not request_id or not correlation_id or requested_weight <= 0 or

                        self.rest_weight_request_callback is None):

                    decision = {

                        "granted": False,

                        "reason": "REST_WEIGHT_REQUEST_INVALID",

                    }

                else:

                    decision = await self.rest_weight_request_callback(

                        correlation_id, requested_weight,

                    )

                async with self.sender_lock:

                    sequence_fields = self._sequence_fields()

                    response = {

                        "type": "REST_WEIGHT_RESPONSE", "protocol_version": 1,

                        "correlation_id": correlation_id,

                        "request_id": request_id,

                        "status": "GRANTED" if decision.get("granted") else "DENIED",

                        "reason": decision.get("reason"),

                        "requested_weight": requested_weight,

                        **sequence_fields,

                    }

                    await websocket.send(json.dumps(response, separators=(",", ":")))

                    self._record_sent("REST_WEIGHT_RESPONSE", sequence_fields["sent_at_ms"])



    async def _heartbeat_loop(self, websocket) -> None:

        sequence = 0

        while True:

            await asyncio.sleep(self.heartbeat_interval)

            sent_at_ms = int(time.time() * 1000)

            # Application traffic proves both peers are alive. Only heartbeat an

            # otherwise idle connection; do not add traffic during opportunity

            # ACK/result exchanges.

            if (self.last_activity_ms is not None and

                    sent_at_ms - self.last_activity_ms < self.heartbeat_interval * 1000):

                continue

            sequence += 1

            self.inbound_activity.clear()

            async with self.sender_lock:

                sequence_fields = self._sequence_fields()

                await websocket.send(json.dumps({

                    "type": "HEARTBEAT", "protocol_version": 1,

                    "scanner_id": self.scanner_id, "heartbeat_sequence": sequence,

                    **sequence_fields,

                }, separators=(",", ":")))

                self._record_sent("HEARTBEAT", sequence_fields["sent_at_ms"])

            try:

                # A HEARTBEAT_ACK is expected, but any valid inbound protocol

                # message proves the peer is alive and satisfies liveness.

                await asyncio.wait_for(

                    self.inbound_activity.wait(), self.heartbeat_timeout,

                )

            except asyncio.TimeoutError as exc:

                raise ExecutorUnavailable("execution-agent heartbeat timed out") from exc



    def _fail_pending(self, reason: str) -> None:

        for future in self.pending_ack.values():

            if not future.done():

                future.set_exception(ExecutorUnavailable(reason))

        # RESULT futures are returned to callers and may not yet be awaited.

        # Cancellation avoids an unobserved-exception warning on disconnect.

        for future in self.pending_result.values():

            if not future.done():

                future.cancel()

        self.pending_ack.clear()

        self.pending_result.clear()





class ExecutionClientPool:

    """Select a ready agent without queueing or retrying ambiguous delivery."""



    def __init__(

        self,

        clients: list[PersistentExecutionClient],

        route_state_path: Path | None = None,

        *,

        rest_weight_limit_per_minute: int | None = None,

        rest_weight_per_opportunity: int | None = None,

        rest_weight_window_seconds: float = 60.0,

    ):

        if not clients:

            raise ValueError("at least one execution client is required")

        self.clients = clients

        self.next_index = 0

        self.submitted_ids: set[str] = set()

        self.routes: dict[str, dict[str, Any]] = {}

        self.route_state_path = Path(route_state_path) if route_state_path else None

        self.rest_weight_limit_per_minute = (

            int(rest_weight_limit_per_minute)

            if rest_weight_limit_per_minute is not None else None

        )

        self.rest_weight_per_opportunity = (

            int(rest_weight_per_opportunity)

            if rest_weight_per_opportunity is not None else None

        )

        if ((self.rest_weight_limit_per_minute is None) !=

                (self.rest_weight_per_opportunity is None)):

            raise ValueError("both REST weight settings must be configured together")

        if (self.rest_weight_limit_per_minute is not None and

                (self.rest_weight_limit_per_minute <= 0 or

                 self.rest_weight_per_opportunity <= 0 or

                 rest_weight_window_seconds <= 0)):

            raise ValueError("REST weight settings must be positive")

        self.rest_weight_window_seconds = float(rest_weight_window_seconds)

        self.rest_weight_reservations: deque[tuple[float, str, int]] = deque()

        self.rest_weight_lock = asyncio.Lock()

        self.native_rest_deferred_until = 0.0

        self.weight_reconciliation_tasks: set[asyncio.Task] = set()

        self.weight_reconciliations = 0

        self.rate_limit_rejections = 0

        for client in self.clients:

            client.rest_weight_request_callback = self._handle_rest_weight_request

        if self.route_state_path and self.route_state_path.exists():

            for line in self.route_state_path.read_text(encoding="utf-8").splitlines():

                if not line.strip():

                    continue

                row = json.loads(line)

                opportunity_id = str(row["opportunity_id"])

                self.routes[opportunity_id] = row

                self.submitted_ids.add(opportunity_id)



    def _expire_weight_reservations(self, now: float) -> None:

        cutoff = now - self.rest_weight_window_seconds

        while self.rest_weight_reservations and self.rest_weight_reservations[0][0] <= cutoff:

            self.rest_weight_reservations.popleft()



    async def _reserve_rest_weight(self, opportunity_id: str, required_weight: int | None = None) -> None:

        if self.rest_weight_limit_per_minute is None:

            return

        async with self.rest_weight_lock:

            now = time.monotonic()

            self._expire_weight_reservations(now)

            used = sum(row[2] for row in self.rest_weight_reservations)

            required = int(

                self.rest_weight_per_opportunity

                if required_weight is None else required_weight

            )

            if required <= 0:

                return

            if now < self.native_rest_deferred_until:

                self.rate_limit_rejections += 1

                raise ExecutorUnavailable('EXECUTOR_RATE_LIMITED: REST_CAPACITY_UNAVAILABLE native Bybit cooldown')

            if used + required > int(self.rest_weight_limit_per_minute):

                self.rate_limit_rejections += 1

                raise ExecutorUnavailable(

                    "EXECUTOR_RATE_LIMITED: REST_CAPACITY_UNAVAILABLE shared REST IP-weight budget "

                    f"used={used} required={required} "

                    f"limit={self.rest_weight_limit_per_minute}"

                )

            self.rest_weight_reservations.append((now, opportunity_id, required))

            LOGGER.info(

                "REST WEIGHT RESERVE opportunity_id=%s reserved=%d used_before=%d "

                "used_after=%d limit=%d owner=scanner_execution_agent_pool",

                opportunity_id, required, used, used + required,

                self.rest_weight_limit_per_minute,

            )



    async def _refund_rest_weight(self, opportunity_id: str) -> None:

        if self.rest_weight_limit_per_minute is None:

            return

        async with self.rest_weight_lock:

            self.rest_weight_reservations = deque(

                row for row in self.rest_weight_reservations if row[1] != opportunity_id

            )



    async def _handle_rest_weight_request(

        self, opportunity_id: str, requested_weight: int,

    ) -> dict[str, Any]:

        """Grant only the next REST batch from the scanner-owned shared budget."""

        try:

            await self._reserve_rest_weight(opportunity_id, requested_weight)

        except ExecutorUnavailable as exc:

            return {"granted": False, "reason": str(exc)}

        return {"granted": True, "reason": "REST_WEIGHT_GRANTED"}



    async def _reconcile_rest_weight(self, opportunity_id: str, actual_weight: int) -> None:

        """Replace an in-flight worst-case reservation with reported REST usage."""

        if self.rest_weight_limit_per_minute is None:

            return

        actual = max(0, int(actual_weight))

        async with self.rest_weight_lock:

            used_before = sum(row[2] for row in self.rest_weight_reservations)

            matched_rows: list[tuple[float, int]] = []

            reconciled = deque()

            for reserved_at, reserved_id, row_weight in self.rest_weight_reservations:

                if reserved_id == opportunity_id:

                    matched_rows.append((reserved_at, row_weight))

                else:

                    reconciled.append((reserved_at, reserved_id, row_weight))

            matched_reserved_weight = sum(row[1] for row in matched_rows)

            if matched_rows and actual:

                # Preserve the oldest conservative timestamp for the final

                # actual charge.  Multiple incremental grants must reconcile

                # to one total, never one copy of the total per grant.

                reconciled.append((matched_rows[0][0], opportunity_id, actual))

            self.rest_weight_reservations = reconciled

            if matched_rows:

                self.weight_reconciliations += 1

                used_after = sum(row[2] for row in self.rest_weight_reservations)

                LOGGER.info(

                    "REST WEIGHT RECONCILE opportunity_id=%s reserved=%d actual=%d "

                    "used_before=%d used_after=%d limit=%d "

                    "owner=scanner_execution_agent_pool",

                    opportunity_id, matched_reserved_weight, actual, used_before, used_after,

                    self.rest_weight_limit_per_minute,

                )



    async def _reconcile_submission_weight(

        self, opportunity_id: str, result_future: asyncio.Future,

    ) -> None:

        try:

            message = await asyncio.shield(result_future)

        except asyncio.CancelledError:

            # Pool shutdown must not erase an unresolved shared-IP reservation.

            return

        except Exception:

            # Ambiguous/missing results retain the conservative reservation

            # until normal window expiry.

            return

        outcome = message.get("outcome") or {}

        native_capacity=outcome.get('bybit_rest_capacity') or {}

        delay=max(0.0,float(native_capacity.get('deferred_seconds') or 0.0))

        if native_capacity.get('hard_stopped'):delay=max(delay,self.rest_weight_window_seconds)

        if delay:

            async with self.rest_weight_lock:

                self.native_rest_deferred_until=max(self.native_rest_deferred_until,time.monotonic()+delay)

        actual_weight = outcome.get("rest_request_weight")

        if actual_weight is not None:

            await self._reconcile_rest_weight(opportunity_id, int(actual_weight))



    def _watch_submission_weight(self, submission: Submission) -> None:

        task = asyncio.create_task(

            self._reconcile_submission_weight(submission.opportunity_id, submission.result)

        )

        self.weight_reconciliation_tasks.add(task)

        task.add_done_callback(self.weight_reconciliation_tasks.discard)



    def _record_route(self, opportunity_id: str, ack: dict[str, Any]) -> None:

        row = {

            "opportunity_id": opportunity_id,

            "execution_agent_id": ack.get("agent_id"),

            "ack_at_ms": ack.get("ack_at_ms"),

            "ack_message_sequence": ack.get("message_sequence"),

        }

        self.routes[opportunity_id] = row

        if self.route_state_path:

            from async_audit_writer import append_jsonl

            append_jsonl(self.route_state_path,row)



    async def start(self) -> None:

        await asyncio.gather(*(client.start() for client in self.clients))



    async def close(self) -> None:

        await asyncio.gather(*(client.close() for client in self.clients), return_exceptions=True)

        for task in self.weight_reconciliation_tasks:

            task.cancel()

        if self.weight_reconciliation_tasks:

            await asyncio.gather(*self.weight_reconciliation_tasks, return_exceptions=True)

        self.weight_reconciliation_tasks.clear()



    async def wait_ready(self, timeout_seconds: float) -> bool:

        deadline = asyncio.get_running_loop().time() + timeout_seconds

        while asyncio.get_running_loop().time() < deadline:

            if any(client.ready.is_set() for client in self.clients):

                return True

            await asyncio.sleep(0.01)

        return any(client.ready.is_set() for client in self.clients)



    async def probe(self, timeout_seconds: float = 1.0) -> dict[str, Any]:

        for client in self.clients:

            if client.ready.is_set():

                return await client.probe(timeout_seconds)

        raise ExecutorUnavailable("EXECUTOR_UNAVAILABLE: no execution agent is ready")



    async def submit(self, payload: dict[str, Any]) -> Submission:

        opportunity_id = str(payload.get("opportunity_id") or "")

        if opportunity_id in self.submitted_ids:

            raise ExecutorUnavailable("DUPLICATE_OPPORTUNITY: scanner already submitted this ID")

        requested_weight = payload.get("execution_rest_weight_budget")

        await self._reserve_rest_weight(

            opportunity_id,

            int(requested_weight) if requested_weight is not None else None,

        )

        reasons: list[str] = []

        for offset in range(len(self.clients)):

            index = (self.next_index + offset) % len(self.clients)

            client = self.clients[index]

            if not client.ready.is_set():

                reasons.append(f"{client.uri}=UNAVAILABLE")

                continue

            try:

                submission = await client.submit(payload)

            except ExecutorUnavailable as exc:

                # ACK timeouts are delivery-ambiguous. PersistentExecutionClient

                # deliberately exposes one error type, so never reroute after a

                # send attempt; this prevents duplicate execution.

                raise ExecutorUnavailable(f"{client.uri}={exc}") from exc

            if submission.ack.get("status") == "ACCEPTED":

                self.submitted_ids.add(opportunity_id)

                self._record_route(opportunity_id, submission.ack)

                self.next_index = (index + 1) % len(self.clients)

                self._watch_submission_weight(submission)

                return submission

            reason = submission.ack.get("reason")

            if reason == "EXECUTOR_BUSY":

                reasons.append(f"{client.uri}=EXECUTOR_BUSY")

                continue

            await self._refund_rest_weight(opportunity_id)

            return submission

        await self._refund_rest_weight(opportunity_id)

        detail="; ".join(reasons) or "EXECUTOR_UNAVAILABLE"

        if reasons and all('EXECUTOR_BUSY' in reason for reason in reasons):detail='ALL_EXECUTORS_BUSY: '+detail

        raise ExecutorUnavailable(detail)



    def health(self) -> dict[str, Any]:

        now = time.monotonic()

        self._expire_weight_reservations(now)

        agents = [client.health() for client in self.clients]

        return {

            "agents": agents,

            "agent_activity_cache": {

                str(row.get("agent_id") or row["uri"]): row for row in agents

            },

            "routed_opportunity_count": len(self.routes),

            "rest_weight_used": sum(row[2] for row in self.rest_weight_reservations),

            "rest_weight_limit": self.rest_weight_limit_per_minute,

            "rest_weight_per_opportunity": self.rest_weight_per_opportunity,

            "rest_weight_reservation_count": len(self.rest_weight_reservations),

            "rest_weight_reconciliations": self.weight_reconciliations,

            "rate_limit_rejections": self.rate_limit_rejections,

        }

