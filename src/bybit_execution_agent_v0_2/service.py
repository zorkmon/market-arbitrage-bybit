"""Persistent WebSocket service layer for the Binance execution engine.



This module owns only lifecycle, transport, idempotency and timing.  Trading

business logic is supplied as an injected processor and remains independently

testable.

"""



from __future__ import annotations



import asyncio

import inspect

import json

import logging

import os

from pathlib import Path

import time

from datetime import datetime, timezone

from typing import Any, Awaitable, Callable





import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"bybit_ws_sanity_v0_2"))

from ws_price_qty_sanity import write_scanner_state

import async_audit_writer



PROTOCOL_VERSION = 1

Processor = Callable[[dict[str, Any], dict[str, int]], dict[str, Any]]





def now_ms() -> int:

    return int(time.time() * 1000)





class IdempotencyJournal:

    """Durably reserve IDs before ACK so reconnects cannot execute twice."""



    def __init__(self, path: Path):

        self.path = Path(path)

        self.ids: set[str] = set()

        if self.path.exists():

            self.ids = {line.strip() for line in self.path.read_text(encoding="utf-8").splitlines()

                        if line.strip()}



    def reserve(self, opportunity_id: str) -> bool:

        if opportunity_id in self.ids:

            return False

        self.path.parent.mkdir(parents=True, exist_ok=True)

        with self.path.open("a", encoding="utf-8") as handle:

            handle.write(opportunity_id + "\n")

            handle.flush()

            os.fsync(handle.fileno())

        self.ids.add(opportunity_id)

        return True





class TimingSamples:

    def __init__(self):

        self.values: dict[str, list[int]] = {}



    def add(self, name: str, value: int | None) -> None:

        if value is not None and value >= 0:

            self.values.setdefault(name, []).append(value)



    @staticmethod

    def _percentile(values: list[int], percentile: float) -> int | None:

        if not values:

            return None

        ordered = sorted(values)

        index = round((len(ordered) - 1) * percentile)

        return ordered[index]



    def report(self) -> dict[str, dict[str, int | None]]:

        return {

            name: {

                "count": len(values),

                "p50": self._percentile(values, 0.50),

                "p95": self._percentile(values, 0.95),

                "p99": self._percentile(values, 0.99),

                "max": max(values) if values else None,

            }

            for name, values in self.values.items()

        }





class ExecutionAgentService:

    """Always-running single-flight service around an unchanged execution engine."""



    def __init__(self, *, environment: str, agent_id: str, processor: Processor,

                 journal_path: Path, audit_dir: Path, state_path: Path,

                 heartbeat_log_interval_seconds: float = 300.0,

                 logger: logging.Logger | None = None):

        self.environment = environment

        self.agent_id = agent_id

        self.processor = processor

        self.journal = IdempotencyJournal(journal_path)

        self.audit_dir = Path(audit_dir)

        self.state_path = Path(state_path)

        self.logger = logger or logging.getLogger(__name__)

        self.busy = asyncio.Lock()

        self.in_flight_id: str | None = None

        self.in_flight_validation_mode: str | None = None

        self.in_flight_triangle: str | None = None

        self.started_at_ms = now_ms()

        self.last_activity_ms = self.started_at_ms

        self.last_scanner_id: str | None = None

        self.last_heartbeat_received_ms: int | None = None

        self.last_heartbeat_sequence: int | None = None

        self.last_heartbeat_log_ms: int | None = None

        self.heartbeat_log_interval_ms = max(

            1000, int(float(heartbeat_log_interval_seconds) * 1000)

        )

        self.completed = 0

        self.accepted = 0

        self.duplicate_rejected = 0

        self.busy_rejected = 0

        self.last_inbound_sequence = 0

        self.timings = TimingSamples()

        self.outbound_sequence = 0

        self.send_lock = asyncio.Lock()

        self.pending_rest_weight: dict[str, asyncio.Future] = {}



    def _decorate(self, message: dict[str, Any]) -> dict[str, Any]:

        self.outbound_sequence += 1

        sent_at_ms = now_ms()

        return {

            **message,

            "message_sequence": self.outbound_sequence,

            "sent_at_ms": sent_at_ms,

            "sent_at_utc": datetime.fromtimestamp(sent_at_ms / 1000, timezone.utc)

                .isoformat(timespec="milliseconds").replace("+00:00", "Z"),

        }



    async def _send(self, websocket, message: dict[str, Any]) -> dict[str, Any]:

        async with self.send_lock:

            decorated = self._decorate(message)

            await websocket.send(json.dumps(

                decorated, separators=(",", ":"), default=str,

            ))

            self.last_activity_ms = sent_at_ms = decorated["sent_at_ms"]

            self._write_state("BUSY" if self.in_flight_id else "READY")

            return decorated



    async def handler(self, websocket) -> None:

        last_inbound_sequence = 0

        try:

            async for raw in websocket:

                received_at_ms = now_ms()

                self.last_activity_ms = received_at_ms

                try:

                    message = json.loads(raw)

                    inbound_sequence = int(message.get("message_sequence") or 0)

                    if inbound_sequence <= last_inbound_sequence:

                        raise ValueError("message_sequence is missing, repeated or out of order")

                    last_inbound_sequence = inbound_sequence

                    self.last_inbound_sequence = inbound_sequence

                    response = await self._dispatch(message, received_at_ms, websocket)

                    if response is not None:

                        await self._send(websocket, response)

                        self.last_activity_ms = now_ms()

                except (ValueError, TypeError, json.JSONDecodeError) as exc:

                    await self._send(websocket, {

                        "type": "ERROR", "reason": f"INVALID_MESSAGE: {exc}",

                        "agent_id": self.agent_id, "at_ms": now_ms(),

                    })

        except Exception as exc:

            if type(exc).__name__.startswith("ConnectionClosed"):

                return

            raise



    async def _dispatch(self, message: dict[str, Any], received_at_ms: int, websocket):

        kind = message.get("type")

        if message.get("protocol_version") != PROTOCOL_VERSION:

            raise ValueError("unsupported protocol_version")

        if kind == "HELLO":

            if message.get("environment") != self.environment:

                raise ValueError("environment mismatch")

            self.last_scanner_id = str(message.get("scanner_id") or "")

            self._write_state("READY")

            return {

                "type": "READY", "protocol_version": PROTOCOL_VERSION,

                "environment": self.environment, "agent_id": self.agent_id,

                "received_at_ms": received_at_ms, "ready_at_ms": now_ms(),

            }

        if kind == "HEARTBEAT":

            self.last_heartbeat_received_ms = received_at_ms

            self.last_heartbeat_sequence = int(message.get("heartbeat_sequence") or 0)

            if (self.last_heartbeat_log_ms is None or

                    received_at_ms - self.last_heartbeat_log_ms >= self.heartbeat_log_interval_ms):

                self.logger.info(

                    "TRANSPORT HEARTBEAT agent=%s scanner_id=%s heartbeat_sequence=%s",

                    self.agent_id, self.last_scanner_id, self.last_heartbeat_sequence,

                )

                self.last_heartbeat_log_ms = received_at_ms

            return {

                "type": "HEARTBEAT_ACK", "protocol_version": PROTOCOL_VERSION,

                "heartbeat_sequence": message.get("heartbeat_sequence"), "agent_id": self.agent_id,

                "received_at_ms": received_at_ms, "ack_at_ms": now_ms(),

            }

        if kind == "TEST":

            return {

                "type": "TEST_ACK", "protocol_version": PROTOCOL_VERSION,

                "correlation_id": message.get("correlation_id"), "status": "READY",

                "agent_id": self.agent_id, "received_at_ms": received_at_ms,

                "ack_at_ms": now_ms(),

            }

        if kind == "REST_WEIGHT_RESPONSE":

            request_id = str(message.get("request_id") or "")

            future = self.pending_rest_weight.pop(request_id, None)

            if future is not None and not future.done():

                future.set_result(message)

            return None

        if kind != "OPPORTUNITY":

            raise ValueError(f"unsupported message type {kind!r}")

        return await self._accept_opportunity(message, received_at_ms, websocket)



    async def _accept_opportunity(self, message: dict[str, Any], received_at_ms: int, websocket):

        correlation_id = str(message.get("correlation_id") or "")

        payload = message.get("payload")

        if not correlation_id or not isinstance(payload, dict):

            raise ValueError("correlation_id and payload are required")

        if correlation_id != str(payload.get("opportunity_id") or ""):

            raise ValueError("correlation_id does not match opportunity_id")

        if message.get("environment") != self.environment:

            raise ValueError("environment mismatch")

        expires_at_ms = int(message.get("expires_at_ms") or 0)

        if expires_at_ms <= 0 or received_at_ms > expires_at_ms:

            self.logger.info(

                "TRANSPORT REJECT agent=%s opportunity_id=%s reason=MESSAGE_EXPIRED received_at_ms=%s expires_at_ms=%s",

                self.agent_id, correlation_id, received_at_ms, expires_at_ms,

            )

            return self._ack(correlation_id, "REJECTED", received_at_ms, "MESSAGE_EXPIRED")

        if self.in_flight_id is not None:

            self.busy_rejected += 1

            self.logger.info(

                "TRANSPORT REJECT agent=%s opportunity_id=%s reason=EXECUTOR_BUSY sequence=%s",

                self.agent_id, correlation_id, message.get("message_sequence"),

            )

            return self._ack(correlation_id, "REJECTED", received_at_ms, "EXECUTOR_BUSY")

        if not self.journal.reserve(correlation_id):

            self.duplicate_rejected += 1

            self.logger.info(

                "TRANSPORT REJECT agent=%s opportunity_id=%s reason=DUPLICATE_OPPORTUNITY sequence=%s",

                self.agent_id, correlation_id, message.get("message_sequence"),

            )

            return self._ack(correlation_id, "REJECTED", received_at_ms, "DUPLICATE_OPPORTUNITY")

        self.in_flight_id = correlation_id

        self.in_flight_validation_mode = str(

            payload.get("execution_validation_mode") or "DEEP_REST_REQUIRED"

        )

        self.in_flight_triangle = str(

            payload.get("triangle")

            or ">".join(str(leg.get("symbol") or "") for leg in payload.get("legs", []))

            or "N/A"

        )

        self.accepted += 1

        self._write_state("BUSY")



        ack = self._ack(correlation_id, "ACCEPTED", received_at_ms)

        sent_ack = await self._send(websocket, ack)

        self.logger.info(

            "TRANSPORT ACCEPT agent=%s opportunity_id=%s inbound_sequence=%s ack_sequence=%s received_at_ms=%s ack_at_ms=%s",

            self.agent_id, correlation_id, message.get("message_sequence"),

            sent_ack.get("message_sequence"), received_at_ms, sent_ack.get("ack_at_ms"),

        )

        self._write_audit(correlation_id, "received", {"envelope": message, "ack": sent_ack})

        asyncio.create_task(

            self._process(correlation_id, payload, message, received_at_ms, websocket),

            name=f"execute-{correlation_id}",

        )

        return None



    def _ack(self, correlation_id: str, status: str, received_at_ms: int,

             reason: str | None = None) -> dict[str, Any]:

        return {

            "type": "ACK", "protocol_version": PROTOCOL_VERSION,

            "correlation_id": correlation_id, "status": status, "reason": reason,

            "agent_id": self.agent_id, "executor_received_at_ms": received_at_ms,

            "ack_at_ms": now_ms(),

        }



    async def _process(self, correlation_id: str, payload: dict[str, Any],

                       envelope: dict[str, Any], received_at_ms: int, websocket) -> None:

        try:

            async with self.busy:

                validation_start_ms = now_ms()

                timing = {

                "scanner_sent_at_ms": int(envelope.get("sent_at_ms") or 0),

                "executor_received_at_ms": received_at_ms,

                "validation_started_at_ms": validation_start_ms,

                "rest_started_at_ms": (

                    validation_start_ms

                    if payload.get("execution_validation_mode") == "DEEP_REST_REQUIRED"

                    else None

                ),

            }

                try:

                    loop = asyncio.get_running_loop()



                    def authorize_rest_weight(requested_weight: int) -> dict[str, Any]:

                        future = asyncio.run_coroutine_threadsafe(

                            self._request_rest_weight(

                                websocket, correlation_id, int(requested_weight),

                            ),

                            loop,

                        )

                        return future.result(timeout=5.0)



                    processor_parameters = inspect.signature(self.processor).parameters

                    if len(processor_parameters) >= 3:

                        outcome = await asyncio.to_thread(

                            self.processor, payload, timing, authorize_rest_weight,

                        )

                    else:

                        outcome = await asyncio.to_thread(self.processor, payload, timing)

                    status = "PASS" if outcome.get("success") else "FAIL"

                    reason = outcome.get("reason") or outcome.get("rest_rejection")

                except Exception as exc:

                    self.logger.exception("Execution processor failed opportunity_id=%s", correlation_id)

                    outcome = {"success": False, "error": str(exc)}

                    status, reason = "FAIL", f"EXECUTION_PROCESSOR_ERROR: {exc}"

                decision_ms = now_ms()

                timing["final_decision_at_ms"] = decision_ms

                timing["receive_to_validation_start_ms"] = validation_start_ms - received_at_ms

                timing["receive_to_rest_start_ms"] = (

                    validation_start_ms - received_at_ms

                    if timing["rest_started_at_ms"] is not None else None

                )

                timing["scanner_send_to_receive_ms"] = max(

                    0, received_at_ms - timing["scanner_sent_at_ms"]

                ) if timing["scanner_sent_at_ms"] else None

                timing["validation_start_to_decision_ms"] = decision_ms - validation_start_ms

                timing["rest_start_to_decision_ms"] = (

                    decision_ms - validation_start_ms

                    if timing["rest_started_at_ms"] is not None else None

                )

                gate1_ms = payload.get("gate1_passed_at_ms")

                timing["gate1_to_executor_receive_ms"] = (

                    received_at_ms - int(gate1_ms) if gate1_ms is not None else None

                )

                for name in ("receive_to_validation_start_ms", "receive_to_rest_start_ms",

                             "scanner_send_to_receive_ms", "validation_start_to_decision_ms",

                             "rest_start_to_decision_ms", "gate1_to_executor_receive_ms"):

                    self.timings.add(name, timing.get(name))

                self.completed += 1

                result = {

                "type": "RESULT", "protocol_version": PROTOCOL_VERSION,

                "correlation_id": correlation_id, "status": status, "reason": reason,

                "agent_id": self.agent_id, "timing": timing, "outcome": outcome,

            }

                self._write_audit(correlation_id, "result", result)

                self._write_state("READY")

                self.logger.info(

                    "TRANSPORT RESULT agent=%s opportunity_id=%s mode=%s status=%s "

                    "receive_to_validation_start_ms=%s validation_to_decision_ms=%s",

                    self.agent_id, correlation_id,

                    payload.get("execution_validation_mode"), status,

                    timing.get("receive_to_validation_start_ms"),

                    timing.get("validation_start_to_decision_ms"),

                )

                try:

                    await self._send(websocket, result)

                except Exception:

                    # The durable audit/ledger is authoritative after ACK. A lost

                    # response must never trigger duplicate execution on reconnect.

                    self.logger.warning("RESULT delivery failed opportunity_id=%s", correlation_id)

        finally:

            if self.in_flight_id == correlation_id:

                self.in_flight_id = None

                self.in_flight_validation_mode = None

                self.in_flight_triangle = None

            self._write_state("READY")



    async def _request_rest_weight(

        self, websocket, correlation_id: str, requested_weight: int,

    ) -> dict[str, Any]:

        """Ask the scanner-owned shared-IP manager for one REST batch."""

        if requested_weight <= 0:

            return {"granted": True, "reason": "NO_WEIGHT_REQUIRED"}

        request_id = f"{correlation_id}:{time.time_ns()}"

        future = asyncio.get_running_loop().create_future()

        self.pending_rest_weight[request_id] = future

        try:

            await self._send(websocket, {

                "type": "REST_WEIGHT_REQUEST",

                "protocol_version": PROTOCOL_VERSION,

                "correlation_id": correlation_id,

                "request_id": request_id,

                "requested_weight": requested_weight,

                "agent_id": self.agent_id,

            })

            response = await asyncio.wait_for(future, timeout=4.0)

            return {

                "granted": response.get("status") == "GRANTED",

                "reason": response.get("reason"),

            }

        except asyncio.TimeoutError:

            return {"granted": False, "reason": "REST_WEIGHT_RESPONSE_TIMEOUT"}

        finally:

            self.pending_rest_weight.pop(request_id, None)



    def _write_audit(self, opportunity_id: str, suffix: str, payload: dict[str, Any]) -> None:

        write_scanner_state(self.audit_dir / f"{opportunity_id}.{suffix}.json", payload)

        if suffix=='result':

            async_audit_writer.append_jsonl(self.audit_dir/'terminal_ledger.jsonl',dict(payload,opportunity_id=opportunity_id,event='TERMINAL_RESULT'))



    def _write_state(self, status: str) -> None:

        self.state_path.parent.mkdir(parents=True, exist_ok=True)

        payload = {

            "status": status, "agent_id": self.agent_id,

            "environment": self.environment, "pid": os.getpid(),

            "started_at_ms": self.started_at_ms, "updated_at_ms": now_ms(),

            "last_activity_at_ms": self.last_activity_ms,

            "last_heartbeat_received_at_ms": self.last_heartbeat_received_ms,

            "last_heartbeat_sequence": self.last_heartbeat_sequence,

            "last_scanner_id": self.last_scanner_id, "busy": self.in_flight_id is not None,

            "in_flight_opportunity_id": self.in_flight_id,

            "in_flight_validation_mode": self.in_flight_validation_mode,

            "in_flight_triangle": self.in_flight_triangle,

            "last_inbound_message_sequence": self.last_inbound_sequence,

            "last_outbound_message_sequence": self.outbound_sequence,

            "accepted": self.accepted, "completed": self.completed,

            "duplicate_rejected": self.duplicate_rejected,

            "busy_rejected": self.busy_rejected,

            "timing_statistics_ms": self.timings.report(),

        }

        payload['audit_writer']=async_audit_writer.snapshot()

        write_scanner_state(self.state_path,payload)

