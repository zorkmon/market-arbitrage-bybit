from __future__ import annotations



import asyncio

import json

from pathlib import Path

import tempfile

import unittest

from unittest.mock import MagicMock, patch



from service import ExecutionAgentService





class FakeWebSocket:

    def __init__(self):

        self.sent: list[dict] = []



    async def send(self, raw: str):

        self.sent.append(json.loads(raw))





def message(kind: str, correlation_id: str = "op-1", **extra):

    row = {"type": kind, "protocol_version": 1, "correlation_id": correlation_id,

           "scanner_id": "scanner-test", "environment": "testnet", **extra}

    return row





class ExecutionAgentServiceTests(unittest.IsolatedAsyncioTestCase):

    def setUp(self):

        self.temp = tempfile.TemporaryDirectory()

        self.base = Path(self.temp.name)

        self.calls: list[str] = []



    def tearDown(self):

        self.temp.cleanup()



    def service(self, processor=None):

        processor = processor or self.processor

        return ExecutionAgentService(

            environment="testnet", agent_id="agent-test", processor=processor,

            journal_path=self.base / "accepted.txt", audit_dir=self.base / "audit",

            state_path=self.base / "state.json",

        )



    def processor(self, payload, timing):

        self.calls.append(payload["opportunity_id"])

        return {"success": True, "rest_status": "PASS"}



    async def test_handshake_heartbeat_and_test_probe(self):

        service, ws = self.service(), FakeWebSocket()

        ready = await service._dispatch(message("HELLO"), 100, ws)

        self.assertEqual("READY", ready["type"])

        heartbeat = await service._dispatch(message("HEARTBEAT", heartbeat_sequence=7), 110, ws)

        self.assertEqual(("HEARTBEAT_ACK", 7),

                         (heartbeat["type"], heartbeat["heartbeat_sequence"]))

        probe = await service._dispatch(message("TEST"), 120, ws)

        self.assertEqual(("TEST_ACK", "READY"), (probe["type"], probe["status"]))



    async def test_heartbeat_is_persisted_and_logged_at_throttled_interval(self):

        logger = MagicMock()

        service = ExecutionAgentService(

            environment="testnet", agent_id="agent-test", processor=self.processor,

            journal_path=self.base / "accepted.txt", audit_dir=self.base / "audit",

            state_path=self.base / "state.json", heartbeat_log_interval_seconds=300,

            logger=logger,

        )

        ws = FakeWebSocket()

        await service._dispatch(message("HELLO"), 100, ws)

        first = await service._dispatch(message("HEARTBEAT", heartbeat_sequence=7), 110, ws)

        await service._send(ws, first)

        await service._dispatch(message("HEARTBEAT", heartbeat_sequence=8), 120, ws)

        state = json.loads((self.base / "state.json").read_text(encoding="utf-8"))

        self.assertEqual((110, 7), (

            state["last_heartbeat_received_at_ms"], state["last_heartbeat_sequence"],

        ))

        logger.info.assert_called_once()



    async def test_accepts_immediately_then_returns_correlated_result(self):

        service, ws = self.service(), FakeWebSocket()

        payload = {"opportunity_id": "op-1", "gate1_passed_at_ms": 90}

        response = await service._dispatch(

            message("OPPORTUNITY", payload=payload, sent_at_ms=95, expires_at_ms=1000), 100, ws,

        )

        self.assertIsNone(response)

        self.assertEqual(("ACK", "ACCEPTED", "op-1"),

                         (ws.sent[0]["type"], ws.sent[0]["status"], ws.sent[0]["correlation_id"]))

        for _ in range(50):

            if len(ws.sent) > 1:

                break

            await asyncio.sleep(0.01)

        self.assertEqual(("RESULT", "PASS", "op-1"),

                         (ws.sent[1]["type"], ws.sent[1]["status"], ws.sent[1]["correlation_id"]))

        self.assertEqual(["op-1"], self.calls)

        self.assertEqual(10, ws.sent[1]["timing"]["gate1_to_executor_receive_ms"])

        for _ in range(20):

            if service.in_flight_id is None:

                break

            await asyncio.sleep(0.005)

        state = json.loads((self.base / "state.json").read_text(encoding="utf-8"))

        self.assertFalse(state["busy"])

        self.assertIsNone(state["in_flight_opportunity_id"])



    async def test_duplicate_is_rejected_before_processing_and_survives_restart(self):

        service, ws = self.service(), FakeWebSocket()

        payload = {"opportunity_id": "op-1"}

        await service._dispatch(message("OPPORTUNITY", payload=payload, expires_at_ms=1000), 100, ws)

        for _ in range(50):

            if self.calls:

                break

            await asyncio.sleep(0.01)

        restarted = self.service()

        duplicate = await restarted._dispatch(

            message("OPPORTUNITY", payload=payload, expires_at_ms=1000), 200, ws,

        )

        self.assertEqual(("REJECTED", "DUPLICATE_OPPORTUNITY"),

                         (duplicate["status"], duplicate["reason"]))

        self.assertEqual(["op-1"], self.calls)



    async def test_busy_rejects_instead_of_queueing(self):

        started = asyncio.Event()

        release = asyncio.Event()



        def slow_processor(payload, timing):

            # The worker thread cannot await asyncio Events; a short blocking

            # function is enough to keep the single-flight lock occupied.

            import time

            time.sleep(0.15)

            return {"success": True}



        service, ws = self.service(slow_processor), FakeWebSocket()

        await service._dispatch(

            message("OPPORTUNITY", "op-1", payload={"opportunity_id": "op-1"}, expires_at_ms=1000), 100, ws,

        )

        for _ in range(50):

            if service.busy.locked():

                break

            await asyncio.sleep(0.005)

        state = json.loads((self.base / "state.json").read_text(encoding="utf-8"))

        self.assertTrue(state["busy"])

        self.assertEqual(state["in_flight_validation_mode"], "DEEP_REST_REQUIRED")

        rejected = await service._dispatch(

            message("OPPORTUNITY", "op-2", payload={"opportunity_id": "op-2"}, expires_at_ms=1000), 110, ws,

        )

        self.assertEqual(("REJECTED", "EXECUTOR_BUSY"),

                         (rejected["status"], rejected["reason"]))



    async def test_environment_and_correlation_must_match(self):

        service, ws = self.service(), FakeWebSocket()

        with self.assertRaisesRegex(ValueError, "correlation_id"):

            await service._dispatch(

                message("OPPORTUNITY", "outer", payload={"opportunity_id": "inner"}, expires_at_ms=1000), 100, ws,

            )

        wrong = message("HELLO")

        wrong["environment"] = "live"

        with self.assertRaisesRegex(ValueError, "environment mismatch"):

            await service._dispatch(wrong, 100, ws)



    async def test_expired_message_is_rejected_before_id_reservation(self):

        service, ws = self.service(), FakeWebSocket()

        expired = await service._dispatch(message(

            "OPPORTUNITY", payload={"opportunity_id": "op-1"}, expires_at_ms=99,

        ), 100, ws)

        self.assertEqual(("REJECTED", "MESSAGE_EXPIRED"),

                         (expired["status"], expired["reason"]))

        self.assertEqual([], self.calls)

        self.assertTrue(service.journal.reserve("op-1"))



    async def test_state_atomic_replace_retries_transient_windows_permission_error(self):

        service = self.service()

        original_replace = Path.replace

        calls = 0



        def transient_replace(path, target):

            nonlocal calls

            calls += 1

            if calls == 1:

                raise PermissionError("transient reader lock")

            return original_replace(path, target)



        with patch.object(Path, "replace", transient_replace):

            service._write_state("READY")

        self.assertEqual(2, calls)

        self.assertEqual("READY", json.loads(service.state_path.read_text())["status"])





if __name__ == "__main__":

    unittest.main()

