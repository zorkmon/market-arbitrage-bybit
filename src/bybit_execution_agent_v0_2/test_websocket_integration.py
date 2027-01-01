from __future__ import annotations

import asyncio
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest

import websockets

SCANNER_DIR = Path(__file__).resolve().parents[1] / "bybit_ws_sanity_v0_2"
if str(SCANNER_DIR) not in sys.path:
    sys.path.insert(0, str(SCANNER_DIR))

from execution_transport import ExecutionClientPool, ExecutorUnavailable, PersistentExecutionClient
from service import ExecutionAgentService


class WebSocketIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_agent_restart_resets_connection_scoped_receive_sequence(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)

            def new_service(name):
                return ExecutionAgentService(
                    environment="testnet", agent_id=name,
                    processor=lambda payload, timing: {"success": True},
                    journal_path=base / f"{name}.ids", audit_dir=base / f"{name}-audit",
                    state_path=base / f"{name}-state.json",
                )

            first = new_service("agent-before-restart")
            server = await websockets.serve(first.handler, "127.0.0.1", 0, ping_interval=None)
            port = server.sockets[0].getsockname()[1]
            client = PersistentExecutionClient(
                f"ws://127.0.0.1:{port}", "testnet", "scanner-reconnect",
                heartbeat_interval_seconds=0.05, heartbeat_timeout_seconds=0.5,
                reconnect_delay_seconds=0.02,
            )
            try:
                await client.start()
                self.assertTrue(await client.wait_ready(1))
                await client.probe()
                await asyncio.sleep(0.08)
                self.assertGreater(first.outbound_sequence, 1)
                server.close()
                await server.wait_closed()
                for _ in range(50):
                    if not client.ready.is_set():
                        break
                    await asyncio.sleep(0.01)

                restarted = new_service("agent-after-restart")
                server = await websockets.serve(
                    restarted.handler, "127.0.0.1", port, ping_interval=None,
                )
                self.assertTrue(await client.wait_ready(1))
                self.assertGreaterEqual(client.connection_generation, 2)
                probe = await client.probe()
                self.assertEqual("agent-after-restart", probe["agent_id"])
            finally:
                await client.close()
                server.close()
                await server.wait_closed()

    async def test_persistent_handshake_probe_two_opportunities_and_idle_heartbeat(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            calls = []

            def processor(payload, timing):
                calls.append((payload["opportunity_id"], timing["executor_received_at_ms"]))
                return {"success": True, "rest_status": "PASS"}

            service = ExecutionAgentService(
                environment="testnet", agent_id="agent-integration", processor=processor,
                journal_path=base / "ids.txt", audit_dir=base / "audit",
                state_path=base / "state.json",
            )
            async with websockets.serve(service.handler, "127.0.0.1", 0, ping_interval=None) as server:
                port = server.sockets[0].getsockname()[1]
                client = PersistentExecutionClient(
                    f"ws://127.0.0.1:{port}", "testnet", "scanner-integration",
                    heartbeat_interval_seconds=0.05, heartbeat_timeout_seconds=0.5,
                    ack_timeout_seconds=0.25, reconnect_delay_seconds=0.05,
                )
                await client.start()
                self.assertTrue(await client.wait_ready(1))
                probe = await client.probe()
                self.assertEqual("READY", probe["status"])
                initial_generation = client.connection_generation

                for index in (1, 2):
                    now = int(time.time() * 1000)
                    submission = await client.submit({
                        "opportunity_id": f"op-{index}", "gate1_passed_at_ms": now,
                    })
                    self.assertEqual("ACCEPTED", submission.ack["status"])
                    result = await asyncio.wait_for(submission.result, 1)
                    self.assertEqual("PASS", result["status"])

                # No reconnect/process relaunch between messages; idle heartbeat
                # subsequently proves the same channel remains alive.
                self.assertEqual(initial_generation, client.connection_generation)
                await asyncio.sleep(0.12)
                self.assertIsNotNone(client.last_heartbeat_ack_ms)
                self.assertEqual(["op-1", "op-2"], [row[0] for row in calls])
                await client.close()

    async def test_opportunity_activity_postpones_idle_heartbeat(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            service = ExecutionAgentService(
                environment="testnet", agent_id="agent-idle-timer",
                processor=lambda payload, timing: {"success": True, "rest_status": "PASS"},
                journal_path=base / "ids.txt", audit_dir=base / "audit",
                state_path=base / "state.json",
            )
            async with websockets.serve(service.handler, "127.0.0.1", 0, ping_interval=None) as server:
                port = server.sockets[0].getsockname()[1]
                client = PersistentExecutionClient(
                    f"ws://127.0.0.1:{port}", "testnet", "scanner-idle-timer",
                    heartbeat_interval_seconds=0.2, heartbeat_timeout_seconds=0.5,
                    ack_timeout_seconds=0.25, reconnect_delay_seconds=0.05,
                )
                await client.start()
                self.assertTrue(await client.wait_ready(1))
                submission = await client.submit({
                    "opportunity_id": "op-resets-idle-timer",
                    "gate1_passed_at_ms": int(time.time() * 1000),
                })
                await asyncio.wait_for(submission.result, 1)

                # The opportunity ACK/result reset the same idle timer, so no
                # redundant heartbeat is sent during the next 100 ms.
                await asyncio.sleep(0.1)
                self.assertIsNone(service.last_heartbeat_received_ms)
                health = client.health()
                self.assertEqual("OPPORTUNITY", health["last_sent_message_type"])
                self.assertEqual("RESULT", health["last_received_message_type"])
                self.assertIsNotNone(health["last_sent_at_ms"])
                self.assertIsNotNone(health["last_received_at_ms"])

                for _ in range(40):
                    if service.last_heartbeat_received_ms is not None:
                        break
                    await asyncio.sleep(0.01)
                self.assertIsNotNone(service.last_heartbeat_received_ms)
                cache = ExecutionClientPool([client]).health()["agent_activity_cache"]
                self.assertIn("agent-idle-timer", cache)
                await client.close()

    async def test_two_agent_pool_records_exact_agent_and_blocks_scanner_duplicate(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            services = []
            servers = []
            clients = []
            try:
                for index in (1, 2):
                    service = ExecutionAgentService(
                        environment="testnet", agent_id=f"agent-{index}",
                        processor=lambda payload, timing: {"success": True},
                        journal_path=base / f"agent-{index}.ids",
                        audit_dir=base / f"agent-{index}-audit",
                        state_path=base / f"agent-{index}-state.json",
                    )
                    server = await websockets.serve(service.handler, "127.0.0.1", 0,
                                                    ping_interval=None)
                    port = server.sockets[0].getsockname()[1]
                    services.append(service)
                    servers.append(server)
                    clients.append(PersistentExecutionClient(
                        f"ws://127.0.0.1:{port}", "testnet", "scanner-pool",
                        heartbeat_interval_seconds=1, heartbeat_timeout_seconds=3,
                    ))
                route_file = base / "routes.jsonl"
                pool = ExecutionClientPool(clients, route_file)
                await pool.start()
                self.assertTrue(await pool.wait_ready(1))
                accepted_agents = []
                for opportunity_id in ("pool-1", "pool-2"):
                    submission = await pool.submit({"opportunity_id": opportunity_id})
                    accepted_agents.append(submission.ack["agent_id"])
                    await asyncio.wait_for(submission.result, 1)
                self.assertEqual(["agent-1", "agent-2"], accepted_agents)
                self.assertEqual("agent-1", pool.routes["pool-1"]["execution_agent_id"])
                self.assertEqual("agent-2", pool.routes["pool-2"]["execution_agent_id"])
                with self.assertRaisesRegex(ExecutorUnavailable, "DUPLICATE_OPPORTUNITY"):
                    await pool.submit({"opportunity_id": "pool-1"})
                restored = ExecutionClientPool(clients, route_file)
                self.assertEqual("agent-2", restored.routes["pool-2"]["execution_agent_id"])
                await pool.close()
            finally:
                for server in servers:
                    server.close()
                await asyncio.gather(*(server.wait_closed() for server in servers))

    async def test_three_agent_burst_round_robins_and_shared_weight_budget_rejects_fourth(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            release = threading.Event()
            servers = []
            clients = []

            def processor(payload, timing):
                release.wait(2)
                return {"success": True, "rest_status": "PASS"}

            try:
                for index in (1, 2, 3):
                    service = ExecutionAgentService(
                        environment="testnet", agent_id=f"executor-{index}",
                        processor=processor,
                        journal_path=base / f"executor-{index}.ids",
                        audit_dir=base / f"executor-{index}-audit",
                        state_path=base / f"executor-{index}-state.json",
                    )
                    server = await websockets.serve(
                        service.handler, "127.0.0.1", 0, ping_interval=None,
                    )
                    servers.append(server)
                    port = server.sockets[0].getsockname()[1]
                    clients.append(PersistentExecutionClient(
                        f"ws://127.0.0.1:{port}", "testnet", "scanner-burst",
                        heartbeat_interval_seconds=1, heartbeat_timeout_seconds=3,
                    ))
                pool = ExecutionClientPool(
                    clients, base / "routes.jsonl",
                    rest_weight_limit_per_minute=45,
                    rest_weight_per_opportunity=15,
                )
                await pool.start()
                self.assertTrue(await pool.wait_ready(1))
                submissions = [
                    await pool.submit({"opportunity_id": f"burst-{index}"})
                    for index in (1, 2, 3)
                ]
                self.assertEqual(
                    ["executor-1", "executor-2", "executor-3"],
                    [submission.ack["agent_id"] for submission in submissions],
                )
                with self.assertRaisesRegex(ExecutorUnavailable, "EXECUTOR_RATE_LIMITED"):
                    await pool.submit({"opportunity_id": "burst-4"})
                self.assertEqual(45, pool.health()["rest_weight_used"])
                self.assertEqual(1, pool.health()["rate_limit_rejections"])
                release.set()
                await asyncio.gather(*(
                    asyncio.wait_for(submission.result, 1) for submission in submissions
                ))
                await pool.close()
            finally:
                release.set()
                for server in servers:
                    server.close()
                await asyncio.gather(*(server.wait_closed() for server in servers))


if __name__ == "__main__":
    unittest.main()
