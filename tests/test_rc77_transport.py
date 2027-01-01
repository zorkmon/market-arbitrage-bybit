from __future__ import annotations



import asyncio

from pathlib import Path

import sys

import tempfile

import threading

import time

import unittest



import websockets



SCANNER_DIR = Path(__file__).resolve().parents[1] / "src/bybit_ws_sanity_v0_2"

if str(SCANNER_DIR) not in sys.path:

    sys.path.insert(0, str(SCANNER_DIR))



from execution_transport import (

    ExecutionClientPool, ExecutorUnavailable, PersistentExecutionClient, Submission,

)

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src/bybit_execution_agent_v0_2"))

from service import ExecutionAgentService







AGENT_DIR=Path(__file__).resolve().parents[1]/"src/bybit_execution_agent_v0_2"

sys.path.insert(0,str(AGENT_DIR))



class RC77TransportTests(unittest.IsolatedAsyncioTestCase):

    def test_four_depth100_candidates_reserve_actual_initial_batch_not_worst_case(self):

        async def scenario():

            class ReadyClient:

                uri = "ws://executor-1"

                def __init__(self):

                    self.ready = asyncio.Event(); self.ready.set()

                async def submit(self, payload):

                    loop = asyncio.get_running_loop()

                    result = loop.create_future(); result.set_result({

                        "type": "RESULT", "outcome": {"rest_request_weight": 15},

                    })

                    return Submission(payload["opportunity_id"], {

                        "status": "ACCEPTED", "agent_id": "executor-1",

                        "ack_at_ms": 1, "message_sequence": 1,

                    }, result)

                def health(self): return {"agent_id": "executor-1", "uri": self.uri}



            pool = ExecutionClientPool(

                [ReadyClient()], rest_weight_limit_per_minute=60,

                rest_weight_per_opportunity=15,

            )

            await pool.submit({"opportunity_id": "fast", "execution_rest_weight_budget": 0})

            self.assertEqual(pool.health()["rest_weight_used"], 0)

            submissions = []

            for index in range(1, 5):

                submissions.append(await pool.submit({

                    "opportunity_id": f"fallback-{index}",

                    "execution_rest_weight_budget": 15,

                }))

            self.assertEqual(pool.health()["rest_weight_used"], 60)

            with self.assertRaisesRegex(ExecutorUnavailable, "EXECUTOR_RATE_LIMITED"):

                await pool.submit({"opportunity_id": "fallback-5",

                                   "execution_rest_weight_budget": 15})

            await asyncio.gather(*(item.result for item in submissions))

            await asyncio.sleep(0)

            self.assertEqual(pool.health()["rest_weight_used"], 60)



        asyncio.run(scenario())



    def test_pool_reconciles_inflight_reservation_to_agent_reported_weight(self):

        async def scenario():

            class ReadyClient:

                uri = "ws://executor-1"



                def __init__(self):

                    self.ready = asyncio.Event()

                    self.ready.set()



                async def submit(self, payload):

                    loop = asyncio.get_running_loop()

                    result = loop.create_future()

                    result.set_result({

                        "type": "RESULT",

                        "outcome": {"rest_request_weight": 15},

                    })

                    return Submission(payload["opportunity_id"], {

                            "status": "ACCEPTED", "agent_id": "executor-1",

                            "ack_at_ms": 1, "message_sequence": 1,

                        }, result)



                async def close(self):

                    return None



                def health(self):

                    return {"agent_id": "executor-1", "uri": self.uri}



            pool = ExecutionClientPool(

                [ReadyClient()], rest_weight_limit_per_minute=480,

                rest_weight_per_opportunity=15,

            )

            first = await pool.submit({

                "opportunity_id": "fallback-1",

                "execution_rest_weight_budget": 15,

            })

            await pool._handle_rest_weight_request("fallback-1", 75)

            await pool._handle_rest_weight_request("fallback-1", 150)

            self.assertEqual(pool.health()["rest_weight_used"], 240)

            await first.result

            await asyncio.sleep(0)

            self.assertEqual(pool.health()["rest_weight_used"], 15)



            second = await pool.submit({

                "opportunity_id": "fallback-2",

                "execution_rest_weight_budget": 15,

            })

            self.assertEqual(pool.health()["rest_weight_used"], 30)

            await second.result

            await asyncio.sleep(0)

            self.assertEqual(pool.health()["rest_weight_used"], 30)

            await pool.close()



        asyncio.run(scenario())



    async def test_executor_requests_incremental_weight_from_scanner_before_escalation(self):

        with tempfile.TemporaryDirectory() as temporary:

            base = Path(temporary)



            def processor(payload, timing, authorize_rest_weight):

                decision = authorize_rest_weight(75)

                return {

                    "success": bool(decision["granted"]),

                    "rest_request_weight": 90,

                    "authorization": decision,

                }



            service = ExecutionAgentService(

                environment="testnet", agent_id="executor-1", processor=processor,

                journal_path=base / "ids", audit_dir=base / "audit",

                state_path=base / "state.json",

            )

            server = await websockets.serve(

                service.handler, "127.0.0.1", 0, ping_interval=None,

            )

            port = server.sockets[0].getsockname()[1]

            client = PersistentExecutionClient(

                f"ws://127.0.0.1:{port}", "testnet", "scanner-weight",

                heartbeat_interval_seconds=1, heartbeat_timeout_seconds=3,

            )

            pool = ExecutionClientPool(

                [client], rest_weight_limit_per_minute=90,

                rest_weight_per_opportunity=15,

            )

            try:

                await pool.start()

                self.assertTrue(await pool.wait_ready(1))

                submission = await pool.submit({

                    "opportunity_id": "incremental-1",

                    "execution_rest_weight_budget": 15,

                    "execution_validation_mode": "DEEP_REST_REQUIRED",

                })

                result = await asyncio.wait_for(submission.result, 2)

                self.assertEqual(result["status"], "PASS")

                self.assertTrue(result["outcome"]["authorization"]["granted"])

                await asyncio.sleep(0)

                self.assertEqual(pool.health()["rest_weight_used"], 90)

                self.assertEqual(pool.health()["rate_limit_rejections"], 0)

            finally:

                await pool.close()

                server.close()

                await server.wait_closed()



