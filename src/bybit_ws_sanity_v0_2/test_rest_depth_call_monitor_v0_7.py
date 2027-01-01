import unittest
import json
import tempfile
from pathlib import Path

from rest_depth_call_monitor import RestDepthCallMonitor, write_monitor_state


class RestDepthCallMonitorTests(unittest.TestCase):
    def test_binance_depth_weights(self):
        self.assertEqual([RestDepthCallMonitor.request_weight(x) for x in (20, 100, 500, 1000)], [5, 5, 25, 50])

    def test_progressive_three_symbol_worst_case_is_240(self):
        total = sum(3 * RestDepthCallMonitor.request_weight(x) for x in (100, 500, 1000))
        self.assertEqual(total, 240)

    def test_local_rolling_limit_blocks_before_call(self):
        monitor = RestDepthCallMonitor(local_weight_limit=50, max_concurrent_requests=2)
        self.assertTrue(monitor.acquire(50, now=0).allowed)
        monitor.complete(200, now=0)
        denied = monitor.acquire(5, now=1)
        self.assertEqual((denied.allowed, denied.reason), (False, "LOCAL_WEIGHT_LIMIT"))
        self.assertTrue(monitor.acquire(5, now=61).allowed)

    def test_only_one_request_can_be_in_flight(self):
        monitor = RestDepthCallMonitor(max_concurrent_requests=1)
        self.assertTrue(monitor.acquire(5, now=0).allowed)
        self.assertEqual(monitor.acquire(5, now=0).reason, "CONCURRENCY_LIMIT")

    def test_batch_reservation_is_atomic_and_bounded(self):
        monitor = RestDepthCallMonitor(local_weight_limit=20, max_concurrent_requests=3)
        self.assertTrue(monitor.acquire_batch([5, 5, 5], now=0).allowed)
        state = monitor.snapshot(now=0)
        self.assertEqual((state["in_flight"], state["permitted"], state["rolling_local_weight"]),
                         (3, 3, 15))
        denied = RestDepthCallMonitor(local_weight_limit=10, max_concurrent_requests=3)
        self.assertEqual(denied.acquire_batch([5, 5, 5], now=0).reason,
                         "LOCAL_WEIGHT_LIMIT")
        self.assertEqual(denied.snapshot(now=0)["in_flight"], 0)

    def test_ip_header_headroom_blocks_before_next_call(self):
        monitor = RestDepthCallMonitor(exchange_weight_limit=6000, header_utilization_limit_percent=70)
        self.assertTrue(monitor.acquire(5, now=0).allowed)
        monitor.complete(200, {"X-MBX-USED-WEIGHT-1M": "4198"}, now=0)
        self.assertEqual(monitor.acquire(5, now=1).reason, "IP_WEIGHT_HEADROOM")
        self.assertTrue(monitor.acquire(5, now=61).allowed)

    def test_429_honors_retry_after(self):
        monitor = RestDepthCallMonitor()
        self.assertTrue(monitor.acquire(5, now=10).allowed)
        monitor.complete(429, {"Retry-After": "30"}, now=10)
        self.assertEqual(monitor.acquire(5, now=39).reason, "RETRY_AFTER")
        self.assertTrue(monitor.acquire(5, now=40).allowed)

    def test_418_is_persistent_hard_stop(self):
        monitor = RestDepthCallMonitor()
        self.assertTrue(monitor.acquire(5, now=0).allowed)
        monitor.complete(418, {"Retry-After": "120"}, now=0)
        self.assertEqual(monitor.acquire(5, now=10000).reason, "HTTP_418_HARD_STOP")
        self.assertTrue(monitor.snapshot(now=10000)["hard_stopped"])

    def test_snapshot_exposes_monitoring_counters(self):
        monitor = RestDepthCallMonitor(local_weight_limit=5)
        self.assertTrue(monitor.acquire(5, now=0).allowed)
        monitor.complete(200, {"X-MBX-USED-WEIGHT-1M": "100"}, now=0)
        monitor.acquire(5, now=1)
        state = monitor.snapshot(now=1)
        self.assertEqual((state["permitted"], state["completed"], state["deferred_local_weight"]), (1, 1, 1))
        self.assertEqual(state["observed_ip_weight"], 100)

    def test_dashboard_state_is_bounded_newest_first_and_atomic(self):
        with tempfile.TemporaryDirectory() as value:
            path = Path(value) / "state" / "rest_depth_fallback_state.json"
            rows = [{"id": index} for index in range(60)]
            write_monitor_state(path, RestDepthCallMonitor(), feature_enabled=False,
                                recent_checks=rows, global_cooldown={
                                    "started_at_utc": "2026-09-16T08:00:00.000Z",
                                    "ends_at_utc": "2026-09-16T08:00:30.000Z",
                                    "duration_seconds": 30,
                                    "deferred_count": 7,
                                }, now=0)
            data = json.loads(path.read_text(encoding="utf-8"))
            self.assertFalse(data["feature_enabled"])
            self.assertEqual(data["global_cooldown"]["deferred_count"], 7)
            self.assertEqual(len(data["recent_checks"]), 50)
            self.assertEqual((data["recent_checks"][0]["id"], data["recent_checks"][-1]["id"]), (59, 10))
            self.assertFalse(path.with_suffix(".json.tmp").exists())


if __name__ == "__main__":
    unittest.main()
