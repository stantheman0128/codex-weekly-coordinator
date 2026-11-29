"""Exercise the real loopback HTTP coordinator with deterministic account quota inputs."""
import http.client
import json
import sys
import tempfile
import threading
import time
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch


sys.dont_write_bytecode = True
from usage_server import Handler, Monitor, Server


class ControlledCodex:
    def __init__(self):
        self.remaining = 25
        self.reset = int(time.time()) + 3600
        self.fail = False
        self.calls = 0

    def read(self):
        self.calls += 1
        if self.fail:
            raise OSError("simulated upstream outage")
        return {
            "accountId": "test-account", "ordinaryUsageAllowed": True,
            "rateLimits": {
                "limitId": "codex",
                "primary": {"windowDurationMins": 10080, "resetsAt": self.reset,
                            "usedPercent": 100 - self.remaining},
                "secondary": None,
            },
        }


class CoordinationTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Path(temp.name) / "coordination.sqlite"
        self.codex = ControlledCodex()
        self.start()
        self.addCleanup(self.stop)

    def start(self):
        self.server = Server(("127.0.0.1", 0), Handler)
        self.monitor = Monitor(15, self.db)
        self.monitor.sessions = lambda *_: []
        self.monitor.codex = self.codex
        self.server.monitor = self.monitor
        self.worker = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02})
        self.worker.start()

    def stop(self):
        self.server.shutdown()
        self.worker.join(5)
        self.server.server_close()

    def publish(self, remaining):
        self.codex.remaining = remaining
        self.monitor.reuse_until = 0

    def post(self, path, session, batch, limits=None):
        body = {"session": session, "batch": batch}
        if limits is not None:
            body["limits"] = limits
        with closing(http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=15)) as c:
            c.request("POST", path, body=json.dumps(body),
                      headers={"Content-Type": "application/json"})
            response = c.getresponse()
            return response.status, json.loads(response.read())

    def decision(self, path, client, limits=None):
        if path == "/acquire" and limits is None:
            limits = {"remaining_floor": 20}
        status, response = self.post(path, *client, limits)
        self.assertEqual(status, 200, response)
        return response["decision"]

    def wave(self, clients):
        barrier = threading.Barrier(len(clients), timeout=15)

        def acquire(client):
            barrier.wait()
            return client, self.decision("/acquire", client)

        with ThreadPoolExecutor(max_workers=len(clients)) as pool:
            return dict(pool.map(acquire, clients))

    @staticmethod
    def clients(n):
        return [(f"client-{i}", f"batch-{i}") for i in range(n)]

    def test_twenty_simultaneous_then_release_and_repeat(self):
        clients = self.clients(20)
        first = self.wave(clients)
        self.assertEqual(Counter(first.values()), {"grant": 1, "wait": 19})
        winner = next(c for c in clients if first[c] == "grant")
        self.assertEqual(self.decision("/acquire", winner), "grant")
        self.assertEqual(self.decision("/complete", winner), "complete")
        self.assertEqual(self.decision("/complete", winner), "complete")
        second = self.wave(clients)
        self.assertEqual(Counter(second.values()), {"grant": 1, "wait": 18, "finished": 1})
        self.assertEqual(second[winner], "finished")
        print("25%: simultaneous HTTP wave", dict(Counter(first.values())),
              "after completing winning batch", dict(Counter(second.values())), flush=True)

    def test_existing_parallel_batches_drain(self):
        self.publish(26)
        clients = self.clients(5)
        self.assertEqual(Counter(self.wave(clients).values()), {"grant": 5})
        self.publish(24)
        new = ("newcomer", "next-batch")
        for old in clients:
            self.assertEqual(self.decision("/acquire", new), "wait")
            self.assertEqual(self.decision("/complete", old), "complete")
        self.assertEqual(self.decision("/acquire", new), "grant")

    def test_stop_and_fresh_check_after_exclusive_release(self):
        self.publish(21)
        first, second = self.clients(2)
        self.assertEqual(self.decision("/acquire", first), "grant")
        self.assertEqual(self.decision("/acquire", second), "wait")
        # Simulate another user of the same account dropping its remaining quota.
        # Deliberately leave the monitor's existing snapshot within the cache TTL.
        self.codex.remaining = 20
        self.assertEqual(self.decision("/complete", first), "complete")
        self.assertEqual(Counter(self.wave(self.clients(20)[1:]).values()), {"stop": 19})
        self.publish(19)
        self.assertEqual(self.decision("/acquire", second), "stop")

    def test_restart_and_old_complete_cannot_release_new_holder(self):
        first, second, third = self.clients(3)
        self.assertEqual(self.decision("/acquire", first), "grant")
        self.stop()
        self.start()
        self.assertEqual(self.decision("/acquire", second), "wait")
        self.assertEqual(self.decision("/acquire", first), "grant")
        self.assertEqual(self.decision("/complete", first), "complete")
        self.assertEqual(self.decision("/acquire", second), "grant")
        self.assertEqual(self.decision("/complete", first), "complete")
        self.assertEqual(self.decision("/acquire", third), "wait")
        self.assertEqual(self.decision("/acquire", first), "finished")

    def test_outage_denies_new_work_and_allows_completion(self):
        first, second = self.clients(2)
        self.assertEqual(self.decision("/acquire", first), "grant")
        self.codex.fail = True
        self.monitor.reuse_until = 0
        self.assertEqual(self.post("/acquire", *second, {"remaining_floor": 20})[0], 503)
        self.assertEqual(self.decision("/complete", first), "complete")
        self.assertEqual(self.post("/acquire", *second, {"remaining_floor": 20})[0], 503)
        status, response = self.post("/acquire", *second, {"deadline": int(time.time())})
        self.assertEqual((status, response["decision"], response["reason"]), (200, "stop", "deadline"))

    def test_different_remaining_floors_at_same_quota(self):
        self.publish(18)
        high, low, deadline_only = self.clients(3)
        self.assertEqual(self.decision("/acquire", high, {"remaining_floor": 30}), "stop")
        self.assertEqual(self.decision("/acquire", low, {"remaining_floor": 5}), "grant")
        deadline = int(time.time()) + 3600
        self.assertEqual(self.decision("/acquire", deadline_only, {"deadline": deadline}), "grant")

    def test_floor_selects_five_point_serialization_band(self):
        floor = {"remaining_floor": 60}
        first, second = self.clients(2)
        self.publish(66)
        self.assertEqual(self.decision("/acquire", first, floor), "grant")
        self.assertEqual(self.decision("/acquire", second, floor), "grant")
        self.decision("/complete", first)
        self.decision("/complete", second)
        first, second = ("a", "new-1"), ("b", "new-2")
        self.publish(65)
        self.assertEqual(self.decision("/acquire", first, floor), "grant")
        self.assertEqual(self.decision("/acquire", second, {"remaining_floor": 5}), "wait")
        self.decision("/complete", first)
        self.assertEqual(self.decision("/acquire", second, {"remaining_floor": 5}), "grant")

    def test_active_task_enters_its_band_while_another_task_requests_work(self):
        first, second = self.clients(2)
        self.publish(88)
        self.assertEqual(self.decision("/acquire", first, {"remaining_floor": 80}), "grant")
        self.publish(85)
        self.assertEqual(self.decision("/acquire", second, {"remaining_floor": 7}), "wait")
        self.decision("/complete", first)
        self.assertEqual(self.decision("/acquire", second, {"remaining_floor": 7}), "grant")

    def test_deadline_and_floor_each_stop_a_batch(self):
        self.publish(80)
        first, second, third = self.clients(3)
        now = int(time.time())
        self.assertEqual(self.decision("/acquire", first, {"remaining_floor": 7, "deadline": now}), "stop")
        self.assertEqual(self.decision("/acquire", second, {"remaining_floor": 80, "deadline": now + 3600}), "stop")
        self.assertEqual(self.decision("/acquire", third, {"deadline": now + 3600}), "grant")

    def test_replay_retains_original_limits_and_checks_deadline(self):
        client = ("deadline-session", "original-batch")
        deadline = int(time.time()) + 3600
        limits = {"deadline": deadline, "remaining_floor": 10}
        self.assertEqual(self.decision("/acquire", client, limits), "grant")
        self.stop()
        self.start()
        status, response = self.post("/acquire", *client, {"deadline": deadline + 3600, "remaining_floor": 10})
        self.assertEqual((status, response["decision"], response["reason"]), (200, "stop", "limits_changed"))
        # Replaying a committed grant after its deadline must not authorize new work.
        with patch("usage_server.time.time", return_value=deadline):
            self.assertEqual(self.decision("/acquire", client, limits), "stop")
        self.assertEqual(self.decision("/complete", client), "complete")

    def test_fixed_relative_floor_and_window_rollover(self):
        baseline = 72
        allowed_points = 7
        limits = {"remaining_floor": baseline - allowed_points, "window_reset": self.codex.reset}
        self.publish(baseline)
        first, second, third = self.clients(3)
        self.assertEqual(self.decision("/acquire", first, limits), "grant")
        self.decision("/complete", first)
        self.publish(65)
        self.assertEqual(self.decision("/acquire", second, limits), "stop")
        self.codex.reset += 7 * 24 * 3600
        self.publish(100)
        status, response = self.post("/acquire", *third, limits)
        self.assertEqual((status, response["decision"], response["reason"]), (200, "stop", "window_changed"))

    def test_missing_or_malformed_limits_never_open_batch(self):
        client = ("example", "batch")
        for limits in (None, {}, {"window_reset": self.codex.reset}, {"remaining_floor": True},
                       {"remaining_floor": 101}, {"remaining_floor": -1}, {"remaining_floor": 2.5}):
            with self.subTest(limits=limits):
                status, response = self.post("/acquire", *client, limits)
                self.assertTrue(400 <= status < 500, (status, response))
        self.assertEqual(self.decision("/acquire", client, {"remaining_floor": 10}), "grant")


if __name__ == "__main__":
    unittest.main(verbosity=2)
