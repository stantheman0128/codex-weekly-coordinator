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

    def post(self, path, session, batch):
        with closing(http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=15)) as c:
            c.request("POST", path, body=json.dumps({"session": session, "batch": batch}),
                      headers={"Content-Type": "application/json"})
            response = c.getresponse()
            return response.status, json.loads(response.read())

    def decision(self, path, client):
        status, response = self.post(path, *client)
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
        self.assertEqual(self.post("/acquire", *second)[0], 503)
        self.assertEqual(self.decision("/complete", first), "complete")
        self.assertEqual(self.post("/acquire", *second)[0], 503)


if __name__ == "__main__":
    unittest.main(verbosity=2)
