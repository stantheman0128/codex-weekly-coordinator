"""Exercise the real loopback HTTP coordinator with deterministic account quota inputs."""
import http.client
import json
import sqlite3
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
    HOST_A = "a" * 64
    HOST_B = "b" * 64

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Path(temp.name) / "coordination.sqlite"
        self.codex = ControlledCodex()
        self.old_boot_us = (int(time.time()) - 7200) * 1_000_000
        self.new_boot_us = (int(time.time()) - 3600) * 1_000_000
        self.identity = (self.HOST_A, self.old_boot_us)
        self.start()
        self.addCleanup(self.stop)

    def start(self):
        self.server = Server(("127.0.0.1", 0), Handler)
        with patch("usage_server.boot_identity", return_value=self.identity), \
             patch("usage_server.Codex.read", side_effect=AssertionError("startup contacted upstream")):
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

    def restart_on(self, identity):
        self.stop()
        self.identity = identity
        self.start()

    def record_prior_boot_starts(self):
        # Put the simulated old grant times between the two full-boot events.
        started_at = (self.old_boot_us + self.new_boot_us) / 2_000_000
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("UPDATE batches SET started_at=? WHERE finished_at IS NULL", (started_at,))

    def post(self, path, session, batch, limits=None, lifetime=None):
        body = {"session": session, "batch": batch}
        if limits is not None:
            body["limits"] = limits
        if lifetime is not None:
            body["lifetime"] = lifetime
        with closing(http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=15)) as c:
            c.request("POST", path, body=json.dumps(body),
                      headers={"Content-Type": "application/json"})
            response = c.getresponse()
            return response.status, json.loads(response.read())

    def decision(self, path, client, limits=None, lifetime=None):
        if path == "/acquire" and limits is None:
            limits = {"remaining_floor": 20}
        status, response = self.post(path, *client, limits, lifetime)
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

    def test_reboot_migrates_old_database_and_recovers_only_local_work(self):
        self.stop()
        self.db = self.db.with_name("pre-boot-recovery.sqlite")
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("CREATE TABLE batches (session TEXT, batch TEXT, account TEXT NOT NULL, "
                       "started_at REAL NOT NULL, exclusive INTEGER NOT NULL, finished_at REAL, "
                       "task_limits TEXT, PRIMARY KEY(session,batch))")
            db.executemany("INSERT INTO batches VALUES (?, 'b', 'test-account', 100, 0, ?, NULL)",
                           [("legacy-active", None), ("legacy-done", 105.0)])
        self.start()
        self.publish(90)
        for session, lifetime in (("local", "local_boot"), ("remote", "durable"), ("unspecified", None),
                                  ("old-host", "local_boot"), ("missing-host", "local_boot"),
                                  ("missing-boot", "local_boot"), ("invalid-boot", "local_boot"),
                                  ("too-new", "local_boot"), ("out-of-order", "local_boot"),
                                  ("normal-done", "local_boot")):
            self.assertEqual(self.decision("/acquire", (session, "b"), lifetime=lifetime), "grant")
        self.assertEqual(self.decision("/complete", ("normal-done", "b")), "complete")
        self.record_prior_boot_starts()
        with closing(sqlite3.connect(self.db)) as db, db:
            normal_done = db.execute("SELECT finished_at,finish_reason FROM batches WHERE session='normal-done'").fetchone()
            db.execute("UPDATE batches SET host_id=? WHERE session='old-host'", (self.HOST_B,))
            db.execute("UPDATE batches SET host_id=NULL WHERE session='missing-host'")
            db.execute("UPDATE batches SET boot_id=NULL WHERE session='missing-boot'")
            db.execute("UPDATE batches SET boot_id='unusable' WHERE session='invalid-boot'")
            db.execute("UPDATE batches SET started_at=? WHERE session='too-new'", (self.new_boot_us / 1e6 + 5,))
            db.execute("UPDATE batches SET boot_id=? WHERE session='out-of-order'", (self.new_boot_us + 1_000_000,))
        self.codex.fail = True
        self.restart_on((self.HOST_A, self.new_boot_us))
        with closing(sqlite3.connect(self.db)) as db:
            retained = {row[0] for row in db.execute("SELECT session FROM batches WHERE finished_at IS NULL")}
            self.assertEqual(retained, {"legacy-active", "remote", "unspecified", "old-host",
                                        "missing-host", "missing-boot", "invalid-boot", "too-new", "out-of-order"})
            rows = dict((session, (when, reason)) for session, when, reason in
                        db.execute("SELECT session,finished_at,finish_reason FROM batches WHERE finished_at IS NOT NULL"))
            self.assertEqual(set(rows), {"legacy-done", "normal-done", "local"})
            self.assertEqual(rows["legacy-done"][0], 105.0)
            self.assertEqual(rows["normal-done"], normal_done)
            self.assertEqual(rows["local"][1], "host_reboot")
        attempts = self.codex.calls
        status, replay = self.post("/acquire", "local", "b", {"remaining_floor": 20}, "local_boot")
        self.assertEqual((status, replay["decision"], replay["reason"]), (200, "finished", "host_reboot"))
        self.assertEqual(self.codex.calls, attempts)

    def test_local_permit_survives_same_boot_foreign_host_and_unavailable_identity(self):
        owner, waiting = self.clients(2)
        self.assertEqual(self.decision("/acquire", owner, lifetime="local_boot"), "grant")
        self.record_prior_boot_starts()
        for identity in ((self.HOST_A, self.old_boot_us), None, (self.HOST_B, self.new_boot_us),
                         (self.HOST_A, self.old_boot_us - 1_000_000)):
            with self.subTest(identity=identity):
                self.restart_on(identity)
                self.assertEqual(self.decision("/acquire", waiting, lifetime="local_boot"), "wait")
        self.assertEqual(self.decision("/complete", owner), "complete")
        self.restart_on(None)
        self.assertEqual(self.decision("/acquire", waiting, lifetime="local_boot"), "grant")
        self.record_prior_boot_starts()
        self.restart_on((self.HOST_A, self.new_boot_us))
        self.assertEqual(self.decision("/acquire", ("another", "job")), "wait")

    def test_reboot_tombstone_and_late_requests_preserve_new_grant(self):
        owner, waiting = self.clients(2)
        status, _ = self.post("/acquire", *owner, {"remaining_floor": 20}, "invalid")
        self.assertEqual(status, 400)
        self.assertEqual(self.decision("/acquire", owner, lifetime="local_boot"), "grant")
        status, changed = self.post("/acquire", *owner, {"remaining_floor": 20}, "durable")
        self.assertEqual((status, changed["decision"], changed["reason"]), (200, "stop", "lifetime_changed"))
        self.record_prior_boot_starts()
        self.restart_on((self.HOST_A, self.new_boot_us))
        fresh = (owner[0], "new-batch")
        self.assertEqual(self.decision("/acquire", fresh, lifetime="local_boot"), "grant")
        for path, limits, lifetime in (("/complete", None, None), ("/complete", None, None),
                                       ("/acquire", {"remaining_floor": 20}, "local_boot")):
            status, outcome = self.post(path, *owner, limits, lifetime)
            self.assertEqual((status, outcome["decision"], outcome["reason"]), (200, "finished", "host_reboot"))
        self.assertEqual(self.decision("/acquire", waiting), "wait")
        self.assertEqual(self.decision("/complete", fresh), "complete")
        self.assertEqual(self.decision("/acquire", waiting), "grant")

    def test_recovery_write_failure_does_not_partially_release_holders(self):
        self.publish(90)
        for client in self.clients(3):
            self.assertEqual(self.decision("/acquire", client, lifetime="local_boot"), "grant")
        self.record_prior_boot_starts()
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("CREATE TRIGGER interrupt_recovery BEFORE UPDATE ON batches "
                       "WHEN NEW.finish_reason='host_reboot' AND NEW.session='client-1' "
                       "BEGIN SELECT RAISE(ABORT,'injected recovery write failure'); END")
        with patch("usage_server.boot_identity", return_value=(self.HOST_A, self.new_boot_us)):
            try:
                Monitor(15, self.db)
            except sqlite3.DatabaseError:
                pass  # A failed startup and a service retaining all permits are both safe.
        with closing(sqlite3.connect(self.db)) as db:
            active = db.execute("SELECT COUNT(*) FROM batches WHERE finished_at IS NULL").fetchone()[0]
            self.assertEqual(active, 3)


if __name__ == "__main__":
    unittest.main(verbosity=2)
