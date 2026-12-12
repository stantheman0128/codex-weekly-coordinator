"""Weekly reset detection and delivery via real HTTP, an isolated SQLite DB and a controlled provider."""
import http.client
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from usage_server import Handler, Monitor, Server


WEEK = 7 * 24 * 3600


class Provider:
    def __init__(self):
        self.account = "account-a"
        self.used = 85
        self.reset = int(time.time()) + 3 * 24 * 3600
        self.calls = 0
        self.unavailable = False

    def read(self):
        self.calls += 1
        if self.unavailable:
            raise OSError("test provider offline")
        return {
            "accountId": self.account, "ordinaryUsageAllowed": True,
            "rateLimits": {"limitId": "codex", "primary": {
                "windowDurationMins": 10080, "resetsAt": self.reset, "usedPercent": self.used}},
        }


class ResetFixture(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "quota.sqlite"
        self.source = Provider()
        self.first_reset = self.source.reset
        self.following_reset = self.first_reset + WEEK
        self.start()
        self.addCleanup(self.stop)

    def start(self):
        with patch("usage_server.boot_identity", return_value=None):
            self.monitor = Monitor(15, self.path)
        self.monitor.codex = self.source
        self.monitor.sessions = lambda *_: []
        self.monitor.delivery.start = lambda: None
        self.server = Server(("127.0.0.1", 0), Handler)
        self.server.monitor = self.monitor
        self.worker = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02})
        self.worker.start()

    def stop(self):
        self.monitor.stop_polling()
        self.server.shutdown()
        self.server.server_close()
        self.worker.join(5)

    def request(self, path, payload=None):
        with closing(http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=8)) as conn:
            if payload is None:
                conn.request("GET", path)
            else:
                conn.request("POST", path, json.dumps(payload), {"Content-Type": "application/json"})
            reply = conn.getresponse()
            return reply.status, json.loads(reply.read())

    def ok(self, path, payload=None):
        status, body = self.request(path, payload)
        self.assertEqual(status, 200, body)
        return body

    def publish(self, used, reset):
        with self.monitor.lock:
            self.source.used = used
            self.source.reset = reset
            self.monitor.reuse_until = self.monitor.retry_after = 0
        return self.request("/usage")

    def events(self, after=0):
        return self.ok(f"/resets?after={after}&wait=0")["events"]

    def wait_for_observers(self, n):
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            with self.monitor.lock:
                if self.monitor.reset_waiters == n:
                    return
            time.sleep(0.01)
        self.fail(f"{n} pending observer connections did not register")


class ResetTest(ResetFixture):
    def test_early_reset_followed_by_13_seconds_drift_and_legacy_upgrade(self):
        # 49% remaining -> 100% -> 100%, then a restart with only the legacy reset log.
        self.publish(51, self.first_reset)
        sample = self.publish(0, self.following_reset)[1]
        self.assertEqual(sample["latest_reset"]["type"], "early_reset")
        self.publish(0, self.following_reset + 13)
        self.assertIsNone(self.publish(0, self.following_reset + 13)[1]["quota_pending"])
        change, = self.ok("/quota-events")["events"]
        self.assertEqual(change["reset_id"], sample["reset_cursor"])
        self.stop()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DROP TABLE quota_events")
            db.execute("DROP TABLE quota_pending")
        self.start()
        self.assertEqual(self.ok("/quota-events")["events"], [change])
        self.assertEqual(self.ok("/usage")["latest_reset"], sample["latest_reset"])
        self.assertEqual(self.ok("/reset/status")["deliveries"], {})

    def test_refill_and_schedule_are_independent_confirmed_changes(self):
        self.ok("/usage")
        first = self.publish(0, self.first_reset)[1]
        self.assertEqual((first["quota_pending"], self.monitor.poll_interval()), ("quota_refill", 2))
        self.assertEqual(self.ok("/quota-events")["events"], [])  # cache hits never confirm
        self.stop()
        self.start()
        sample = self.ok("/usage")
        self.assertEqual(sample["latest_quota_event"]["refill_points"], 85)
        self.assertEqual((sample["reset_cursor"], sample["quota_pending"]), (0, None))
        self.publish(5, self.first_reset)
        self.publish(3, self.first_reset)
        self.publish(3, self.first_reset)
        self.publish(10, self.first_reset)
        with ThreadPoolExecutor(max_workers=1) as pool:
            waiter = pool.submit(self.ok, "/quota-events?after=2&wait=5")
            self.wait_for_observers(1)
            self.assertEqual(self.publish(10, self.following_reset)[1]["quota_pending"], "reset_time_adjusted")
            self.publish(10, self.following_reset + 13)
            page = waiter.result(timeout=5)
        self.assertEqual((page["cursor"], page["latest_cursor"]), (3, 3))
        self.publish(10, self.following_reset + 13)
        changes = self.ok("/quota-events")["events"]
        self.assertEqual(page["events"], changes[2:])
        self.assertEqual([e["type"] for e in changes], ["quota_refill", "quota_refill", "reset_time_adjusted"])
        self.assertTrue(all(e["reset_id"] is None for e in changes))
        self.assertEqual(self.events(), [])
        self.assertEqual(self.ok("/coordination")["quota_cursor"], 3)

    def test_late_second_signal_can_confirm_one_reset_in_either_order(self):
        self.ok("/usage")
        for _ in range(2):
            self.publish(0, self.first_reset)
        self.publish(1, self.following_reset)
        self.publish(50, self.following_reset)
        for _ in range(2):
            self.publish(50, self.following_reset + WEEK)
        self.publish(1, self.following_reset + WEEK)
        self.publish(1, self.following_reset + WEEK)
        self.assertEqual([e["type"] for e in self.events()], ["early_reset", "early_reset"])
        changes = self.ok("/quota-events")["events"]
        self.assertEqual([e["reset_id"] for e in changes], [None, 1, None, 2])

    def test_return_to_confirmed_marker_after_adjustment_cannot_wake_twice(self):
        self.ok("/usage")
        self.publish(0, self.following_reset)
        self.publish(25, self.following_reset)
        for _ in range(2):
            self.publish(25, self.following_reset - 1200)
        for _ in range(2):
            status, state = self.publish(0, self.following_reset)
            self.assertEqual(status, 200, state)
        self.assertEqual(len(self.events()), 1)
        self.assertEqual(state["latest_quota_event"]["type"], "quota_refill")

    def test_late_evidence_cannot_refill_a_task_started_between_signals(self):
        self.ok("/usage")
        for _ in range(2):
            self.publish(85, self.following_reset)
        limits = {"remaining_floor": 10, "window_reset": self.following_reset}
        client = {"session": "split", "batch": "a"}
        self.assertEqual(self.ok("/acquire", {**client, "limits": limits})["decision"], "grant")
        self.ok("/complete", client)
        self.publish(0, self.following_reset)
        result = self.ok("/acquire", {**client, "batch":"b", "limits":limits})
        self.assertEqual((result["decision"], result["reset_cursor"]), ("stop", 1))

    def test_transient_expired_and_cross_account_signals_do_not_confirm(self):
        self.ok("/usage")
        self.publish(0, self.first_reset)
        self.publish(85, self.first_reset)
        self.publish(85, self.following_reset)
        self.publish(85, self.first_reset)
        self.publish(0, self.first_reset)
        self.source.account = "account-b"
        self.publish(0, self.first_reset)
        self.assertEqual(self.ok("/quota-events")["events"], [])
        self.source.account = "account-a"
        with patch("usage_server.time.time", return_value=time.time()+150):
            self.publish(0, self.first_reset)
            self.assertEqual(self.ok("/quota-events")["events"], [])
        self.publish(85, self.first_reset)
        self.publish(85, self.first_reset - 200)
        self.publish(85, self.first_reset - 200)
        adjustment, = self.ok("/quota-events")["events"]
        self.assertEqual(adjustment["type"], "reset_time_adjusted")
        self.assertEqual(self.events(), [])

    def test_refill_cannot_expand_granted_relative_budget(self):
        self.publish(40, self.first_reset)
        limits = {"remaining_floor": 55, "window_reset": self.first_reset}
        client = {"session": "relative", "batch": "1"}
        self.assertEqual(self.ok("/acquire", {**client, "limits": limits})["decision"], "grant")
        self.ok("/complete", client)
        self.publish(43, self.first_reset)
        for used in (0, 1):
            self.publish(used, self.first_reset)
            grant = self.ok("/acquire", {**client, "batch": "2", "limits": limits})
            self.assertEqual((grant["decision"], grant["exclusive"], grant["effective_remaining_percent"]),
                             ("grant", True, 57-used))
        self.ok("/complete", {**client, "batch": "2"})
        self.stop()
        self.start()
        self.publish(2, self.first_reset)
        stop = self.ok("/acquire", {**client, "batch": "3", "limits": limits})
        self.assertEqual((stop["decision"], stop["reason"], stop["weekly_remaining_percent"]),
                         ("stop", "weekly_floor", 98))
        absolute = {"session": "absolute", "batch": "other", "limits": {"remaining_floor": 55}}
        self.assertEqual(self.ok("/acquire", absolute)["decision"], "grant")

    def test_autonomous_poll_and_four_waiters_share_a_single_upstream_refresh(self):
        self.ok("/usage")
        with ThreadPoolExecutor(max_workers=4) as pool:
            waiting = [pool.submit(self.ok, "/resets?after=0&wait=6") for _ in range(4)]
            self.wait_for_observers(4)
            before = self.source.calls
            with self.monitor.lock:
                self.source.used = 0
                self.source.reset = self.following_reset
                self.monitor.reuse_until = 0
            # Advance only this one background poll; client contention must not add any provider reads.
            with patch.object(self.monitor, "poll_interval", side_effect=lambda: 0.05 if self.source.calls == before else 15):
                self.monitor.start_polling()
                pages = [future.result(timeout=7) for future in waiting]
                self.monitor.stop_polling()
        self.assertEqual(self.source.calls - before, 1)
        event, = pages[0]["events"]
        self.assertTrue(all(page["events"] == [event] and page["cursor"] == event["id"] for page in pages))
        self.assertEqual(self.events(event["id"]), [])

    def test_autonomous_sampling_without_an_http_request(self):
        self.ok("/usage")
        before = self.source.calls
        with self.monitor.lock:
            self.source.used = 1
            self.source.reset = self.following_reset
            self.monitor.reuse_until = 0
        with patch.object(self.monitor, "poll_interval", return_value=0.05):
            self.monitor.start_polling()
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                with self.monitor.lock:
                    if self.source.calls > before:
                        break
                time.sleep(0.01)
            self.monitor.stop_polling()
        self.assertGreater(self.source.calls, before)
        # Observation must already be durable before any other HTTP request can trigger sampling.
        with closing(sqlite3.connect(self.path)) as db:
            count = db.execute("SELECT COUNT(*) FROM reset_events WHERE account=?", (self.source.account,)).fetchone()[0]
        self.assertEqual(count, 1)

    def test_long_poll_does_not_cross_accounts(self):
        self.ok("/usage")
        with ThreadPoolExecutor(max_workers=1) as pool:
            waiting = pool.submit(self.request, "/resets?after=0&wait=6")
            self.wait_for_observers(1)
            self.source.account = "account-b"
            self.publish(75, self.first_reset)
            self.publish(1, self.following_reset)
            status, outcome = waiting.result(timeout=7)
        self.assertEqual(status, 409, outcome)
        self.assertEqual(outcome.get("events", []), [])
        event, = self.events()
        self.assertEqual(event["resets_at"], self.following_reset)

    def test_drift_and_split_evidence_in_both_orders(self):
        self.assertIsNone(self.ok("/usage")["latest_reset"])
        self.publish(84, self.first_reset + 40)
        self.assertEqual(self.events(), [])
        self.publish(1, self.first_reset)  # quota drops before the reset marker changes
        self.assertEqual(self.events(), [])
        self.publish(2, self.following_reset)
        first, = self.events()
        self.assertEqual((first["reason"], first["resets_at"]), ("usage_drop", self.following_reset))

        self.publish(65, self.following_reset)
        next_reset = self.following_reset + WEEK
        self.publish(65, next_reset)  # reset marker changes before the usage reading
        self.assertEqual(self.events(first["id"]), [])
        self.publish(63, next_reset)
        second, = self.events(first["id"])
        self.assertEqual((second["reason"], second["previous_used_percent"], second["resets_at"]),
                         ("usage_drop", 65, next_reset))
        self.assertEqual(second["weekly_remaining_percent"], 37)
        self.assertGreater(second["id"], first["id"])

    def test_expired_window_rolls_even_when_percent_does_not_drop(self):
        old_cutoff = int(time.time()) + 90
        self.publish(44, old_cutoff)
        with patch("usage_server.time.time", return_value=old_cutoff + 2):
            status, sample = self.publish(45, old_cutoff + WEEK)
            self.assertEqual(status, 200, sample)
        event, = self.events()
        self.assertEqual(event["type"], "scheduled_reset")
        self.assertEqual((event["reason"], event["previous_resets_at"], event["resets_at"]),
                         ("window_elapsed", old_cutoff, old_cutoff + WEEK))

    def test_elapsed_reset_at_zero_defers_wakeup_until_allowance_is_available(self):
        old_cutoff = int(time.time()) + 90
        self.publish(100, old_cutoff)
        with patch("usage_server.time.time", return_value=old_cutoff + 1):
            self.publish(100, old_cutoff + WEEK)
        self.assertEqual(self.events(), [])
        with patch("usage_server.time.time", return_value=old_cutoff + 2):
            self.publish(2, old_cutoff + WEEK)
        event, = self.events()
        self.assertEqual(event["weekly_remaining_percent"], 98)

    def test_stale_and_missing_markers_do_not_duplicate_a_reset(self):
        self.ok("/usage")
        self.publish(1, self.following_reset)
        event, = self.events()
        self.publish(93, self.first_reset)  # late response from the old window
        self.publish(92, None)
        self.publish(2, self.following_reset)
        self.publish(1, self.following_reset + 22)
        self.assertEqual(self.events(event["id"]), [])
        self.assertEqual([e["id"] for e in self.events()], [event["id"]])

    def test_migration_ignores_historical_samples_and_reconnects_by_cursor(self):
        self.stop()
        self.path = self.path.with_name("old-install.sqlite")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE samples(account TEXT,at REAL,used INTEGER,reset INTEGER,PRIMARY KEY(account,at))")
            db.executemany("INSERT INTO samples VALUES ('account-a',?,?,?)", [
                (time.time() - WEEK * 2, 90, self.first_reset - WEEK),
                (time.time() - WEEK, 2, self.first_reset),
            ])
        self.start()
        self.publish(1, self.following_reset)
        self.assertEqual(self.events(), [])
        self.publish(85, self.following_reset)
        self.publish(0, self.following_reset + WEEK)
        event, = self.events()
        self.stop()
        self.start()
        self.assertEqual(self.events()[0]["id"], event["id"])
        page = self.ok(f"/resets?after={event['id']}&wait=0")
        self.assertEqual((page["cursor"], page["latest_cursor"], page["events"]), (event["id"], event["id"], []))

    def test_outage_does_not_invent_a_reset_or_trigger_a_retry_per_observer(self):
        self.ok("/usage")
        before = self.source.calls
        self.source.unavailable = True
        self.assertEqual(self.publish(1, self.following_reset)[0], 503)
        with ThreadPoolExecutor(max_workers=4) as pool:
            attempts = [pool.submit(self.request, "/resets?after=0&wait=0") for _ in range(4)]
            self.assertTrue(all(f.result()[0] == 503 for f in attempts))
        self.assertEqual(self.source.calls, before + 1)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM reset_events").fetchone()[0], 0)
        self.source.unavailable = False
        self.publish(1, self.following_reset)
        event, = self.events()
        self.assertEqual(event["reason"], "usage_drop")

    def test_old_client_decisions_keep_the_reset_indicator_and_account_scope(self):
        self.publish(40, self.first_reset)
        ids = {"session": "old-client", "batch": "b"}
        grant = self.ok("/acquire", {**ids, "limits": {"remaining_floor": 20, "window_reset": self.first_reset}})
        self.assertEqual(grant["decision"], "grant")
        self.publish(1, self.following_reset)
        event, = self.events()
        stopped = self.ok("/acquire", {**ids, "limits": {"remaining_floor": 20, "window_reset": self.first_reset}})
        self.assertEqual((stopped["decision"], stopped["reason"]), ("stop", "window_changed"))
        near = {"session": "older-waiting-client", "batch": "w", "limits": {"remaining_floor": 96}}
        waiting = self.ok("/acquire", near)
        self.assertEqual((waiting["decision"], waiting["reset_cursor"]), ("wait", event["id"]))
        self.assertEqual(self.ok("/usage")["latest_reset"]["id"], event["id"])
        self.assertEqual(self.ok("/coordination")["latest_reset"]["id"], event["id"])
        self.assertEqual(stopped["reset_cursor"], event["id"])
        self.assertEqual(stopped["latest_reset"]["id"], event["id"])
        self.source.unavailable = True
        self.assertEqual(self.publish(99, self.following_reset + WEEK)[0], 503)
        finished = self.ok("/complete", ids)
        self.assertEqual((finished["decision"], finished["reset_cursor"]), ("complete", event["id"]))
        self.source.unavailable = False
        self.source.account = "account-b"
        self.publish(60, self.first_reset)
        self.assertEqual(self.events(), [])
        self.publish(2, self.following_reset)
        other, = self.events()
        self.assertNotEqual(other["id"], event["id"])
        replay = self.ok("/complete", ids)
        self.assertEqual((replay["decision"], replay["latest_reset"], replay["reset_cursor"]), ("complete", None, 0))
        self.source.account = "account-a"
        self.publish(2, self.following_reset)
        self.assertEqual([e["id"] for e in self.events()], [event["id"]])


if __name__ == "__main__":
    unittest.main(verbosity=2)
