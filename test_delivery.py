"""Exercise reset notifications in isolated databases with a mock Codex thread transport."""
import json
import sqlite3
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import UUID

from test_resets import ResetFixture


class DeliveryTest(ResetFixture):
    def setUp(self):
        super().setUp()
        self.notify = Mock(return_value="sent")
        mock_module = patch.dict(sys.modules, {"codex_notify": SimpleNamespace(notify=self.notify)})
        mock_module.start()
        self.addCleanup(mock_module.stop)

    @staticmethod
    def sid(number):
        return str(UUID(int=number))

    def batch(self, number, floor, **limits):
        return {"session": self.sid(number), "batch": f"batch-{number}",
                "limits": {"remaining_floor": floor, **limits}}

    def complete(self, batch):
        return self.ok("/complete", {key: batch[key] for key in ("session", "batch")})

    def register_completed(self, number, **limits):
        body = self.batch(number, 0, **limits)
        self.assertEqual(self.ok("/acquire", body)["decision"], "grant")
        self.assertEqual(self.complete(body)["decision"], "complete")
        return {"session": body["session"]}

    def drain(self):
        while self.monitor.delivery.dispatch():
            pass

    def test_refill_and_time_change_leave_one_shot_wake_intact(self):
        self.publish(85, self.first_reset)
        self.assertEqual(self.ok("/acquire", self.batch(5, 20))["decision"], "stop")
        for _ in range(2):
            self.publish(0, self.first_reset)
        self.publish(90, self.first_reset)
        for _ in range(2):
            self.publish(90, self.following_reset)
        self.drain()
        self.notify.assert_not_called()
        self.assertEqual(self.ok("/reset/status")["listeners"], {"wake": 1})
        self.publish(0, self.following_reset)
        self.publish(0, self.following_reset + 13)
        self.drain()
        self.notify.assert_called_once()
        self.assertTrue(self.notify.call_args.args[5])
        self.assertEqual(self.notify.call_args.args[2], self.events()[0]["id"])
        self.assertEqual(self.ok("/reset/status")["listeners"], {})

    def test_existing_active_wait_and_stopped_client_receive_only_their_mode(self):
        self.publish(75, self.first_reset)
        # Existing coordinator installations can already have an active legacy batch without a listener.
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO batches(session,batch,account,started_at,exclusive,task_limits) "
                       "VALUES (?,?,?, ?,1,?)", (self.sid(1), "old-batch", self.source.account, time.time() - 3600,
                                                 json.dumps({"remaining_floor": 20})))
        self.stop()
        self.start()
        self.assertEqual(self.events(), [])
        self.assertEqual(self.ok("/acquire", self.batch(2, 0))["decision"], "wait")
        self.assertEqual(self.ok("/acquire", self.batch(3, 30))["decision"], "stop")
        self.publish(1, self.following_reset)
        event, = self.events()
        self.drain()
        calls = [c.args for c in self.notify.call_args_list]
        self.assertEqual(len(calls), 3)
        self.assertEqual({c[1]: c[5] for c in calls}, {self.sid(1): False, self.sid(2): False, self.sid(3): True})
        self.assertTrue(all(c[0] == "account-a" and c[2] == event["id"] for c in calls))
        self.assertEqual(self.ok("/reset/status")["deliveries"], {"sent": 3})

    def test_explicit_wait_and_wake_subscriptions_and_opt_out(self):
        self.publish(75, self.first_reset)
        alert = self.register_completed(11)
        resume = self.register_completed(12)
        cancelled = self.register_completed(13)
        muted = self.batch(14, 0)
        self.assertEqual(self.ok("/acquire", muted)["decision"], "grant")
        self.assertEqual(self.ok("/reset/unsubscribe", {"session": muted["session"]})["mode"], "off")
        for data, wake in ((alert, False), (resume, True), (cancelled, True)):
            self.assertEqual(self.ok("/reset/subscribe", {**data, "wake": wake})["mode"],
                             "resume" if wake else "subscribe")
        self.publish(1, self.following_reset)
        self.assertEqual(self.ok("/reset/unsubscribe", cancelled)["mode"], "off")
        self.drain()
        self.assertEqual({c.args[1]: c.args[5] for c in self.notify.call_args_list},
                         {alert["session"]: False, resume["session"]: True})
        self.assertEqual(self.ok("/reset/status")["deliveries"], {"sent": 2, "cancelled": 1})
        self.assertEqual(self.request("/reset/subscribe", {"session": self.sid(999)})[0], 409)

    def test_expiry_before_enqueue_and_before_dispatch(self):
        self.publish(75, self.first_reset)
        deadline = int(time.time()) + 90
        expires_soon = self.register_completed(21, deadline=deadline)
        self.ok("/reset/subscribe", {**expires_soon, "wake": True})
        self.assertEqual(self.ok("/acquire", self.batch(22, 30, deadline=deadline + 20))["decision"], "stop")
        with patch("time.time", return_value=deadline + 1):
            self.publish(1, self.following_reset)
        with patch("time.time", return_value=deadline + 21):
            self.drain()
        self.notify.assert_not_called()
        self.assertEqual(self.ok("/reset/status")["deliveries"], {"expired": 1})

    def test_window_bound_tasks_can_receive_notices_but_not_wake(self):
        self.publish(75, self.first_reset)
        ids = self.register_completed(25, window_reset=self.first_reset)
        self.assertEqual(self.request("/reset/subscribe", {**ids, "wake": True})[0], 409)
        self.assertEqual(self.ok("/acquire", self.batch(26, 30, window_reset=self.first_reset))["decision"], "stop")
        self.publish(1, self.following_reset)
        self.drain()
        self.notify.assert_called_once()
        self.assertFalse(self.notify.call_args.args[5])

    def test_other_logged_in_account_cannot_dispatch_pending_notification(self):
        self.publish(75, self.first_reset)
        self.assertEqual(self.ok("/acquire", self.batch(31, 30))["decision"], "stop")
        self.publish(2, self.following_reset)
        self.source.account = "account-b"
        self.publish(75, self.first_reset)
        self.assertFalse(self.monitor.delivery.dispatch())
        self.assertEqual(self.ok("/reset/status")["deliveries"], {})
        self.notify.assert_not_called()
        self.source.account = "account-a"
        self.publish(2, self.following_reset)
        self.drain()
        self.notify.assert_called_once()
        self.assertEqual(self.notify.call_args.args[:2], ("account-a", self.sid(31)))

    def test_concurrent_claim_and_uncertain_external_effect_are_never_replayed(self):
        self.publish(75, self.first_reset)
        self.ok("/acquire", self.batch(41, 30))
        self.publish(1, self.following_reset)
        entered, release = threading.Event(), threading.Event()

        def uncertain_transport(*args):
            entered.set()
            if not release.wait(4):
                raise AssertionError("test did not release the transport")
            raise TimeoutError("response lost after an external effect")

        self.notify.side_effect = uncertain_transport
        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(self.monitor.delivery.dispatch)
            try:
                self.assertTrue(entered.wait(3))
                self.assertFalse(self.monitor.delivery.dispatch())
            finally:
                release.set()
            self.assertTrue(first.result(timeout=4))
        self.assertEqual(self.ok("/reset/status")["deliveries"], {"uncertain": 1})
        self.stop()
        self.start()
        self.ok("/usage")
        self.drain()
        self.notify.assert_called_once()


if __name__ == "__main__":
    unittest.main(verbosity=2)
