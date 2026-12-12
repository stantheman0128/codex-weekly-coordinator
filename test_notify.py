"""Thread state and queue guards using only disposable local records."""
import os
from pathlib import Path
from contextlib import closing
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

import codex_notify


class ThreadTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.sid = str(uuid4())
        self.home = Path(tmp.name)
        self.now = time.time()
        self.sql("state_5", "CREATE TABLE threads(id,creator_account_id,archived)")
        self.sql("state_5", "INSERT INTO threads VALUES (?,'a',0)", self.sid)
        self.sql("thread_history_1", "CREATE TABLE thread_turns(thread_id,status,started_at,rollout_ordinal)")
        self.sql("thread_history_1", "INSERT INTO thread_turns VALUES (?,'completed',?,1)", self.sid, self.now - 30)
        self.sql("queue_1", "CREATE TABLE queued_items(thread_id,payload_json)")
        self.sql("goals_1", "CREATE TABLE thread_goals(thread_id,status)")

    def sql(self, name, stmt, *args):
        with closing(sqlite3.connect(self.home / (name + ".sqlite"))) as db, db:
            db.execute(stmt, args)

    def check(self, account="a"):
        return codex_notify.eligible(self.home, account, self.sid, self.now)

    def test_owner_interrupt_archive_and_newer_turn(self):
        self.assertIsNone(self.check("b"))
        self.assertEqual(self.check(), "completed")
        self.sql("state_5", "UPDATE threads SET archived=1")
        self.assertIsNone(self.check())
        self.sql("state_5", "UPDATE threads SET archived=0")
        self.sql("thread_history_1", "UPDATE thread_turns SET status='interrupted'")
        self.assertIsNone(self.check())
        self.sql("thread_history_1", "INSERT INTO thread_turns VALUES (?,'completed',?,2)", self.sid, self.now + 3)
        self.assertIsNone(self.check())

    def test_no_reopening_inactive_goals(self):
        self.sql("goals_1", "INSERT INTO thread_goals VALUES (?,'paused')", self.sid)
        for status in ["paused", "complete", "blocked"]:
            self.sql("goals_1", "UPDATE thread_goals SET status=?", status)
            self.assertIsNone(self.check())

    def test_live_notice_no_parallel_turn_and_unrelated_queue(self):
        def send():
            return codex_notify.notify("a", self.sid, 1, 95, int(self.now) + 500, True, None, self.now)
        self.sql("queue_1", "INSERT INTO queued_items VALUES (?, 'other')", self.sid)
        with patch.dict(os.environ, CODEX_HOME=str(self.home)), patch("codex_notify.shutil.which", return_value="cli"), \
             patch("codex_notify.subprocess.run") as run, patch("codex_notify.resume") as resume:
            self.assertEqual(send(), "busy_queue")
            run.assert_not_called()
            self.sql("thread_history_1", "UPDATE thread_turns SET status='inProgress'")
            run.return_value.returncode = 0
            self.assertEqual(send(), "queued")
            self.assertNotIn("--resume", run.call_args.args[0])
            resume.assert_not_called()
