"""Persist notification intent in the same transaction as the weekly reset."""
from contextlib import closing
import json
import sqlite3
import sys
import threading
import time
from uuid import UUID


def valid_thread(value):
    try:
        return isinstance(value, str) and value == str(UUID(value))
    except ValueError:
        return False


class ResetDelivery:
    def __init__(self, history):
        self.history = history
        self.account = None
        self.signal = threading.Event()
        self.stopping = threading.Event()
        self.worker = None
        with closing(sqlite3.connect(history)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS reset_listeners (account TEXT, session TEXT, "
                       "mode TEXT NOT NULL, until_at REAL, registered REAL, PRIMARY KEY(account,session))")
            db.execute("CREATE TABLE IF NOT EXISTS reset_outbox (account TEXT, session TEXT, event_id INTEGER, "
                       "wake INTEGER, deadline REAL, state TEXT, updated REAL, registered REAL, PRIMARY KEY(account,session,event_id))")

    def record(self, account, session, batch, limits, result):
        if not valid_thread(session) or result["decision"] not in ("grant", "stop", "wait"):
            return
        decision = result["decision"]
        deadline = (limits or {}).get("deadline")
        now = time.time()
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT mode FROM reset_listeners WHERE account=? AND session=?",
                             (account, session)).fetchone()
            if old and old[0] == "off":
                return
            if decision == "wait":
                mode, until = "wait", min(deadline or now + 180, now + 180)
            elif decision == "stop" and result.get("reason") in ("weekly_floor", "ordinary_usage_unavailable"):
                mode, until = ("subscribe" if "window_reset" in limits else "wake"), deadline
            elif decision == "grant" and not result.get("replayed"):
                db.execute("DELETE FROM reset_listeners WHERE account=? AND session=? AND mode IN ('wait','wake','resume')",
                           (account, session))
                return
            elif decision == "stop" and result.get("reason") in ("deadline", "window_changed"):
                db.execute("DELETE FROM reset_listeners WHERE account=? AND session=? AND mode IN ('wait','wake','resume')",
                           (account, session))
                return
            else:
                return
            if old and old[0] in ("subscribe", "resume"):
                return
            db.execute("INSERT OR REPLACE INTO reset_listeners VALUES (?,?,?,?,?)", (account, session, mode, until, now))

    def observe(self, db, account, event):
        now = time.time()
        targets = {}
        for sid, raw in db.execute("SELECT session,task_limits FROM batches WHERE account=? AND finished_at IS NULL",
                                   (account,)):
            deadline = json.loads(raw or "{}").get("deadline")
            if valid_thread(sid) and (deadline is None or deadline > now):
                targets[sid] = (False, deadline, None)
        for sid, mode, until, registered in db.execute("SELECT session,mode,until_at,registered FROM reset_listeners WHERE account=?",
                                          (account,)):
            if mode == "off":
                targets.pop(sid, None)
            elif (until is None or until > now) and sid not in targets:
                targets[sid] = (mode in ("wake", "resume"), until, registered)
        for sid, (wake, deadline, registered) in targets.items():
            db.execute("INSERT OR IGNORE INTO reset_outbox VALUES (?,?,?,?,?,'pending',?,?)",
                       (account, sid, event["id"], int(wake), deadline, now, registered))
        db.execute("DELETE FROM reset_listeners WHERE account=? AND mode!='off'", (account,))
        self.signal.set()

    def handle(self, path, data, account):
        with closing(sqlite3.connect(self.history)) as db, db:
            if path == "/reset/status" and data is None:
                counts = dict(db.execute("SELECT state,count(*) FROM reset_outbox WHERE account=? GROUP BY state",
                                         (account,)))
                listeners = dict(db.execute("SELECT mode,count(*) FROM reset_listeners WHERE account=? "
                                            "AND (until_at IS NULL OR until_at>?) GROUP BY mode", (account,time.time())))
                active = db.execute("SELECT count(*) FROM batches b WHERE b.account=? AND finished_at IS NULL "
                                    "AND NOT EXISTS (SELECT 1 FROM reset_listeners r WHERE r.account=b.account "
                                    "AND r.session=b.session AND mode='off')", (account,)).fetchone()[0]
                return 200, {"listeners": listeners, "active_batches": active, "deliveries": counts,
                             "worker_running": bool(self.worker and self.worker.is_alive())}
            if path not in ("/reset/subscribe", "/reset/unsubscribe") or data is None:
                return 404, {"error":"unknown route"}
            sid = data.get("session")
            if not valid_thread(sid) or set(data) - {"session", "wake"} or type(data.get("wake",False)) is not bool:
                return 400, {"error":"expected a session UUID and optional boolean wake"}
            db.execute("BEGIN IMMEDIATE")
            if path == "/reset/unsubscribe":
                mode, deadline = "off", None
                db.execute("UPDATE reset_outbox SET state='cancelled' WHERE account=? AND session=? AND state='pending'",
                           (account, sid))
            else:
                mode = "resume" if data.get("wake") else "subscribe"
                row = db.execute("SELECT task_limits FROM batches WHERE account=? AND session=? AND started_at>? "
                                 "ORDER BY started_at DESC LIMIT 1", (account,sid,time.time()-8*86400)).fetchone()
                if not row:
                    return 409, {"error":"no recent batch for this session"}
                saved = json.loads(row[0] or "{}")
                if mode == "resume" and "window_reset" in saved:
                    return 409, {"error":"allowance bound to original window"}
                deadline = saved.get("deadline")
                if deadline is not None and deadline <= time.time():
                    return 409, {"error":"deadline elapsed"}
            db.execute("INSERT OR REPLACE INTO reset_listeners VALUES (?,?,?,?,?)", (account,sid,mode,deadline,time.time()))
            return 200, {"mode": mode, "deadline": deadline}

    def start(self):
        self.stopping.clear()
        self.worker = threading.Thread(target=self.run, name="reset-delivery", daemon=True)
        self.worker.start()

    def stop(self):
        self.stopping.set()
        self.signal.set()
        if self.worker:
            self.worker.join(timeout=3)

    def run(self):
        while not self.stopping.is_set():
            self.signal.wait(5)
            self.signal.clear()
            try:
                while self.account and not self.stopping.is_set() and self.dispatch():
                    pass
            except Exception as exc:
                print(f"Reset worker: {type(exc).__name__}",file=sys.stderr,flush=True)

    def dispatch(self):
        from codex_notify import notify
        account = self.account
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT o.session,o.event_id,o.wake,o.deadline,e.weekly_remaining_percent,e.resets_at,o.registered "
                             "FROM reset_outbox o JOIN reset_events e ON e.id=o.event_id AND e.account=o.account "
                             "WHERE o.account=? AND o.state='pending' ORDER BY o.event_id,o.wake LIMIT 1",(account,)).fetchone()
            if row is None:
                return False
            sid, event_id, wake, deadline, remaining, reset, registered = row
            key = (account,sid,event_id)
            # Claim before external I/O. A crash with uncertain delivery must not replay a user turn.
            db.execute("UPDATE reset_outbox SET state='sending',updated=? WHERE account=? AND session=? AND event_id=?",
                       (time.time(),*key))
            active = db.execute("SELECT 1 FROM batches WHERE account=? AND session=? AND finished_at IS NULL",
                                (account,sid)).fetchone()
        try:
            if self.account != account or time.time() >= min(deadline or reset,reset):
                state = "expired"
            else:
                state = notify(account, sid, event_id, remaining, reset, bool(wake and not active), deadline, registered)
        except Exception as exc:
            print(f"Reset dispatch: {type(exc).__name__}",file=sys.stderr,flush=True)
            state = "uncertain"
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute("UPDATE reset_outbox SET state=?,updated=? WHERE account=? AND session=? AND event_id=?",
                       (state,time.time(),*key))
        return True
