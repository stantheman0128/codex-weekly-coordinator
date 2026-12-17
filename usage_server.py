"""Local Codex quota monitor and cooperative batch coordinator."""
import argparse
import hashlib
import json
import math
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from uuid import UUID
from xml.etree import ElementTree

import reset_monitor
from reset_delivery import ResetDelivery
from session_runtime import Runtime
from attribution import Attribution

SERIALIZE_MARGIN_POINTS = 5


def boot_identity():
    """Return the Windows installation hash and latest full kernel boot time in UTC microseconds."""
    if os.name != "nt":
        return None
    import winreg

    provider = "Microsoft-Windows-Kernel-Boot"
    query = f"*[System[Provider[@Name='{provider}'] and EventID=27] and EventData[Data[@Name='BootType']='0']]"
    try:
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"SOFTWARE\Microsoft\Cryptography",
                            access=winreg.KEY_QUERY_VALUE | winreg.KEY_WOW64_64KEY) as key:
            raw_guid, kind = winreg.QueryValueEx(key, "MachineGuid")
        if kind != winreg.REG_SZ:
            return None
        machine = UUID(raw_guid)
        if not machine.int:
            return None
        utility = Path(os.environ["SystemRoot"]) / "System32" / "wevtutil.exe"
        result = subprocess.run([str(utility), "qe", "System", f"/q:{query}", "/rd:true", "/c:1",
                                 "/f:xml", "/uni:true"], capture_output=True, check=True, timeout=8,
                                creationflags=subprocess.CREATE_NO_WINDOW)
        event = ElementTree.fromstring(result.stdout.decode("utf-16-le").lstrip("\ufeff"))
        ns = {"": "http://schemas.microsoft.com/win/2004/08/events/event"}
        source = event.find("System/Provider", ns)
        stamp = event.find("System/TimeCreated", ns)
        types = event.findall("EventData/Data[@Name='BootType']", ns)
        if (source is None or source.get("Name") != provider or stamp is None
                or event.findtext("System/EventID", namespaces=ns) != "27"
                or event.findtext("System/Channel", namespaces=ns) != "System"
                or len(types) != 1 or types[0].text != "0"):
            return None
        timestamp = stamp.get("SystemTime", "")
        if not timestamp.endswith("Z"):
            return None
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        boot = (datetime.fromisoformat(timestamp) - epoch) // timedelta(microseconds=1)
        if not 0 < boot <= time.time_ns() // 1000:
            return None
        return hashlib.sha256(machine.bytes).hexdigest(), boot
    except (OSError, KeyError, ValueError, subprocess.SubprocessError, ElementTree.ParseError):
        return None


def validate_limits(limits):
    if not isinstance(limits, dict) or not (limits.keys() & {"remaining_floor", "deadline"}):
        raise ValueError("limits requires remaining_floor or deadline")
    if limits.keys() - {"remaining_floor", "deadline", "window_reset"}:
        raise ValueError("unknown limits field")
    if "window_reset" in limits and "remaining_floor" not in limits:
        raise ValueError("window_reset requires remaining_floor")
    for field, value in limits.items():
        if type(value) is not int:
            raise ValueError(f"{field} must be an integer")
        if field == "remaining_floor":
            if not 0 <= value <= 100:
                raise ValueError("remaining_floor must be between 0 and 100")
        elif not 0 < value < 2**63:
            raise ValueError(f"{field} must be a positive Unix timestamp in seconds")


def time_boundary(limits):
    now = time.time()
    for field, reason in (("deadline", "deadline"), ("window_reset", "window_changed")):
        if field in limits and now >= limits[field]:
            return reason
    return None


def near_floor(limits, remaining):
    return "remaining_floor" in limits and remaining <= limits["remaining_floor"] + SERIALIZE_MARGIN_POINTS


def budget_remaining(db, account, session, encoded, limits, remaining):
    """Count observed refills since the first grant against a window-bound task's original floor."""
    if "window_reset" not in limits:
        return remaining
    start = db.execute("SELECT MIN(started_at) FROM batches WHERE account=? AND session=? AND task_limits=?",
                       (account, session, encoded)).fetchone()[0]
    if start is None:
        return remaining
    restored, crossed = db.execute("SELECT COALESCE(SUM(refill_points),0),COUNT(reset_id) FROM quota_events "
                                   "WHERE account=? AND observed_at>=?", (account, start)).fetchone()
    if crossed:
        # The task could have started after the marker moved, before the usage drop arrived.
        return 0
    pending = db.execute("SELECT b.used_before-p.used FROM quota_pending p JOIN reset_baselines b USING(account) "
                         "WHERE p.account=? AND p.kind='quota_refill' AND p.observed_at>=?", (account, start)).fetchone()
    return max(0, remaining - restored - (pending[0] if pending else 0))


def utc(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds")


class Codex:
    def __init__(self):
        self.process = None
        self.request_id = 1

    def send(self, message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def receive(self, request_id):
        for line in iter(lambda: self.process.stdout.readline(2**20), ""):
            if not line.endswith("\n"):
                raise RuntimeError("oversized or truncated provider frame")
            message = json.loads(line)
            if message.get("id") == request_id:
                if "error" in message:
                    raise RuntimeError("Codex returned an error")
                return message["result"]
        raise RuntimeError("Codex disconnected")

    def read(self):
        new = self.process is None or self.process.poll() is not None
        if new:
            self.process = subprocess.Popen(
                [shutil.which("codex.exe") or "codex", "app-server", "--stdio"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                text=True, encoding="utf-8", creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        timer = threading.Timer(15, self.process.kill)
        timer.start()
        try:
            if new:
                self.send({"method": "initialize", "id": 0, "params": {
                    "clientInfo": {"name": "local_usage_server", "version": "1.0"}}})
                self.receive(0)
                self.send({"method": "initialized"})
            self.request_id += 1
            self.send({"method": "account/rateLimits/read", "id": self.request_id})
            return self.receive(self.request_id)
        except Exception:
            self.close()
            raise
        finally:
            timer.cancel()

    def close(self):
        if self.process:
            self.process.kill()
            self.process.wait()
            self.process.stdin.close()
            self.process.stdout.close()
            self.process = None


class Monitor:
    def __init__(self, cache_seconds, history):
        self.cache_seconds = cache_seconds
        self.history = history
        self.runtime = Runtime(history)
        self.attribution = Attribution(self)
        self.codex = Codex()
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)
        self.reset_waiters = 0
        self.poll_wake = threading.Event()
        self.poll_stop = threading.Event()
        self.poll_thread = None
        self.last_read = None
        self.last_interest = None
        self.failures = 0
        self.snapshot = None
        self.account = None
        self.account_generation = 0
        self.reuse_until = self.retry_after = 0
        self.recheck_after_drain = set()
        self.reads = 0
        self.boot = boot_identity()
        self.recovered_on_start = Counter()
        with closing(sqlite3.connect(history)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            reset_monitor.create_schema(db)
            db.execute("CREATE TABLE IF NOT EXISTS samples "
                       "(account TEXT, at REAL, used INTEGER, reset INTEGER, PRIMARY KEY(account,at))")
            db.execute("CREATE TABLE IF NOT EXISTS observations "
                       "(account TEXT, session TEXT, first_at REAL, first_tokens INTEGER, "
                       "last_at REAL, last_tokens INTEGER, PRIMARY KEY(account,session))")
            db.execute("CREATE TABLE IF NOT EXISTS batches "
                       "(session TEXT, batch TEXT, account TEXT NOT NULL, started_at REAL NOT NULL, "
                       "exclusive INTEGER NOT NULL, finished_at REAL, PRIMARY KEY(session,batch))")
            columns = {row[1] for row in db.execute("PRAGMA table_info(batches)")}
            for name, declaration in (("task_limits", "TEXT"), ("lifetime", "TEXT NOT NULL DEFAULT 'durable'"),
                                      ("host_id", "TEXT"), ("boot_id", "INTEGER"), ("finish_reason", "TEXT")):
                if name not in columns:
                    db.execute(f"ALTER TABLE batches ADD COLUMN {name} {declaration}")
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_active_per_session "
                       "ON batches(account,session) WHERE finished_at IS NULL")
            if self.boot:
                host, boot = self.boot
                # A late/older event or an unauditable legacy grant cannot prove the work ended.
                recovered = db.execute(
                    "UPDATE batches SET finished_at=?,finish_reason='host_reboot' "
                    "WHERE finished_at IS NULL AND lifetime='local_boot' AND host_id=? "
                    "AND typeof(boot_id)='integer' AND boot_id>0 AND boot_id<? "
                    "AND typeof(started_at) IN ('integer','real') "
                    "AND boot_id/1000000.0<=started_at AND started_at<? RETURNING account",
                    (time.time(), host, boot, boot / 1_000_000))
                self.recovered_on_start.update(account for account, in recovered)
        self.delivery = ResetDelivery(history)

    def poll_interval(self):
        if self.failures:
            return max(1, self.retry_after - time.monotonic())
        if self.snapshot:
            reset = self.snapshot[0]["resets_at"]
            if self.snapshot[0]["quota_pending"] or (reset and -120 <= reset - time.time() <= 60):
                return 2
        if self.reset_waiters or (self.last_interest is not None and time.monotonic() - self.last_interest < 60):
            return 12
        if self.account:
            try:
                with closing(sqlite3.connect(self.history)) as db:
                    if db.execute("SELECT 1 FROM batches WHERE account=? AND finished_at IS NULL LIMIT 1",
                                  (self.account,)).fetchone():
                        return 12
            except sqlite3.Error:
                return 12  # A temporarily unavailable database should not terminate the worker.
        return 60

    def polling_loop(self):
        while not self.poll_stop.is_set():
            with self.lock:
                self.poll_wake.clear()
                if self.poll_stop.is_set():
                    return
                if self.failures:
                    delay = self.retry_after - time.monotonic()
                elif self.last_read is None:
                    delay = 0
                else:
                    delay = self.last_read + self.poll_interval() - time.monotonic()
                if delay <= 0:
                    try:
                        self.refresh(force=True)
                    except Exception as error:
                        print(f"Background quota read failed: {type(error).__name__}", file=sys.stderr, flush=True)
                    continue
            self.poll_wake.wait(max(.01, delay))

    def start_polling(self):
        with self.lock:
            if self.poll_thread and self.poll_thread.is_alive():
                return
            self.poll_stop.clear()
            self.delivery.start()
            self.poll_thread = threading.Thread(target=self.polling_loop, name="weekly-quota", daemon=True)
            self.poll_thread.start()

    def stop_polling(self):
        self.poll_stop.set()
        self.attribution.wake.set()
        self.poll_wake.set()
        with self.changed:
            self.changed.notify_all()
        if self.poll_thread:
            self.poll_thread.join()
        if self.attribution.thread:
            self.attribution.thread.join(timeout=3)
        self.delivery.stop()

    def health(self):
        # Independent of upstream authentication and normal quota backoff.
        with self.lock:
            workers = {"quota": self.poll_thread, "delivery": self.delivery.worker,
                       "attribution": self.attribution.thread}
            alive = {name: bool(t and t.is_alive()) for name, t in workers.items()}
            alive["attribution"] &= time.monotonic()-self.attribution.progress < 300
            alive["attribution"] &= self.attribution.memory_failures < 3
            return dict(pid=os.getpid(), healthy=all(alive.values()), workers=alive,
                        provider_ready=bool(self.account and not self.failures),
                        attribution_ready=bool(self.attribution.data and
                                               self.attribution.generation == self.account_generation))

    def sessions(self, db, now, account):
        home = Path(os.environ.get("CODEX_HOME", Path.home() / ".codex"))
        state = home / "state_5.sqlite"
        with closing(sqlite3.connect(state.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as src:
            rows = src.execute("SELECT id,tokens_used,updated_at FROM threads "
                               "WHERE creator_account_id=? AND updated_at>=? AND tokens_used IS NOT NULL "
                               "ORDER BY updated_at DESC", (account, int(now - 86400))).fetchall()
        result = []
        for session, total, updated in rows:
            db.execute("INSERT INTO observations VALUES (?,?,?,?,?,?) "
                       "ON CONFLICT(account,session) DO UPDATE SET "
                       "first_at=CASE WHEN excluded.last_tokens < last_tokens THEN excluded.first_at ELSE first_at END, "
                       "first_tokens=CASE WHEN excluded.last_tokens < last_tokens THEN excluded.first_tokens ELSE first_tokens END, "
                       "last_at=excluded.last_at,last_tokens=excluded.last_tokens",
                       (account, session, now, total, now, total))
            first_at, first_tokens = db.execute(
                "SELECT first_at,first_tokens FROM observations WHERE account=? AND session=?",
                (account, session)).fetchone()
            result.append({"session": session, "updated_at": utc(updated), "total_tokens": total,
                           "first_observed_at": utc(first_at), "tokens_since_first_observation": total - first_tokens})
        return result

    def refresh(self, force=False):
        now = time.monotonic()
        if not force and self.snapshot and now < self.reuse_until:
            return
        if now < self.retry_after:
            raise RuntimeError("waiting to retry Codex")
        self.reads += 1
        try:
            result = self.codex.read()
            bucket = (result.get("rateLimitsByLimitId") or {}).get("codex") or result["rateLimits"]
            if bucket.get("limitId") != "codex":
                raise RuntimeError("Codex quota unavailable")
            weekly = next((w for w in (bucket.get("primary"), bucket.get("secondary"))
                           if w and w.get("windowDurationMins") == 10080), None)
            if weekly is None:
                raise RuntimeError("weekly window unavailable")
            account = result.get("accountId")
            now_wall = time.time()
            usage = {"fetched_at": utc(now_wall), "weekly_used_percent": weekly["usedPercent"],
                     "weekly_remaining_percent": 100 - weekly["usedPercent"], "resets_at": weekly.get("resetsAt"),
                     "ordinary_usage_allowed": result.get("ordinaryUsageAllowed"),
                     "upstream_read_count_since_start": self.reads}
            sessions = None
            event = latest = change = pending = None
            if account:
                with closing(sqlite3.connect(self.history)) as db, db:
                    db.execute("INSERT INTO samples VALUES (?,?,?,?)",
                               (account, now_wall, weekly["usedPercent"], weekly.get("resetsAt")))
                    try:
                        sessions = self.sessions(db, now_wall, account)
                    except sqlite3.Error:
                        pass
                    event, pending = reset_monitor.observe(db, account, usage, now_wall)
                    latest = reset_monitor.read_events(db, account)
                    change = event or reset_monitor.read_events(db, account, all_changes=True)
                    if event and event["reset_id"] is not None:
                        self.delivery.observe(db, account, latest)
            account_changed = account != self.account
            usage.update(latest_reset=latest, reset_cursor=latest["id"] if latest else 0)
            usage.update(latest_quota_event=change, quota_cursor=change["id"] if change else 0, quota_pending=pending)
            self.account = account
            self.delivery.account = account
            self.snapshot = (usage, sessions)
            ttl = min(2, self.cache_seconds) if pending else self.cache_seconds
            if weekly.get("resetsAt") is not None:
                ttl = min(ttl, max(0, weekly["resetsAt"] - now_wall))
            self.last_read = time.monotonic()
            self.reuse_until = self.last_read + ttl
            self.failures = 0
            if account_changed:
                self.account_generation += 1
            if event or account_changed:
                with self.changed:
                    self.changed.notify_all()
            self.poll_wake.set()
        except Exception:
            self.failures += 1
            self.retry_after = time.monotonic() + min(300, max(15, self.cache_seconds) * 2**min(self.failures - 1, 5))
            raise

    def resets(self, after, wait, *, all_changes=False):
        cursor_key = "quota_cursor" if all_changes else "reset_cursor"
        end = time.monotonic() + wait
        with self.changed:
            self.refresh()
            account = self.account
            generation = self.account_generation
            if not account:
                raise RuntimeError("account unavailable")
            self.reset_waiters += 1
            self.poll_wake.set()
            try:
                while self.account_generation == generation:
                    with closing(sqlite3.connect(self.history)) as db:
                        events = reset_monitor.read_events(db, account, after, all_changes=all_changes)
                    remaining = end - time.monotonic()
                    if events or remaining <= 0 or self.poll_stop.is_set():
                        return 200, {"events": events, "cursor": events[-1]["id"] if events else after,
                                     "latest_cursor": self.snapshot[0][cursor_key]}
                    self.changed.wait(remaining)
                return 409, {"error": "account_changed"}
            finally:
                self.reset_waiters -= 1

    def delivery_request(self, path, data):
        with self.lock:
            self.refresh()
            if not self.account:
                raise RuntimeError("account unavailable")
            return self.delivery.handle(path, data, self.account)

    def runtime_view(self):
        # Only the regular quota poller contacts Codex. A browser refresh is a local read.
        with self.lock:
            if not self.account or self.failures or not self.snapshot:
                raise RuntimeError("account unavailable")
            account, generation = self.account, self.account_generation
            usage = self.snapshot[0]
        result = self.runtime.read(account)
        with self.lock:
            if generation != self.account_generation or self.failures:
                raise RuntimeError("account changed")
        return {**result, "quota_at": usage["fetched_at"],
                "latest_quota_event": usage["latest_quota_event"], "quota_cursor": usage["quota_cursor"],
                "quota_pending": usage["quota_pending"], "resets_at": usage["resets_at"],
                "weekly_remaining_percent": usage["weekly_remaining_percent"]}

    def read(self, path):
        with self.lock:
            self.refresh()
            usage, sessions = self.snapshot
            if path == "/usage":
                return usage
            if path == "/coordination":
                if not self.account:
                    raise RuntimeError("account unavailable")
                with closing(sqlite3.connect(self.history)) as db:
                    active = db.execute("SELECT session,batch,started_at,exclusive,lifetime FROM batches "
                                        "WHERE account=? AND finished_at IS NULL ORDER BY started_at",
                                        (self.account,)).fetchall()
                return {**usage, "serialize_margin_points": SERIALIZE_MARGIN_POINTS, "cache_seconds": self.cache_seconds,
                        "boot_recovery_available": self.boot is not None,
                        "recovered_on_start": self.recovered_on_start[self.account],
                        "active": [{"session": s, "batch": b, "started_at": utc(t), "exclusive": bool(x),
                                    "lifetime": lifetime} for s, b, t, x, lifetime in active]}
            if path == "/sessions":
                if sessions is None:
                    raise RuntimeError("local session counters unavailable")
                return {"fetched_at": usage["fetched_at"], "sessions_updated_in_last_24h": sessions}
            if not self.account:
                raise RuntimeError("account history unavailable")
            with closing(sqlite3.connect(self.history)) as db:
                rows = db.execute("SELECT at,used,reset FROM samples WHERE account=? AND at>=? ORDER BY at",
                                  (self.account, time.time() - 86400)).fetchall()
            return {"samples": [{"at": utc(at), "weekly_used_percent": used, "resets_at": reset}
                                for at, used, reset in rows]}

    def complete(self, session, batch):
        # A known holder can always finish, even when the provider is offline.
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT account,exclusive,finished_at,task_limits,finish_reason FROM batches "
                             "WHERE session=? AND batch=?", (session, batch)).fetchone()
            if row is None:
                return {"decision": "unknown", "reason": "no_such_batch"}
            account, exclusive, finished_at, saved, finish_reason = row
            if finished_at is not None and finish_reason == "host_reboot":
                return {"decision": "finished", "reason": finish_reason}
            if finished_at is None:
                db.execute("UPDATE batches SET finished_at=?,finish_reason='finished_batch' WHERE session=? AND batch=?",
                           (time.time(), session, batch))
                remaining = self.snapshot[0]["weekly_remaining_percent"] if self.snapshot else 0
                limits = json.loads(saved or "{}")
                if exclusive or near_floor(limits, budget_remaining(db, account, session, saved, limits, remaining)):
                    self.reuse_until = 0
                if account in self.recheck_after_drain and not db.execute(
                    "SELECT 1 FROM batches WHERE account=? AND finished_at IS NULL LIMIT 1", (account,)
                ).fetchone():
                    self.recheck_after_drain.discard(account)
                    self.reuse_until = 0
        return {"decision": "complete"}

    def coordinate(self, path, session, batch, limits=None, lifetime="durable"):
        with self.lock:
            self.last_interest = time.monotonic()
            self.poll_wake.set()
            result = self.decide(path, session, batch, limits, lifetime)
            with closing(sqlite3.connect(self.history)) as db:
                owner = db.execute("SELECT account,task_limits FROM batches WHERE session=? AND batch=?",
                                   (session, batch)).fetchone()
            account = owner[0] if owner else self.account
            details = {"latest_reset": None, "reset_cursor": 0, "latest_quota_event": None, "quota_cursor": 0,
                       "quota_pending": None}
            if account and account == self.account and self.snapshot:
                usage = self.snapshot[0]
                details.update({key: usage[key] for key in details})
            result.update(details)
            if account and account == self.account and path == "/acquire":
                saved_limits = json.loads(owner[1]) if owner and owner[1] else limits
                self.delivery.record(account, session, batch, saved_limits, result)
            return result

    def decide(self, path, session, batch, limits, lifetime):
        if path == "/complete":
            return self.complete(session, batch)

        validate_limits(limits)
        if lifetime not in ("durable", "local_boot"):
            raise ValueError("lifetime must be durable or local_boot")
        # Completed or reboot-retired work is terminal, independently of quota availability.
        with closing(sqlite3.connect(self.history)) as db:
            prior = db.execute("SELECT finished_at,finish_reason,lifetime FROM batches "
                               "WHERE session=? AND batch=?", (session, batch)).fetchone()
        if prior and prior[0] is not None:
            return {"limits": limits, "decision": "finished", "reason": prior[1] or "finished_batch"}
        if prior and prior[2] != lifetime:
            return {"limits": limits, "decision": "stop", "reason": "lifetime_changed", "already_active": True}
        reason = time_boundary(limits)
        if reason:
            return {"limits": limits, "decision": "stop", "reason": reason, "already_active": prior is not None}
        try:
            self.refresh()
        except Exception:
            reason = time_boundary(limits)
            if reason:
                return {"limits": limits, "decision": "stop", "reason": reason, "already_active": prior is not None}
            raise
        usage = self.snapshot[0]
        remaining = usage["weekly_remaining_percent"]
        if not self.account or type(remaining) is not int or not 0 <= remaining <= 100:
            raise RuntimeError("account or weekly percentage unavailable")
        info = {"weekly_remaining_percent": remaining, "fetched_at": usage["fetched_at"], "limits": limits}
        encoded = json.dumps(limits, sort_keys=True, separators=(",", ":"))
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT account,exclusive,finished_at,task_limits,finish_reason,lifetime FROM batches "
                                  "WHERE session=? AND batch=?", (session, batch)).fetchone()
            if existing and existing[2] is not None:
                return {**info, "decision": "finished", "reason": existing[4] or "finished_batch"}
            if existing and existing[0] != self.account:
                return {**info, "decision": "stop", "reason": "account_changed"}
            if existing and existing[5] != lifetime:
                return {**info, "decision": "stop", "reason": "lifetime_changed", "already_active": True}
            reason = time_boundary(limits)
            if not reason and existing and existing[3] != encoded:
                reason = "limits_changed"
            if not reason and "window_reset" in limits:
                observed_reset = usage["resets_at"]
                if type(observed_reset) is not int:
                    raise RuntimeError("weekly reset unavailable")
                # Small timestamp adjustments can refer to the very same window.
                if abs(limits["window_reset"] - observed_reset) > reset_monitor.DRIFT:
                    reason = "window_changed"
            available = budget_remaining(db, self.account, session, encoded, limits, remaining)
            if available != remaining:
                info["effective_remaining_percent"] = available
            if not reason and available <= limits.get("remaining_floor", -1):
                reason = "weekly_floor"
            if not reason and usage["ordinary_usage_allowed"] is not True:
                reason = "ordinary_usage_unavailable"
            if reason:
                return {**info, "decision": "stop", "reason": reason, "already_active": existing is not None}
            if existing:
                return {**info, "decision": "grant", "exclusive": bool(existing[1]), "replayed": True,
                        "lifetime": lifetime}
            exclusive = near_floor(limits, available)
            active = db.execute("SELECT session,exclusive,task_limits FROM batches "
                                "WHERE account=? AND finished_at IS NULL", (self.account,)).fetchall()
            holder_near_floor = False
            for holder, locked, saved in active:
                bound = json.loads(saved or "{}")
                if locked or near_floor(bound, budget_remaining(db, self.account, holder, saved, bound, remaining)):
                    holder_near_floor = True
                    break
            drain = bool(active) and (exclusive or holder_near_floor)
            if drain:
                self.recheck_after_drain.add(self.account)
            if drain or any(s == session for s, _, _ in active):
                return {**info, "decision": "wait", "reason": "batch_in_progress",
                        "retry_after_seconds": min(5, self.cache_seconds)}
            host, boot = self.boot if lifetime == "local_boot" and self.boot else (None, None)
            db.execute("INSERT INTO batches(session,batch,account,started_at,exclusive,task_limits,lifetime,"
                       "host_id,boot_id) VALUES (?,?,?,?,?,?,?,?,?)",
                       (session, batch, self.account, time.time(), exclusive, encoded, lifetime, host, boot))
            return {**info, "decision": "grant", "exclusive": exclusive, "replayed": False, "lifetime": lifetime}


class Handler(BaseHTTPRequestHandler):
    def local_client(self):
        port = self.server.server_port
        if self.headers.get("Host") not in {f"127.0.0.1:{port}", f"localhost:{port}"} or self.headers.get("Origin"):
            self.send_error(403)
            return False
        return True

    def do_GET(self):
        if not self.local_client():
            return
        try:
            url = urlsplit(self.path)
            if url.path in ("/", "/live"):
                data = Path(__file__).with_name("live.html").read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Security-Policy", "default-src 'none'; connect-src 'self'; "
                                 "script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'; "
                                 "base-uri 'none'; form-action 'none'")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if self.path == "/health":
                body = self.server.monitor.health()
                status = 200 if body["healthy"] else 503
            elif url.path == "/usage/self":
                params = parse_qs(url.query, keep_blank_values=True, strict_parsing=True, max_num_fields=2)
                sid = params.get("session", [""])[0]
                period = params.get("period", ["current"])[0]
                if (params.keys() - {"session","period"} or any(len(v) != 1 for v in params.values())
                        or str(UUID(sid)) != sid.lower() or period not in ("current","previous")):
                    raise ValueError("expected session UUID and current or previous period")
                status, body = self.server.monitor.attribution.self_usage(sid.lower(), period)
            elif self.path == "/attribution":
                status, body = self.server.monitor.attribution.read()
            elif url.path == "/runtime":
                status, body = 200, self.server.monitor.runtime_view()
            elif url.path in ("/resets", "/quota-events"):
                params = parse_qs(url.query, keep_blank_values=True, strict_parsing=True, max_num_fields=2)
                if params.keys() - {"after", "wait"} or any(len(v) != 1 for v in params.values()):
                    raise ValueError("expected one after and one wait parameter")
                after = int(params.get("after", ["0"])[0])
                wait = float(params.get("wait", ["0"])[0])
                if not 0 <= after < 2**63 or not math.isfinite(wait) or wait < 0:
                    raise ValueError("invalid reset cursor or wait")
                status, body = self.server.monitor.resets(after, min(wait, 45), all_changes=url.path == "/quota-events")
            elif url.path.startswith("/reset/"):
                status, body = self.server.monitor.delivery_request(self.path, None)
            elif self.path in {"/usage", "/sessions", "/history", "/coordination"}:
                body = self.server.monitor.read(self.path)
                status = 200
            else:
                self.send_error(404)
                return
        except ValueError as error:
            status, body = 400, {"error": str(error)}
        except Exception as error:
            print(f"Read failed: {type(error).__name__}", file=sys.stderr, flush=True)
            body = {"error": "fresh data unavailable"}
            status = 503
        self.reply(status, body)

    def do_POST(self):
        if not self.local_client():
            return
        delivery_route = self.path.startswith("/reset/")
        if not delivery_route and self.path not in {"/acquire", "/complete"}:
            self.send_error(404)
            return
        if self.headers.get_content_type() != "application/json":
            self.send_error(415)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 1 <= size <= (4096 if delivery_route else 2048):
                raise ValueError()
            data = json.loads(self.rfile.read(size))
            if delivery_route:
                if not isinstance(data, dict):
                    raise ValueError("expected a JSON object")
                status, body = self.server.monitor.delivery_request(self.path, data)
                self.reply(status, body)
                return
            if not isinstance(data, dict) or data.keys() - {"session", "batch", "limits", "lifetime"}:
                raise ValueError("expected a session, a batch, and task limits for /acquire")
            for key in ("session", "batch"):
                value = data.get(key)
                if not isinstance(value, str) or not value.strip() or len(value) > 128:
                    raise ValueError(f"{key} must be a nonempty string (max 128 chars)")
            if self.path == "/acquire":
                validate_limits(data.get("limits"))
            if data.get("lifetime", "durable") not in ("durable", "local_boot"):
                raise ValueError("lifetime must be durable or local_boot")
        except (ValueError, UnicodeError) as error:
            self.reply(400, {"error": str(error) or "invalid request"})
            return
        except Exception as error:
            print(f"Reset delivery request failed: {type(error).__name__}", file=sys.stderr, flush=True)
            self.reply(503, {"error": "delivery unavailable"})
            return
        try:
            body = self.server.monitor.coordinate(self.path, data["session"], data["batch"], data.get("limits"),
                                                  data.get("lifetime", "durable"))
        except Exception as error:
            print(f"Coordination failed: {type(error).__name__}", file=sys.stderr, flush=True)
            self.reply(503, {"error": "coordination unavailable"})
            return
        self.reply(200, body)

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self, *args, **kwargs):
        self.slots = threading.BoundedSemaphore(64)
        super().__init__(*args, **kwargs)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            request.settimeout(15)
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=48761)
    parser.add_argument("--cache-seconds", type=int, default=1, choices=range(1, 3601), metavar="1..3600")
    parser.add_argument("--history", type=Path, required=True)
    parser.add_argument("--handover", action="store_true",
                        help="warm up first, then wait for a BIND line on stdin from a local upgrade supervisor")
    args = parser.parse_args()
    with Server(("127.0.0.1", args.port), Handler, bind_and_activate=not args.handover) as server:
        server.monitor = Monitor(args.cache_seconds, args.history)
        try:
            if args.handover:
                server.monitor.refresh()
                if not server.monitor.account:
                    raise RuntimeError("No account available for handover")
                print("READY", flush=True)
                if sys.stdin.readline().strip() != "BIND":
                    raise SystemExit("Handover cancelled")
                server.server_bind()
                server.server_activate()
                print("BOUND", flush=True)
            server.monitor.start_polling()
            server.monitor.attribution.start()
            server.serve_forever()
        finally:
            server.monitor.stop_polling()
            server.monitor.codex.close()
