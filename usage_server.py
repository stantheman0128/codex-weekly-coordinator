"""Local Codex quota monitor and cooperative batch coordinator."""
import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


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
        for line in self.process.stdout:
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
    def __init__(self, cache_seconds, history, stop_at=20, serialize_at=25):
        if not 0 <= stop_at < serialize_at <= 100:
            raise ValueError("Expected 0 <= stop_at < serialize_at <= 100")
        self.stop_at = stop_at
        self.serialize_at = serialize_at
        self.cache_seconds = cache_seconds
        self.history = history
        self.codex = Codex()
        self.lock = threading.Lock()
        self.snapshot = None
        self.account = None
        self.reuse_until = self.retry_after = 0
        self.reads = 0
        with closing(sqlite3.connect(history)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS samples "
                       "(account TEXT, at REAL, used INTEGER, reset INTEGER, PRIMARY KEY(account,at))")
            db.execute("CREATE TABLE IF NOT EXISTS observations "
                       "(account TEXT, session TEXT, first_at REAL, first_tokens INTEGER, "
                       "last_at REAL, last_tokens INTEGER, PRIMARY KEY(account,session))")
            db.execute("CREATE TABLE IF NOT EXISTS batches "
                       "(session TEXT, batch TEXT, account TEXT NOT NULL, started_at REAL NOT NULL, "
                       "exclusive INTEGER NOT NULL, finished_at REAL, PRIMARY KEY(session,batch))")
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_active_per_session "
                       "ON batches(account,session) WHERE finished_at IS NULL")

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

    def refresh(self):
        now = time.monotonic()
        if self.snapshot and now < self.reuse_until:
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
            if account:
                with closing(sqlite3.connect(self.history)) as db, db:
                    db.execute("INSERT INTO samples VALUES (?,?,?,?)",
                               (account, now_wall, weekly["usedPercent"], weekly.get("resetsAt")))
                    try:
                        sessions = self.sessions(db, now_wall, account)
                    except sqlite3.Error:
                        pass
            self.account = account
            self.snapshot = (usage, sessions)
            ttl = self.cache_seconds
            if weekly.get("resetsAt") is not None:
                ttl = min(ttl, max(0, weekly["resetsAt"] - now_wall))
            self.reuse_until = time.monotonic() + ttl
        except Exception:
            self.retry_after = time.monotonic() + self.cache_seconds
            raise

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
                    active = db.execute("SELECT session,batch,started_at,exclusive FROM batches "
                                        "WHERE account=? AND finished_at IS NULL ORDER BY started_at",
                                        (self.account,)).fetchall()
                return {**usage, "stop_at": self.stop_at, "serialize_at": self.serialize_at,
                        "active": [{"session": s, "batch": b, "started_at": utc(t), "exclusive": bool(x)}
                                   for s, b, t, x in active]}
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

    def coordinate(self, path, session, batch):
        with self.lock:
            if path == "/complete":
                # Finishing known work is safe even while the quota provider is offline.
                with closing(sqlite3.connect(self.history)) as db, db:
                    row = db.execute("SELECT exclusive,finished_at FROM batches WHERE session=? AND batch=?",
                                     (session, batch)).fetchone()
                    if row is None:
                        return {"decision": "unknown", "reason": "no_such_batch"}
                    if row[1] is None:
                        db.execute("UPDATE batches SET finished_at=? WHERE session=? AND batch=?",
                                   (time.time(), session, batch))
                        last = self.snapshot[0] if self.snapshot else {}
                        if row[0] or last.get("weekly_remaining_percent", 0) <= self.serialize_at:
                            self.reuse_until = 0
                return {"decision": "complete"}

            self.refresh()
            usage = self.snapshot[0]
            remaining = usage["weekly_remaining_percent"]
            if not self.account or type(remaining) is not int or not 0 <= remaining <= 100:
                raise RuntimeError("account or weekly percentage unavailable")
            info = {"weekly_remaining_percent": remaining, "fetched_at": usage["fetched_at"],
                    "stop_at": self.stop_at, "serialize_at": self.serialize_at}
            with closing(sqlite3.connect(self.history)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                existing = db.execute("SELECT account,exclusive,finished_at FROM batches "
                                      "WHERE session=? AND batch=?", (session, batch)).fetchone()
                if existing and (existing[2] is not None or existing[0] != self.account):
                    return {**info, "decision": "finished" if existing[2] is not None else "stop",
                            "reason": "finished_batch" if existing[2] is not None else "account_changed"}
                if remaining <= self.stop_at or usage["ordinary_usage_allowed"] is not True:
                    return {**info, "decision": "stop", "reason": "weekly_floor" if remaining <= self.stop_at
                            else "ordinary_usage_unavailable", "already_active": existing is not None}
                if existing:
                    return {**info, "decision": "grant", "exclusive": bool(existing[1]), "replayed": True}
                exclusive = remaining <= self.serialize_at
                active = db.execute("SELECT session,exclusive FROM batches "
                                    "WHERE account=? AND finished_at IS NULL", (self.account,)).fetchall()
                if active and (exclusive or any(x or s == session for s, x in active)):
                    return {**info, "decision": "wait", "reason": "batch_in_progress", "retry_after_seconds": 5}
                db.execute("INSERT INTO batches(session,batch,account,started_at,exclusive) VALUES (?,?,?,?,?)",
                           (session, batch, self.account, time.time(), exclusive))
                return {**info, "decision": "grant", "exclusive": exclusive, "replayed": False}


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
        if self.path not in {"/usage", "/sessions", "/history", "/coordination"}:
            self.send_error(404)
            return
        try:
            body = self.server.monitor.read(self.path)
            status = 200
        except Exception as error:
            print(f"Read failed: {type(error).__name__}", file=sys.stderr, flush=True)
            body = {"error": "fresh data unavailable"}
            status = 503
        self.reply(status, body)

    def do_POST(self):
        if not self.local_client():
            return
        if self.path not in {"/acquire", "/complete"}:
            self.send_error(404)
            return
        if self.headers.get_content_type() != "application/json":
            self.send_error(415)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 1 <= size <= 2048:
                raise ValueError()
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict) or set(data) != {"session", "batch"}:
                raise ValueError()
            if any(not isinstance(v, str) or not v.strip() or len(v) > 128 for v in data.values()):
                raise ValueError()
        except (ValueError, UnicodeError):
            self.reply(400, {"error": "expected nonempty session and batch strings (max 128 chars)"})
            return
        try:
            body = self.server.monitor.coordinate(self.path, data["session"], data["batch"])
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=48761)
    parser.add_argument("--cache-seconds", type=int, default=15, choices=range(1, 3601), metavar="1..3600")
    parser.add_argument("--history", type=Path, required=True)
    parser.add_argument("--stop-at", type=int, default=20, help="stop at or below this remaining percentage")
    parser.add_argument("--serialize-at", type=int, default=25, help="allow one small batch at or below this percentage")
    args = parser.parse_args()
    with Server(("127.0.0.1", args.port), Handler) as server:
        server.monitor = Monitor(args.cache_seconds, args.history, args.stop_at, args.serialize_at)
        try:
            server.serve_forever()
        finally:
            server.monitor.codex.close()
