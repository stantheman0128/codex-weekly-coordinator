"""Account-scoped, read-only view of local Codex turns and their request metadata."""
from contextlib import ExitStack, closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="milliseconds") if t else None


def readonly(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=.5)


def transcript(home, path):
    if path:
        # State can mix extended and ordinary Windows drive paths in one account.
        if os.name == "nt" and re.match(r"^\\\\\?\\[A-Za-z]:\\", str(path)):
            path = str(path)[4:]
        file = Path(path).resolve()
        if file.suffix == ".jsonl" and any(file.is_relative_to((home / part).resolve())
                                          for part in ("sessions", "archived_sessions")):
            return file
    return None


def lineage(home, row):
    source = row["source"] or ""
    parent = row["edge"]
    try:
        agent = json.loads(source)["subagent"]["thread_spawn"]
        parent = agent.get("parent_thread_id") or parent
        name = agent.get("agent_path") or agent.get("agent_nickname")
    except (ValueError, TypeError, KeyError, AttributeError):
        name = None
    child = bool(parent or "subagent" in source)
    if child and not parent:
        try:
            file = transcript(home, row["rollout_path"])
            if file:
                with file.open("rb") as f:
                    meta = json.loads(f.readline(1024 * 1024))
                    if meta.get("type") == "session_meta":
                        parent = meta["payload"].get("parent_thread_id")
        except (OSError, ValueError, AttributeError, KeyError):
            pass
    return child, parent, str(name or row["name"] or ("子代理" if child else "未命名聊天"))[:110]


def turn_context(home, path, turn):
    """Only consider a turn_context for this exact turn. Never return conversation text."""
    file = transcript(home, path)
    if not file or not turn:
        return {}
    with file.open("rb") as f:
        size = os.fstat(f.fileno()).st_size
        for offset in dict.fromkeys([max(0, size - 524288), turn["rollout_byte_offset"] or 0]):
            f.seek(max(0, offset))
            for line in reversed(f.read(524288).splitlines()):
                if b'"turn_context"' not in line[:130]:
                    continue
                try:
                    entry = json.loads(line)
                    payload = entry["payload"]
                    if entry["type"] == "turn_context" and payload.get("turn_id") == turn["turn_id"]:
                        return {"model": payload.get("model"), "effort": payload.get("effort"),
                                "source": "turn_context", "at": entry.get("timestamp")}
                except (ValueError, KeyError, TypeError, AttributeError):
                    continue
    return {}


def field(pattern, body):
    match = re.search(pattern, body)
    return match[1] if match else None


def evidence(logs, sid, turn):
    if logs is None or not turn:
        return {}
    tid = turn["turn_id"]
    # Use the per-thread time index. Avoid table-wide sorting and keep response text out of the API.
    args = (sid, turn["started_at"], turn["completed_at"] or time.time()+1, "turn_id="+tid)
    result = {}
    for target, key in (("feedback_tags", "tier"), ("codex_core::stream_events_utils", "request")):
        needle = '"service_tier"' if key == "tier" else "codex.request.reasoning_effort="
        rows = logs.execute("SELECT ts,feedback_log_body FROM logs WHERE thread_id=? AND ts BETWEEN ? AND ? "
                            "AND instr(feedback_log_body,?) AND target=? AND instr(feedback_log_body,?) "
                            "ORDER BY ts DESC,ts_nanos DESC,id DESC LIMIT 3", (*args, target, needle))
        for stamp, body in rows:
            if not re.search(r"(?<![\w.])turn_id=" + re.escape(tid) + r"(?![\w-])", body):
                continue
            model = field(r'\bmodel="?([\w.:-]+)', body)
            if key == "tier":
                tier = field(r'"service_tier"\s*:\s*"([\w-]+)"', body)
                result.update(service_tier=tier, tier_observed_at=iso(stamp),
                              tier_source="feedback_tags" if tier else None)
                effort = field(r'codex.turn.reasoning_effort="?([\w-]+)', body)
            else:
                effort = field(r'codex.request.reasoning_effort="?([\w-]+)', body)
            if model and effort:
                result.update(model=model, effort=effort, at=iso(stamp),
                              source="request" if key == "request" else "feedback_tags")
            break
    return result


class Runtime:
    def __init__(self, history, home=None):
        self.home = Path(home or os.environ.get("CODEX_HOME") or Path.home()/".codex")
        self.history = history
        self.lock = threading.Lock()
        self.cache = {}
        self.snapshot = self.account = None
        self.until = 0

    def read(self, account):
        if not account:
            raise RuntimeError("Missing current account")
        with self.lock:
            if account != self.account:
                self.account, self.cache, self.snapshot = account, {}, None
            if self.snapshot and time.monotonic() < self.until:
                return self.snapshot
            self.snapshot = self.collect(account)
            self.until = time.monotonic()+1
            return self.snapshot

    def collect(self, account):
        now = time.time()
        warnings = set()
        with ExitStack() as stack:
            def connect(name):
                return stack.enter_context(closing(readonly(self.home/name)))
            state = connect("state_5.sqlite")
            state.row_factory = sqlite3.Row
            hist = connect("thread_history_1.sqlite")
            hist.row_factory = sqlite3.Row
            try:
                logs = connect("logs_2.sqlite")
            except sqlite3.Error:
                warnings.add("logs_unavailable")
                logs = None
            with closing(readonly(self.history)) as db:
                permits = dict(db.execute("SELECT session,started_at FROM batches WHERE account=? "
                                          "AND finished_at IS NULL", (account,)))
                seen = dict(db.execute("SELECT session,first_at FROM observations WHERE account=?", (account,)))
            sql = ("SELECT t.id,t.source,t.name,t.model,t.reasoning_effort,t.created_at,t.updated_at,t.archived,"
                   "t.tokens_used,t.rollout_path,e.parent_thread_id AS edge FROM threads t LEFT JOIN "
                   "thread_spawn_edges e ON t.id=e.child_thread_id WHERE t.creator_account_id=? AND ")
            records = {r["id"]: r for r in state.execute(sql+"t.updated_at>=?", (account, int(now-86400)))}
            pending = list(set(records) | set(permits))
            handled = set()
            items = {}
            fresh = {}
            while pending:
                sid = pending.pop()
                if sid in handled:
                    continue
                handled.add(sid)
                row = records.get(sid) or state.execute(sql+"t.id=?", (account, sid)).fetchone()
                if not row:
                    continue
                turn = hist.execute("SELECT turn_id,started_at,completed_at,status,rollout_byte_offset "
                                    "FROM thread_turns WHERE thread_id=? ORDER BY rollout_ordinal DESC LIMIT 1",
                                    (sid,)).fetchone()
                tid = turn["turn_id"] if turn else None
                status = turn["status"] if turn else "unknown"
                key = sid, tid, status, row["updated_at"], row["archived"]
                cached = self.cache.get(key)
                if cached and cached[0] > now:
                    child, parent, name, ev = cached[1:]
                    fresh[key] = cached
                else:
                    child, parent, name = lineage(self.home, row)
                    try:
                        ev = evidence(logs, sid, turn)
                    except sqlite3.Error:
                        warnings.add("logs_unavailable")
                        ev = {}
                    if not ev.get("model"):
                        try:
                            ev.update(turn_context(self.home, row["rollout_path"], turn))
                        except (ValueError, OSError):
                            pass
                    ttl = 1 if status == "inProgress" else (90 if ev.get("service_tier") else 20)
                    fresh[key] = (now+ttl, child, parent, name, ev)
                if parent and parent not in handled:
                    pending.append(parent)
                tier = ev.get("service_tier")
                speed = {"default": "standard", "priority": "fast", "fast": "fast",
                         "ultrafast": "ultrafast"}.get(tier, "unknown")
                activity = max(row["updated_at"], turn["started_at"] or 0) if turn else row["updated_at"]
                if ev.get("at"):
                    try:
                        activity = max(activity, datetime.fromisoformat(ev["at"]).timestamp())
                    except ValueError:
                        pass
                running = status == "inProgress" and not row["archived"]
                items[sid] = dict(session=sid, name=name, is_agent=child, parent=parent,
                    created_at=iso(row["created_at"]), updated_at=iso(row["updated_at"]),
                    first_observed_at=iso(seen.get(sid)), permit_started_at=iso(permits.get(sid)),
                    turn_id=tid, started_at=iso(turn["started_at"]) if turn else None,
                    completed_at=iso(turn["completed_at"]) if turn else None, status=status,
                    activity=("archived" if row["archived"] else ("active" if now-activity <= 300 else "quiet")
                              if running else status),
                    model=ev.get("model"), reasoning_effort=ev.get("effort"), source=ev.get("source"),
                    observed_at=ev.get("at"), speed=speed, service_tier=tier,
                    speed_observed_at=ev.get("tier_observed_at"), speed_source=ev.get("tier_source"),
                    backend_tier_confirmed=False, saved_model=row["model"], saved_effort=row["reasoning_effort"],
                    total_tokens=row["tokens_used"])
            self.cache = fresh
        for item in items.values():
            if item["parent"] not in items:
                item["parent"] = None
        return {"sampled_at": iso(now), "warnings": sorted(warnings),
                "sessions": sorted(items.values(), key=lambda x:x["updated_at"] or "", reverse=True)}
