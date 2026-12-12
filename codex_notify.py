"""Send a fixed reset notice via the local Codex queue. Never write to Codex databases."""
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import threading
import time


def rows(home, name, sql, sid):
    uri = (home / (name + ".sqlite")).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
        return db.execute(sql, (sid,)).fetchall()


def eligible(home, account, sid, registered=None):
    """Fail closed on unknown schemas, archived chats and user interruptions."""
    try:
        owner = rows(home, "state_5", "SELECT creator_account_id,archived FROM threads WHERE id=?", sid)
        if not account or owner != [(account, 0)]:
            return None
        turns = rows(home, "thread_history_1", "SELECT status,started_at FROM thread_turns WHERE thread_id=? "
                     "ORDER BY rollout_ordinal DESC LIMIT 1", sid)
        if not turns or turns[0][0] not in ("completed", "inProgress"):
            return None
        state, started = turns[0]
        if registered is not None and (not started or started > registered):
            return None
        if state == "completed" and (home / "goals_1.sqlite").exists():
            goals = rows(home, "goals_1", "SELECT status FROM thread_goals WHERE thread_id=?", sid)
            if goals and goals != [("active",)]:
                return None
        return state
    except sqlite3.Error:
        return None


def queued(home, sid):
    return rows(home, "queue_1", "SELECT payload_json FROM queued_items WHERE thread_id=? LIMIT 2", sid)


def resume(exe, home, account, sid, marker, expires, registered):
    """Let app-server consume the single queued notice. Never call turn/start or steer."""
    ready = threading.Event()
    result = ["queued"]

    def serve():
        process = None
        started = False
        timer = None
        try:
            process = subprocess.Popen([exe, "app-server", "--stdio"], cwd=home,
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                       encoding="utf-8", creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            timer = threading.Timer(40, process.kill)
            timer.start()

            def send(data):
                process.stdin.write(json.dumps(data) + "\n")
                process.stdin.flush()

            send({"id": 1, "method": "initialize", "params": {
                "clientInfo": {"name": "weekly_reset", "version": "1.0"}}})
            for line in process.stdout:
                msg = json.loads(line)
                method = msg.get("method")
                if method and "id" in msg:
                    send({"id": msg["id"], "error": {"code": -32601, "message": "No unattended approvals"}})
                elif msg.get("id") == 1 and "result" in msg:
                    send({"method": "initialized"})
                    if eligible(home, account, sid, registered) != "completed":
                        break
                    items = queued(home, sid)
                    if len(items) != 1 or marker not in items[0][0] or time.time() >= expires:
                        break
                    send({"id": 2, "method": "thread/resume", "params": {"threadId": sid, "excludeTurns": True}})
                elif "error" in msg and "id" in msg:
                    break
                elif msg.get("params", {}).get("threadId") == sid:
                    if method == "turn/started":
                        started = True
                        timer.cancel()
                        result[0] = "wake_started"
                        ready.set()
                    elif method == "turn/completed":
                        break
        except (OSError, ValueError, sqlite3.Error, BrokenPipeError):
            pass
        finally:
            ready.set()
            if timer:
                timer.cancel()
            if process:
                process.stdin.close()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    if not started:
                        process.kill()
                        process.wait()
                process.stdout.close()

    threading.Thread(target=serve, name="weekly-reset-resume", daemon=True).start()
    ready.wait(42)
    return result[0]


def notify(account, sid, event_id, remaining, reset, wake, deadline, registered=None):
    home = Path(os.environ.get("CODEX_HOME", Path.home() / ".codex"))
    exe = shutil.which("codex.exe") or shutil.which("codex")
    state = eligible(home, account, sid, registered if wake else None)
    if not state or not exe:
        return "ineligible"
    expires = min(deadline or reset, reset)
    marker = f"[Weekly Coordinator reset #{event_id} @ {reset}]"
    text = (f"{marker} 自動通知：已確認 weekly 重設，當時剩 {remaining}%。"
            "請保留原有期限、百分點預算及 window_reset。此通知不增加授權，也不代表取得許可。"
            "若已完成、取消、達到使用者指定停止條件或已逾期，請勿重啟。")
    if wake and state == "completed":
        if queued(home, sid):
            return "busy_queue"
        text += "只有原本獲准跨週期繼續且僅因額度暫停的工作，才可在重新取得 /acquire grant 後接續。"
    else:
        text += "依原任務安排在下一批前查核 /acquire，勿重複啟動工作。"
    if time.time() >= expires:
        return "expired"
    sent = subprocess.run([exe, "queue", "--thread", sid, "--message", text], cwd=home, timeout=35,
                          stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    if sent.returncode != 0:
        return "queue_failed"
    if wake and state == "completed":
        return resume(exe, home, account, sid, marker, expires, registered)
    return "queued"
