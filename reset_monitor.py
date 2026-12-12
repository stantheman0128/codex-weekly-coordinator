"""Durable, account-scoped evidence of a new Codex weekly quota window."""
import sqlite3


def create_schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS reset_baselines "
               "(account TEXT PRIMARY KEY, window_reset INTEGER NOT NULL, used_before INTEGER NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS reset_events "
               "(id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, detected_at TEXT NOT NULL, "
               "previous_resets_at INTEGER NOT NULL, resets_at INTEGER NOT NULL, "
               "previous_used_percent INTEGER NOT NULL, weekly_remaining_percent INTEGER NOT NULL, reason TEXT NOT NULL, "
               "UNIQUE(account, resets_at))")
    db.execute("CREATE INDEX IF NOT EXISTS reset_events_by_account ON reset_events(account,id)")


def observe(db, account, usage, now):
    """Advance the confirmed window and append its event in the caller's transaction."""
    reset, used = usage["resets_at"], usage["weekly_used_percent"]
    if type(reset) is not int or reset <= 0 or type(used) is not int or not 0 <= used <= 100:
        return None
    prior = db.execute("SELECT window_reset,used_before FROM reset_baselines WHERE account=?", (account,)).fetchone()
    if prior is None:
        # A first observation (including upgrades with old samples) cannot prove a transition.
        db.execute("INSERT INTO reset_baselines VALUES (?,?,?)", (account, reset, used))
        return None
    anchor, before = prior
    if abs(reset - anchor) <= 60:
        # Usage and window updates can arrive on different reads. Retain the old window's high water mark.
        if used > before:
            db.execute("UPDATE reset_baselines SET used_before=? WHERE account=?", (used, account))
        return None
    if reset < anchor or reset <= now or used == 100 or usage["ordinary_usage_allowed"] is not True:
        return None
    if used < before:
        reason = "usage_drop"
    elif now >= anchor:
        reason = "window_elapsed"
    else:
        return None
    event = {"detected_at": usage["fetched_at"], "previous_resets_at": anchor, "resets_at": reset,
             "previous_used_percent": before, "weekly_remaining_percent": 100 - used, "reason": reason}
    cursor = db.execute("INSERT INTO reset_events(account,detected_at,previous_resets_at,resets_at,previous_used_percent,"
                        "weekly_remaining_percent,reason) VALUES (:account,:detected_at,:previous_resets_at,:resets_at,"
                        ":previous_used_percent,:weekly_remaining_percent,:reason)", {"account": account, **event})
    event["id"] = cursor.lastrowid
    db.execute("UPDATE reset_baselines SET window_reset=?,used_before=? WHERE account=?", (reset, used, account))
    return event


def read_events(db, account, after=None):
    fields = "id,detected_at,previous_resets_at,resets_at,previous_used_percent,weekly_remaining_percent,reason"
    cursor = db.cursor()
    cursor.row_factory = sqlite3.Row
    if after is None:
        row = cursor.execute(f"SELECT {fields} FROM reset_events WHERE account=? ORDER BY id DESC LIMIT 1",
                             (account,)).fetchone()
        return dict(row) if row else None
    rows = cursor.execute(f"SELECT {fields} FROM reset_events WHERE account=? AND id>? ORDER BY id LIMIT 100",
                          (account, after))
    return [dict(row) for row in rows]
