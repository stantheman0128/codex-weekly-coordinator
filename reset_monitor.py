"""Durable, account-scoped observations of Codex weekly quota changes."""
import sqlite3


DRIFT = 60
CONFIRM_WITHIN = 120
FIELDS = ("detected_at,previous_resets_at,resets_at,previous_used_percent,"
          "weekly_remaining_percent,reason")
RESET_TYPE = ("CASE WHEN CAST(strftime('%s',detected_at) AS INTEGER) >= previous_resets_at "
              "THEN 'scheduled_reset' ELSE 'early_reset' END")


def create_schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS reset_baselines "
               "(account TEXT PRIMARY KEY, window_reset INTEGER NOT NULL, used_before INTEGER NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS reset_events "
               "(id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, detected_at TEXT NOT NULL, "
               "previous_resets_at INTEGER NOT NULL, resets_at INTEGER NOT NULL, "
               "previous_used_percent INTEGER NOT NULL, weekly_remaining_percent INTEGER NOT NULL, reason TEXT NOT NULL, "
               "UNIQUE(account, resets_at))")
    db.execute("CREATE INDEX IF NOT EXISTS reset_events_by_account ON reset_events(account,id)")
    db.execute("CREATE TABLE IF NOT EXISTS quota_pending "
               "(account TEXT PRIMARY KEY, kind TEXT NOT NULL, marker INTEGER NOT NULL, "
               "used INTEGER NOT NULL, observed_at REAL NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS quota_events "
               "(id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, detected_at TEXT NOT NULL, "
               "previous_resets_at INTEGER NOT NULL, resets_at INTEGER NOT NULL, "
               "previous_used_percent INTEGER NOT NULL, weekly_remaining_percent INTEGER NOT NULL, reason TEXT NOT NULL, "
               "type TEXT NOT NULL, reset_id INTEGER UNIQUE, observed_at REAL NOT NULL, refill_points INTEGER NOT NULL)")
    db.execute("CREATE INDEX IF NOT EXISTS quota_events_by_account ON quota_events(account,id)")
    # Preserve old reset IDs and delivery state. Never infer events from raw history on upgrade.
    db.execute(f"INSERT INTO quota_events(account,{FIELDS},type,reset_id,observed_at,refill_points) "
               f"SELECT account,{FIELDS},{RESET_TYPE},id,CAST(strftime('%s',detected_at) AS INTEGER),0 "
               "FROM reset_events r WHERE NOT EXISTS (SELECT 1 FROM quota_events q WHERE q.reset_id=r.id) ORDER BY r.id")


def observe(db, account, usage, now):
    """Consume one upstream read. Return (new quota event, pending signal) within the caller's transaction."""
    pending = db.execute("SELECT kind,marker,used,observed_at FROM quota_pending WHERE account=?", (account,)).fetchone()
    if pending:
        db.execute("DELETE FROM quota_pending WHERE account=?", (account,))
    reset, used = usage["resets_at"], usage["weekly_used_percent"]
    if type(reset) is not int or reset <= 0 or type(used) is not int or not 0 <= used <= 100:
        return None, None
    prior = db.execute("SELECT window_reset,used_before FROM reset_baselines WHERE account=?", (account,)).fetchone()
    if prior is None:
        db.execute("INSERT INTO reset_baselines VALUES (?,?,?)", (account, reset, used))
        return None, None
    anchor, before = prior
    moved = abs(reset - anchor) > DRIFT
    if not moved and used > before:
        db.execute("UPDATE reset_baselines SET used_before=? WHERE account=?", (used, account))
    if reset <= now or used == 100 or usage["ordinary_usage_allowed"] is not True:
        return None, None
    dropped = used < before
    if not moved and not dropped:
        return None, None
    # A stale previous window is not a schedule correction. A return to the last
    # confirmed marker after a correction cannot open that same window again.
    last = db.execute("SELECT previous_resets_at,resets_at FROM reset_events WHERE account=? ORDER BY id DESC LIMIT 1",
                      (account,)).fetchone()
    if moved and reset < anchor and last and reset <= last[0] + DRIFT:
        return None, None
    forward = reset > anchor + DRIFT

    # The second signal can lag even the confirmation read. Correlate only adjacent
    # observations of this account, briefly, and only while both signals still hold.
    if (forward and not dropped) or (not moved and dropped):
        recent = db.execute("SELECT type,previous_resets_at,previous_used_percent FROM quota_events "
                            "WHERE account=? AND observed_at BETWEEN ? AND ? ORDER BY id DESC LIMIT 1",
                            (account, now - CONFIRM_WITHIN, now)).fetchone()
        if recent:
            kind, old_reset, old_used = recent
            if forward and kind == "quota_refill" and used < old_used:
                before, dropped = old_used, True
            elif not moved and kind == "reset_time_adjusted" and reset > old_reset + DRIFT:
                anchor, forward = old_reset, True

    reset_id = None
    observed_at, points = now, 0
    if forward and (dropped or now >= anchor) and (not last or reset > last[1] + DRIFT):
        kind = "scheduled_reset" if now >= anchor else "early_reset"
        reason = "usage_drop" if dropped else "window_elapsed"
        row = db.execute(f"INSERT INTO reset_events(account,{FIELDS}) VALUES (?,?,?,?,?,?,?)",
                         (account, usage["fetched_at"], anchor, reset, before, 100 - used, reason))
        reset_id = row.lastrowid
    else:
        kind = "quota_refill" if dropped else "reset_time_adjusted"
        if not (pending and pending[0] == kind and abs(pending[1] - reset) <= DRIFT
                and 0 <= now - pending[3] <= CONFIRM_WITHIN):
            db.execute("INSERT INTO quota_pending VALUES (?,?,?,?,?)", (account, kind, reset, used, now))
            return None, kind
        observed_at = pending[3]
        if dropped:
            points = before - min(used, pending[2])
        reason = "usage_drop" if dropped else "timestamp_change"

    db.execute(f"INSERT INTO quota_events(account,{FIELDS},type,reset_id,observed_at,refill_points) "
               "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
               (account, usage["fetched_at"], anchor, reset, before, 100 - used, reason,
                kind, reset_id, observed_at, points))
    db.execute("UPDATE reset_baselines SET window_reset=?,used_before=? WHERE account=?",
               (reset if moved else anchor, used, account))
    return read_events(db, account, all_changes=True), None


def read_events(db, account, after=None, *, all_changes=False):
    if all_changes:
        table, fields = "quota_events", f"id,{FIELDS},type,reset_id,refill_points"
    else:
        table, fields = "reset_events", f"id,{FIELDS},{RESET_TYPE} AS type"
    cursor = db.cursor()
    cursor.row_factory = sqlite3.Row
    if after is None:
        row = cursor.execute(f"SELECT {fields} FROM {table} WHERE account=? ORDER BY id DESC LIMIT 1",
                             (account,)).fetchone()
        return dict(row) if row else None
    rows = cursor.execute(f"SELECT {fields} FROM {table} WHERE account=? AND id>? ORDER BY id LIMIT 100",
                          (account, after))
    return [dict(row) for row in rows]
