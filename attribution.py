"""Local, retrospective quota estimates. Never used for admission or reset delivery."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime
import json
import sqlite3
import threading
import time

from session_runtime import iso, lineage, readonly, transcript


def schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS local_samples(account, at REAL, used INTEGER, marker INTEGER,"
               "PRIMARY KEY(account,at))")
    db.execute("CREATE TABLE IF NOT EXISTS offsets(account, sid, file_id, pos, tid, effort, "
               "PRIMARY KEY(account,sid))")
    db.execute("CREATE TABLE IF NOT EXISTS responses(account, sid, rid, at REAL, turn, model, effort, "
               "fresh INTEGER, cached INTEGER, output INTEGER, reasoning INTEGER, PRIMARY KEY(account,rid))")
    db.execute("CREATE INDEX IF NOT EXISTS responses_time ON responses(account,at)")
    db.execute("CREATE INDEX IF NOT EXISTS responses_thread ON responses(account,sid)")
    db.execute("CREATE TABLE IF NOT EXISTS tiers(account,sid,turn,at REAL,tier,PRIMARY KEY(account,sid,turn,at))")


def index_file(db, account, sid, path, since, stop, initial=0, budget=32*1024*1024):
    """Commit only complete lines and matching thread IDs. Forks can contain a parent's history."""
    st = path.stat()
    identity = str(st.st_ino)
    prior = db.execute("SELECT file_id,pos,tid,effort FROM offsets WHERE account=? AND sid=?",
                       (account, sid)).fetchone()
    pos, tid, effort = initial, None, None
    if prior and prior[0] == identity and prior[1] <= st.st_size:
        _, pos, tid, effort = prior
    elif prior:
        with db:
            db.execute("DELETE FROM responses WHERE account=? AND sid=?", (account, sid))
            db.execute("DELETE FROM offsets WHERE account=? AND sid=?", (account, sid))
    if pos == st.st_size:
        return False
    until = min(st.st_size, pos + budget)
    with path.open("rb", buffering=262144) as stream:
        stream.seek(pos)
        while pos < until and not stop.is_set():
            batch, samples = [], []
            start = pos
            while pos < min(until, start + 16*1024*1024):
                line = stream.readline(65536)
                if not line.endswith(b"\n"):
                    # Large tool/media records do not contain token counters.
                    while line and not line.endswith(b"\n") and not stop.is_set():
                        line = stream.readline(262144)
                    if not line or stop.is_set():
                        break
                    pos = stream.tell()
                    continue
                pos = stream.tell()
                if not any(tag in line[:150] for tag in (b'"token_usage_record"', b'"turn_context"', b'"token_count"')):
                    continue
                try:
                    event = json.loads(line)
                    q = event["payload"]
                    if event["type"] == "event_msg" and q.get("type") == "token_count":
                        limits = q.get("rate_limits") or {}
                        at = datetime.fromisoformat(event["timestamp"]).timestamp()
                        if limits.get("limit_id") == "codex" and at >= since:
                            for name in ("primary", "secondary"):
                                w = limits.get(name) or {}
                                used = w.get("used_percent")
                                if (w.get("window_minutes") == 10080 and type(w.get("resets_at")) is int
                                        and type(used) in (float, int) and 0 <= used <= 100):
                                    samples.append((account, at, used, w["resets_at"]))
                        continue
                    if event["type"] == "turn_context":
                        tid, effort = q.get("turn_id"), q.get("effort")
                        continue
                    if event["type"] != "token_usage_record" or q["thread_id"] != sid:
                        continue
                    at = datetime.fromisoformat(event["timestamp"]).timestamp()
                    if at < since or not q.get("response_id"):
                        continue
                    u = q["usage"]
                    cached = u.get("cached_input_tokens", 0)
                    counts = u["input_tokens"] - cached, cached, u["output_tokens"], u.get("reasoning_output_tokens", 0)
                    if not all(type(n) is int and n >= 0 for n in counts):
                        continue
                    batch.append((account, sid, q["response_id"], at, q["turn_id"], q.get("model"),
                                  effort if tid == q["turn_id"] else None, *counts))
                except (ValueError, KeyError, TypeError, AttributeError):
                    continue
            if start == pos:
                break
            with db:
                db.executemany("INSERT OR IGNORE INTO responses VALUES (?,?,?,?,?,?,?,?,?,?,?)", batch)
                db.executemany("INSERT OR IGNORE INTO local_samples VALUES (?,?,?,?)", samples)
                db.execute("INSERT OR REPLACE INTO offsets VALUES (?,?,?,?,?,?)",
                           (account, sid, identity, pos, tid, effort))
            if pos < st.st_size:
                stop.wait(.025)
    return pos < st.st_size


def catalog(home, account, since):
    with closing(readonly(home/"state_5.sqlite")) as state:
        state.row_factory = sqlite3.Row
        entries = {}
        for row in state.execute("SELECT t.id,t.name,t.source,t.rollout_path,t.tokens_used,e.parent_thread_id AS edge "
                                 "FROM threads t LEFT JOIN thread_spawn_edges e ON e.child_thread_id=t.id "
                                 "WHERE t.creator_account_id=? AND t.updated_at>=? ORDER BY t.updated_at DESC",
                                 (account, int(since))):
            _, parent, name = lineage(home, row)
            entries[row["id"]] = (name, parent, transcript(home, row["rollout_path"]), row["tokens_used"])
        return entries


def first_offset(home, sid, since):
    # Seek to the first relevant turn on long-lived threads. The timestamp
    # filter in index_file still applies to every response.
    try:
        with closing(readonly(home/"thread_history_1.sqlite")) as hist:
            row = hist.execute("SELECT min(rollout_byte_offset) FROM thread_turns WHERE thread_id=? "
                               "AND (started_at>=? OR completed_at>=? OR status='inProgress')",
                               (sid, int(since), int(since))).fetchone()
            return max(0, row[0] or 0)
    except sqlite3.Error:
        return 0


def index_local(db, home, account, since, stop):
    schema(db)
    entries = catalog(home, account, since)
    missing = pending = 0
    saved = dict(db.execute("SELECT sid,pos FROM offsets WHERE account=?", (account,)))
    work = []
    for sid, (_, _, path, tokens) in entries.items():
        if stop.is_set():
            break
        if not path:
            missing += bool(tokens)
            continue
        try:
            size = path.stat().st_size
            start = first_offset(home, sid, since) if size > 32*1024*1024 and sid not in saved else 0
            if start >= size:
                start = 0
            work.append((size-saved.get(sid, start), sid, path, start))
        except OSError:
            missing += bool(tokens)
    deadline = time.monotonic()+6
    for remaining, sid, path, start in sorted(work):
        if stop.is_set():
            break
        if remaining > 0 and time.monotonic() > deadline:
            pending += 1
            continue
        try:
            pending += index_file(db, account, sid, path, since, stop, start)
        except OSError:
            missing += 1
    return entries, missing, pending


def index_tiers(db, home, account, since, stop):
    """Only match request tags on the same thread and turn. Do not persist log bodies."""
    import re
    db.execute("CREATE TABLE IF NOT EXISTS tag_offsets(account,sid,at REAL,PRIMARY KEY(account,sid))")
    with closing(readonly(home/"logs_2.sqlite")) as logs:
        spans = db.execute("SELECT sid,min(at),max(at) FROM responses WHERE account=? AND at>=? GROUP BY sid",
                           (account, since)).fetchall()
        for sid, first, end in spans:
            if stop.is_set():
                return
            old = db.execute("SELECT at FROM tag_offsets WHERE account=? AND sid=?", (account, sid)).fetchone()
            if old and old[0] >= end:
                continue
            # Historical feedback logs can be very large and have limited retention.
            # Record live request tags going forward, without guessing earlier tiers.
            begin = int((old[0] if old else first) - 120)
            earliest = logs.execute("SELECT ts FROM logs WHERE thread_id=? AND ts>=? ORDER BY ts LIMIT 1",
                                    (sid, begin)).fetchone()
            if not earliest or earliest[0] > end+2:
                continue
            begin = max(begin, earliest[0], int(end)-3600)
            for ts, body in logs.execute("SELECT ts,feedback_log_body FROM logs WHERE thread_id=? "
                                         "AND ts BETWEEN ? AND ? AND target='feedback_tags' "
                                         "AND length(feedback_log_body)<=65536 AND instr(feedback_log_body,?) ORDER BY ts,ts_nanos,id",
                                         (sid, begin, int(end)+2, '"service_tier"')):
                turn = re.search(r"(?<![\w.])turn_id=([\w-]+)", body)
                tier = re.search(r'"service_tier"\s*:\s*"([\w-]+)"', body)
                if turn and tier:
                    db.execute("INSERT OR REPLACE INTO tiers VALUES (?,?,?,?,?)", (account, sid, turn[1], ts, tier[1]))
            with db:
                db.execute("INSERT OR REPLACE INTO tag_offsets VALUES (?,?,?)", (account, sid, end))


def traces(db, account, since, until):
    """Pair each response with a recent request label if observed."""
    for at, sid, model, effort, fresh, cached, output, reasoning, tier in db.execute(
            "SELECT at,sid,model,effort,fresh,cached,output,reasoning,"
            "(SELECT t.tier FROM tiers t WHERE t.account=r.account AND t.sid=r.sid AND t.turn=r.turn "
            "AND t.at BETWEEN r.at-120 AND r.at ORDER BY t.at DESC LIMIT 1) FROM responses r "
            "WHERE account=? AND at>? AND at<=? ORDER BY at", (account, since, until)):
        yield at, sid, (model, effort, tier), (fresh, cached, output, reasoning)


def segments(samples, events):
    """Close an interval at each visible increment. Never bridge gaps, refills or resets."""
    windows = []
    key = None
    for at, used, reset in samples:
        event = events.get(int(at*1000))
        if not windows or event in ("early_reset", "scheduled_reset"):
            key = {"start": at, "end": at, "spans": [], "observed_pp": 0}
            windows.append(key)
            baseline = last = at
            previous, marker = used, reset
            valid = False  # First visible tick may include consumption before sampling.
            continue
        key["end"] = at
        if at-last > 180 or not reset or not marker or abs(reset-marker)>60 or used < previous or event:
            valid = False
            baseline = at
        if used > previous:
            key["observed_pp"] += used-previous
            if valid:
                key["spans"].append((baseline, at, used-previous))
            baseline, valid = at, True
        last, previous, marker = at, used, reset
    if windows:
        windows[-1]["pending_since"] = baseline
    return windows


def fit(blocks):
    """Nonnegative ridge fit on per-point workload. Shrink sparse features toward zero."""
    from statistics import median
    if len(blocks) < 8:
        return None
    # Cache, fresh input and output have independent coefficients. Extra terms
    # represent differences by model, effort and tier when there is enough data.
    features = Counter(k for _, counts in blocks for k in counts if counts[k])
    keys = [k for k, n in features.items() if n >= 8]
    if not keys:
        return None
    scale = {k: median(c[k]/pp for pp, c in blocks if c[k]) for k in keys}
    columns = []
    for k in keys:
        col = [min(6, c[k]/pp/scale[k]) for pp, c in blocks]
        norm = sum(v*v for v in col)
        ridge = 2 if isinstance(k, str) else 16
        columns.append((k, col, norm, norm+ridge))
    residual = [1.] * len(blocks)
    coef = Counter()
    for _ in range(40):
        for k, col, norm, denominator in columns:
            old = coef[k]
            new = max(0, (sum(v*r for v, r in zip(col, residual))+norm*old)/denominator)
            delta = old-new
            residual = [r+delta*v for v, r in zip(col, residual)]
            coef[k] = new
    return {k: coef[k]/scale[k] for k in keys}


def features(profile, counts):
    inputs, cache, output, _ = counts
    values = {"input": inputs, "cached": cache, "output": output}
    for tag, value in zip(("model", "effort", "tier"), profile):
        if value:
            values[tag, value] = inputs + output
    return values


def summarize(windows, records, entries):
    """Fit across windows, but split points and raw tokens at every reset."""
    import bisect
    blocks = []
    for window in windows:
        window["pending"] = defaultdict(Counter)
        window["activity"] = defaultdict(Counter)
        window["profiles"] = defaultdict(Counter)
        window["intervals"] = [defaultdict(Counter) for _ in window["spans"]]
        window["ends"] = [end for _, end, _ in window["spans"]]
    starts = [w["start"] for w in windows]
    for at, sid, profile, counts in records:
        idx = bisect.bisect_right(starts, at)-1
        if idx < 0 or sid not in entries:
            continue
        w = windows[idx]
        fresh, cached, output, reasoning = counts
        total = fresh + cached + output
        w["activity"][sid].update(fresh_input=fresh, cached_input=cached, output=output,
                                  reasoning=reasoning, tokens=total, responses=1)
        w["profiles"][sid][profile] += total
        j = bisect.bisect_left(w["ends"], at)
        if j < len(w["ends"]) and at > w["spans"][j][0]:
            w["intervals"][j][sid].update(features(profile, counts))
        elif at > w.get("pending_since", float("inf")):
            w["pending"][sid].update(features(profile, counts))
            w["activity"][sid]["pending_tokens"] += total
    for w in windows:
        for (_, _, pp), rows in zip(w["spans"], w["intervals"]):
            if rows:
                blocks.append((pp, sum(rows.values(), Counter())))
    weights = fit(blocks)
    for w in windows:
        rows = w.pop("activity")
        profiles = w.pop("profiles")
        w.pop("ends")
        w.pop("pending_since", None)
        for sid, x in w.pop("pending").items():
            if weights:
                rows[sid]["provisional_pp"] = sum(x[k]*v for k,v in weights.items())
        for (_, _, pp), group in zip(w.pop("spans"), w.pop("intervals")):
            if not group or not weights:
                continue
            scores = {sid: sum(x[k]*v for k, v in weights.items()) for sid, x in group.items()}
            mass = sum(scores.values())
            if not mass:
                continue
            # Never scale a thin local trace up to the entire account drop.
            for sid, score in scores.items():
                share = score*min(1, pp/mass)
                rows[sid]["estimated_pp"] += share
                rows[sid]["overlap_pp" if len(group)>1 else "solo_pp"] += share
        families = defaultdict(Counter)
        roots = {}
        for sid, counts in rows.items():
            root, seen = sid, set()
            while entries[root][1] in entries and entries[root][1] not in seen:
                seen.add(root)
                root = entries[root][1]
            for member in seen | {sid}:
                roots[member] = root
            families[root].update(counts)
        def summary(counter):
            return {k: round(counter[k], 6) for k in ("tokens","fresh_input","cached_input","output",
                                                      "reasoning","responses","estimated_pp","solo_pp","overlap_pp",
                                                      "pending_tokens","provisional_pp")}
        w["sessions"] = [dict(session=sid, name=entries[sid][0], root=roots.get(sid,sid),
                              parent=entries[sid][1] if entries[sid][1] in entries else None,
                              own=summary(rows[sid]), family=summary(families[sid]) if sid in families else None,
                              profiles=[dict(model=m, effort=e, requested_tier=t, tokens=n)
                                        for (m,e,t), n in profiles[sid].most_common()])
                         for sid in sorted(set(roots)|set(families))]
        w["unassigned_pp"] = round(max(0, w["observed_pp"]-sum(x["estimated_pp"] for x in rows.values())), 6)
        w["start"], w["end"] = iso(w["start"]), iso(w["end"])
    return dict(windows=windows, method="local_nonnegative_ridge_v1", calibrated=bool(weights),
                training_intervals=len(blocks), sampled_at=iso(time.time()))



def fill_reset_gaps(db, account, samples, events):
    """Only adjust the analytical boundary of an already confirmed reset after downtime."""
    filled = []
    for at, used, reset in samples:
        event = events.get(int(at*1000))
        if (filled and event in ("scheduled_reset", "early_reset") and reset
                and at-filled[-1][0] > 180):
            last = -1
            for stamp, value, marker in db.execute(
                    "SELECT at,used,marker FROM local_samples WHERE account=? AND at>? AND at<? "
                    "AND marker BETWEEN ? AND ? AND used<=? ORDER BY at",
                    (account, filled[-1][0], at, reset-60, reset+60, used)):
                if value < last:
                    continue
                if last < 0:
                    events.pop(int(at*1000))
                    events[int(stamp*1000)] = event
                filled.append((stamp, value, marker))
                last = value
        filled.append((at, used, reset))
    return filled


def report(history, home, account, stop):
    with closing(readonly(history)) as db:
        db.execute("BEGIN")
        last_reset = db.execute("SELECT COALESCE(MAX(id),0) FROM reset_events WHERE account=?", (account,)).fetchone()[0]
        since = time.time()-14*86400
        resets = [datetime.fromisoformat(row[0]).timestamp() for row in db.execute(
            "SELECT detected_at FROM reset_events WHERE account=? ORDER BY id DESC LIMIT 2", (account,))]
        if len(resets) == 2:
            since = max(since, resets[-1]-.001)
        events = {round(datetime.fromisoformat(t).timestamp()*1000): k for t,k in db.execute(
            "SELECT detected_at,type FROM quota_events WHERE account=?", (account,))}
        samples = db.execute("SELECT at,used,reset FROM samples WHERE account=? AND at>=? "
                             "AND used BETWEEN 0 AND 100 ORDER BY at", (account, since)).fetchall()
    if not samples:
        raise ValueError("no account samples")
    warnings = []
    with closing(sqlite3.connect(str(history)+".attribution.sqlite", timeout=3)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        entries, missing, pending = index_local(db, home, account, since, stop)
        if missing:
            warnings.append("incomplete_rollouts")
        if pending:
            warnings.append("backfill_pending")
        if stop.is_set():
            return None
        try:
            index_tiers(db, home, account, since, stop)
        except sqlite3.Error:
            warnings.append("tier_logs_unavailable")
        if stop.is_set():
            return None
        with db:
            db.execute("DELETE FROM local_samples WHERE account=? AND at<?", (account, since))
            db.execute("DELETE FROM responses WHERE account=? AND at<?", (account, since))
            db.execute("DELETE FROM tiers WHERE account=? AND at<?", (account, since-120))
        filled = fill_reset_gaps(db, account, samples, events)
        result = summarize(segments(filled, events), traces(db, account, samples[0][0], samples[-1][0]), entries)
        return dict(result, reset_cursor=last_reset, warnings=warnings, missing_rollouts=missing,
                    recovered_samples=len(filled)-len(samples), pending_rollouts=pending)


class Attribution:
    """Run outside the quota lock. A cold index or a failed refresh cannot block /acquire."""
    def __init__(self, monitor):
        self.monitor = monitor
        self.data = None
        self.generation = None
        self.thread = None
        self.wake = threading.Event()
        self.progress = time.monotonic()
        self.memory_failures = 0

    def start(self):
        if not self.thread or not self.thread.is_alive():
            self.thread = threading.Thread(target=self.loop, name="quota-attribution", daemon=True)
            self.thread.start()

    def loop(self):
        monitor = self.monitor
        while not monitor.poll_stop.is_set():
            self.progress = time.monotonic()
            self.wake.clear()
            delay = 1
            with monitor.lock:
                account, generation = monitor.account, monitor.account_generation
            if account:
                delay = 30
                try:
                    data = report(monitor.history, monitor.runtime.home, account, monitor.poll_stop)
                    self.memory_failures = 0
                    if data and data["pending_rollouts"]:
                        delay = 3
                    with monitor.lock:
                        if generation == monitor.account_generation:
                            self.data, self.generation = data, generation
                except Exception as error:
                    if isinstance(error, MemoryError):
                        self.memory_failures += 1
                    import sys
                    print("Attribution unavailable", type(error).__name__, file=sys.stderr, flush=True)
                    with monitor.lock:
                        self.data, self.generation = None, generation
            self.wake.wait(delay)

    def read(self):
        with self.monitor.lock:
            if not self.monitor.account or self.monitor.failures:
                return 503, {"error": "account unavailable"}
            if self.generation != self.monitor.account_generation:
                return 202, {"status": "indexing"}
            if not self.data:
                return 503, {"error": "attribution unavailable"}
            return 200, self.data


    def self_usage(self, sid, period):
        monitor = self.monitor
        with monitor.lock:
            monitor.refresh()
            status, report = self.read()
            if status != 200:
                return status, report
            current = monitor.snapshot[0]
            if (report["reset_cursor"] != current["reset_cursor"] or
                    time.time()-datetime.fromisoformat(report["sampled_at"]).timestamp() > 120):
                self.wake.set()
                return 202, {"status": "refreshing"}
            if period == "previous" and len(report["windows"]) < 2:
                return 404, {"error": "previous window unavailable"}
            window = report["windows"][-1 if period == "current" else -2]
            if period == "current" and time.time()-datetime.fromisoformat(window["end"]).timestamp() > 5:
                self.wake.set()
            items = {row["session"]:row for row in window["sessions"]}
            if sid not in items:
                if period == "current":
                    self.wake.set()
                    return 202, {"status": "no indexed activity for this session", "retry_after_seconds": 5}
                return 404, {"error": "no indexed activity"}
            children = defaultdict(list)
            for row in items.values():
                children[row["parent"]].append(row["session"])
            seen, queue = {sid}, [sid]
            family = Counter()
            while queue:
                key = queue.pop()
                family.update(items[key]["own"])
                for child in children[key]:
                    if child not in seen:
                        queue.append(child)
                        seen.add(child)

            def totals(counts):
                result = dict(counts)
                for k in ("estimated_pp", "provisional_pp", "solo_pp", "overlap_pp"):
                    result[k] = round(counts[k], 6) if report["calibrated"] else None
                return result
            return 200, dict(session=sid, period=period, start=window["start"], end=window["end"],
                             sampled_at=report["sampled_at"], reset_cursor=report["reset_cursor"],
                             own=totals(items[sid]["own"]), family=totals(family), descendants=len(seen)-1,
                             observed_account_pp=window["observed_pp"], unassigned_pp=window["unassigned_pp"],
                             warnings=report["warnings"], pending_rollouts=report["pending_rollouts"],
                             recovered_samples=report["recovered_samples"],
                             calibrated=report["calibrated"], training_intervals=report["training_intervals"],
                             method=report["method"], estimated=True)
