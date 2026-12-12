# Codex Weekly Coordinator

A Windows loopback service lets Codex sessions share an account quota reading and request permission before starting a batch. The user gives each task its own weekly allowance, remaining-percentage floor, deadline, or a combination. A session within five percentage points of its floor requests one exclusive small batch.

## Install on Windows

Use Python 3.11+ with `python.exe` on PATH and a Codex CLI signed in to the ChatGPT account you want to track. From the repository root, run this in PowerShell.

```powershell
$installDir = Join-Path $env:LOCALAPPDATA 'CodexWeeklyCoordinator'
New-Item -ItemType Directory -Force -Path $installDir | Out-Null
$files = 'usage_server.py', 'reset_monitor.py', 'reset_delivery.py', 'codex_notify.py', 'start-coordinator.ps1', 'session_runtime.py', 'live.html'
Copy-Item -LiteralPath $files -Destination $installDir
& "$installDir/start-coordinator.ps1"
```

The starter returns the current coordination status. Sessions on this machine reach the same service at `http://127.0.0.1:48761`. The starter launches it on demand and reuses an existing healthy instance. After a reboot, the next invocation starts it again.

## Live sessions

Open [the live dashboard](http://127.0.0.1:48761/live) or read [GET /runtime](http://127.0.0.1:48761/runtime).
The visible page refreshes every three seconds. Runtime queries read local SQLite metadata and share a one-second cache. They reuse the coordinator's account reading without polling the provider. The view covers sessions updated within 24 hours, current permit holders and their identifiable ancestors on the same account. Recent history shows the latest turn per session. Opening a name reveals the thread creation time, first observation by this installation, permit start, and separate turn ID. The API uses UTC and the page displays Taipei time.

Model and reasoning effort prefer same-turn request metadata, then feedback tags, then a matching local turn context. The saved picker settings are separate. A speed of `fast` means the matching local turn requested priority. This is not a server-side receipt or a billing record. The dashboard shows the evidence time and leaves missing speeds unknown. An in-progress turn with no signs of activity for five minutes is marked quiet. This status never releases permits or restarts work. Local metadata formats can change with Codex versions. Restrict the listener to loopback because the dashboard includes chat names and IDs.

## Give Codex the rule

Add the following to the user's global Codex instructions (normally `~/.codex/AGENTS.md`). For example: 「幫我逐項修好測試，做到 weekly 剩 20% 就停。」

```markdown
When the user gives a weekly quota or work deadline, coordinate the task through
http://127.0.0.1:48761. Finish earlier when the task is complete.
If the service is offline, run the following in PowerShell and retry:
`& "$env:LOCALAPPDATA/CodexWeeklyCoordinator/start-coordinator.ps1"`.

Before each bounded, independently finishable batch, POST JSON to `/acquire`
at the same base URL (Content-Type: application/json), with `session` set to this
thread's stable ID and `batch` to a new UUID. Include a `limits` object:
`remaining_floor` for a requested remaining percentage, `deadline` for an absolute
Unix timestamp in seconds, or both. For "use at most N percentage points", read
`/usage` once, set the floor to max(0, initial remaining minus N), and set
`window_reset` to that snapshot's `resets_at`. Record those values once per task;
reuse them across batches and restarts. Resolve deadlines in the user's timezone.
If the entire batch and every child run only on this PC and must terminate on a
full Windows restart, add `"lifetime":"local_boot"` to the acquire request. Use
`"durable"` when remote, independently resumable, or uncertain work is involved.
Keep the same IDs, limits and lifetime on retries. Only a `grant` permits work.
For `wait`, wait `retry_after_seconds` and retry the same batch; for `stop`,
wrap up without starting more work. Size batches to leave time for wrapping up.
For `finished`, the permit is closed. If the reason is `host_reboot`, inspect
outputs and side effects before resuming the unfinished work under a fresh batch ID.
On an unavailable response, pause new work and retry. A replayed grant refers
to the same batch; check its state before executing it again. When the work
and its child tasks have finished, or an unused grant is abandoned, POST the same
session and batch IDs to `/complete` (omit limits) and verify the `complete` decision.
Treat a new reset event ID or a Weekly Coordinator notification as a quota update.
Preserve all original task limits. Only resume authorized work that can cross a
reset after checking its progress and obtaining a fresh grant.
```

For a PowerShell request example, decision meanings and recovery of an interrupted batch, see the [batch guide in Traditional Chinese](批次協調.md).

## What gets measured

- `GET /usage` reads the signed-in account's seven-day window. Clients share a one-second cache and concurrent reads share a refresh. Completing an exclusive batch invalidates the cache.
- `GET /sessions` reports local token counters for sessions associated with the account and updated in the last 24 hours. `GET /history` shows quota samples actually collected in the last 24 hours.
- `GET /coordination` returns the snapshot, cache duration, serialization margin, boot-recovery status and active batches. The service stores its grant history in `%LOCALAPPDATA%\CodexWeeklyCoordinator\usage-history.sqlite`. Codex contacts its provider for quota readings.

### Weekly reset notifications

While the service is running, one background worker checks the account roughly every 60 seconds when idle, every 12 seconds during coordinated activity or a long poll, and every 2 seconds from one minute before the predicted reset through two minutes after. Foreground reads also contribute fresh observations. Provider failures back off from at least 15 seconds up to five minutes. These intervals govern local checks. The provider controls when updated usage becomes visible.

The first observation establishes an account baseline. A reset event requires a fresh, usable reading with the reset timestamp more than 60 seconds ahead of the previous window, plus either a lower used percentage or evidence that the previous window has elapsed. Changes to percentage and timestamp may arrive on separate reads. The coordinator records the confirmed event in SQLite so clients can replay it after a restart.

| Endpoint | Use |
|---|---|
| `GET /usage`, `GET /coordination`, `POST /acquire`, `POST /complete` | Existing clients can read `latest_reset` and `reset_cursor` alongside their usual response. Before the first confirmed event, these are `null` and `0`. |
| `GET /resets?after=N&wait=45` | Return account events with IDs above the saved cursor, in order. The server can hold the connection for up to 45 seconds and returns an empty list on timeout. Process `events`, save `cursor`, then repeat. Set `wait=0` for a single read. |
| `GET /reset/status` | Inspect notification delivery status for the current account. |
| `POST /reset/subscribe` | Send `{"session":"<thread ID>","wake":true}` to request a one-shot wake for authorized work that is waiting or paused for quota. The session must have a recent permit of its own. |
| `POST /reset/unsubscribe` | Send `{"session":"<thread ID>"}` to cancel participation in delivery. |

Active holders and recent waiters can receive a reset message through the Codex chat queue. A session stopped by `weekly_floor` or `ordinary_usage_unavailable` can receive a one-shot wake when its deadline permits. Window-bound allowances only receive a notice. A reset preserves the task's original allowance, deadline, and user instructions. Keep stopped or archived work closed unless the user authorized continuation, and acquire a new permit before starting any further eligible batch.

Chat delivery uses a local Codex CLI with `codex queue` and read-only checks of the thread owner, latest turn, goals and queue. Use the actual Codex thread UUID. A queued message is a user-input item and can consume quota when processed. For a wake, the coordinator uses `thread/resume` only for an eligible idle thread with its own notice as the sole queued item. It does not grant tool approvals. An active turn receives a queue item only. The client controls when that item is processed. Missing or incompatible local metadata can prevent chat delivery. HTTP events remain available independently.

In `/reset/status`, `queued` means CLI acceptance and `wake_started` means the app server reported a new turn. Neither proves that the task finished. The outbox claims each delivery once. An interrupted or ambiguous send stays `sending` or `uncertain` to avoid replaying a turn. Review those states manually. An unsubscribe cancels pending delivery and mutes future chat notices until re-subscription. It cannot retract an already queued item.

### Recovery after a Windows restart

On startup, before admitting work, the coordinator checks the Windows System log
for a newer full boot on the same machine. It can retire a `local_boot` grant
recorded before that boot. The audit reason is `host_reboot`; the task's outcome
still needs verification. A coordinator restart or waking from sleep preserves
the permit. Missing boot evidence, older clients that omitted `lifetime`, and
`durable` work leave the permit in place for normal completion or verification.

The stop rule controls new batches from participating sessions. Work already dispatched, other devices, and delayed provider accounting can take the account below the target. Small batches near the floor reduce that risk. The API reports the account's weekly percentage as a whole number. Local token counts help compare sessions and cannot identify exactly what share of that percentage each consumed.

## Verify

```powershell
python -B -m unittest discover
```

The HTTP tests start isolated local servers with controlled quota readings; they exercise simultaneous requests, threshold transitions, restart, duplicate requests, and upstream outages.
