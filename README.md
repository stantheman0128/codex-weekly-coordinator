# Codex Weekly Coordinator

A Windows loopback service lets Codex sessions share an account quota reading and request permission before starting a batch. The user gives each task its own weekly allowance, remaining-percentage floor, deadline, or a combination. A session within five percentage points of its floor requests one exclusive small batch.

## Install on Windows

Use Python 3.11+ with `python.exe` on PATH and a Codex CLI signed in to the ChatGPT account you want to track. From the repository root, run this in PowerShell.

```powershell
$installDir = Join-Path $env:LOCALAPPDATA 'CodexWeeklyCoordinator'
New-Item -ItemType Directory -Force -Path $installDir | Out-Null
Copy-Item -LiteralPath '.\usage_server.py', '.\start-coordinator.ps1' -Destination $installDir
& "$installDir/start-coordinator.ps1"
```

The starter returns the current coordination status. Sessions on this machine reach the same service at `http://127.0.0.1:48761`. The starter launches it on demand and reuses an existing healthy instance. After a reboot, the next invocation starts it again.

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
```

For a PowerShell request example, decision meanings and recovery of an interrupted batch, see the [batch guide in Traditional Chinese](批次協調.md).

## What gets measured

- `GET /usage` reads the signed-in account's seven-day window on demand. Clients share a one-second cache and concurrent reads share a refresh. After a failed refresh the service waits at least 15 seconds before retrying the provider. Completing an exclusive batch invalidates the cache so the next decision refreshes the account reading.
- `GET /sessions` reports local token counters for sessions associated with the account and updated in the last 24 hours. `GET /history` shows quota samples actually collected in the last 24 hours.
- `GET /coordination` returns the snapshot, cache duration, serialization margin, boot-recovery status and active batches. The service stores its grant history in `%LOCALAPPDATA%\CodexWeeklyCoordinator\usage-history.sqlite`. Codex contacts its provider for quota readings.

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
python test_coordination.py
```

The HTTP tests start isolated local servers with controlled quota readings; they exercise simultaneous requests, threshold transitions, restart, duplicate requests, and upstream outages.
