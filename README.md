# Codex Weekly Coordinator

A Windows loopback service lets cooperating Codex sessions share a weekly quota reading and request permission before starting a batch. The default rule keeps sessions parallel above 25% remaining, admits one small batch at a time from 25% down to just above 20%, and stops admitting work at 20% or below.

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
When the user asks to work until Codex weekly quota has 20% remaining, coordinate
through http://127.0.0.1:48761. Finish earlier when the task is complete.
If the service is offline, run the following in PowerShell and retry:
`& "$env:LOCALAPPDATA/CodexWeeklyCoordinator/start-coordinator.ps1"`.

Before each bounded, independently finishable batch, POST JSON to `/acquire`
at the same base URL (Content-Type: application/json), with `session` set to this
thread's stable ID and `batch` to a new UUID. Keep this pair across retries.
Check that `stop_at` matches 20. Only a `grant` permits work.
For `wait`, wait `retry_after_seconds` and retry the same batch; for `stop`,
end the quota-bound work. For `finished`, this batch is already done.
On an unavailable response, pause new work and retry. A replayed grant refers
to the same batch; check its state before executing it again. When the work
and its child tasks have finished, or an unused grant is abandoned, POST the same
JSON to `/complete` and verify the `complete` decision.
```

For a PowerShell request example, decision meanings and recovery of an interrupted batch, see the [batch guide in Traditional Chinese](批次協調.md).

## What gets measured

- `GET /usage` reads the signed-in account's seven-day window through Codex App Server. Clients share a 15-second cache. Completing an exclusive batch invalidates that cache so the next decision refreshes the account reading.
- `GET /sessions` reports local token counters for sessions associated with the account and updated in the last 24 hours. `GET /history` shows quota samples actually collected in the last 24 hours.
- `GET /coordination` returns the snapshot, thresholds and active batches. Grants and completions survive a restart in `%LOCALAPPDATA%\CodexWeeklyCoordinator\usage-history.sqlite`. All clients on the machine use the same file through the loopback service. Codex contacts its provider for the quota reading; the coordinator keeps its database on the local machine.

The stop rule controls new batches from participating sessions. Work already dispatched, other devices, and delayed provider accounting can take the account below the target. Small batches near the floor reduce that risk. The API reports the account's weekly percentage as a whole number. Local token counts help compare sessions and cannot identify exactly what share of that percentage each consumed.

## Verify

```powershell
python test_coordination.py
```

The HTTP tests start isolated local servers with controlled quota readings; they exercise simultaneous requests, threshold transitions, restart, duplicate requests, and upstream outages.
