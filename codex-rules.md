## Weekly quota for Codex tasks

When the user gives a weekly quota or work deadline, coordinate the task through
http://127.0.0.1:48761. Finish earlier when the task is complete.
If the service is offline, run the following in PowerShell and retry:
`& "$env:LOCALAPPDATA/CodexWeeklyCoordinator/start-coordinator.ps1"`.

Before each bounded, independently finishable batch, POST JSON to `/acquire`
at the same base URL (Content-Type: application/json), with `session` set to this
thread's CODEX_THREAD_ID (or one stable UUID if unavailable) and `batch` to a new UUID. Include a `limits` object:
`remaining_floor` for a requested remaining percentage, `deadline` for an absolute
Unix timestamp in seconds, or both. Use only the limits requested. For "use at most N percentage points", read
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
Never restart cancelled, completed or user-stopped work. Preserve all original task limits. Only resume authorized work that can cross a
reset after checking its progress and obtaining a fresh grant.
