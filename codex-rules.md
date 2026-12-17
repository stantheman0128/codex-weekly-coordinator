## Weekly quota for Codex tasks

When the user gives a weekly quota or work deadline, coordinate the task through
http://127.0.0.1:48761. Finish earlier when the task is complete.
If the service is offline, run the following in PowerShell and retry:
`& "$env:LOCALAPPDATA/CodexWeeklyCoordinator/start-coordinator.ps1"`.

- For this session's Weekly use, read `GET /usage/self?session=<CODEX_THREAD_ID>`
  with this thread's actual UUID from the environment. Append `&period=previous`
  for the prior window. In PowerShell use
  `Invoke-RestMethod "http://127.0.0.1:48761/usage/self?session=$env:CODEX_THREAD_ID"`.
  Report `own` for this thread and `family` including all indexed descendants once.
  In all Weekly reports, display usage as a % of the full weekly quota.
  Append % directly to numeric values without rescaling (0.009613 → 0.009613%).
  Never use pp, percentage points, 百分點 or raw field names as display units.
  Give tokens and label `estimated_pp` as estimated usage from observed changes.
  Show `provisional_pp` separately as provisional usage for pending tokens.
  Preserve up to six decimals for small values. Show null as unknown.
  Check the window, sample time, warnings and pending rollouts. On HTTP 202
  retry after 5 seconds for up to 90 seconds. Missing ID, stale or unavailable
  estimates are unknown. Never use them for admission or change an allowance.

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
