# Codex Weekly Coordinator

Tell Codex “leave 20% of my weekly quota” or “wrap up by 4 PM.” A Windows service checks the signed-in account before each participating session starts another small batch. Within five percentage points of a requested floor, it admits one batch at a time. A local dashboard shows the latest model, reasoning effort and Fast request for each chat and subagent.

**This is a cooperative limit.** Running work, other account activity and delayed updates can take the balance below the target. A session budget measures the change on the whole account.

[繁體中文安裝與用法](批次協調.md) · [Instructions installed for Codex](codex-rules.md)

## Install on Windows

Use Python 3.11+ with `python.exe` and `codex.exe` on PATH. Sign in to the Codex CLI with your ChatGPT account. No third-party Python packages are needed.

**Ask Codex to install by repository name**

> Install the GitHub project `stantheman0128/codex-weekly-coordinator` on this Windows PC. Review its installer and rules, preserve existing AGENTS.md instructions, run `python install.py` from the project directory and verify the local dashboard.

**Or use PowerShell with GitHub CLI**

```powershell
gh repo clone stantheman0128/codex-weekly-coordinator
python .\codex-weekly-coordinator\install.py
```

You can also download the ZIP from GitHub, extract it and run `python install.py` from the extracted folder. The installer copies the service into `%LOCALAPPDATA%\CodexWeeklyCoordinator`, backs up existing global instructions before appending its rules, and starts the service. Existing manual coordinator instructions are preserved. Open [the dashboard](http://127.0.0.1:48761/live) and start a fresh Codex chat.

> Fix the failing tests in small batches. Stop when weekly remaining reaches 20% or by 4 PM today, whichever comes first.

**Before installing** — The service reads local Codex metadata, including session names and IDs, and uses your signed-in CLI to check quota. Reset notifications can queue messages and wake eligible idle threads, which may consume quota. Keep it on loopback and use it only on a trusted PC. Some subagents may receive updates only through the coordinator API. See [reset behavior and opt-out](#weekly-reset-notifications).

The starter returns the current coordination status. Sessions on this machine reach the same service at `http://127.0.0.1:48761`. The starter launches it on demand and reuses an existing healthy instance. After a reboot, the next invocation starts it again.

## Live sessions

Open [the live dashboard](http://127.0.0.1:48761/live) or read [GET /runtime](http://127.0.0.1:48761/runtime).
The visible page refreshes every three seconds. Runtime queries read local SQLite metadata and share a one-second cache. They reuse the coordinator's account reading without polling the provider. The view covers sessions updated within 24 hours, current permit holders and their identifiable ancestors on the same account. Recent history shows the latest turn per session. Opening a name reveals the thread creation time, first observation by this installation, permit start, and separate turn ID. The API uses UTC and the page displays Taipei time.

Model and reasoning effort prefer same-turn request metadata, then feedback tags, then a matching local turn context. The saved picker settings are separate. A speed of `fast` means the matching local turn requested priority. This is not a server-side receipt or a billing record. The dashboard shows the evidence time and leaves missing speeds unknown. An in-progress turn with no signs of activity for five minutes is marked quiet. This status never releases permits or restarts work. Local metadata formats can change with Codex versions. Restrict the listener to loopback because the dashboard includes chat names and IDs.

## Codex instructions

The installer adds [these global rules](codex-rules.md) to AGENTS.md under CODEX_HOME, normally ~/.codex. For manual setup, run `python install.py --skip-rules` and merge the instructions yourself. `python install.py --no-start` installs files and rules without starting the service. If a different version is installed, setup stops before replacing its files.

To remove the managed instructions, run `python install.py --remove-rules`. The service, history and manual instructions stay in place. If you edited the block, review it manually. No Windows startup task is created.

See [the Traditional Chinese guide](批次協調.md) for request examples and recovery of interrupted batches.

## What gets measured

- `GET /usage` reads the signed-in account's seven-day window. Clients share a one-second cache and concurrent reads share a refresh. Completing an exclusive batch invalidates the cache.
- `GET /sessions` reports local token counters for sessions associated with the account and updated in the last 24 hours. `GET /history` shows quota samples actually collected in the last 24 hours.
- `GET /coordination` returns the snapshot, cache duration, serialization margin, boot-recovery status and active batches. The service stores its grant history in `%LOCALAPPDATA%\CodexWeeklyCoordinator\usage-history.sqlite`. Codex contacts its provider for quota readings.

### Self-service lookup

Ask a session with the updated rules to report this week's usage including subagents. In a Codex PowerShell tool call, run

```powershell
Invoke-RestMethod "http://127.0.0.1:48761/usage/self?session=$env:CODEX_THREAD_ID"
```

Append `&period=previous` for the prior observed window. The session ID selects a thread on this trusted local machine. It does not authenticate the caller. The endpoint checks the shared quota snapshot and returns the last indexed report. On HTTP 202 retry after five seconds for up to 90 seconds. A missing record is unknown. HTTP 404 means prior data is unavailable and 503 indicates a service or account problem.

Compare `own` with `family` (this thread plus all indexed descendants, even when querying a child). Never add these totals together. `estimated_pp` covers attributed account changes. `provisional_pp` scores `pending_tokens` after the latest change or gap and may be revised or discarded. Display both estimates separately as percentages of the full weekly quota. Append `%` directly (0.009613 becomes 0.009613%). Both return null before calibration. After downtime, matching local quota records can refine an already confirmed reset boundary for reporting only. Check `recovered_samples`, the sample time and any warnings.

### Service health

The Windows starter launches a supervisor. [GET /health](http://127.0.0.1:48761/health) reports worker health, provider readiness and index readiness separately. The supervisor probes its own child every ten seconds with a five-second timeout. It replaces that child after six consecutive failed checks or an abnormal exit, with retries spaced up to a minute apart. Sign-in errors alone do not trigger a restart. To stop intentionally, stop the matching supervisor first, then its server. Existing standalone processes need a one-time restart via the starter to enable supervision.

### Weekly usage by session (%)

Open [Weekly estimates](http://127.0.0.1:48761/live#attribution) or read [GET /attribution](http://127.0.0.1:48761/attribution). HTTP 202 means the first report is being built. The dashboard shows the current and previous observed windows, capped at 14 days. The API lists them oldest first. Check the displayed sampling time, `pending_rollouts`, and `warnings` before using a report. Estimates can change as more records arrive.

* `own` counts just this thread. A root's `family` includes its descendants. Sum either all own rows or just the families. Reasoning is part of output. Profiles include model, effort and locally recorded request tier when available. Tier labels expire from local logs and can be unknown.
* `observed_pp` is the sum of visible increases in account usage. The coordinator uses the token activity between increases. It leaves the first increment after startup, a sampling gap over three minutes, a refill or a reset unassigned. No points are assigned for work after the last observed increment until another one arrives.
* After eight usable intervals, a nonnegative ridge regression estimates consumption from fresh input, cached input and output, with extra terms for sufficiently frequent model, effort and tier labels. Scores are capped at each interval's observed change. Unexplained points remain in `unassigned_pp`. `solo_pp` and `overlap_pp` split an estimate by whether other local threads contributed in the same interval.
* These are local estimates. Other devices, missing files, integer rounding, delayed reporting and changing pricing can all distort attribution. Even a single active local thread does not establish ownership of an account change. No estimate changes a permit, task budget, or notification.

The background worker reads local Codex records incrementally and refreshes about every 30 seconds after backfill. It adds no upstream quota requests. A separate SQLite file next to the history database (`.attribution.sqlite` suffix) caches account and thread IDs, offsets, response IDs, request metadata and token counts. It stores no conversation text. Keep this file private.

### Weekly reset notifications

While the service is running, one background worker checks the account roughly every 60 seconds when idle, every 12 seconds during coordinated activity or a long poll, and every 2 seconds from one minute before the predicted reset through two minutes after. Foreground reads also contribute fresh observations. Provider failures back off from at least 15 seconds up to five minutes. These intervals govern local checks. The provider controls when updated usage becomes visible.

The first reading establishes a baseline for each account. The [dashboard](http://127.0.0.1:48761/live) shows the latest change, the time the coordinator detected it and the next expected reset. The service compares the provider's reset time and remaining quota independently. A shift of up to 60 seconds counts as clock drift.

| Event type | Evidence from usable readings | Eligible for reset notification |
|---|---|---|
| `scheduled_reset` | The old window elapsed and the reset time advanced by over 60 seconds. | Yes |
| `early_reset` | Before expiry, the reset time advanced by over 60 seconds and remaining quota increased. | Yes |
| `quota_refill` | Remaining quota increased, including a return to 100%, without evidence of a new window. | No |
| `reset_time_adjusted` | The reset time shifted by over 60 seconds without evidence of a new window or refill. | No |

With a single signal, `quota_pending` shows the tentative type and the worker checks again in about two seconds. A second fresh reading must support it within 120 seconds. Cache hits cannot confirm a change. If the other signal follows within that interval, the log can show both an earlier observation and a confirmed reset. Only the reset can trigger delivery. These classifications are local inferences. Detection time can lag the provider's change.

For a percentage-point budget, the coordinator groups grants by account, session and identical limits from the first grant. It subtracts observed refills from the balance used to check the original floor. When different, `effective_remaining_percent` shows that adjusted balance and `weekly_remaining_percent` shows the account balance. A change of more than 60 seconds to a bound `window_reset` still stops the task as a precaution. Absolute floors use the account balance.

| Endpoint | Use |
|---|---|
| `GET /usage`, `GET /coordination`, `POST /acquire`, `POST /complete` | Existing clients can read `latest_reset` and `reset_cursor` alongside their usual response. Before the first confirmed event, these are `null` and `0`. |
| `GET /resets?after=N&wait=45` | Return account events with IDs above the saved cursor, in order. The server can hold the connection for up to 45 seconds and returns an empty list on timeout. Process `events`, save `cursor`, then repeat. Set `wait=0` for a single read. |
| `GET /quota-events?after=N&wait=45` | Replay all four types from SQLite with the same polling options. Use the separate `quota_cursor` from `/usage` to wait for new changes, or start at 0 for history. `latest_quota_event` shows the last change. Only reset entries have a non-null `reset_id` linking them to `/resets`. |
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
