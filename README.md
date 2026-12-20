# ccroll

**Hands your long-running Claude Code session from one subscription account to the next — without breaking stride.**

You're deep into an interactive Claude Code session: hours of context, subagents running, a compaction or two behind you. Then the 5-hour window (or the weekly limit) runs out. Restarting under another account kills your subagents and costs you the re-fill of the whole context anyway. Hitting token limits kills all your subtasks requiring restart and scanning the status. This restart can
take 25% of your session token quota. And switching by hand — `/login`, browser, login rituals — breaks your flow a dozen times a week (or per day if you fan out your work).

ccroll removes the chore. It runs in its own terminal as a live dashboard over all of your accounts, estimates when the active one will hit its limits, and **hot-swaps the live credentials to the account whose unused quota would otherwise expire first** — while your session keeps running, untouched.

```
ccroll 0.1.0  ·  auto-rotate at session≥98% / fable≥97% or ≤60s from a limit · early to next reset when runway>3h  ·  22:04:31

   Account           Session (5h)      Weekly · all      Weekly · Fable    Status
─  ────────────────  ────────────────  ────────────────  ────────────────  ───────
►  tero@example.com   62% ↺0d 02h 10m   31% ↺3d 02h 40m   45% ↺5d 01h 12m  ok
   dev@example.com   100% ↺0d 00h 55m   88% ↺1d 04h 02m  100% ↺2d 03h 15m  BLOCKED
   ops@example.com     0% ↺—             0% ↺rolled        0% ↺rolled      ok
   qa@example.com     12% ↺0d 04h 41m    8% ↺6d 01h 33m    9% ↺6d 01h 33m  ok

burn · tero@example.com
  session        62.0%  ·  burn   14.2%/h  ·  limit in ≈0d 02h 40m  ·  resets in 0d 02h 10m  ✓ reset first
  weekly·all     31.0%  ·  burn    1.1%/h  ·  limit in ≈2d 14h 43m  ·  resets in 3d 02h 40m  ⚠ limit first
  weekly·fable   45.0%  ·  burn    1.9%/h  ·  limit in ≈1d 04h 56m  ·  resets in 5d 01h 12m  ⚠ limit first
  swap cost ≈ session 24.0% · fable 10.0% (n=2)

fleet · 4 accounts · if this burn ran around the clock
  weekly·fable  load  169%  ·  work   319%/wk + handover   336%/wk  ·  capacity   388%/wk  ·  sustainable ≈14.2h/day
  weekly·all    load   89%  ·  work   185%/wk + handover   168%/wk  ·  capacity   398%/wk  ·  slack  11%
  handover 51% of demand  ·  cycle ≈ 0d 05h 00m session-limited  ·  4.8 swaps/day
  runway ≈ 3d 14h 24m at this burn  ·  fable binds  ·  237% fable usable now + 100% refreshed before then

next in line: qa@example.com  (91% fable headroom expires in 6d 01h 33m · 12% session)

events
  21:44:02  → tero@example.com (left dev@example.com: session 97%)
  21:49:11  preload on tero@example.com: session +24% · fable +10%

[q]uit  [r]otate now  [s]can  [p]ause auto-rotate
```

## How it works

Claude Code watches its credentials file (`.credentials.json` in the config dir) **by mtime and reloads it live** when it changes on disk — it has to, because concurrent sessions share that file and rotate refresh tokens through it. ccroll uses that deliberately: to switch accounts it atomically replaces the file with another account's credentials. The running interactive session — TUI, context, subagents, everything — never notices anything beyond "credentials refreshed". No restart, no `/login`, no browser automation, no terminal multiplexer tricks.

Each account lives in its own isolated Claude config dir under `~/.claude-accounts/`, **named by the account's email address** — enforced, not chosen: `ccroll add` logs you in first and then reads the email from the account itself, so the name on screen is always the identity that is actually live, never a label that drifted out of sync. Each account's own identity — the `oauthAccount` object the login writes, naming its email and organization — is stored beside its credentials and refreshed every time you re-add it; that object is what `--sync-identity` copies. From then on ccroll keeps every account's tokens fresh via the same OAuth refresh flow the CLI uses, reads usage through the free OAuth usage endpoint (no quota is spent on monitoring), and — whenever it swaps — first *harvests* the live file back into the store, so rotated refresh tokens are never lost.

The endpoints and the public OAuth client id ccroll talks to are the same ones the Claude Code binary itself uses (verified against the shipped bundle), not third-party services. Your credentials never leave your machine.

## Requirements

- Python 3.10+ (standard library only — no dependencies)
- Claude Code 2.x on Linux — or any platform where it stores credentials in a plain `.credentials.json` file rather than the OS keychain (on macOS it usually uses the Keychain, which ccroll does not manage)
- One or more Claude subscriptions **that are yours to use**

## Install

It's a single file; run it directly or install it as a command:

```bash
python3 ccroll.py status          # run in place
pipx install .                   # …or install the `ccroll` command
```

## Quick start

```bash
# 1. Register your accounts — a one-time interactive login each.
#    Claude Code opens with a fresh isolated profile; complete the login,
#    quit with /exit (not /logout — that revokes the login on the server),
#    and ccroll names the account by its own email (read from the
#    account, so it can never be mislabeled). It then asks "Add another?" —
#    loop through all your accounts in one sitting (14 accounts? fine).
ccroll add

# 2. Register the login your current live session is using
#    (this also copies it into the store, named by its email):
ccroll adopt

# 3. Run the dashboard in its own terminal (e.g. a second IDE terminal):
ccroll
```

That's it. Work normally in your Claude Code session(s). When the active account approaches a limit, ccroll swaps and your session continues on the next account.

### Keep the master running in the background (optional)

The dashboard in step 3 dies with the terminal it runs in. To keep the master running when that terminal or IDE closes, run it as a systemd user service inside its own tmux server. The unit is [`contrib/ccroll-master.service`](contrib/ccroll-master.service):

```bash
./install-tmux-ccroll.sh
```

The script installs the unit and enables it, which starts the master now and at every login. If the unit is already installed, it backs up the old copy first. If `~/.local/bin/ccroll` is missing, it links that path to this checkout. It also turns on lingering, so the master starts at boot and keeps running after you log out. Running it again is safe: it never restarts a master that is already running. By hand, it amounts to:

```bash
cp contrib/ccroll-master.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now ccroll-master   # starts now and at every login
loginctl enable-linger "$USER"                # optional: run without being logged in
```

It runs `~/.local/bin/ccroll` (the `ccroll` command, or a symlink to `ccroll.py`) in a detached tmux session named `ccroll` on a tmux server of its own, `-L ccroll`. Because of that separate server, a plain `tmux ls` or `tmux attach` does not see it. To open the dashboard:

```bash
tmux -L ccroll attach -t ccroll   # or ./ccroll-attach-tmux.sh
```

**Detach with Ctrl-b d.** `q` or Ctrl-C quits the master itself, and the unit does not restart it (`Restart=no`): start it again with `systemctl --user start ccroll-master`. To restart it, run `./restart-tmux-ccroll.sh` (`-a` attaches afterwards), which runs `systemctl --user restart ccroll-master`; linked clients relink on their own and keep their accounts meanwhile. `systemctl --user stop ccroll-master` sends the dashboard SIGTERM, so it exits cleanly, and waits for it. `systemctl --user status ccroll-master`, `tmux -L ccroll ls` and `python3 tools/health.py` check it without attaching.

## Commands

| Command | What it does |
|---|---|
| `ccroll` / `ccroll watch` | Live dashboard + auto-rotation (the main mode) |
| `ccroll status` | One-shot usage table for all accounts |
| `ccroll add` (or `ccroll login`) | Register account(s) via one-time interactive login — each is named by its own email, read from the account after login, and its identity stored alongside its credentials (re-adding an existing account refreshes both) |
| `ccroll adopt` | Save the current live login into the store (under its email) and mark it active — the identity is taken from the live config too, but only when that config still names the same account |
| `ccroll switch <email>` | Hot-swap the live credentials right now (a unique prefix is enough: `ccroll switch ops`) |
| `ccroll list` | Accounts and token expiries |
| `ccroll show <email>` | Everything ccroll keeps about one account (a unique prefix is enough): store dir, stored identity, whether a machine is live on it, its signal label, plan and scopes, **the access and refresh tokens in full** with their expiry and the login's lapse deadline, its last good usage reading, and any `reset-at` override with how it stands (active, expired, or stale once the API reports a new window). Read-only: nothing is refreshed or written. `--json` for raw JSON; `--usage` also reads its usage now with the stored token as it is |
| `ccroll reset-at <email> [WHEN]` | Tell ccroll that the account's weekly windows really reset at `WHEN`, for an extra reset the usage API cannot see (one applied by hand). `WHEN` is local time: `HH:MM` (its next occurrence), `2026-12-06 09:00` or `2026-12-06T09:00`, or relative, `+10h` / `+90m` / `+1d2h`. It must be in the future and earlier than the reset the API reports. Without `WHEN` it prints the override and how it stands; `--clear` removes it. A unique prefix of the email is enough. A running master picks up a change on its next tick, without a restart. See [Rotation policy](#rotation-policy) |
| `ccroll client --master HOST` | On another machine: let the ccroll on `HOST` rotate this machine's live login too; saved after the first link, then just `ccroll client` (see [Multiple machines](#multiple-machines-master-and-clients)) |
| `ccroll release HOST` | Free the account an offline client host holds |
| `ccroll remove <email>` | Take an account out of the store (a unique prefix is enough). It is moved to `~/.claude-accounts/.removed/<email>-<UTC time>/` — move it back to restore it — or deleted with `--purge`. Refused while any machine is live on it (`ccroll switch` away, or `ccroll release HOST` a client that is gone); with `ccroll` running, the master makes the move. The login is not revoked on the server. Asks first unless `--yes` |
| `ccroll relay` | Internal: what a client runs on the master through ssh |

Global flags, valid before any command: `--root` (account store, default `~/.claude-accounts`), `--claude-dir` (live config dir, default `$CLAUDE_CONFIG_DIR` or `~/.claude`), `--by {scoped,weekly}`, `--no-color`, `--version`.

All the tuning flags below belong to `watch`. `switch` accepts the three that apply to a single swap — `--sync-identity`, `--signal-dir` and `--no-signal` — and the other commands take none.

## Rotation policy

ccroll rotates away from the active account when any of these hold:

- session (5-hour) usage ≥ `--threshold` (default **98%**) — proactive, so you never see the "limit reached" banner;
- the all-models weekly limit reaches `--weekly-threshold` (default **98%**);
- the per-model weekly limit (the Fable limit on current Max plans) reaches `--scoped-threshold` (default **97%**) — in either `--by` mode. A full Fable window refuses every Fable request, and a session on it hangs on the refusal exactly as on a full session window: it does not fall back to another model and does not recover on its own;
- **the burn says a limit is closer than `--lead` seconds** (default 60, or one poll interval if that is longer) — on any of the three windows;
- the API reports the account as blocked.

**Accounts without a 5-hour limit rotate on their weekly limits alone.** Anthropic is dropping the session window for Ultra accounts. ccroll does not check the plan. It goes by the usage reading: an account whose reading has no session window is a readable account with no session limit. Its weekly limits decide when it rotates and how it ranks as a candidate. The forecast's cycle and swap cost come from its governing weekly window, and its Session cell reads `none`, which is different from `↺—`, a session window that has not been opened yet. Accounts that still have the 5-hour limit work exactly as before, and a fleet can mix both kinds. The signal feed's `window_resets_utc` stays `null` on such an account, because there is no session reset for anyone to wait for.

**Static thresholds are the latest point, not the trigger.** With a fan-out of subagents an account can burn 150%/h of its session window: 95% → 100% takes two minutes, which is about one poll plus one swap — too late, and every request in flight dies with a 429. So ccroll predicts the time to each limit from the burn estimate and rotates once that prediction drops under the lead time, however far from the static threshold the account still is. The estimate is deliberately pessimistic: the larger of the 45-minute least-squares slope and the recent step slope, so a burst that started two minutes ago is caught before the fit catches up. It restarts at every swap (samples taken while the account sat idle in the fleet scan say nothing about how it burns once live), a spike must persist across two consecutive polls before it counts (the first poll after a swap shows every running agent re-priming its context at once — a one-time jump, not a rate), and early rotation only applies from 50% of a window upward; below that the static thresholds alone decide. The active account is never polled faster than `--interval`, however close a limit is. An earlier version dropped to a 15-second poll under ten minutes from a limit; every account that entered it was throttled by the usage endpoint in those very minutes, which looked like the poll's doing — it was not (see below), but a faster poll buys nothing either. What a close limit needs is the projection (the last reading advanced by rate × age) and the lead, not more reads. Until the new account has an estimate of its own (the post-swap grace plus about two minutes), it is judged at the burn its lane measured on the account it just left — the same agents at the same fan-out — shown dimmed with `(this host's burn before the swap, until a fit of its own)`; only a lane that has never measured a burn falls back to the static thresholds alone.

**Every reading is a lower bound, and is acted on as one.** The agents keep consuming between polls, and for as long as the endpoint refuses to answer, so the figure ccroll last read is never where the account is now. Each window of the active account is therefore projected forward by its measured burn times the age of the reading before any threshold or lead is compared against it, and that comparison runs every second rather than at the next poll — the poll cadence corrects the model, it is not the trigger. This matters most in a blackout: a snapshot frozen at 91% can never cross a 95% threshold however long the endpoint stays silent, which is how one account was held at "91%" for eleven minutes while it burned through to 100%. Projected, that same reading crosses 95% two minutes into the blackout and rotation fires with the reason spelling out its working (`session ≈95% (91% read 2m ago + 111%/h)`). The projection uses the burn that was measured before the reading went stale; a burst that begins during a blackout is still invisible, as it would be to any observer without data.

**Blind, the projection is conservative.** Once the active account's last read attempt has failed (refused, held under a `Retry-After`, or errored), or the reading in hand is older than the poll interval with no poll for it in flight (a poll that never went out), ccroll stops assuming the reading was exact and the burn steady. Each window starts one whole percent higher, because the endpoint reports integers and a 93 can be 93.99, and it rises at the peak burn of this stint: the highest settled 45-minute fit the account has shown since the swap onto it, or the current estimate if that is higher. The thresholds stay the same (98% weekly, 97% scoped and so on), so the margin is not a new constant. It grows with the time nobody can see the account. On Nov 1 an account was read at 93% weekly with a 9%/h fit, every read after that was refused, and the plain projection swapped 34 minutes later at "≈98%". By then the sessions had already hit the limit (the stint had averaged 13%/h over its last 80 minutes and 35%/h at its peak), and the first read after the swap showed 100%. Replayed, the conservative projection rotates 7 minutes into the blackout, `weekly ≈98% conservative (93% read 7m ago + 1% rounding + 35%/h peak) · usage read: rate_limit_error`, before even the fastest burn the stint had shown could have filled it. A healthy lane's reading is often a little older than the interval, because it is stamped when asked for and the next poll may still be waiting for its pacing slot or its answer. That is not blindness: the poll in flight ends in a good read or in an error, and only the error counts. Likewise, a restart's kept reading is not judged blind until its first poll fails. While reads land every interval nothing changes: those decisions are identical to before (`tests/test_differential.py`), and the swaps of Oct 31–Nov 1 whose approaches were fully read replay at the second they happened.

**A swap has a price: the preload.** In the first minutes after a swap every running agent re-primes its full context on the new account at once. With a large fan-out that alone can cost more than half a session window and a quarter of the weekly Fable window — it looks like a burn of 1000%/h and is nothing of the kind. So for `--grace` seconds after a swap (default 300) ccroll ignores the new account's burn series, never rotates early and never pre-empts; the static thresholds still apply, to the reading projected at the lane's pre-swap burn. At the end of the grace it measures what the swap cost on each window (the jump since the swap minus the sustained burn over that time), logs it as an event, shows the running median under the burn block (`swap cost ≈ session 24.0% · fable 10.0% (n=2)`), and uses it twice: a candidate only counts as comfortable if the preload would still leave it real headroom, so ccroll never swaps onto an account the re-prime alone would exhaust; and pre-emption is skipped altogether while the measured cost on the governing window exceeds `--preempt-max-cost` percent (default 5) — at that price a pre-emptive swap loses more than the perishing headroom it saves. A manual `ccroll switch` has no prior reading to measure against, so it starts a grace period but contributes no measurement.

**Which weekly limit picks the next account is a flag.** Any window over its threshold rotates, whatever the mode. `--by` decides which weekly window *ranks the candidates*, paces pre-emption and sets the forecast's cycle. By default (`--by weekly`) that is the all-models weekly limit: the constraint when you work on a model without its own weekly cap (e.g. Opus). Plans with a per-model weekly limit (e.g. the Fable limit on current Max plans) hit *that* wall first when you work on that model; use `--by scoped` to rank the next account by that window.

**The next account is the one whose unused quota is about to go to waste.** Weekly windows roll: a window opens on an account's first use and resets a week later, and whatever headroom is still unused at that moment simply vanishes. So spending from an account that resets in six hours costs nothing in the long run, while spending from one that resets in six days eats into reserve for six days. ccroll therefore ranks every candidate by one number — how fast its unused headroom on the governing window is being lost, in percent per hour — and drains the fastest-perishing one first, keeping accounts with distant resets as reserve. For an open window that rate is headroom divided by hours until reset. An account whose window is not open at all (just reset, not yet touched) has no deadline; the only thing it loses by waiting is the later start of its next week, one full window per seven days, so it is valued at 97/168 ≈ 0.58 %/h. That places it below any account with real quota about to expire and above a nearly spent one with a distant reset — with no special case.

The order of magnitude is what settles it. At the measured swap cost and burn, one session cycle on an account whose window expires within a day rescues about 35 % of a weekly window that would otherwise be lost; the same cycle spent on a fresh account advances its clock by 1–2 hours, worth under 1 %. An earlier version of ccroll put fresh windows first, on the argument that starting their clock is free. It is free, but it is also nearly worthless next to expiring quota, and with a fleet of a dozen or more accounts a fresh one almost always exists, so that rule opened window after window while partially used ones sat and expired. In simulation of a 19-account fleet with any slack that discarded several account-weeks of Fable per week; the unified rule brings it to almost none, at under 1 % throughput when the fleet is saturated, and is insensitive to the exact valuation (halving or doubling it moves the result by under 0.3 %).

Candidates must be comfortably clear of the thresholds to qualify (hysteresis) — measured on each window's *effective* utilisation, so a window that has already rolled over counts as free rather than as whatever the last scan happened to catch — least-loaded is the tie-break, and ties then break on account name so the same fleet always resolves the same way. The choice is confirmed against a fresh read of that account before the swap commits, because fleet data can be up to one scan old and an account may have been consumed on another machine meanwhile. ccroll never swaps onto an account that is already spent.

In simulation against fleets of 4–19 accounts under steady, back-loaded and bursty demand near weekly capacity, perish-rate ordering cut blocked time by roughly 2–4× compared with picking the least-loaded account, at the same swap rate. Pure "earliest reset first" with fresh windows sorted last is not quite right either: it leaves a fresh account untouched even when the alternative is a nearly spent one with a distant reset, which is exactly the case the clock valuation above handles.

**When the weekly window is the bottleneck, ccroll also moves early.** If the fleet is Fable-bound rather than session-bound, the account to *sit on* is the one whose Fable window resets next: its unused headroom is the first to vanish, and being on it at the moment it resets reopens its next week with no idle gap. So while the active account still has headroom, ccroll moves to the account with the earliest reset among the comfortable candidates. The move is gated three ways: the active account's predicted time to any limit must exceed `--preempt-runway` (default 3 h), which keeps pre-emption off entirely while sessions are the constraint (there a pre-emptive swap would only add a cache re-prime); the measured swap cost must be within `--preempt-max-cost`; and the lead has to be worth the swap. A lead of *L* hours on the reset can rescue at most burn × *L* percent of headroom — the two accounts differ only in the order they are drained, and that order can only matter during the interval where one window is still open and the other has already reset — while the swap costs the measured preload on that window. ccroll moves only when burn × *L* exceeds the preload by at least the 1 % step the endpoint reports usage in (a preload measured as 0 % is below 1 %, not free). Both sides are measured, so the bar scales with the burn: at 5 %/h a lead pays from about twelve minutes, at 0.5 %/h from two hours, and a one-minute lead never does. There is deliberately no minimum interval between moves — see below. In simulation of a Fable-bound fleet at weekly capacity this cut blocked time roughly 2–3× (steady 3.6% → 1.2%, bursty 4.5% → 0.4%) for about one extra swap a day. `--no-preempt` restores rotate-only-when-spent. `--touch` goes one step further and also opens freshly reset windows at once (one request there, then on to the next-reset account); that adds another ~1.5 swaps a day and only pays when a swap costs no more than about 1% of the weekly window, so it is opt-in. Touching is the one move that can chain — opening a window removes it from the fresh set and the next fresh account inherits the target — so it is held to **one touch per natural cycle**: after a touch, no further touch until an exhaustion-driven swap has happened. That guard is expressed in the fleet's own rhythm rather than in minutes, so it holds whether a cycle takes ten minutes or ten hours.

**When pre-emption could act, the next account is the one it would pick.** The two orders above disagree: perish rate prefers the account losing the most headroom per hour, pre-emption the one that resets first. Left like that, a spent account rotated to the fastest-perishing candidate, and the moment the grace ended pre-emption moved the lane again to the earliest reset — a double hop, paying a second preload for a stopover of five minutes. On Nov 1 that happened three times in a row (aws → ops → oncall, oncall → ops → tero.heinonen, tero.heinonen → ops → support). So whenever pre-emption could act after the swap — `--preempt` on and the measured preload within `--preempt-max-cost` — rotation picks in pre-emption's own order: among the comfortable candidates, the open window with the earliest reset, once any of them has runway past `--preempt-runway` — judged as pre-emption will judge it once the grace is over (no fit of its own yet, so at the burn the lane measured on the account it is leaving). An unopened window resets a week after first use, later than any open one, so it comes last. When pre-emption could not act — `--no-preempt`, the preload too dear, or no open candidate with runway (sessions binding) — the perish-rate order above stands unchanged. The two orders now agree on where the lane rests, so a rotation is one ordinary swap. The earliest-resetting account is chosen even when its own runway is short: pre-emption's runway gate is on the account it leaves, so from any candidate with runway it would move there anyway (the second Nov 1 hop, oncall → support → tero.heinonen, was exactly that). In simulation (23 accounts, 1–3 lanes, four weeks, 24 seeds, with outside use) this took preemptive hops within an hour of a rotation from 0.90 to 0.01 a day (zero after the first week), swaps from 4.0 to 3.1 a day and the preload spent from 3.0 % to 2.35 % of fleet capacity, with blocked time and perished headroom unchanged within noise.

**An extra reset the API cannot see is just a reset time.** Sometimes an account's weekly usage gets reset by hand, outside the normal weekly cycle. The usage API knows nothing about it ahead of time, and still reports the window as resetting days away. If the account sits nearly unused, ccroll ranks it as deep reserve, and whatever headroom it has when the reset comes is lost. `ccroll reset-at <email> <WHEN>` gives ccroll the reset time the API is missing. Every rule above already runs on reset times: the perish rate is headroom over hours to the reset, and pre-emption heads for the earliest governing reset. So the override needs no rule of its own. While it is in force, both weekly windows (all-models and per-model) of that account count as resetting at the earlier of the API's reset and `WHEN`; the 5-hour session window is untouched. The existing order then drains the account first. Two accounts given the same time reset at the same moment, and pre-emption only ever moves to a *strictly* earlier reset, so it never moves between them. The override is a view over the readings at the moment they are judged and drawn: rotation, pre-emption, the fresh read that confirms a target, the forecast, the dashboard and `status` all see the same reset, marked `*` in the tables. Kept readings stay as the API served them. It stops counting on its own: once `WHEN` has passed, the API's reading governs again, and an account that is still spent is simply not a candidate. It is also set against the API reset of the moment, so once the API reports a reset later than that one by more than its minute rounding (see the cooldown paragraph below), the window is a new one and the override is ignored. `ccroll show` reports it as `stale`.

**There is no swap cooldown by default**, and for ordinary rotation none is needed. Rotation proper requires the account you are leaving to be spent and the one you are moving to not to be; usage within a window only rises, and only the active account consumes. Returning to an earlier account therefore requires that account's window to have reset, which is recovery rather than flapping. Pre-emption is the one path that leaves a healthy account, and it needs no floor either: it only ever moves to an account whose reset is *strictly earlier* than the current one's by a lead worth the swap, so the account just left can never be chosen again — targets descend in reset time and run out. The worth gate is what makes that ordering reliable: the usage endpoint computes every `resets_at` relative to the read and rounds it to the minute, so two windows that truly reset within the same minute read as "one minute sooner" in either direction depending on the second they were polled at. A plain strictly-earlier comparison ping-ponged between such a pair every few minutes, paying a preload each way; a lead worth a swap is many minutes at any burn the runway gate admits, far beyond the rounding. An earlier version carried a fixed 15-minute floor between moves as a precaution; simulation across cycle lengths from ten minutes to ten hours showed it byte-identical to no floor under the gates above, and useless against the one real chaining risk (`--touch`), which is now guarded by the per-cycle rule instead. Set `--cooldown` if you want a global minimum anyway.

**When every account is spent**, ccroll doesn't give up: it waits for the first moment any account frees up (the latest reset among that account's binding limits), then rescans and rotates as soon as headroom exists. The banner names the account that rescan will actually land on, judged by the same rules at that moment, not merely the one whose reset ticks first: several windows often reset within the same minute, and when a spent session and a fresh weekly window free up together the fresh weekly one is taken. Only resets still ahead count, and no rescan is ever scheduled less than 30 seconds out — a reset time already in the past names a moment that has happened, and treating it as one to wait for turned the watch loop into a scan of every account every second, which is itself enough to get the usage endpoint to throttle you. The banner clears as soon as a fallback has headroom again, rather than lingering as a description of a state that has passed.

**Stale readings don't strand an account.** A percentage whose reset time has already passed is the endpoint lagging behind a window that has rolled over — an account reported at 100% with an expired reset reads 0% a minute later. So every rule that weighs a percentage against a threshold ignores that window rather than counting the account as spent: the exhaustion test, the candidate filter, the burn-based early rotation, the recovery estimate and the utilisation reported to other sessions all read it as free, and the fresh read before every swap keeps the choice honest. Getting this right in only some of those places is worse than nowhere, because an account can then be judged not-spent and simultaneously not-good-enough, which is how the most perishable account in a fleet ends up passed over 85 seconds after its window reset. The dashboard reads the same way, so what you see is what rotation is acting on; a rolled-over window shows its inferred 0% dimmed, under `↺rolled`, rather than the figure the endpoint is still serving.

**A failed read doesn't freeze rotation either.** Missing data still never rotates, with one exception: when the *active* account's own usage read fails, which is exactly what an account being throttled does, ccroll falls back to its last error-free snapshot, projected forward by its age at the burn measured before the reads stopped, like any other reading — for as long as the blackout lasts. A window's percentage only rises until it resets, so a reading is a sound floor however old it is: sound for "this account is spent", and the one thing it cannot support is "it still has room". Only a window whose reset has passed stops counting (it is judged as rolled over, 0%, never as the old figure plus a projection); with no burn estimate at all the snapshot itself is the floor. A spent account stops spending, and the projection says so: once the session or the all-models weekly window projects full, the account is refusing requests, so no window rises further until that window resets — an account whose session filled an hour into a blackout does not have its weekly figure climb on for that hour at a burn nothing was paying. The burn panel says when (`refused since ≈19:43, so no longer rising`). The reading is there from the swap onward and survives a restart: the target's fresh read before the swap becomes its last good reading, standing in (with the measured swap cost added once the grace is over, since it predates the re-prime) until a poll answers, and every account's newest good reading is kept in `state.json`, so a ccroll restarted in the middle of a blackout goes on projecting the reading the blackout began with. That is the other failure this closes: a live account read fine at 47% at 130%/h, ccroll was stopped, and the instance started 95 minutes later could not read it (the endpoint answered with a 14-minute `Retry-After`) and — with nothing kept from before — had nothing to project, so it sat on the account at 100% until a later restart read it cleanly. It now rotates on its first tick, `session ≈100% (47% read 95m ago + 130%/h) · usage read: rate_limit_error`. Projection can only make rotation earlier than a floor would, so the swap fires when the projection reaches the threshold or comes within `--lead` of 100%, exactly when a real reading would have. An earlier version stopped trusting the snapshot after a fixed 15 minutes, and that is the failure it caused: an account read at 82% weekly went dark for an hour while burning ~24%/h, and ccroll sat on it through 100% with requests hanging. The alternative is a live session pinned to an account nobody can see. While projected, the account's cells carry a `≈` and the Status column says how old the reading is. The rotation reason then names the projection and the underlying read error. A 429 from the usage endpoint is not a penalty the poll earned, so it is not backed off from. The endpoint's per-account limiter is shared with the running CLI, which fetches usage itself whenever its requests are being held at a limit — exactly the minutes an account is spent or burning hard. The samples show it: one account answered every other read with a 429 for the two hours it sat at 100% with no work running, and another read cleanly once a minute for twenty minutes and then failed the moment its agents were being held, with nothing changed on ccroll's side. An earlier doubling back-off (a minute, then two, up to a scan interval) only kept those accounts dark longer; the minute cadence is what the endpoint accepts at idle, so a throttled account is simply asked again at the next poll — unless the 429 carried a `Retry-After`, which is honoured to the second. Nothing is sent while it runs, and the lane's first read goes out on the second it ends, not at whichever poll comes after. Only when that first read is refused again does the wait double from the last one (or take the server's new ask, if that is longer); a good read ends it. The hold belongs to the account, not to its tokens: it used to be keyed by the refresh token, so the running CLI refreshing its login dropped the hold and the next poll asked again inside the server's window. On Nov 1 the blackout's first refusal asked for about an hour. The reason line's "server asked to wait 1664s" at 15:17 UTC was the time left, which puts the hold's end at about 15:45, an hour after the first refusal at 14:45. ccroll kept to it. Once it had rotated away, though, the account was read only by the fleet scan, so the read that showed 100% landed ten minutes after the hold ended. Meanwhile the row keeps showing its last good numbers instead of going blank or turning into an error: the Status column says how old they are and why the newer read failed (`cached 12m · throttled`). A window whose reset has passed since is drawn as rolled over, so a cached figure is never shown as more than it is. Only an account with no good reading at all shows the error itself — for a throttle, the server's own message, which says which limiter answered — and for the active account the burn panel shows both the raw reading and the projected figure rotation is acting on.

## Peak-hour hold

With `--peak-hold 05:00-11:00` ccroll sits out a daily clock range — those are the peak hours, read on the **America/Los_Angeles** clock unless `--peak-tz` says otherwise — without the running sessions being told anything new. It is off unless asked for. At the start of the range it rotates, exactly as it rotates for any other reason, onto an account that is **already refusing requests**: one with a window the endpoint reports full (100 %; ccroll's own `--threshold` does not count, an account past it still serves). Every session then does what it does whenever it lands on a spent account — waits out the usage limit — and at the end of the range, or the moment you press `r`, an ordinary rotation moves it on to the account that is next in line by the usual rules. The dashboard shows a `PEAK-HOUR HOLD` line for the duration, naming the parked account, how long it stays refused, when the hold ends and that `r` ends it now.

The contract towards the sessions is untouched. The park is announced with `switch_expected` about three minutes ahead, like a predicted swap, and completes with a `switch_done` carrying the same fields; the resume at the end of the range is announced the same way, and `r` is as immediate as it always was. Nothing in the feed says why a swap happened, and readers already have to cope with a `switch_done` onto a spent account, because that is what "all accounts exhausted" looks like.

The hold is a state, not a single act. Its desired condition is *the active account refuses requests*, and ccroll keeps that true for the length of the range: if the parked account's blocking window is about to reset — `--lead` seconds before it, the same margin early rotation uses — it re-parks on another refused account, so a five-hour session limit cannot let the fleet slip back to work at 08:00. Among several refused accounts it takes the one refused longest, which needs the fewest re-parks; it is confirmed by a fresh read before the swap, since an account that reset since the last scan would hold nobody. When *no* account is refused there is nothing to park on: ccroll says so on the dashboard and the active account keeps working until one appears — quite possibly the active account itself, once it hits its own limit, in which case ccroll simply stays. Missing data never parks, as it never rotates. Burn-based early rotation and pre-emption are off during the hold, because the whole point is to be on a spent account, and the `switch_expected` it would otherwise keep predicting for an account at 100 % is silenced with them.

`r` ends the hold for that day's range: the rotation it triggers is the normal one, no re-park follows even though the range is still running, and the next hold is tomorrow's. The release is remembered, so restarting ccroll inside the range does not re-park; restarting inside the range *without* an earlier `r` does, since the range is then simply in force. `p` (pause) covers the hold as it covers every automatic swap. A park is not a natural end of a cycle, so it does not re-arm `--touch`, and it contributes no preload measurement: nothing re-primes on an account that refuses it, so the measured cost would be a false 0 %. The resume does measure, like any swap onto a working account.

`--peak-hold HH:MM-HH:MM` turns it on and sets the range (a range past midnight is fine); `--peak-tz` is the IANA zone its clock is read in — the range is resolved on that wall clock, so it stays at 05:00 local across a DST change.

Tuning: `--threshold`, `--scoped-threshold`, `--weekly-threshold` (all-models weekly, default 98), `--lead` (seconds of burn-predicted headroom at which to rotate early, default 60 or one poll interval if longer), `--interval` (active-account poll, default 60 s), `--scan` (full-fleet scan, default 600 s), `--preempt-runway` (hours, default 3), `--no-preempt`, `--touch`, `--grace` (post-swap seconds without burn-based rotation or pre-emption, default 300), `--preempt-max-cost` (percent of the governing window a swap may cost before pre-emption is skipped, default 5), `--cooldown` (default 0), `--no-rotate` (observe only), `--peak-hold`, `--peak-tz` (off unless given, see **Peak-hour hold**), `--sync-identity` (off by default, see **Caveats**), `--signal-dir`, `--no-signal` (see **Account-switch signals**).

## Burn estimates

**Logins lapse; refreshes don't renew them.** ccroll's refreshes keep every access token fresh, but each login's refresh token has its own fixed deadline, about 30 days after the login, and no refresh moves it. The dashboard lists every login within 3 days of it (the same warning Claude Code shows as "Your login expires in N days"). Renew one with `ccroll add`. That is safe even for an account a machine is live on: the new login goes into the store, and the dashboard hands it to that machine — written to the live credentials file there, as a token refresh would be, with no rotation and no signal — at once, or when a client that is offline next links. Until it has landed, the tokens that machine reports are those of the login before, and are never filed over the new one. The same holds for a machine nobody knew to be on the account — one live on it before the store held it, or turning up later on an older login: a login `ccroll add` filed is recorded as sent to nobody until it is, and whatever anyone reports for that account meanwhile is older by definition. If a hand-over is cut short and ccroll cannot tell whether that machine took the new login (its tokens changed while it was out of touch), it does not guess: nothing more is sent to it or filed from it, the account stays held, and the dashboard says to run `ccroll add` for it again, which settles it. A master running an older ccroll cannot do this (the command says so): restart it first. `ccroll list` shows every deadline.

Every duration — resets, limit ETAs, token expiries — is shown in a fixed `0d 00h 00m` format with days, hours and minutes each in their own color (zero-value leading units dimmed), so remaining time reads in a single glance.

Two reset cells read as words rather than a duration, and they mean different things. `↺—` is a window that was never opened: it sits at 0% and nothing is expiring. `↺rolled` is a window whose reset has already passed while the usage endpoint is still serving the old figure — the row shows the 0% ccroll is acting on rather than that stale reading, dimmed, because it is a deduction awaiting the next read rather than a measurement. It is never an unchecked one: whichever account gets picked is re-read in full before a swap commits. In the sample above the rolled account is ranked as a fresh window and loses to `qa@example.com`, whose 91% of headroom over six days perishes slightly faster than a stopped clock — the ordering the **Rotation policy** section explains.

The dashboard samples the active account's three windows (session / weekly-all / weekly-scoped) every `--interval` and fits a least-squares slope over the last 45 minutes. The burn rate shown (%/h) and the time-to-limit derived from it are the same pessimistic estimate the rotation rules act on (the larger of that fit and the sustained recent slope; when the two differ by more than a fifth the plain fit is shown alongside in dim text), so the dashboard never says 20 minutes while ccroll acts on 7. It also shows the time until each window resets — and which comes first (`✓ reset first` / `⚠ limit first`). A window reset clears its series automatically, and so does a swap: the series starts again at the new account, skipping the grace period, because samples from before either say nothing about how this account burns now. A first estimate therefore appears about two minutes after the grace ends (three samples) and is shown dimmed until the fit covers 8 minutes; a session can burn out in 10 minutes, so an early rough number beats none. Until then the lane's own last measurement stands in: the plain fit on the account it left (not the burst-catching rate, which at whole-percent reads is partly a rounding step), shown dimmed and labelled as such.

### Fleet forecast

Below the burn block, the `fleet` block turns the same burn into a question about the whole fleet: **if this rate carried on around the clock, what share of all your accounts' weekly capacity would it consume?** It is there to choose the level of parallelism. More lanes burn faster and, because every swap makes every lane re-send its context, also swap more often and pay more preload per week; the block shows both terms so you can see which one is eating your quota.

Per weekly window it reports the work the burn would demand over 168 hours, the handover cost (swaps per week times the measured preload on that window), the fleet's capacity (readable accounts times that window's rotation threshold), and their ratio as `load`. Over 100% means the fleet cannot sustain this rate: it prints the hours per day it could, which is 24 divided by the load. Under 100% it prints the slack. The dim line beneath gives the handover share of demand, the cycle between swaps and the swaps per day — when the handover share is a large fraction, fewer lanes will deliver more useful work from the same accounts, not less.

The cycle comes from the session window unless the session would reset before its threshold, in which case the governing weekly window sets it. It is a constant-load projection, so it deliberately uses the smoothed fit rather than the spike-inclusive rate rotation acts on, and it shares the burn block's provisional (dimmed) state while the fit is short. With no fit it shows an explanation instead of numbers; before the first swap cost has been measured it shows work only and says so, since the handover term cannot be known yet.

The load is a rate comparison, not a stock: capacity counts every account as a full week, however much of this week it has already spent. The last line, **runway**, is the stock. It answers "how many hours of this do I have left" — how long the current burn can carry on before every account is spent. The two weekly windows are not separate stocks: an account is retired as soon as *any* of its windows reaches its threshold, so headroom on one window is only usable alongside headroom on the other. With the fleet's demand at r<sub>k</sub> %/h on window *k* (the forecast's own work plus handover, so the two lines always agree), an account with headroom h<sub>k</sub> on each window carries the burn for T = min<sub>k</sub>(h<sub>k</sub> / r<sub>k</sub>) hours and supplies r<sub>k</sub>·T on each; the rest of its headroom is stranded. An account at 98% weekly·all with an empty Fable window adds no Fable at all — counted per window, 29 such accounts once showed `1922% now` where about 430% could be spent. A window with no burn imposes no constraint. Supply starts as the sum of T over every readable account at what it has used (a rolled-over or never-opened window counts in full), and grows at each known reset, in time order, by what that refresh adds to the account's T: the whole fresh account once its last binding window has reset, nothing while the other window still binds it. If the demand has not drained the supply by the time a reset arrives, the count continues; the first reset the demand beats is where the fleet runs dry. The window named as binding is the one whose limit costs the runway most (lifting it would lengthen the runway furthest), and the stock is shown in percent of that window. A runway shorter than a day prints in red. One that outlasts the latest reset ccroll knows about is reported as `>` that horizon rather than as a number, because nothing is known beyond it; when, in addition, the steady-state load is at or under 100% on every window (the larger of the two loads is the joint figure: a fresh account yields min<sub>k</sub>(threshold<sub>k</sub> / r<sub>k</sub>) hours a week) the fleet replenishes faster than it drains and the line says `sustained`. The per-window figures assume the fleet's combined mix of the two windows, so a lane whose mix differs a lot from the rest is approximated. Session windows are deliberately left out: they bind the rate of one account, not the fleet's total, since readable accounts times one session every five hours is far more than any plausible burn draws.

**A lane the fleet has already run dry for is not slack.** When rotation finds no account in a lane's pool with headroom (the `all accounts exhausted — waiting for …` banner, or a new host that could not be given a login), the lane's sessions sit on a spent account and burn next to nothing, so its measured burn understates what it wants. ccroll records that moment in the lane's state, and for as long as the lane is still on that account and the account is still spent, the runway line says `runway: none — the fleet is already dry for <host> since <time>` instead of any runway, and never `sustained`. The record is dropped as soon as the lane's account serves again. The forecast above it counts that lane at the burn it measured up to the moment its account began refusing requests (from its own samples, which are kept for a day); failing that, at the burn it measured on the account before; failing both, at the censored figure, and a `demand:` line says which, and calls the last a lower bound.

## Account-switch signals

Other Claude Code sessions on the machine can be told when a rotation is coming and when it has happened, so a session can hold off spawning an expensive fan-out moments before a swap and relaunch cheaply after one. ccroll writes two files under the live config dir; sessions only read them, and if the files are absent sessions behave exactly as before.

- `~/.claude/account-switch/events.jsonl` — append-only, one JSON object per line, flushed and `fsync`ed per line so a `tail -F` never misses one. Never rewritten or truncated. Rotate it by renaming, at a moment with no live sessions.
- `~/.claude/account-switch/state.json` — the latest snapshot (`seq`, `account`, `next_switch_eta_utc`, `window_resets_utc`), replaced atomically.

Three events, and nothing else — no heartbeats and no countdowns, because every line costs each reading session a turn:

| Event | When | Fields |
|---|---|---|
| `switch_expected` | once, about 3 minutes ahead of a predicted or scheduled swap (counting from the earliest moment the reading allows, see below); again only if the ETA moves by more than 3 minutes | `eta_utc`, `usage_pct` |
| `switch_done` | once, immediately after the new account is live | `account`, `window_resets_utc` |
| `usage_threshold` | crossing 75% and 90%, once each per account | `usage_pct` |

`seq` is strictly increasing and never rewinds: on startup ccroll takes the highest value already in either file, so losing its own state cannot confuse a session still tailing the log. `ts` and every time field are ISO-8601 UTC with a literal `Z`. The `account` field is an **opaque label** (`acct-07`), stable per account and persisted, so the feed never carries an email — a guard refuses to write any value containing `@`.

### What a reader has to allow for

**Warnings come from the figures rotation acts on.** The prediction is remade every second from the same projected reading the swap decision uses. During a blackout that is the conservative projection, so a swap that no fresh reading triggers, whether it comes from a projection crossing or a blackout margin, is announced ahead like any other. A reading is a whole percent, so the decision to announce counts from the soonest moment the reading allows (each window one percent higher): a 97 at 9%/h can turn into the swap at 98 by the next poll. The `eta_utc` sent is still the reading's own prediction, which is the latest the swap comes at this burn and the moment the projection fires it if no fresher reading does first. So the swap can come before the ETA, never meaningfully after it. A repeat goes out only when the ETA moves more than 3 minutes outside that range. In a replay of the weekly swaps of Oct 31–Nov 1, the first warning came 3–15 minutes ahead; it used to come in the same second as the swap, or not at all.

**A switch is still not always predicted.** The prediction needs a burn estimate and is not made during the post-swap grace or while rotation is paused. Right after the grace it runs on the host's pre-swap burn until the account's own fit exists (a lane that never measured one has no estimate for about two minutes). An automatic rotation that starts without any current announcement, such as a static threshold inside the grace or a second host on the account, sends a `switch_expected` with `eta_utc` set to that moment just before it swaps. That keeps the order expected-then-done, but the warning is only seconds ahead. Treat the warning as best-effort and handle a `switch_done` that arrives out of nowhere. The one kind of swap that needs no estimate is a scheduled one (the start, re-park and end of a **peak-hour hold**), and those are announced on the clock. Pre-emptive moves and a manual `r` are never announced.

**`usage_pct` is the highest utilisation across the windows that can trigger rotation**, not the session figure, and the event carries no field saying which window it came from — the protocol fixes the fields, and one line per window would be indistinguishable noise on a feed where every line costs a turn. A mark re-arms when utilisation falls back below it, which is what a window reset looks like.

**`eta_utc` is the predicted moment of rotation**, not the moment a window reaches 100%. ccroll rotates at the static threshold or `--lead` before 100%, whichever comes first, so the ETA is several minutes earlier than a naive projection to full — which is the number a reader actually wants.

**`window_resets_utc` can be `null`.** A freshly swapped-to account may not have opened its 5-hour session window yet, and a manual `ccroll switch` has no reading to report. An account with no 5-hour limit at all keeps it `null`. The snapshot is filled in silently once a later poll learns the value, with no new event, so a reader that depends on it should take it from `state.json` rather than from the event line.

**The snapshot's temporary file is not named `state.json.tmp`.** It is written under a randomised name in the same directory and then renamed, which gives the same atomicity but matters if you watch the directory with inotify rather than reading the file: filter on the final name.

**A gap in the log does not mean nothing happened.** Every signal write is wrapped so that a full disk or a read-only home can never delay or break a swap; the failure is recorded in ccroll's own event list and the feed simply misses a line. Never treat the log as authoritative for "no switch occurred".

`--signal-dir` moves the feed, `--no-signal` turns it off. Both are accepted by `watch` and by `switch`.

**Two things ccroll deliberately does not do.** It does not edit `~/.claude/settings.json`; it only checks at startup that `"autoContinueAtUsageLimit": true` is set (so the CLI waits out a usage limit instead of prompting) and warns if it is not, because that file is yours. And it does not send keystrokes to other terminals to dismiss a usage-limit dialog — ccroll has no handle on those sessions, so that fallback has to stay manual.

## Multiple machines (master and clients)

Run sessions on two or more computers and each should be on a *different* account, the fleet still drained in the best order. One machine is the **master**: it keeps the account store and makes every rotation decision, for its own live login and for every client's. The others run `ccroll client` and carry out the swaps it sends. The examples use `USER@MASTER` for the master's ssh login (e.g. `me@192.168.1.20` or `me@desk.local`) and `192.168.1.0/24` for your LAN.

### 1. Prerequisites

- **ccroll on every machine**, the same version everywhere (a mismatch is refused, and both sides say so).
- **All accounts on the master**, registered there with `ccroll add` (and `ccroll adopt` for the master's own current login) exactly as in the [Quick start](#quick-start). The store never leaves the master.
- **Clients need no logins.** A client with no Claude login at all is given the best free account the moment it links. A client that is already logged in to one of the stored accounts keeps it.

### 2. On the master

1. Run the ordinary dashboard: `ccroll`. It is the master from the start and listens on a Unix socket in its store (`~/.claude-accounts/.ccroll/master.sock`, mode 0600). Nothing is opened on the network.
2. Make sure **sshd** is running (`systemctl is-active ssh`). Clients reach the master only through ssh, which authenticates them and encrypts everything that crosses the network, credentials included.
3. Let **port 22/tcp** in from the LAN if a firewall is on, for example with ufw:
   ```bash
   sudo ufw allow from 192.168.1.0/24 to any port 22 proto tcp
   ```
4. Make sure **`ccroll` is on the `PATH` for non-interactive ssh**, which is what the client runs (`ssh USER@MASTER ccroll relay`). Check from a client once key access works (step 3):
   ```bash
   ssh -o BatchMode=yes USER@MASTER 'command -v ccroll'
   ```
   If it prints nothing (pipx and `~/.local/bin` are often missing from a non-interactive `PATH`), point the client at it with `--relay-cmd`:
   ```bash
   ccroll client --relay-cmd "ssh USER@MASTER ~/.local/bin/ccroll relay"
   # a non-default port or store works the same way:
   ccroll client --relay-cmd "ssh -p 2222 USER@MASTER python3 /opt/ccroll/ccroll.py --root /data/accounts relay"
   ```

### 3. On each client (one-time)

```bash
ssh-copy-id USER@MASTER              # key-based ssh: the client never types a password
ccroll client --master USER@MASTER   # the first link; saved once it works
```

After that, on that machine, just run:

```bash
ccroll client
```

The link is saved in `~/.claude-accounts/.ccroll/client.json` **only after the master has answered**, so a mistyped host is never remembered. Options given later override the saved ones and are saved in turn. ccroll says what changed when it exits (`saved link updated: master … (was …)`). `--name` sets the name this machine has on the master (the hostname by default). Renaming a machine that holds an account moves the hold to the new name. `ccroll client --forget` drops the saved link and keeps the rest of the client's state.

A machine saved as a client asks before starting a master (`ccroll` on it warns, and asks or refuses without a terminal; `--as-master` overrides). Two masters would be two independent engines handing out one pool of accounts.

### 4. What the displays show

The **master's** dashboard gains two things:

- A **Host** column: which machine is on each account. ► marks the one you are looking from, `✗ offline` a host whose link is down, and `→ host` a swap under way.
- A **hosts** table: each machine's live account, its link, its next limit at its own burn, its session burn and its last swap. The link is `linked · N sessions`, counting only Claude Code processes on that machine's live config dir; `silent since …` when its heartbeats stop; or `offline since …`.

The event log names the host each line happened on. The master never waits on the network: reads, refreshes and swaps run in the background while keys, links, heartbeats, views and resizes are served, and the top line says what is under way (`⟳ scanning 24 accounts · 17 read  ·  reading ops@example.com…`). A client whose hello names an account the master is refreshing at that very moment shows `linking…` for that moment.

A **client** shows the same fleet view, rendered by the master at the client's own terminal size with the client's lane as the marked one. It is pushed whenever it changes, not on a timer. On top the client adds which master it uses, which account this machine is live on, and the link:

```
ccroll client  ·  laptop → master desk (me@192.168.1.20)  ·  live: ops@example.com  ·  14:02:11
● linked  ·  fleet view from the master, updated 14:02:05
ccroll 0.1.0  ·  auto-rotate at session≥99% / weekly·all≥98% …
   Account           Host            Session (5h)      Weekly · all      …
   tero@example.com  desk             62% ↺0d 02h 10m   31% ↺3d 02h 40m
►  ops@example.com   laptop           12% ↺0d 04h 41m    8% ↺6d 01h 33m
hosts · 2 lanes
   desk (master)     tero@example.com  this machine         session in ≈0d 02h 40m  14.2%/h
►  laptop            ops@example.com   linked · 3 sessions  post-swap grace         —
```

If the master goes away, the client keeps the last view on screen, dimmed under a **STALE** banner, and says since when and why:

```
✗ master unreachable since 14:05:40: no ccroll master is running on desk (…) · retry in 42s
 STALE  view from 14:05:40 · this machine keeps working on ops@example.com; rotation resumes when the master is back
```

### 5. Day to day

- **`r` on a client** asks the master to rotate *that* machine now. During a peak-hour hold it ends the hold for that machine only. `q` quits. The master's own keys work as always on its own lane.
- **Clients come and go freely.** A client that stops or loses its network keeps its account reserved. Reclaiming it automatically could log out a session still running behind a split network. It picks up again when it links. ssh notices a dead network within about three `--interval` (60 s by default) and the client relinks on its own.
- **`ccroll release HOST`** (on the master) frees the account of a client that is gone for good. It is safe only when that machine is really off the account: shut down, or logged out. If it is in fact still running there, two machines would share one refresh token, and the first refresh would log the other out. That is why ccroll warns first and refuses a host that is still linked.
- **Signals**: each client writes the ordinary account-switch feed for its own sessions, in its own `account-switch/` directory, with the same three events and the same fields. A threshold crossed while a client was offline is announced when it links again. `--no-signal`, `--signal-dir` and `--sync-identity` work on `client` as on `watch`.

**How accounts are shared out.** Every machine is a *lane*, and every lane runs exactly the rotation rules above, with its own burn, grace, swap cost and peak hold. The one difference: an account some lane is live on, or being swapped to, is out of every other lane's pool. So no two machines are ever given the same account, and each still takes the best one left. That holds for peak-hour parking too: each machine parks on a refused account of its own, and one with nothing left to park on keeps working and says why. What a client reports being live on always wins. If two machines do turn out to be on one account (say a manual `/login`), the later arrival is rotated off it. A client whose live login cannot be named at the moment (its profile read failed) keeps its account held until it can be. The fleet forecast adds up every lane's burn against the same accounts.

**Who refreshes what.** A refresh token has exactly one owner at any time. An account a client is live on belongs to that client's Claude Code, which refreshes it as it always does. The client reports every new token to the master. The master reads that account's usage with the token reported and **never refreshes it** itself. When the client leaves the account, the swap result carries the account's newest tokens back into the store. The client keeps that result until the master acknowledges it. Only free accounts are refreshed by the master. `ccroll status` and `ccroll switch` on the master honour this too: `switch` refuses an account a client holds.

### 6. Troubleshooting

| What you see | Why, and what to do |
|---|---|
| `no ccroll master is running on …` | ssh worked, but `ccroll` is not running on the master. Start it there; the client links within one `--interval`. |
| `Permission denied (publickey…)` | Key access is missing. Run `ssh-copy-id USER@MASTER` and check with `ssh -o BatchMode=yes USER@MASTER true`. |
| `Host key verification failed` | The client has never connected to the master. Run `ssh USER@MASTER true` once interactively and accept the key. |
| `ccroll: command not found` (or the relay exits at once) | `ccroll` is not on the master's non-interactive `PATH`. Use `--relay-cmd` with the full path (step 2.4). |
| `Connection timed out` / `refused` | sshd is not running, or a firewall blocks 22/tcp (step 2.2–2.3). |
| `protocol v… is not the master's v…` | Different ccroll versions. Install the same one on every machine. |
| `another machine named 'X' is linked` · `refused by the master` | Two machines use one name. Start one with `--name`, or `ccroll release X` if the old machine is gone. A refused client does not retry. |
| `no client can link: cannot serve …master.sock` | The store's filesystem cannot hold a Unix socket. The master still rotates its own login. Move the store (`--root`) to a local disk. |
| Rows showing `cached 12m · throttled` | The usage endpoint is throttling reads (429). The row shows the last good reading and its age, not an error. A full scan runs every `--scan` (600 s by default), one request a second. Raise it if throttling persists with many accounts. |
| Rows showing `cached 2h00m · from last run` | The figures this run started from — the newest reading the previous run kept — until the scan reaches that account. |

## Health check

`tools/health.py` checks a running master from the outside: that a ccroll master process is up, that `state.json` is still being written, that every stored account has a recent reading, and that each client is linked. It prints a short report and exits 1 when something needs a look, so it fits a cron job. It reads only local files. With `--probe N` it also reads N accounts' usage endpoint per run, in turn, and logs which limit windows each reports (how the 5-hour window's removal on Ultra accounts was first seen). It never reads an account some machine is live on. `--state-age` and `--reading-age` set what counts as stale.

```bash
python3 tools/health.py            # local checks
python3 tools/health.py --probe 3  # plus 3 accounts' usage
```

## What ccroll writes, and where

- `~/.claude-accounts/<name>/.credentials.json` — each account's tokens (0600), refreshed in place.
- `~/.claude-accounts/<name>/.claude.json` — that account's own profile, kept for its `oauthAccount` identity. Written by the login `ccroll add` runs, and refreshed on re-add.
- `~/.claude-accounts/.ccroll/state.json` — active-account marker, per-account emails, burn-rate samples, each account's newest good reading, the burn each lane measured before its last swap, preload measurements, opaque signal labels and the event log; on a master also each client host's lane (its account, its pending swap, its grace and swap cost). No secrets. An older `state.json` without the newer keys loads as it is.
- `~/.claude-accounts/.login-*/` — the temporary profile a `ccroll add` login runs in; renamed into place on success, and left for inspection (the path is printed) only when a failed login wrote something into it.
- `~/.claude-accounts/.ccroll/master.sock` — the master's socket (0600), while `ccroll watch` runs. `ccroll add` and `adopt` report what they filed through it when a master runs, since the master owns `state.json` and would otherwise write over their changes.
- `~/.claude-accounts/.ccroll/client.json` — on a client only (0600): the saved master link, a machine id when `/etc/machine-id` is missing, which account its live login is, swap results the master has not yet acknowledged (these carry the previous account's tokens), and its feed counter.
- `~/.claude-accounts/.ccroll/reset-overrides.json` — only once `ccroll reset-at` has been used: per account, the reset time it was given, the API resets it was set against, and when it was set. No secrets. Written atomically under a lock. The master and `status` read it (one stat per tick, and a read only when it changed).
- `~/.claude-accounts/.ccroll/health/` — only when `tools/health.py --probe` runs: which account it reads next, and a log of the limit windows each one reported.
- `~/.claude/.credentials.json` (or `$CLAUDE_CONFIG_DIR`) — replaced atomically on each swap; harvested back into the store first so rotated refresh tokens survive.
- `~/.claude/account-switch/{events.jsonl,state.json}` — the account-switch feed for other sessions (0700 dir): opaque account labels, timestamps and percentages, no emails and no secrets. `--no-signal` turns it off.
- `~/.claude.json` — **only with `--sync-identity`, and only its `oauthAccount` key** (see the caveats). Never otherwise, and never replaced wholesale: that file also holds every project's session history.

Nothing is ever sent anywhere except Anthropic's own OAuth/usage endpoints — and, between your own machines when you run clients, over your own ssh.

### Token refresh

The OAuth token endpoint only serves requests carrying the official client signature. ccroll performs the same refresh the CLI performs, against your own stored credentials, so it sends the same `User-Agent`. Without it the edge returns a Cloudflare 403 (`error code: 1010`) and every account goes blank; a generic agent gets throttled instead. Like every request, a refresh waits for its pacing slot. A 429 on a refresh is retried with backoff only in one-shot commands; under the dashboard its `Retry-After` is recorded as a deadline for that account and the account is tried again at its next read, so no other account or swap waits on it. One account is refreshed by one thread at a time, and a refresh result is written only if the file still holds the tokens it was refreshed from — a login `ccroll add` filed meanwhile, or tokens a client reported, win.

### Pacing, and a dashboard that never waits

Every request ccroll sends to Anthropic — usage reads, token refreshes, profile reads, the fresh read that confirms a swap target — takes a slot from one shared pacer, **at most one a second**, so 25 accounts are scanned in about 25 seconds rather than fired at once. Each row fills in as its read lands, the top line counts them (`⟳ scanning 25 accounts · 17 read`), and until then a row shows the reading the previous run kept, marked with its age. A lane's own poll and the reads a swap depends on take the next slot ahead of any waiting scan read, so pacing delays a rotation decision by one slot at most; an account under a `Retry-After` uses no slot at all, and an account slow to answer holds up nobody else's read.

The dashboard's own thread only ever reads keys, serves links, draws and decides: requests, pacing waits, lock waits, swaps and the re-check a moment after a swap all run in the background or as deadlines, and the account-switch feed is written by a thread of its own (a line is never dropped: quitting waits for the feed to be written). So a key is handled within a second whatever is in flight: `q` quits at once — unless a refreshed token or a swap is a moment from being saved, which it says, and a second `q` quits anyway; `s` during a scan says how far the scan has got; `r` while this machine's lane is busy says a swap is already under way, or runs as soon as the lane's current read is done; `p` pauses at once.

## Caveats, honestly

- **A swap re-primes the prompt cache.** Server-side prompt caching is per account, so your session's first request after a swap re-sends its full context to the new account. That cost is inherent to switching accounts by *any* method (it's the same as restarting with `--resume`); what ccroll preserves is everything else — running subagents, session state, and your flow. This is also why ccroll rotates as rarely as possible instead of load-balancing.
- **For a few minutes after every swap ccroll is deliberately half-blind.** Through the `--grace` window early rotation, pre-emption and the `switch_expected` signal are all silent, and only the static thresholds — on the reading projected at the lane's pre-swap burn — protect you; for the couple of minutes after it, until the new account's own fit exists, that pre-swap burn is what everything runs on. That is the price of not mistaking the preload for a burn rate; shorten `--grace` if your fan-out re-primes faster than the default 300 s.
- **`/status` keeps naming the previous account.** ccroll swaps credentials, and authentication follows the new account immediately — the very next request bills and rate-limits against it. But Claude Code reads the *displayed* identity (email, organization) from a separate `oauthAccount` object in its global config, which a credentials swap does not touch, so `/status` can name an account you left hours ago. Cosmetic for ordinary interactive use; it also feeds the organization header used by Claude Code on the web and Remote Control, telemetry attribution, and org-scoped plugin gating. `--sync-identity` patches that one key on each swap, atomically, skipping the write if the file looks truncated or another session wrote it underneath. It is **off by default** for two reasons: running sessions cache that config in memory, so the correction reliably shows up only in newly started sessions and a session that rewrites the file from memory undoes it; and the file holds your session history, which is not worth risking for a cosmetic fix. An account whose stored identity is missing is skipped with a note naming the remedy: re-run `ccroll add` for it. `ccroll adopt` stores the identity only when the live config still names the account being adopted, since after a swap it often names the previous one.
- **All sessions sharing the config dir swap together.** Usually that's exactly what you want.
- **A manual `/login` in your session is detected, not fought.** If the new login matches a known account, ccroll follows it; if unknown, it pauses rotation and asks you to `ccroll adopt` it.
- **Unofficial internals.** The credentials-file format, the usage/profile endpoints, and the live-reload behavior are implementation details of Claude Code and may change in any release. ccroll fails safe (missing data never rotates, except that the active account falls back to its last good reading when its own usage read fails), but expect to update it now and then.
- There is a narrow race where the running CLI writes a just-refreshed *old* token back over a fresh swap; ccroll re-checks after each swap and re-asserts once, and its change monitor catches anything later.

## Intended use

ccroll is meant for **interactive, personal use in compliance with the terms that govern your subscriptions**: it removes the manual chore of switching between accounts you legitimately hold while you work hands-on. It is **not** intended for automating headless or unattended operation, sharing accounts across people, or otherwise circumventing usage limits contrary to Anthropic's terms of service. You are responsible for ensuring that your use complies with the agreements applicable to your accounts. ccroll is an independent project, not affiliated with or endorsed by Anthropic.

## License

MIT — see [LICENSE](LICENSE).
