#!/usr/bin/env python3
"""ccroll — hands your long-running Claude Code session from one Claude
subscription account to the next, without breaking stride.

Claude Code (>= 2.x) watches its credentials file (`.credentials.json` in the
config dir) by mtime and reloads it live when it changes on disk — it has to,
because concurrent sessions share the file and rotate refresh tokens through
it.  ccroll exploits that deliberately: to switch accounts it atomically
replaces the file with another account's credentials.  The running interactive
session — TUI, context, subagents, everything — never notices anything beyond
"credentials refreshed".  No restart, no /login, no browser automation.

Each account lives in its own Claude config dir under ~/.claude-accounts/,
named by the account's email address — enforced, not chosen: `ccroll add` logs
you in first and then reads the email from the account itself, so the name on
screen is always the identity that is actually live.  `ccroll watch` runs a
live dashboard in its own terminal:
it polls every account's usage through the free OAuth usage endpoint,
highlights the active account, estimates burn rates and time-to-limit from a
rolling time series, and hot-swaps to the account whose weekly headroom would
otherwise expire soonest when the active one approaches a limit.  With
--peak-hold, a daily clock range (the peak hours, 05:00-11:00
America/Los_Angeles) is sat out by parking on an account that is already
refusing requests, so every session waits out a usage limit as it would
anyway, and rotating on at the end.

Stdlib only.  Linux (and any platform where Claude Code keeps credentials in
a plain file rather than a keychain).

Usage:
    ccroll add                   # interactive login(s); each account is named by its email
    ccroll adopt                 # register the current ~/.claude login under its email
    ccroll                       # dashboard + auto-rotation (same as `watch`)
    ccroll status                # one-shot table
    ccroll switch ops@x.com      # manual hot-swap now (a unique prefix works: `switch ops`)
    ccroll list                  # accounts and token expiries
    ccroll reset-at ops 09:00    # its weekly windows really reset then (an extra reset by hand)
    ccroll client --master HOST  # on another machine: let HOST's ccroll rotate this one
    ccroll release HOST          # free the account an offline client host holds
"""

from __future__ import annotations

import argparse
import contextlib
import copy
import fcntl
import hashlib
import heapq
import itertools
import json
import os
import queue
import re
import select
import shlex
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import zoneinfo
from datetime import datetime, timedelta, timezone

CCROLL_VERSION = "0.1.0"

# --- Anthropic OAuth constants --------------------------------------------------
# All verified against the Claude Code 2.1.259 binary (strings in the bundle);
# these are the same endpoints and public client id the CLI itself uses.
API_BASE = "https://api.anthropic.com"
USAGE_PATH = "/api/oauth/usage"
PROFILE_PATH = "/api/oauth/profile"
TOKEN_URL = "https://platform.claude.com/v1/oauth/token"
CLIENT_ID = "9d1c250a-e61b-44d9-88ed-5944d1962f5e"
OAUTH_BETA = "oauth-2025-04-20"
ANTHROPIC_VERSION = "2023-06-01"

CRED_FILE = ".credentials.json"
CONFIG_FILE = ".claude.json"     # Claude Code's global config (identity + history)
MIN_CONFIG_KEYS = 3              # fewer than this and we assume a truncated read
HTTP_TIMEOUT_S = 30
# The token endpoint sits behind an edge rule that only serves the official
# client signature: a default urllib UA gets a Cloudflare 403 (error 1010) and
# a generic UA gets throttled. ccroll performs the same OAuth refresh the CLI
# performs, on the user's own stored credentials, so it identifies the same way.
USER_AGENT = "claude-cli/2.1.259 (external, cli)"
REFRESH_RETRIES = 3             # attempts per refresh when the server throttles, in a
REFRESH_BACKOFF_S = 2.0         # one-shot command only (first backoff; doubles per attempt)
ACCOUNT_QUERY_PACE_S = 1.0      # the user's rule, not a tuning: at most one request to
                                # Anthropic per second, from every thread of this process
MAX_TARGET_TRIES = 4            # fresh-read confirmations before giving up on a swap
ROLLED_MARK = "rolled"          # reset column for a window whose reset has passed
RESCAN_MIN_S = 30               # floor on any scheduled rescan, so a stale reset time
                                # can never turn the watch loop into a scan storm
USAGE_ERROR_MSG_CHARS = 26      # how much of a 429's own message the status column carries
FRESH_PERISH_RATE = 97 / 168    # %/h an unopened weekly window "loses" by not starting
                                # its 7-day clock: one full window per week
TOUCH_REASON = "opens a fresh"  # prefix of the reason a --touch move carries
REFRESH_MARGIN_S = 180          # refresh an access token this close to expiry
LOGIN_WARN_S = 3 * 86400        # the dashboard lists logins whose refresh token ends this soon
SWAP_VERIFY_DELAY_S = 2.0       # re-check the live file this long after a swap
SAMPLE_RETENTION_S = 24 * 3600  # keep at most a day of burn-rate samples
BURN_WINDOW_S = 45 * 60         # fit burn rate over the last 45 minutes
BURN_MIN_SAMPLES = 3
BURN_MIN_SPAN_S = 90            # 3 polls at the 60s default: a figure after ~2 min
BURN_SETTLED_SPAN_S = 8 * 60    # shorter fits are shown dimmed as provisional
BURN_MIN_RATE = 0.05            # %/h below this shows as idle
USAGE_PCT_STEP = 1.0            # the usage endpoint reports whole percents: a swap cost
                                # measured as 0 is below this step, not zero
RESET_STEP_S = 60.0             # the usage endpoint rounds every resets_at to the minute:
                                # a reset that moved by more is a different window
SESSION_WINDOW_H = 5.0          # the 5-hour session window, for the fleet forecast
WEEK_H = 168.0
PRELOAD_KEEP = 5                # preload measurements kept for the median
PRELOAD_MEASURE_MAX_S = 300     # after the grace: measure raw if no fit appears within this
EARLY_MIN_PCT = 50              # burn-based early rotation only from here up: below it an
                                # ETA under the lead would need >1000%/h, which is noise
                                # (the post-swap re-prime spike), not a sustained rate
FULL_PCT = 99.5                 # a window the endpoint reports as 100%: the account is
                                # actually being refused there, not merely past a threshold
PEAK_HOLD_EXAMPLE = "05:00-11:00"   # the peak range --peak-hold is meant for (off unless given)
PEAK_TZ_DEFAULT = "America/Los_Angeles"
SIGNAL_DIRNAME = "account-switch"   # under the live Claude config dir
SIGNAL_EVENTS_FILE = "events.jsonl"
SIGNAL_STATE_FILE = "state.json"
SIGNAL_EXPECT_LEAD_S = 180      # announce a switch about this long before it
SIGNAL_ETA_DRIFT_S = 180        # re-announce only when the ETA moves this much
SIGNAL_MARKS = (75, 90)         # the only utilisation crossings that are announced
SIGNAL_TAIL_BYTES = 65536       # how much of events.jsonl to scan for the highest seq
SETTINGS_FILE = "settings.json"

# master–client: one master keeps the store and decides every rotation; each
# client executes the swaps on its own machine.  Newline-delimited JSON over a
# Unix socket in the store, reached from other machines through `ssh HOST
# ccroll relay`, so SSH does the authentication and the encryption.
PROTO_V = 1
MAX_MSG_BYTES = 1 << 20             # protocol sanity bound: the largest message is a
                                    # frame or a set of credentials, far below this
MASTER_SOCK = "master.sock"         # under <root>/.ccroll
CLIENT_STATE_FILE = "client.json"   # a client's own small state, under <root>/.ccroll
CLIENT_SWAP_FILE = "client-swap.json"   # the swap a client is in the middle of, written ahead of it
UNISSUED_FILE = ".ccroll-unissued"  # beside an account's credentials: `ccroll add` filed them, nobody was sent them
OVERRIDES_FILE = "reset-overrides.json"  # under <root>/.ccroll: `ccroll reset-at`, read by the master
CLIENT_CHROME_LINES = 4             # lines the client wraps around the frame it is sent

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@+-]{0,127}$")  # account emails
LIVE_PSEUDO = "(live login)"  # display row for a live login not in the store


class CcrollError(Exception):
    pass


# --- small utilities ------------------------------------------------------------
def now() -> float:
    return time.time()


def write_json_atomic(path: str, blob: dict) -> None:
    """Write JSON with 0600 perms via rename, so readers never see a torn file
    and the mtime bump is a single atomic event (what Claude Code watches)."""
    d = os.path.dirname(path) or "."
    os.makedirs(d, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".ccroll-", dir=d)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(blob, fh)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def read_json(path: str) -> dict | None:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return None


def _dur_parts(seconds: float | None) -> tuple[int, int, int] | None:
    if seconds is None or seconds <= 0:
        return None
    s = int(seconds)
    days, s = divmod(s, 86400)
    hours, s = divmod(s, 3600)
    mins = s // 60
    if days == 0 and hours == 0 and mins == 0:
        mins = 1  # under a minute still reads as "some time left", not zero
    return days, hours, mins


def fmt_dur(seconds: float | None) -> str:
    """Fixed-width plain '0d 00h 00m' ('—' when past or absent)."""
    p = _dur_parts(seconds)
    if p is None:
        return "—"
    d, h, m = p
    return f"{d}d {h:02d}h {m:02d}m"


def fmt_dur3(a: "Ansi", seconds: float | None) -> tuple[str, int]:
    """Colored fixed-width duration: days, hours and minutes each in their own
    color, leading zero units dimmed, so remaining time reads in one glimpse.
    Returns (colored_text, visible_len)."""
    p = _dur_parts(seconds)
    if p is None:
        return a.dim("—"), 1
    d, h, m = p
    dd = a.cyan(f"{d}d") if d else a.dim(f"{d}d")
    hh = a.yellow(f"{h:02d}h") if (d or h) else a.dim(f"{h:02d}h")
    mm = a.green(f"{m:02d}m")
    return f"{dd} {hh} {mm}", len(fmt_dur(seconds))


def fmt_age(seconds: float) -> str:
    """A short age: 40s, 12m, 3h05m, 2d04h."""
    s = max(0, int(seconds))
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m"
    if s < 86400:
        return f"{s // 3600}h{s % 3600 // 60:02d}m"
    return f"{s // 86400}d{s % 86400 // 3600:02d}h"


def fmt_clock(t: float) -> str:
    return datetime.fromtimestamp(t).strftime("%H:%M:%S")


def parse_clock_range(text: str) -> tuple[int, int]:
    """'05:00-11:00' -> minutes after local midnight for start and end.  An
    end at or before the start means the range crosses midnight."""
    m = re.fullmatch(r"\s*(\d{1,2}):(\d{2})\s*-\s*(\d{1,2}):(\d{2})\s*", text or "")
    if not m:
        raise CcrollError(f"--peak-hold wants HH:MM-HH:MM, got {text!r}")
    h1, m1, h2, m2 = (int(x) for x in m.groups())
    if not (h1 < 24 and h2 < 24 and m1 < 60 and m2 < 60):
        raise CcrollError(f"--peak-hold has an impossible clock time: {text!r}")
    start, end = h1 * 60 + m1, h2 * 60 + m2
    if start == end:
        raise CcrollError("--peak-hold cannot be empty")
    return start, end


def peak_window(cfg: "Cfg", t: float | None = None) -> tuple[float, float] | None:
    """The peak-hour range in force at `t`, or the next one to come: (start,
    end) as epoch seconds.  Computed on the wall clock of --peak-tz, so it
    lands on the same local time either side of a DST change."""
    if not cfg.peak:
        return None
    t = now() if t is None else t
    start_m, end_m = cfg.peak
    if end_m <= start_m:
        end_m += 24 * 60                  # crosses midnight
    midnight = datetime.fromtimestamp(t, cfg.peak_tz).replace(hour=0, minute=0,
                                                              second=0, microsecond=0)
    for days in (-1, 0, 1):
        base = midnight + timedelta(days=days)    # wall-clock arithmetic: tz re-resolved
        start = (base + timedelta(minutes=start_m)).timestamp()
        end = (base + timedelta(minutes=end_m)).timestamp()
        if end > t:
            return start, end
    return None                           # unreachable: the +1 day window always lies ahead


def fmt_local(cfg: "Cfg", t: float) -> str:
    """'11:00 PDT' — a moment on the wall clock the hold is defined on."""
    return datetime.fromtimestamp(t, cfg.peak_tz).strftime("%H:%M %Z")


# --- ANSI -----------------------------------------------------------------------
class Ansi:
    def __init__(self, enabled: bool):
        self.enabled = enabled

    def _w(self, code: str, s: str) -> str:
        return f"\033[{code}m{s}\033[0m" if self.enabled else s

    def dim(self, s):    return self._w("2", s)
    def bold(self, s):   return self._w("1", s)
    def green(self, s):  return self._w("32", s)
    def yellow(self, s): return self._w("33", s)
    def red(self, s):    return self._w("31;1", s)
    def orange(self, s): return self._w("38;5;208", s)
    def cyan(self, s):   return self._w("36", s)
    def inverse(self, s): return self._w("7", s)


def sev_color(a: Ansi, pct: float | None):
    if pct is None:
        return a.dim
    if pct >= 95:
        return a.red
    if pct >= 80:
        return a.orange
    if pct >= 50:
        return a.yellow
    return a.green


# --- the UI thread --------------------------------------------------------------
# A dashboard (`watch`, `client`) reads keys and serves its links on one
# thread, and nothing slow may ever run there: a request, a wait for a pacing
# slot, a wait on a credentials lock.  Those run on worker threads, and their
# results are applied back on the UI thread.  The check below is the tripwire
# for a path that was missed: it records the stall (the dashboard logs it)
# rather than bringing the dashboard down over it.
UI_THREAD: "threading.Thread | None" = None
UI_STALLS: list = []                # what ran on the UI thread that must not have


def on_ui_thread() -> bool:
    return UI_THREAD is not None and threading.current_thread() is UI_THREAD


def off_ui(what: str) -> None:
    if on_ui_thread():
        UI_STALLS.append(what)


# --- HTTP -----------------------------------------------------------------------
class Pacer:
    """Every request to Anthropic takes a slot, one per ACCOUNT_QUERY_PACE_S,
    across all threads — the fleet scan, each lane's poll, the fresh read
    before a swap, token refreshes and profile reads alike — so the fleet
    never reaches the endpoints as a burst, however many accounts there are.

    Two queues share the slots: urgent requests (a lane's own poll, the
    reads and refresh a swap depends on, and anything done while holding an
    account's lock) take the next slot ahead of every waiting scan read, so
    pacing delays a rotation decision by at most one slot.  Within a queue,
    first come, first served.  A wait for a slot is a wait on a worker
    thread; an account held by a Retry-After never asks for one."""

    def __init__(self, pace_s: float):
        self.pace = pace_s
        self.cv = threading.Condition()
        self.next_at = 0.0
        self.waiting: list = []
        self.seq = itertools.count()

    def slot(self, urgent: bool = False) -> None:
        off_ui("a request to Anthropic")
        me = (0 if urgent else 1, next(self.seq))
        with self.cv:
            heapq.heappush(self.waiting, me)
            try:
                while True:
                    t = time.monotonic()
                    if self.waiting[0] == me:
                        if t >= self.next_at:
                            heapq.heappop(self.waiting)
                            self.next_at = t + self.pace
                            self.cv.notify_all()
                            return
                        self.cv.wait(self.next_at - t)
                    else:
                        self.cv.wait()
            except BaseException:
                if me in self.waiting:
                    self.waiting.remove(me)
                    heapq.heapify(self.waiting)
                    self.cv.notify_all()
                raise


PACER = Pacer(ACCOUNT_QUERY_PACE_S)
_pace_ctx = threading.local()


@contextlib.contextmanager
def urgent_requests():
    """Requests made inside take the urgent queue (see Pacer)."""
    prev = getattr(_pace_ctx, "urgent", False)
    _pace_ctx.urgent = True
    try:
        yield
    finally:
        _pace_ctx.urgent = prev


def _http(method: str, url: str, token: str | None, body: dict | None):
    """Return (status:int|None, body_bytes:bytes, neterr:str|None, headers),
    once the pacer grants this request its slot."""
    PACER.slot(getattr(_pace_ctx, "urgent", False))
    return _send(method, url, token, body)


def _send(method: str, url: str, token: str | None, body: dict | None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("User-Agent", USER_AGENT)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
        req.add_header("anthropic-beta", OAUTH_BETA)
        req.add_header("anthropic-version", ANTHROPIC_VERSION)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
            return resp.status, resp.read(), None, resp.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read(), None, e.headers
    except Exception as e:
        return None, b"", str(getattr(e, "reason", e)), None


def retry_after_s(headers) -> float | None:
    """Seconds the server asked us to wait, from a Retry-After header given
    either as a delay or as an HTTP date.  None when there is no such ask."""
    raw = headers.get("Retry-After") if headers is not None else None
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        from email.utils import parsedate_to_datetime
        return max(0.0, parsedate_to_datetime(raw).timestamp() - now())
    except (TypeError, ValueError):
        return None


def http_detail(status: int | None, raw: bytes, j: dict | None = None) -> str:
    """Readable reason for a failed call.  Falls back to the response body so a
    non-JSON edge rejection (a Cloudflare block, say) is legible instead of a
    bare status code."""
    if j:
        msg = j.get("error_description") or j.get("error")
        if isinstance(msg, dict):
            msg = msg.get("message") or msg.get("type")
        if msg:
            return f"{msg} (http {status})"
    text = " ".join((raw or b"").decode(errors="replace").split())[:80]
    if text:
        return f"http {status}: {text}"
    return f"http {status}"


# --- credential store -----------------------------------------------------------
class Account:
    def __init__(self, name: str, directory: str):
        self.name = name
        self.dir = directory
        self.cred_path = os.path.join(directory, CRED_FILE)

    def read(self) -> dict | None:
        return read_json(self.cred_path)


class Cfg:
    def __init__(self, args):
        self.root = os.path.expanduser(getattr(args, "root", None) or "~/.claude-accounts")
        explicit_dir = getattr(args, "claude_dir", None) or os.environ.get("CLAUDE_CONFIG_DIR")
        live_dir = explicit_dir or os.path.join(os.path.expanduser("~"), ".claude")
        self.live_dir = os.path.expanduser(live_dir)
        self.live_path = os.path.join(self.live_dir, CRED_FILE)
        # The global config sits INSIDE an explicit config dir, but at
        # ~/.claude.json when none is set — it is *not* ~/.claude/.claude.json.
        self.live_config_path = os.path.expanduser(
            os.path.join(live_dir, CONFIG_FILE) if explicit_dir
            else os.path.join(os.path.expanduser("~"), CONFIG_FILE))
        # opt-in: also point the display identity at the account we swap to.
        self.sync_identity = bool(getattr(args, "sync_identity", False))
        self.state_path = os.path.join(self.root, ".ccroll", "state.json")
        self.threshold = float(getattr(args, "threshold", 98))
        self.scoped_threshold = float(getattr(args, "scoped_threshold", 97))
        self.weekly_threshold = float(getattr(args, "weekly_threshold", 98))
        self.interval = max(15, int(getattr(args, "interval", 60)))
        self.scan = max(self.interval, int(getattr(args, "scan", 600)))
        self.cooldown = int(getattr(args, "cooldown", 0))
        self.rotate = not getattr(args, "no_rotate", False)
        # burn-based early rotation: the active account counts as spent once
        # its predicted time to a limit drops under this (the static thresholds
        # stay as the latest point).  Covers the poll interval, usage-endpoint
        # lag, the swap itself and requests already in flight.
        lead = getattr(args, "lead", None)
        self.lead = float(lead) if lead is not None else float(max(60, self.interval))
        # pre-emptive rotation: while the active account still has headroom,
        # move to the account whose governing weekly window resets soonest
        # (and, with --touch, open freshly reset windows at once).  Gated on
        # the active account's runway so it never fires when sessions bind.
        self.preempt = not getattr(args, "no_preempt", False)
        self.preempt_runway = float(getattr(args, "preempt_runway", 3.0)) * 3600
        self.touch = bool(getattr(args, "touch", False))
        # post-swap grace: every running agent re-primes its context on the
        # new account in the first minutes after a swap (the *preload*).  For
        # this long burn-based rotation and pre-emption are off and the burn
        # series is ignored; the static thresholds still apply.  The preload
        # is measured at the end of the grace and used to (a) skip candidates
        # it alone would exhaust and (b) refuse pre-emption when a swap costs
        # more than --preempt-max-cost percent of the governing window.
        self.grace = float(getattr(args, "grace", 300))
        self.preempt_max_cost = float(getattr(args, "preempt_max_cost", 5.0))
        # account-switch signals: a small append-only feed that every other
        # Claude Code session on this machine can tail, so a session can avoid
        # spawning expensive work moments before a swap and relaunch cheaply
        # after one.  ccroll is the only writer; sessions only read.
        self.signal = not getattr(args, "no_signal", False)
        self.signal_dir = os.path.expanduser(
            getattr(args, "signal_dir", None) or os.path.join(self.live_dir, SIGNAL_DIRNAME))
        self.settings_path = os.path.join(self.live_dir, SETTINGS_FILE)
        # peak-hour hold: a daily clock range during which the fleet sits on
        # an account that is already refusing requests, so the running
        # sessions wait out "a usage limit" exactly as they do for any other
        # spent account, and resume by an ordinary rotation at its end.
        self.peak = None
        self.peak_tz = None
        if getattr(args, "peak_hold", None):
            self.peak = parse_clock_range(args.peak_hold)
            tz = getattr(args, "peak_tz", None) or PEAK_TZ_DEFAULT
            try:
                self.peak_tz = zoneinfo.ZoneInfo(tz)
            except (zoneinfo.ZoneInfoNotFoundError, ValueError) as e:
                raise CcrollError(f"unknown time zone {tz!r} for --peak-tz: {e}")
        # which weekly limit governs next-account choice, pre-emption and
        # the forecast's cycle: "scoped" = the per-model weekly limit (Fable
        # on current Max plans), "weekly" = the all-models weekly limit.
        # Rotation itself fires on ANY window over its threshold, whatever
        # the mode (`is_exhausted`).
        self.mode = getattr(args, "by", None) or "weekly"


def list_accounts(cfg: Cfg) -> list[Account]:
    accounts = []
    if os.path.isdir(cfg.root):
        for name in sorted(os.listdir(cfg.root)):
            d = os.path.join(cfg.root, name)
            if name.startswith(".") or not os.path.isdir(d):
                continue
            if os.path.isfile(os.path.join(d, CRED_FILE)):
                accounts.append(Account(name, d))
    return accounts


def login_ends(accounts: list[Account]) -> dict[str, float]:
    """account -> when its login lapses: the refresh token's own expiry.
    A refresh renews the access token but never this deadline, which is
    fixed at login (about 30 days on); only a re-login moves it."""
    out = {}
    for acc in accounts:
        ms = (oauth_of(acc.read()) or {}).get("refreshTokenExpiresAt")
        if isinstance(ms, (int, float)):
            out[acc.name] = ms / 1000.0
    return out


def get_account(cfg: Cfg, name: str) -> Account:
    """Exact match first; otherwise a unique prefix of the email is enough."""
    accounts = list_accounts(cfg)
    for acc in accounts:
        if acc.name == name:
            return acc
    matches = [acc for acc in accounts if acc.name.startswith(name)]
    if len(matches) == 1:
        return matches[0]
    if matches:
        raise CcrollError(f"{name!r} is ambiguous: " + ", ".join(m.name for m in matches))
    raise CcrollError(f"no such account: {name!r} (run `ccroll list`)")


def oauth_of(creds: dict | None) -> dict | None:
    if not isinstance(creds, dict):
        return None
    oauth = creds.get("claudeAiOauth")
    return oauth if isinstance(oauth, dict) and oauth.get("accessToken") else None


def expires_in_s(oauth: dict) -> float | None:
    ms = oauth.get("expiresAt")
    return (ms / 1000.0 - now()) if isinstance(ms, (int, float)) else None


# --- OAuth refresh --------------------------------------------------------------
class Throttled(CcrollError):
    """The token endpoint answered 429; `retry_after` is the wait it asked
    for, when it named one."""

    def __init__(self, msg: str, retry_after: float | None):
        super().__init__(msg)
        self.retry_after = retry_after


def oauth_refresh(oauth: dict) -> dict:
    """Exchange the refresh token for a fresh access token (rotating the
    refresh token when the server does).  Returns a new claudeAiOauth dict.

    A 429 is retried after a backoff only in a one-shot command.  Under a
    dashboard the backoff would be a sleep on a worker that holds the
    account's lock and a scan slot, so there it is raised at once as
    `Throttled`: the caller records any Retry-After as a deadline for that
    account and moves on, and the account is asked again at its next read."""
    refresh = oauth.get("refreshToken")
    if not refresh:
        raise CcrollError("no refresh token stored — re-login with `ccroll add`")
    body = {"grant_type": "refresh_token", "refresh_token": refresh, "client_id": CLIENT_ID}
    delay = REFRESH_BACKOFF_S
    for attempt in range(REFRESH_RETRIES):
        status, data, neterr, headers = _http("POST", TOKEN_URL, None, body)
        if neterr:
            raise CcrollError(f"token refresh network error: {neterr}")
        try:
            j = json.loads(data.decode() or "{}")
        except json.JSONDecodeError:
            j = {}
        if status == 200 and j.get("access_token"):
            break
        if status == 429:
            wait = retry_after_s(headers)
            if UI_THREAD is None and attempt < REFRESH_RETRIES - 1:
                time.sleep(wait if wait is not None else delay)
                delay *= 2
                continue
            raise Throttled(f"token refresh throttled ({http_detail(status, data, j)})", wait)
        raise CcrollError(f"token refresh failed ({http_detail(status, data, j)})")
    new = dict(oauth)
    new["accessToken"] = j["access_token"]
    if j.get("refresh_token"):
        new["refreshToken"] = j["refresh_token"]
    if isinstance(j.get("expires_in"), (int, float)):
        new["expiresAt"] = int((now() + j["expires_in"]) * 1000)
    if isinstance(j.get("refresh_token_expires_in"), (int, float)):
        new["refreshTokenExpiresAt"] = int((now() + j["refresh_token_expires_in"]) * 1000)
    return new


# --- credential locks -----------------------------------------------------------
# Two layers, for two different races.  `account_lock` is in-process: one
# thread at a time may read, refresh and file an account's tokens, so two of
# this process's workers never spend the same refresh token (the second use
# of a rotated one fails, or worse).  It is held across the refresh request,
# which is why whoever holds it takes the urgent pacing queue.  `cred_lock`
# is an flock between processes — `ccroll add` filing a new login while the
# dashboard files a refresh — held only around read-compare-write, never
# across a network call.  A UI thread only ever *tries* either (`try_hold`)
# and leaves the work for the next tick when it cannot have them.
_account_locks: dict = {}
_account_locks_guard = threading.Lock()
_flocks = threading.local()


def _cred_dir(cred_path: str) -> str:
    return os.path.realpath(os.path.dirname(cred_path) or ".")


def account_lock(cred_path: str) -> "threading.RLock":
    with _account_locks_guard:
        return _account_locks.setdefault(_cred_dir(cred_path), threading.RLock())


@contextlib.contextmanager
def cred_lock(cred_path: str, blocking: bool = True):
    """Serialise writers of one credentials file (flock on its directory, so
    no lock file is left beside it).  Held only around read-compare-write,
    never across a network call.  Re-entrant per thread.  Yields whether it
    is held: with blocking=False, False when another holder has it."""
    d = _cred_dir(cred_path)
    held = _flocks.__dict__.setdefault("dirs", set())
    if d in held:
        yield True
        return
    if blocking:
        off_ui("a wait for a credentials lock")
    fd = os.open(d, os.O_RDONLY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError:
            yield False
            return
        held.add(d)
        try:
            yield True
        finally:
            held.discard(d)
    finally:
        os.close(fd)


@contextlib.contextmanager
def try_hold(cred_paths):
    """Both locks of every account in `cred_paths`, without waiting: yields
    True with all of them held, or False (and holds none) when any is busy.
    For the UI thread, which must never wait on a lock."""
    with contextlib.ExitStack() as stack:
        for path in sorted(set(cred_paths)):
            lock = account_lock(path)
            if not lock.acquire(blocking=False):
                yield False
                return
            stack.callback(lock.release)
            if not os.path.isdir(os.path.dirname(path) or "."):
                continue                  # nothing on disk to protect yet
            if not stack.enter_context(cred_lock(path, blocking=False)):
                yield False
                return
        yield True


def write_refreshed(cred_path: str, before: dict, creds: dict) -> bool:
    """Write credentials refreshed from `before`, unless the file changed
    while the refresh was in flight — a new login filed by `ccroll add`, or
    tokens a client reported.  The newer file wins; returns whether it was
    written."""
    with cred_lock(cred_path):
        seen = oauth_of(read_json(cred_path)) or {}
        if seen.get("refreshToken") != before.get("refreshToken"):
            return False
        follow_unissued(cred_path, login_tag(before), login_tag(oauth_of(creds)))
        write_json_atomic(cred_path, creds)
        return True


# Refreshes between the request going out and the result being filed: a
# dashboard quitting waits for these, since a refresh token the server has
# rotated but nobody wrote down logs the account out.
_refreshing = [0]
_refreshing_guard = threading.Lock()


@contextlib.contextmanager
def refresh_in_flight():
    with _refreshing_guard:
        _refreshing[0] += 1
    try:
        yield
    finally:
        with _refreshing_guard:
            _refreshing[0] -= 1


def refreshes_in_flight() -> int:
    return _refreshing[0]


# A dashboard sets this to the store paths it must not refresh right now —
# accounts a lane is live on or being swapped to, whose refresh token belongs
# to a running Claude Code or to the swap under way.  Consulted under the
# account's lock, so a swap claiming an account and a scan refreshing it
# cannot interleave.
REFRESH_BLOCKED: frozenset = frozenset()
_refresh_hold: dict[str, float] = {}   # refresh token -> when a refresh 429's Retry-After ends


def refresh_stored(cred_path: str, failed_access: str | None = None) -> str:
    """Refresh the credentials at `cred_path` and file the result; returns
    a currently valid access token.  Under the account's lock the file is
    read again first: another thread may have refreshed it meanwhile, and
    then its token is used instead — without `failed_access` (the expiry
    path) when it is no longer close to expiry, with it (the token the
    endpoint just rejected) when the file holds a different one."""
    with account_lock(cred_path):
        creds = read_json(cred_path)
        oauth = oauth_of(creds)
        if not oauth:
            raise CcrollError(f"no credentials at {cred_path}")
        left = expires_in_s(oauth)
        if failed_access is None and left is not None and left > REFRESH_MARGIN_S:
            return oauth["accessToken"]
        if failed_access is not None and oauth["accessToken"] != failed_access:
            return oauth["accessToken"]
        if os.path.realpath(cred_path) in REFRESH_BLOCKED:
            if failed_access is None and (left is None or left > 0):
                return oauth["accessToken"]
            raise CcrollError("access token expired — waiting for the holder's refresh")
        until = _refresh_hold.get(oauth.get("refreshToken"), 0.0)
        if now() < until:
            raise CcrollError(f"token refresh throttled · server asked to wait {until - now():.0f}s")
        with urgent_requests(), refresh_in_flight():
            try:
                new = oauth_refresh(oauth)
            except Throttled as e:
                if e.retry_after:
                    _refresh_hold[oauth.get("refreshToken")] = now() + e.retry_after
                raise
            _refresh_hold.pop(oauth.get("refreshToken"), None)
            creds["claudeAiOauth"] = new
            write_refreshed(cred_path, oauth, creds)
        return new["accessToken"]


def fresh_token(cred_path: str) -> str:
    """Return a currently-valid access token for the credentials at cred_path,
    refreshing (and persisting the rotated refresh token) when needed."""
    oauth = oauth_of(read_json(cred_path))
    if not oauth:
        raise CcrollError(f"no credentials at {cred_path}")
    left = expires_in_s(oauth)
    if left is not None and left > REFRESH_MARGIN_S:
        return oauth["accessToken"]
    return refresh_stored(cred_path)


# --- usage + profile ------------------------------------------------------------
def _iso_to_epoch(s):
    if not s:
        return None
    try:
        return datetime.fromisoformat(s).timestamp()
    except ValueError:
        return None


class Usage:
    """One snapshot of an account's rate-limit windows."""
    def __init__(self):
        self.stale_note = None      # set on a cached snapshot shown for a failed read
        self.session_pct = None
        self.session_reset = None
        self.weekly_pct = None
        self.weekly_reset = None
        self.scoped_pct = None      # the per-model weekly limit (Fable on Max plans)
        self.scoped_reset = None
        self.scoped_label = None
        self.status = None
        self.error = None
        self.retry_after = None     # seconds a 429 asked us to wait, when it said
        self.held_until = None      # a read not sent: when the hold on it ends
        self.projected_from = None  # {session, weekly, scoped}: the raw reading, when projected
        self.projected_rate = None  # {key: %/h} the projection advanced each window by
        self.projected_age = None   # seconds between that reading and the projection
        self.projected_full = None  # when the projection has a window full: the moment it
                                    # filled, from which the account stops spending
        self.projected_conservative = False  # projected blind: +rounding, at the peak burn
        self.override_from = None   # {weekly, scoped}: the API's reset, where `ccroll reset-at`
                                    # moved it earlier (a view: never kept or persisted)
        self.fetched_at = now()

    def windows(self):
        return {"session": self.session_pct, "weekly": self.weekly_pct, "scoped": self.scoped_pct}


READING_FIELDS = ("session_pct", "session_reset", "weekly_pct", "weekly_reset",
                  "scoped_pct", "scoped_reset", "scoped_label", "status", "fetched_at")


def has_reading(u: "Usage | None") -> bool:
    """A good read: no error, and a session or all-models weekly figure.
    An account with no 5-hour window (the reading simply has none) is as
    readable as any other — it is the weekly limits that bind it."""
    return u is not None and not u.error and (u.session_pct is not None or u.weekly_pct is not None)


def burn_key(u: Usage, cfg: Cfg) -> str:
    """The window whose fit paces this account: the session's, or, when the
    reading has no session window, the weekly one that governs ranking
    (`--by`; all-models when the account has no scoped window)."""
    if u.session_pct is not None:
        return "session"
    return "scoped" if cfg.mode == "scoped" and u.scoped_pct is not None else "weekly"


def reading_blob(u: Usage) -> dict:
    """A good reading as state.json keeps it: the figures, resets and when
    it was taken — everything a restart needs to go on projecting it.
    Always the endpoint's own resets, never a `reset-at` view of them."""
    u = api_view(u)
    return {f: getattr(u, f) for f in READING_FIELDS}


def reading_of(blob) -> "Usage | None":
    """A kept reading back as a Usage; None for anything malformed."""
    if not isinstance(blob, dict) or not isinstance(blob.get("fetched_at"), (int, float)):
        return None
    u = Usage()
    for f in READING_FIELDS:
        v = blob.get(f)
        if f in ("scoped_label", "status"):
            v = v if isinstance(v, str) else None
        elif not isinstance(v, (int, float)) or isinstance(v, bool):
            v = None
        setattr(u, f, v)
    if u.session_pct is None and u.weekly_pct is None:
        return None
    return u


# --- reset overrides (`ccroll reset-at`) -----------------------------------------
# Every rotation rule is driven by each weekly window's reset time: the perish
# rate ranks candidates by headroom over hours to the reset, and pre-emption
# moves to the comfortable candidate whose governing reset comes first.  An
# extra reset the usage API cannot see (one applied by hand) is therefore
# fully described by one number: when the account's weekly windows really
# reset.  The override is that number, laid over the endpoint's resets as a
# view at the moment usages are decided on or displayed — never written into
# a reading — so the existing rules drain the account first with no rule of
# their own, and the endpoint governs again the moment the override is over.
def overrides_path(cfg: Cfg) -> str:
    return os.path.join(cfg.root, ".ccroll", OVERRIDES_FILE)


_overrides_cache: dict = {}   # path -> ((mtime_ns, size), overrides)


def _override_entry(v) -> dict | None:
    """A well-formed override record, or None."""
    def num(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool)
    if not isinstance(v, dict) or not num(v.get("at")):
        return None
    return {"at": float(v["at"]),
            "weekly_reset": float(v["weekly_reset"]) if num(v.get("weekly_reset")) else None,
            "scoped_reset": float(v["scoped_reset"]) if num(v.get("scoped_reset")) else None,
            "set_at": float(v["set_at"]) if num(v.get("set_at")) else None}


def reset_overrides(cfg: Cfg) -> dict:
    """account -> its override record, as `ccroll reset-at` last wrote them.
    One stat per call, and a read only when the file changed, so the
    dashboard's thread can ask every tick and a running master picks up a
    change without a restart."""
    path = overrides_path(cfg)
    try:
        st = os.stat(path)
    except OSError:
        return {}
    sig = (st.st_mtime_ns, st.st_size)
    hit = _overrides_cache.get(path)
    if hit is not None and hit[0] == sig:
        return hit[1]
    blob = read_json(path)
    out = {}
    if isinstance(blob, dict):
        for name, v in blob.items():
            e = _override_entry(v)
            if e is not None:
                out[name] = e
    _overrides_cache[path] = (sig, out)
    return out


def api_view(u: "Usage | None") -> "Usage | None":
    """The reading as the endpoint served it: any override view undone."""
    if u is None or not u.override_from:
        return u
    out = copy.copy(u)
    for key, reset in u.override_from.items():
        setattr(out, f"{key}_reset", reset)
    out.override_from = None
    return out


def overridden_resets(ov: dict | None, u: "Usage | None", t: float | None = None) -> dict:
    """{window: reset} for the weekly windows of `u` that `ov` brings
    earlier right now.  An override counts only while its moment is still
    ahead (judged now, never baked in, so once it passes the endpoint's
    reading governs again), only on a window that was open when it was set,
    and only while the endpoint still reports that same window: a reset more
    than the endpoint's rounding later than the one it was set against is
    the next week's, so the reset it stood for has happened."""
    u = api_view(u)
    if not ov or u is None or u.error:
        return {}
    t = now() if t is None else t
    at = ov.get("at")
    if not at or at <= t:
        return {}
    out = {}
    for key in ("weekly", "scoped"):
        base, api = ov.get(f"{key}_reset"), getattr(u, f"{key}_reset")
        if base is None or not api or api > base + RESET_STEP_S:
            continue
        if at < api:
            out[key] = at
    return out


def override_view(u: "Usage | None", ov: dict | None, t: float | None = None) -> "Usage | None":
    """`u` with its weekly resets as the override says they really are
    (the earlier of the endpoint's and the override's); `u` itself when the
    override moves nothing.  The copy keeps the endpoint's resets in
    `override_from`, so it is shown as an override and never kept as one."""
    moved = overridden_resets(ov, u, t)
    raw = api_view(u)
    if not moved:
        return raw
    out = copy.copy(raw)
    out.override_from = {key: getattr(raw, f"{key}_reset") for key in moved}
    for key, at in moved.items():
        setattr(out, f"{key}_reset", at)
    return out


def with_overrides(cfg: Cfg, usages: dict, t: float | None = None) -> dict:
    """A usages dict as the rules decide on it: every account under its
    `reset-at` override, if it has one in force (a new dict; readings
    without one are the same objects)."""
    ovs = reset_overrides(cfg)
    if not ovs:
        return dict(usages)
    return {n: override_view(u, ovs.get(n), t) if n in ovs else u for n, u in usages.items()}


def override_state(ov: dict, u: "Usage | None", t: float | None = None) -> str:
    """How an override stands against a reading: active (it moves a reset),
    expired (its moment has passed), stale (the endpoint reports a new
    window: the reset it stood for has happened), no effect (the endpoint's
    own reset is already as early), or unknown (no reading to judge by)."""
    t = now() if t is None else t
    if ov["at"] <= t:
        return "expired"
    u = api_view(u)
    if u is None or u.error:
        return "unknown"
    if overridden_resets(ov, u, t):
        return "active"
    for key in ("weekly", "scoped"):
        base, api = ov.get(f"{key}_reset"), getattr(u, f"{key}_reset")
        if base is not None and (not api or api > base + RESET_STEP_S):
            return "stale"
    return "no effect"


def parse_when(text: str, t: float | None = None) -> float:
    """A moment as `ccroll reset-at` takes it, in local time: `HH:MM` (its
    next occurrence), an ISO date-time (`2026-12-06 09:00`,
    `2026-12-06T09:00`, an offset allowed), or relative (`+10h`, `+90m`,
    `+1d2h30m`)."""
    t = now() if t is None else t
    s = " ".join((text or "").split())
    if not s:
        raise CcrollError("no time given")
    m = re.fullmatch(r"\+((?:\d+(?:\.\d+)?[dhm])+)", s.replace(" ", ""))
    if m:
        secs = sum(float(n) * {"d": 86400, "h": 3600, "m": 60}[u]
                   for n, u in re.findall(r"(\d+(?:\.\d+)?)([dhm])", m.group(1)))
        if secs <= 0:
            raise CcrollError(f"{text!r} is not in the future")
        return t + secs
    m = re.fullmatch(r"(\d{1,2}):(\d{2})", s)
    if m:
        h, mi = int(m.group(1)), int(m.group(2))
        if h > 23 or mi > 59:
            raise CcrollError(f"impossible clock time: {text!r}")
        base = datetime.fromtimestamp(t)
        when = base.replace(hour=h, minute=mi, second=0, microsecond=0)
        if when.timestamp() <= t:
            when = (base + timedelta(days=1)).replace(hour=h, minute=mi, second=0, microsecond=0)
        return when.timestamp()
    try:
        return datetime.fromisoformat(s).timestamp()   # naive: local time
    except ValueError:
        raise CcrollError(f"cannot read {text!r} as a time: use HH:MM, "
                          f"YYYY-MM-DD HH:MM or +10h / +90m")


def fetch_usage(token: str) -> Usage:
    u = Usage()
    status, data, neterr, headers = _http("GET", API_BASE + USAGE_PATH, token, None)
    if neterr:
        u.error = f"network: {neterr}"
        return u
    try:
        j = json.loads(data.decode() or "{}")
    except json.JSONDecodeError:
        j = {}
    if not isinstance(j, dict) or j.get("type") == "error" or isinstance(j.get("error"), dict):
        err = j.get("error") if isinstance(j.get("error"), dict) else {}
        etype = err.get("type")
        if status == 401 or etype == "authentication_error":
            u.error = "auth"
        elif etype == "permission_error":
            u.error = "token lacks user:profile scope — re-login interactively"
        elif status == 429 or etype == "rate_limit_error":
            # Keep what the server said: which limiter answered is the one
            # thing that tells a throttle we caused from one we are caught in.
            msg = " ".join(str(err.get("message") or "").split())
            u.error = "rate_limit_error" + (f" · {msg[:USAGE_ERROR_MSG_CHARS]}" if msg else "")
            u.retry_after = retry_after_s(headers)
        else:
            u.error = etype or f"http {status}"
        return u
    for lim in j.get("limits") or []:
        kind, pct, reset = lim.get("kind"), lim.get("percent"), _iso_to_epoch(lim.get("resets_at"))
        if kind == "session":
            u.session_pct, u.session_reset = pct, reset
        elif kind == "weekly_all":
            u.weekly_pct, u.weekly_reset = pct, reset
        elif kind == "weekly_scoped":
            label = ((lim.get("scope") or {}).get("model") or {}).get("display_name") or "scoped"
            # keep the most-consumed scoped window if there are several
            if u.scoped_pct is None or (pct or 0) > u.scoped_pct:
                u.scoped_pct, u.scoped_reset, u.scoped_label = pct, reset, label
    if u.session_pct is None and isinstance(j.get("five_hour"), dict):
        u.session_pct = j["five_hour"].get("utilization")
        u.session_reset = _iso_to_epoch(j["five_hour"].get("resets_at"))
    if u.weekly_pct is None and isinstance(j.get("seven_day"), dict):
        u.weekly_pct = j["seven_day"].get("utilization")
        u.weekly_reset = _iso_to_epoch(j["seven_day"].get("resets_at"))
    active = [l for l in (j.get("limits") or []) if l.get("is_active")]
    u.status = active[0].get("severity") if active else "ok"
    if u.session_pct is None and u.weekly_pct is None:
        u.error = "usage endpoint returned no limit data"
    return u


_usage_hold: dict[str, float] = {}   # hold key -> when a Retry-After lets us ask again
_usage_wait: dict[str, float] = {}   # hold key -> length of the hold a refusal last set
_usage_doubled: dict[str, bool] = {}  # hold key -> the current hold is a doubled one


def _hold_key(cred_path: str, account: str | None = None) -> str:
    """Whose limiter a Retry-After is about: the account, when the caller
    knows it, else the credentials in the file — never the file.  The live
    file is every account in turn, so a hold on the one just rotated away
    from must not blind the next one for its remaining minutes; and the
    account's tokens rotate whenever the running CLI refreshes them, so a
    hold keyed by them alone is dropped by that refresh and the next poll
    asks again long before the server said it may."""
    if account and account != LIVE_PSEUDO:
        return "account:" + account
    oauth = oauth_of(read_json(cred_path)) or {}
    return oauth.get("refreshToken") or oauth.get("accessToken") or cred_path


def _rate_limited(err: str | None) -> bool:
    return bool(err) and ("rate_limit" in err or "429" in err)


def held_token(cred_path: str) -> str:
    """The stored access token as it is, never refreshed: for an account a
    client machine is live on.  Its refresh token belongs to that machine's
    Claude Code while it holds the account — a refresh here would rotate it
    out from under the running session."""
    oauth = oauth_of(read_json(cred_path))
    if not oauth:
        raise CcrollError(f"no credentials at {cred_path}")
    left = expires_in_s(oauth)
    if left is not None and left <= 0:
        raise CcrollError("access token expired — waiting for the holder's refresh")
    return oauth["accessToken"]


def usage_for(cred_path: str, refresh: bool = True, account: str | None = None) -> Usage:
    """Fetch usage for stored credentials, refreshing the token when needed
    (including one retry when a supposedly-valid token turns out revoked).
    With refresh=False the stored token is used as it is and never renewed:
    the account is live on a client, whose own Claude Code owns the refresh.

    A 429 from the usage endpoint is not a penalty this poll earned.  The
    endpoint's per-account limiter is shared with the running CLI, which
    fetches usage itself whenever its requests are being held at a limit —
    exactly the minutes an account is spent or burning hard.  The samples
    show it: mrsmith@ answered every other read with a 429 for the two hours
    it sat at 100%, and aws@ read cleanly once a minute for twenty minutes
    and then failed the moment its agents were being held, with nothing
    changed on this side.  Backing off only blinds ccroll for the minutes it
    most needs to see, and the doubling retry it replaced kept the same
    accounts just as dark.  So a throttled account is asked again at the
    normal cadence — never faster, and that cadence is what the endpoint
    accepts at idle — unless the 429 carried a Retry-After, which is
    honoured to the second.  Only a refusal of the first read after such a
    hold doubles it (`_hold_after`): a limiter still closed when it said it
    would open is one our asking keeps closed.  A held read sends nothing
    and says when the hold ends (`held_until`), so the poll can land its
    first read on that second rather than up to an interval later."""
    key = _hold_key(cred_path, account)
    until = _usage_hold.get(key, 0.0)
    if now() < until:
        u = Usage()
        u.error = (f"rate_limit_error · server asked to wait {until - now():.0f}s"
                   if not _usage_doubled.get(key) else
                   f"rate_limit_error · refused again, waiting {until - now():.0f}s")
        u.held_until = until
        return u
    try:
        token = fresh_token(cred_path) if refresh else held_token(cred_path)
    except CcrollError as e:
        u = Usage(); u.error = str(e); return u
    u = fetch_usage(token)
    if u.error == "auth" and not refresh:
        u.error = "auth — waiting for the holder's refresh"
    elif u.error == "auth":
        try:
            u = fetch_usage(refresh_stored(cred_path, failed_access=token))
        except CcrollError as e:
            u = Usage(); u.error = str(e)
    for k in {key, _hold_key(cred_path, account)}:   # the same account, refreshed or not meanwhile
        _hold_after(k, u)
    return u


def _hold_after(key: str, u: Usage) -> None:
    """Set or clear `key`'s hold from the read that just came back.

    A refusal with a Retry-After holds for exactly that long.  A refusal of
    the first read after a hold means the limiter is still closed when it
    said it would open — our asking is what it is still counting — so the
    hold doubles from the last one (at least the server's new ask).  A
    refusal with nothing to go on, and no hold before it, is asked again
    at the normal cadence, as ever.  A good read clears everything; any
    other failure says nothing about the limiter and leaves its record."""
    if not u.error:
        _usage_hold.pop(key, None)
        _usage_wait.pop(key, None)
        _usage_doubled.pop(key, None)
        return
    if not _rate_limited(u.error):
        _usage_hold.pop(key, None)
        return
    prev = _usage_wait.get(key)
    wait = u.retry_after or 0.0
    doubled = bool(prev) and 2 * prev > wait
    if doubled:
        wait = 2 * prev
    if wait > 0:
        _usage_hold[key] = now() + wait
        _usage_wait[key] = wait
        _usage_doubled[key] = doubled
        u.retry_after = wait
    else:
        _usage_hold.pop(key, None)


def _find_email(obj):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if "email" in k.lower() and isinstance(v, str) and "@" in v:
                return v
        for v in obj.values():
            found = _find_email(v)
            if found:
                return found
    elif isinstance(obj, list):
        for v in obj:
            found = _find_email(v)
            if found:
                return found
    return None


def fetch_email(token: str) -> str | None:
    status, data, neterr, _ = _http("GET", API_BASE + PROFILE_PATH, token, None)
    if neterr or status != 200:
        return None
    try:
        return _find_email(json.loads(data.decode() or "{}"))
    except json.JSONDecodeError:
        return None


# --- persistent state -----------------------------------------------------------
def load_state(cfg: Cfg) -> dict:
    state = read_json(cfg.state_path) or {}
    state.setdefault("active", None)
    state.setdefault("emails", {})
    state.setdefault("samples", {})
    state.setdefault("events", [])
    state.setdefault("last_swap", 0)
    state.setdefault("grace_until", 0)
    state.setdefault("touch_pending", False)   # a --touch happened; no more until a natural swap
    state.setdefault("preload", [])
    state.setdefault("signal_labels", {})
    state.setdefault("signal_crossed", [])
    state.setdefault("peak_hold", None)       # start of the peak range being held out
    state.setdefault("peak_released", None)   # start of the range [r] ended early
    state.setdefault("lanes", {})             # client host -> that lane's own keys
    state.setdefault("readings", {})          # account -> its newest good reading
    state.setdefault("lane_burn", None)       # this lane's burn before its last swap
    state.setdefault("relogin", None)         # its account, while it runs the login before a re-login
    for key in RELOGIN_KEYS:                  # … and what is known of that (see `mark_relogin`)
        state.setdefault(key, None)
    state.setdefault("stray", None)           # a live login here that is no account of the store
    state.setdefault("starved", None)         # {since, account}: rotation found nowhere to go
    return state


def save_state(cfg: Cfg, state: "dict | Lane") -> None:
    write_json_atomic(cfg.state_path, state.root if isinstance(state, Lane) else state)


def add_event(state: "dict | Lane", msg: str) -> None:
    """Log a line.  Entries stay [time, text], the shape every ccroll
    version reads; a client lane's line is tagged with its host in the
    separate `event_hosts` map (keyed by the entry's time), so a fleet reads
    as one log with each line saying where it happened, and an older ccroll
    can still open the state."""
    t = now()
    state["events"] = (state["events"] + [[t, msg]])[-100:]
    if isinstance(state, Lane) and state.data is not state.root:
        kept = {repr(e[0]) for e in state["events"]}
        tags = {k: v for k, v in (state.get("event_hosts") or {}).items() if k in kept}
        tags[repr(t)] = state.host
        state["event_hosts"] = tags


def event_host(state: dict, entry: list) -> str | None:
    """The client host an event happened on; None for this machine's."""
    if len(entry) > 2:                    # written by a development build
        return entry[2]
    return (state.get("event_hosts") or {}).get(repr(entry[0]))


# --- lanes ----------------------------------------------------------------------
# A lane is one live credentials file that rotation drives: the master's own
# (~/.claude on this machine) or a client machine's.  Everything that belongs
# to "the active account" — which it is, its grace, its swap cost, its hold,
# what its signal feed has been told — is per lane; the burn samples, the
# event log, the account names and the feed labels are the fleet's.  The
# master's own lane keeps its keys at the top level of state.json, exactly
# where a single-machine ccroll has always kept them.
LANE_SHARED = frozenset(("samples", "events", "event_hosts", "emails", "signal_labels", "lanes",
                         "readings"))


def new_lane_data() -> dict:
    return {"active": None, "active_since": 0, "last_swap": 0, "grace_until": 0,
            "touch_pending": False, "preload": [], "signal_crossed": [],
            "peak_hold": None, "peak_released": None, "pending": None,
            "bare": False, "offline_since": None, "signal": True, "lane_burn": None,
            "stray": None, "starved": None, **dict.fromkeys(RELOGIN_KEYS)}


class Lane:
    """The state as one lane sees it: its own keys from `data`, the fleet's
    from `root`.  Every rotation rule takes this where it took the state, so
    the same code drives every lane.  `sink`, when set, receives the lane's
    account-switch signals instead of this machine's feed: a client's
    sessions tail the feed on the client."""

    def __init__(self, root: dict, data: dict, host: str, sink=None):
        self.root, self.data, self.host, self.sink = root, data, host, sink

    def _d(self, key):
        return self.root if key in LANE_SHARED else self.data

    def get(self, key, default=None):
        return self._d(key).get(key, default)

    def __getitem__(self, key):
        return self._d(key)[key]

    def __setitem__(self, key, value):
        self._d(key)[key] = value

    def __contains__(self, key):
        return key in self._d(key)

    def setdefault(self, key, default=None):
        return self._d(key).setdefault(key, default)

    def pop(self, key, *default):
        return self._d(key).pop(key, *default)


def append_sample(state: dict, name: str, window: str, pct: float | None) -> None:
    if pct is None:
        return
    series = state["samples"].setdefault(name, {}).setdefault(window, [])
    # a drop of more than a few points means the window reset — restart the fit
    if series and pct < series[-1][1] - 3:
        series.clear()
    t = now()
    series.append([round(t, 1), round(pct, 3)])
    cutoff = t - SAMPLE_RETENTION_S
    while series and series[0][0] < cutoff:
        series.pop(0)


def reset_samples(state: dict, name: str) -> None:
    """Start the burn series of `name` afresh.  Called at every swap: samples
    taken while the account was idle in the fleet scan say nothing about how
    fast it will burn now, and the first post-swap poll shows a one-time
    jump (every running agent re-primes its context) that is not a rate."""
    state.setdefault("samples", {}).pop(name, None)


def burn_series(state: dict, name: str, key: str) -> list:
    """The samples the burn estimate may use.  For the active account,
    samples taken during the post-swap grace are left out: they record the
    preload (every agent re-priming its context), not a rate."""
    series = state.get("samples", {}).get(name, {}).get(key, [])
    if name == state.get("active"):
        cutoff = state.get("grace_until", 0)
        series = [s for s in series if s[0] >= cutoff]
    return series


def in_grace(state: dict, t: float | None = None) -> bool:
    return (now() if t is None else t) < state.get("grace_until", 0)


def burn_fit(series: list) -> tuple[float, float] | None:
    """Least-squares slope in %/hour over the recent sample window, plus the
    span in seconds the fit covers (short spans are provisional)."""
    if not series:
        return None
    latest = series[-1][0]
    pts = [(t, p) for t, p in series if t >= latest - BURN_WINDOW_S]
    if len(pts) < BURN_MIN_SAMPLES or pts[-1][0] - pts[0][0] < BURN_MIN_SPAN_S:
        return None
    n = len(pts)
    mt = sum(t for t, _ in pts) / n
    mp = sum(p for _, p in pts) / n
    denom = sum((t - mt) ** 2 for t, _ in pts)
    if denom == 0:
        return None
    return (sum((t - mt) * (p - mp) for t, p in pts) / denom) * 3600, pts[-1][0] - pts[0][0]


def eta_to_limit(pct: float | None, rate: float | None) -> float | None:
    if pct is None or rate is None or rate < BURN_MIN_RATE:
        return None
    return (100.0 - pct) / rate * 3600


# --- swap engine ----------------------------------------------------------------
def _mtime_ns(path: str) -> int | None:
    try:
        return os.stat(path).st_mtime_ns
    except OSError:
        return None


def swap_identity(cfg: Cfg, target: Account) -> str | None:
    """Point Claude Code's *display* identity at the account we swapped to.

    `/status` reads the email and organization from the `oauthAccount` object
    in the global config, not from the credentials file, so after a swap it
    keeps naming the previous account.  Auth is unaffected — that follows the
    token — but the same object also feeds the organization header used by
    cloud sessions and remote control, plus telemetry and org-scoped gating.

    Only that one key is ever copied.  The live config also holds every
    project's session history, so the file itself is never replaced with the
    store's copy, and a read that looks truncated or that another session
    rewrote underneath us is skipped rather than written.

    Returns a line for the event log, or None when there was nothing to do."""
    return patch_identity(cfg, target.name, stored_identity(cfg, target.name))


def patch_identity(cfg: Cfg, name: str, ident: dict | None) -> str | None:
    """swap_identity with the identity given: a client has no store and is
    sent the account's `oauthAccount` along with its credentials."""
    if not ident:
        return (f"identity left as-is: no stored identity for {name} — "
                f"re-run `ccroll add` for it")
    path = cfg.live_config_path
    for _ in range(2):
        before = _mtime_ns(path)
        live = read_json(path)
        if not isinstance(live, dict) or len(live) < MIN_CONFIG_KEYS:
            return f"identity left as-is: {path} is missing, unreadable or truncated"
        if live.get("oauthAccount") == ident:
            return None
        patched = dict(live)
        patched["oauthAccount"] = ident
        if not set(patched) >= set(live):     # never lose a top-level key
            return "identity left as-is: live config changed shape mid-patch"
        if _mtime_ns(path) != before:
            continue                          # a session wrote in between: re-read
        write_json_atomic(path, patched)
        return f"identity synced to {name}"
    return "identity left as-is: live config is being written by another session"


def stored_identity(cfg: Cfg, email: str) -> dict | None:
    """The account's own `oauthAccount`, as kept beside its credentials."""
    ident = (read_json(os.path.join(cfg.root, email, CONFIG_FILE)) or {}).get("oauthAccount")
    return ident if isinstance(ident, dict) and ident else None


def store_identity(cfg: Cfg, email: str, ident: dict | None) -> str | None:
    """Keep an account's `oauthAccount` next to its credentials.

    `--sync-identity` copies exactly this object into the live config on each
    swap, so an account registered without it can never have its displayed
    identity corrected.  A fresh login writes one into its profile; this
    carries it over.  Only that key is written — anything else the stored
    config holds is preserved.

    Returns a warning for the caller to print, or None on success."""
    if not isinstance(ident, dict) or not ident:
        return ("no identity in this login profile — `/status` will keep naming "
                "the previous account until it is re-added")
    blob = read_json(os.path.join(cfg.root, email, CONFIG_FILE))
    blob = dict(blob) if isinstance(blob, dict) else {}
    if blob.get("oauthAccount") == ident:
        return None
    blob["oauthAccount"] = ident
    write_json_atomic(os.path.join(cfg.root, email, CONFIG_FILE), blob)
    return None


# --- a re-login of an account a lane is on ---------------------------------------
# `ccroll add` for an account already in the store files a new login: a second
# line of tokens, beside the one a lane on that account is still running (a
# login does not end the one before it).  Everywhere else the newest tokens a
# lane reports for its account are the store's to keep; here they are the
# login before, and filing them would put the store back on a login about to
# lapse.  So the lane is marked — `relogin` in its own state: the account
# whose store login is newer than what the lane runs.  While it is, nothing
# the lane reports for that account is filed, and the master hands the lane
# the store's login (`Master.maybe_renew`); the mark goes once that landed,
# or once the lane is on another account.
#
# Three things hold, whatever arrives and in whatever order:
#   I1  a machine's live file is never written with tokens older than what it
#       holds of the same login — a refresh token rolled back is a login lost;
#   I2  a newer login in the store is never replaced by an older login's tokens;
#   I3  when it cannot be told which login a lane's tokens belong to, nothing
#       is filed from it and nothing is sent to it: the account stays held,
#       and the dashboard says what the owner must do.  Nothing is guessed.
# They rest on tags compared for equality and on facts recorded as they
# happen — who was on the account when a login was filed, which login a lane
# was sent, whether it said it wrote it — never on comparing expiry times:
#   relogin       (lane) the account whose store login is newer than its own
#   relogin_was   (lane) the newest tokens it is known to run of the login before
#   relogin_try   (this machine's lane) a hand-over's write begun, not yet
#                 recorded: the live tokens it set out to replace
#   relogin_lost  (lane) a hand-over went out and what became of it was never
#                 learnt — I3: nothing more is sent until a login is filed
#                 afresh, which no lane can be running
#   unissued      (account, a file beside its credentials) `ccroll add`
#                 filed this login, and it has left the store for nobody.
#                 Tokens a lane reports for that account cannot come from it
#                 then, so they are an older login's whoever reports them — a
#                 lane the master never knew to be on the account included.
RELOGIN_KEYS = ("relogin", "relogin_was", "relogin_try", "relogin_lost")


def login_tag(oauth: dict | None) -> str | None:
    """A login's tokens as state.json may keep them: a digest of the refresh
    token.  Two credentials with the same tag are the same login; a swap
    under way records the tag of what it sent."""
    token = (oauth or {}).get("refreshToken")
    return hashlib.sha256(token.encode()).hexdigest()[:16] if isinstance(token, str) and token else None


def live_tag(cfg: Cfg) -> str | None:
    """The tag of this machine's live login (a small read)."""
    return login_tag(oauth_of(read_json(cfg.live_path)))


def stored_tag(cfg: Cfg, name: str) -> str | None:
    """The tag of the login the store holds for `name` (a small read)."""
    return login_tag(oauth_of(read_json(os.path.join(cfg.root, name, CRED_FILE))))


def set_relogin(state: "dict | Lane", name: str, was: str | None) -> None:
    """Mark a lane as running a login of `name` older than the store's;
    `was`: the tokens it runs, as far as they are known."""
    state["relogin"], state["relogin_was"] = name, was
    state["relogin_try"] = state["relogin_lost"] = None


def clear_relogin(state: "dict | Lane") -> None:
    for key in RELOGIN_KEYS:
        state[key] = None


def file_unissued(cred_path: str, creds: dict, wait: bool = True) -> None:
    """File a login `ccroll add` captured, with the fact that it has left the
    store for nobody (UNISSUED_FILE: the tag it was filed under, and the tag
    it has now).  The fact first: a run ended between the two writes leaves
    a fact about tokens the store does not hold, which nothing believes.
    `wait` off: for a dashboard's own thread, which never waits for a lock."""
    tag = login_tag(oauth_of(creds))
    os.makedirs(os.path.dirname(cred_path), mode=0o700, exist_ok=True)
    with cred_lock(cred_path, blocking=wait) as held:
        if not held:
            raise CcrollError(f"{cred_path} is being written right now — try again in a moment")
        write_json_atomic(os.path.join(os.path.dirname(cred_path), UNISSUED_FILE),
                          {"login": tag, "was": tag, "now": tag})
        write_json_atomic(cred_path, creds)


def follow_unissued(cred_path: str, before: str | None, after: str | None) -> None:
    """A refresh made from the store is about to be filed: an unissued login
    is still unissued, under its new tokens.  Written ahead of them, naming
    both, so the fact holds whichever of the two the file is found with.
    Under the credentials' lock."""
    path = os.path.join(os.path.dirname(cred_path), UNISSUED_FILE)
    fact = read_json(path)
    if not isinstance(fact, dict):
        return
    if before and before in (fact.get("was"), fact.get("now")):
        write_json_atomic(path, {"login": fact.get("login"), "was": before, "now": after})
    else:
        with contextlib.suppress(OSError):
            os.unlink(path)               # a fact about other tokens than these


def issue_login(cfg: Cfg, name: str, tag: str | None = None) -> None:
    """The store's login of `name` is about to leave the store — written to
    a live file, or sent to a client — and is unissued no longer: struck
    before it goes, so that a run ended in between never takes for unsent a
    login some machine is on.  With `tag` (the login that leaves), only when
    that is the one the store holds.  Also for tokens filed from a live file
    or a client's report: those are a login in use."""
    if tag is None or tag == stored_tag(cfg, name):
        with contextlib.suppress(OSError):
            os.unlink(os.path.join(cfg.root, name, UNISSUED_FILE))


def unissued(cfg: Cfg, name: str) -> bool:
    """Is the store's login of `name` one `ccroll add` filed that has left
    the store for nobody?  The fact follows the login through the refreshes
    made from the store, by any ccroll (`follow_unissued`); when the store
    holds anything else — changed by another hand — nothing is known of it
    any more, and the fact is dropped rather than stretched."""
    path = os.path.join(cfg.root, name, UNISSUED_FILE)
    fact = read_json(path)
    if not isinstance(fact, dict):
        return False
    cur = stored_tag(cfg, name)
    if cur and cur in (fact.get("was"), fact.get("now")):
        return True
    with contextlib.suppress(OSError):
        os.unlink(path)
    return False


def behind_unissued(cfg: Cfg, name: str, tag: str | None) -> bool:
    """Are `tag` — tokens a lane runs for `name` — provably a login older
    than the store's?  They are when the store's has never left the store
    and is not them."""
    return bool(tag) and tag != stored_tag(cfg, name) and unissued(cfg, name)


def mark_if_behind(cfg: Cfg, state: dict, name: str) -> bool:
    """This machine's lane was just said to be on `name` (`ccroll adopt`):
    mark it when its live login is provably older than the store's."""
    tag = live_tag(cfg)
    if state.get("relogin") != name and behind_unissued(cfg, name, tag):
        set_relogin(state, name, tag)
        return True
    return False


def place_login(cfg: Cfg, name: str, creds: dict, profile: str | None, wait: bool = True) -> None:
    """A first login's files into the store: the profile `ccroll add` logged
    in becomes the account's dir, in one rename — or, where a dir was left
    without a login, the credentials are written into it."""
    dest = os.path.join(cfg.root, name)
    if not NAME_RE.match(name):
        raise CcrollError(f"account email {name!r} is not usable as a directory name")
    if os.path.isdir(dest):
        file_unissued(os.path.join(dest, CRED_FILE), creds, wait)
        return
    if not profile or not os.path.basename(profile).startswith(".login-") or not os.path.isdir(profile) \
            or os.path.realpath(os.path.dirname(profile)) != os.path.realpath(cfg.root):
        raise CcrollError(f"no login profile of this store to move in for {name}")
    # the captured login, not whatever the profile holds now (a /logout may
    # have emptied it)
    file_unissued(os.path.join(profile, CRED_FILE), creds, wait)
    os.rename(profile, dest)


def mark_relogin(state: dict, name: str, tag: str | None, prior: str | None = None,
                 live: str | None = None) -> list:
    """`ccroll add` just filed a login of `name` in the store (`tag`,
    `file_unissued`): it has been sent to nobody, so every lane on the
    account runs an older one, and is marked.  A lane live on the
    account does by definition — its newest known tokens are `prior`, what
    the store held until now — and so does a lane being swapped to it,
    unless the swap was sent this very login, and a lane live on it since
    before the store knew the account (`stray`), which now holds it if
    nobody else does — this machine's own only while its live file (`live`,
    by tag) is still that login.  A lane marked already keeps what is known
    of its tokens; a hand-over to it left in doubt is in doubt no longer, since
    whatever it took is older than this.  Takes the root state; returns the
    hosts marked, None for this machine's own lane."""
    lanes = [(None, state)] + sorted((state.get("lanes") or {}).items())
    held = any(lane.get("active") == name or (lane.get("pending") or {}).get("to") == name
               for _, lane in lanes)
    marked = []
    for host, lane in lanes:
        pend = lane.get("pending") or {}
        stray = lane.get("stray") or {}
        if pend.get("to") == name:
            behind, was = not tag or pend.get("login") != tag, pend.get("login")
        elif lane.get("active") == name:
            behind, was = True, prior
        elif stray.get("email") == name and not held and not lane.get("active") and not pend \
                and (host is not None or (live and live == stray.get("tag"))):
            lane.update(active=name, active_since=now(), bare=False, stray=None, login_note=None)
            behind, was, held = True, stray.get("tag"), True
        else:
            behind, was = False, None
        if behind:
            if lane.get("relogin") == name:
                lane["relogin_try"] = lane["relogin_lost"] = None
            else:
                set_relogin(lane, name, was)
            marked.append(host)
    return marked


def relogin_line(name: str, host: str, local: bool, online: "bool | None") -> str:
    """What `ccroll add` says about a lane marked by a re-login.  `online`
    is None when no master runs to hand the login over."""
    if local:
        return (f"{name} is the live login on this machine — " + (
            "the dashboard moves its sessions onto the new login when it next runs (`ccroll`)"
            if online is None else "its sessions are being moved onto the new login"))
    if online is None:
        return f"{name} is live on {host} — the master hands it the new login once both run"
    if online:
        return f"{name} is live on {host} — it is being handed the new login"
    return f"{name} is live on {host}, which is offline — it is handed the new login when it links"


def settle_relogin(state: "dict | Lane") -> None:
    """Drop the mark of a lane that is no longer on the account it names,
    nor being swapped to it: what it runs now is whatever it was sent."""
    name = state.get("relogin")
    if name and name not in (state.get("active"), (state.get("pending") or {}).get("to")):
        if state.get("relogin_lost"):
            add_event(state, f"left {name} with its new login's hand-over never confirmed — "
                             f"if its reads fail, run `ccroll add` for {name} again")
        clear_relogin(state)


def harvest_into(cfg: Cfg, name: str | None) -> None:
    """Copy the live credentials back into `name`'s store dir.  Refresh
    tokens rotate, so the store must always hold the newest one.  Given the
    name rather than the state: it runs on a worker, and the state is the
    UI thread's."""
    live = read_json(cfg.live_path)
    if not name or not oauth_of(live):
        return
    path = os.path.join(cfg.root, name, CRED_FILE)
    with cred_lock(path):
        # a store written after the live file last changed is a newer login
        # (`ccroll add` re-logging the live account in): the live copy is the
        # stale one then, and must not be written back over it
        with contextlib.suppress(OSError):
            if os.stat(path).st_mtime > os.stat(cfg.live_path).st_mtime:
                return
        if behind_unissued(cfg, name, login_tag(oauth_of(live))):
            return                        # a login nobody was sent: the live one is older
        issue_login(cfg, name)
        write_json_atomic(path, live)


def prepare_creds(cfg: Cfg, target: Account) -> dict:
    """The target's stored credentials, refreshed first when they are about
    to expire.  Only ever called for an account no lane is on: its refresh
    token is the store's to rotate (a dashboard has claimed it for the swap,
    so its scan leaves the refresh to this).  Under the account's lock, so a
    refresh another thread has under way is waited out and its result used."""
    with account_lock(target.cred_path):
        creds = target.read()
        oauth = oauth_of(creds)
        if not oauth:
            raise CcrollError(f"account {target.name!r} has no credentials")
        left = expires_in_s(oauth)
        if left is None or left < REFRESH_MARGIN_S:
            until = _refresh_hold.get(oauth.get("refreshToken"), 0.0)
            if now() < until:
                raise CcrollError(f"token refresh for {target.name} throttled · "
                                  f"server asked to wait {until - now():.0f}s")
            with urgent_requests(), refresh_in_flight():
                try:
                    creds["claudeAiOauth"] = oauth_refresh(oauth)
                except Throttled as e:
                    if e.retry_after:
                        _refresh_hold[oauth.get("refreshToken")] = now() + e.retry_after
                    raise
                if not write_refreshed(target.cred_path, oauth, creds):
                    return prepare_creds(cfg, target)    # a new login landed meanwhile: use it
        return creds


def commit_swap(cfg: Cfg, state: "dict | Lane", name: str, reason: str,
                snapshot: "Usage | None" = None, preemptive: bool = False) -> str:
    """Record that the lane's live credentials are now `name`'s, once they
    are: the bookkeeping every swap does wherever it was carried out, and the
    switch_done signal.  Returns the detail line ("left <prev>: <reason>")."""
    prev = state.get("active")
    if prev and prev != name:
        record_lane_burn(state, prev)
    state["active"] = name
    state["stray"] = None
    settle_relogin(state)
    state["last_swap"] = now()
    state["active_since"] = state["last_swap"]
    state["grace_until"] = state["last_swap"] + cfg.grace
    if not preemptive:
        state["touch_pending"] = False          # a natural swap starts a new cycle
    elif reason.startswith(TOUCH_REASON):
        state["touch_pending"] = True           # one touch per cycle
    reset_samples(state, name)
    state["swap_snapshot"] = ({"name": name, "t": state["last_swap"],
                               "session": snapshot.session_pct, "weekly": snapshot.weekly_pct,
                               "scoped": snapshot.scoped_pct}
                              if snapshot and not snapshot.error else None)
    signal_after_swap(state)
    detail = f"left {prev}: {reason}" if prev and prev != name else reason
    add_event(state, f"→ {name} ({detail})")
    with signal_guard(state, "switch_done"):
        signal_switch_done(cfg, state, name,
                           snapshot.session_reset if snapshot and not snapshot.error else None)
    return detail


def record_lane_burn(state: "dict | Lane", prev: str) -> None:
    """Keep the burn the lane measured on the account it is leaving: until
    the next account has a fit of its own (the grace, plus the samples a fit
    needs) this is the rate its readings are projected at.  It is the same
    lane — the same agents at the same fan-out — so its last measured rate
    is the best estimate there is, and a reading that goes unanswered from
    the first poll after the swap is then still projected rather than left
    frozen.  Only windows with a fit of their own are recorded; the rest
    keep the lane's earlier figure.  An account that was refusing requests
    (a window full in its newest sample) records nothing: its flat line
    measures the refusal, not the lane's demand.

    The figure kept is the plain least-squares fit, not the burst-catching
    rate `active_burn` acts on for the account itself: that one takes the
    last two poll steps when they are steeper, which at whole-percent reads
    is a quantisation step (1% a minute reads as 60%/h on an account doing
    50%/h), and carried across a swap it would project every blackout that
    much too fast."""
    series = state.get("samples", {}).get(prev, {})
    for key in ("session", "weekly"):
        s = series.get(key) or []
        if s and s[-1][1] >= FULL_PCT:
            return
    kept = dict(state.get("lane_burn") or {})
    measured = False
    for key in ("session", "weekly", "scoped"):
        fit = burn_fit(burn_series(state, prev, key))
        if fit is not None:
            kept[key] = round(fit[0], 3)
            measured = True
    if measured:
        kept.update(t=now(), account=prev)
        state["lane_burn"] = kept


def reassert_swap(cfg: Cfg, creds: dict, old: dict) -> bool:
    """Guard against the one narrow race: the running CLI finishing a token
    refresh of the OLD account and writing it back over our swap.  Returns
    True when the swap had to be written again.  Waits the re-check delay
    itself: for a one-shot command.  A dashboard records the deadline and
    calls `reassert_now` when it comes."""
    time.sleep(SWAP_VERIFY_DELAY_S)
    return reassert_now(cfg, creds, old)


def reassert_now(cfg: Cfg, creds: dict, old: dict) -> bool:
    new = oauth_of(creds) or {}
    seen = oauth_of(read_json(cfg.live_path)) or {}
    if seen.get("accessToken") != new.get("accessToken") and (
        seen.get("refreshToken") == old.get("refreshToken")
        or seen.get("accessToken") == old.get("accessToken")
    ):
        write_json_atomic(cfg.live_path, creds)
        return True
    return False


def do_swap(cfg: Cfg, state: "dict | Lane", target: Account, reason: str,
            snapshot: "Usage | None" = None, preemptive: bool = False) -> str:
    """Swap the live credentials to `target`, start to finish on this thread:
    for a one-shot command (a dashboard runs the same steps — `swap_live`,
    `commit_swap`, `reassert_now` — without waiting on any of them).
    Returns the human-readable detail ("left <prev>: <reason>") so callers
    can show the same text in notices.  `snapshot` is the target's usage as
    last read: the preload is measured against it at the end of the grace
    period.  `preemptive` marks a move made while the previous account still
    had headroom; a natural (exhaustion or manual) swap ends the current
    cycle and re-arms --touch."""
    prev = state.get("active")
    # live tokens of an account logged in afresh since are the login before:
    # never harvested over the new one
    creds, old, note = swap_live(cfg, None if state.get("relogin") == prev else prev, target)
    clear_relogin(state)                  # whatever it ran, it now runs the store's login
    detail = commit_swap(cfg, state, target.name, reason, snapshot, preemptive)
    if note:
        add_event(state, note)
    save_state(cfg, state)
    if reassert_swap(cfg, creds, old):
        add_event(state, "re-asserted swap over a concurrent write")
        if cfg.sync_identity:
            swap_identity(cfg, target)        # re-assert the identity too, quietly
        save_state(cfg, state)
    return detail


def client_swap_write(cfg: Cfg, to: str, creds: dict, ident: dict | None,
                      journal: dict | None = None) -> tuple[dict | None, str | None]:
    """A client carrying out the swap the master sent: the same live write
    as `swap_live`, on this machine.  Returns (the credentials that were
    live — the previous account's newest tokens, for the master's store —,
    the identity note).  The re-check follows SWAP_VERIFY_DELAY_S later
    (`client_swap_recheck`).

    `journal` (its path, the swap's id, the account being left when it is
    known): the swap is written down ahead of the live write — which login
    goes in, which tokens it replaces, and those tokens — so that a run
    ended between the write and its report leaves the next one able to say
    what happened (`Client.recover`), from the file and not from a guess."""
    if not oauth_of(creds):
        raise CcrollError(f"the master sent no usable credentials for {to}")
    old_creds = read_json(cfg.live_path)
    if journal:
        write_json_atomic(journal["path"], {
            "id": journal.get("id"), "to": to, "login": login_tag(oauth_of(creds)),
            "was": login_tag(oauth_of(old_creds)), "from": journal.get("from"),
            "from_credentials": old_creds})
    write_json_atomic(cfg.live_path, creds)
    # From here the swap has happened: this machine is on `to`, whatever
    # else fails, and the result must say so — a failure reported now would
    # have the master hand `to` to another machine while this one is on it.
    note = None
    try:
        note = patch_identity(cfg, to, ident) if cfg.sync_identity else None
    except OSError as e:
        note = f"swapped, but a follow-up step failed: {e.strerror or e}"
    return old_creds, note


def client_swap_step(cfg: Cfg, to: str, creds: dict, ident: dict | None, name_token: str | None,
                     journal: dict | None = None) -> tuple[dict | None, str | None, str | None]:
    """A client's swap for a worker: the write first, then — when the live
    login it replaced was not one the client knew — naming that login by
    its (still valid) token.  (credentials that were live, identity note,
    the name found.)"""
    old_creds, note = client_swap_write(cfg, to, creds, ident, journal)
    return old_creds, note, (fetch_email(name_token) if name_token else None)


def client_swap_recheck(cfg: Cfg, to: str, creds: dict, old_creds: dict | None,
                        ident: dict | None) -> tuple[str | None, bool]:
    """The re-check half, SWAP_VERIFY_DELAY_S after the write: (a note when
    a follow-up step failed, whether the swap had to be re-asserted)."""
    try:
        again = reassert_now(cfg, creds, oauth_of(old_creds) or {})
        if again and cfg.sync_identity:
            patch_identity(cfg, to, ident)
        return None, again
    except OSError as e:
        return f"swapped, but a follow-up step failed: {e.strerror or e}", False


def measure_preload(state: dict, usages: dict, cfg: Cfg) -> bool:
    """Once per swap, after the grace: how much of each window the swap itself
    cost — the jump since the swap minus the sustained burn over that time
    (raw deltas when no fit has appeared within PRELOAD_MEASURE_MAX_S of the
    grace ending).  Skipped if a window reset in between.  Returns True when
    a measurement was recorded."""
    snap = state.get("swap_snapshot")
    name = state.get("active")
    if not snap or snap.get("name") != name or in_grace(state):
        return False
    u = usages.get(name)
    if u is None or u.error:
        return False
    t = now()
    # an account without a session window would never grow a session fit;
    # wait on the window that paces it instead
    fit = burn_fit(burn_series(state, name, burn_key(u, cfg)))
    if fit is None and t < state.get("grace_until", 0) + PRELOAD_MEASURE_MAX_S:
        return False                      # give the post-grace fit a chance to settle
    elapsed_h = (t - snap["t"]) / 3600.0
    out = {"t": t, "name": name}
    for key, pct in (("session", u.session_pct), ("weekly", u.weekly_pct), ("scoped", u.scoped_pct)):
        before = snap.get(key)
        if pct is None or before is None:
            out[key] = None
            continue
        delta = pct - before
        if delta < -1:                    # the window reset since the swap
            state["swap_snapshot"] = None
            return False
        rate = active_burn(state, name, key) or 0.0
        out[key] = round(max(0.0, delta - rate * elapsed_h), 1)
    state["swap_snapshot"] = None
    state["preload"] = (state.get("preload", []) + [out])[-PRELOAD_KEEP:]
    label = (u.scoped_label or "scoped").lower()
    parts = [f"session +{out['session']:.0f}%"] if out.get("session") is not None else []
    if out.get("weekly") is not None:
        parts.append(f"weekly +{out['weekly']:.0f}%")
    if out.get("scoped") is not None:
        parts.append(f"{label} +{out['scoped']:.0f}%")
    add_event(state, f"preload on {name}: " + " · ".join(parts))
    return True


def preload_estimate(state: dict) -> dict | None:
    """Median of the recent preload measurements per window ({session,
    weekly, scoped, n}), or None until one exists."""
    rows = state.get("preload") or []
    if not rows:
        return None
    est = {"n": len(rows)}
    for key in ("session", "weekly", "scoped"):
        vals = sorted(r[key] for r in rows if r.get(key) is not None)
        est[key] = statistics.median(vals) if vals else None
    return est


def preload_cost(preload: dict | None, cfg: Cfg) -> float | None:
    """What a swap costs on the governing weekly window, in percent."""
    if not preload:
        return None
    return preload.get("weekly" if cfg.mode == "weekly" else "scoped")


# --- fleet forecast -------------------------------------------------------------
def fleet_forecast(state: dict, name: str, u: Usage, cfg: Cfg, n_accounts: int,
                   fits: dict | None = None, demand_note: str | None = None) -> dict | None:
    """Constant-load projection for the whole fleet: if the active account's
    current burn carried on around the clock, what share of the fleet's
    weekly capacity would it consume, handover overhead included.  This is
    the number that says whether the level of parallelism fits the number
    of accounts.  None when there is no burn fit at all.

    Deliberately uses the plain least-squares fit, not the spike-inclusive
    rate the rotation rules act on: this is a steady-state projection, and
    a rate that includes the last burst would overstate it.

    Per weekly window:  work = burn × 168 h;  handover = swaps/week × the
    measured preload on that window;  capacity = accounts × the window's
    rotation threshold;  load = (work + handover) / capacity.  Swaps/week
    follow from the cycle between swaps: (session threshold − session
    preload) / session burn, unless that outlasts the 5-hour window — then
    the session resets first and the cycle is set by the governing weekly
    window instead.

    `fits` ({key: (rate, span)}) replaces the account's own fits: a lane the
    fleet has run dry for is forecast at the burn it measured before it was
    held (`lane_demand`), and `demand_note` says so in the block."""
    if fits is None:
        fits = lane_fits(state, name)
    if not fits:
        return None
    provisional = any(span < BURN_SETTLED_SPAN_S for _, span in fits.values())
    govern = "weekly" if cfg.mode == "weekly" else "scoped"
    est = preload_estimate(state) or {}
    # swaps between accounts without a session window measure no session
    # preload; the governing window's is then what the handover costs
    measured = bool(est) and (est.get("session") is not None or est.get(govern) is not None)
    pre = {k: (est.get(k) or 0.0) for k in ("session", "weekly", "scoped")}

    def rate(key):
        r = fits.get(key)
        return None if r is None or r[0] < BURN_MIN_RATE else r[0]

    govern_thr = cfg.weekly_threshold if cfg.mode == "weekly" else cfg.scoped_threshold
    cycle_h, kind = None, "idle"
    sr = rate("session")
    if sr is not None:
        cycle_h, kind = max(cfg.threshold - pre["session"], 0.0) / sr, "session"
    if cycle_h is None or cycle_h > SESSION_WINDOW_H:
        gr = rate(govern)
        if gr is not None:
            cycle_h, kind = max(govern_thr - pre[govern], 0.0) / gr, govern
        else:
            cycle_h, kind = None, "idle"
    swaps_wk = (WEEK_H / cycle_h) if cycle_h else 0.0

    windows = []
    other = ("scoped", cfg.scoped_threshold) if govern == "weekly" else ("weekly", cfg.weekly_threshold)
    for key, thr in ((govern, govern_thr), other):
        r = rate(key)
        cap = n_accounts * thr
        if r is None:
            windows.append({"key": key, "rate": None, "capacity": cap})
            continue
        work = r * WEEK_H
        hand = swaps_wk * pre[key] if measured else 0.0
        load = (work + hand) / cap if cap else float("inf")
        windows.append({"key": key, "rate": r, "work": work, "handover": hand, "capacity": cap,
                        "load": load, "sustainable_h": 24.0 / load if load > 1 else 24.0,
                        "blocked": 1 - 1 / load if load > 1 else 0.0})
    g = windows[0]
    share = None
    if g.get("rate") is not None and measured and (g["work"] + g["handover"]) > 0:
        share = g["handover"] / (g["work"] + g["handover"])
    return {"windows": windows, "cycle_h": cycle_h, "cycle_kind": kind,
            "swaps_per_day": swaps_wk / 7, "handover_share": share,
            "preload_measured": measured, "provisional": provisional, "accounts": n_accounts,
            "demand_notes": [demand_note] if demand_note else []}


def lane_fits(state: dict, name: str, until: float | None = None) -> dict:
    """{key: (rate %/h, span s)}: the plain least-squares fit of each window
    of `name`, over the samples up to `until` when given."""
    fits = {}
    for key in ("session", "weekly", "scoped"):
        series = burn_series(state, name, key)
        if until is not None:
            series = [p for p in series if p[0] <= until]
        f = burn_fit(series)
        if f is not None:
            fits[key] = f
    return fits


def refusing_since(state: dict, name: str) -> float | None:
    """When `name` started refusing requests, from its own samples: the first
    sample of the trailing run in which some window reads full (FULL_PCT),
    earliest across the windows still full in their newest sample.  None
    while no window's newest sample is full."""
    since = None
    for key in ("session", "weekly", "scoped"):
        series = burn_series(state, name, key)
        if not series or series[-1][1] < FULL_PCT:
            continue
        i = len(series) - 1
        while i > 0 and series[i - 1][1] >= FULL_PCT:
            i -= 1
        since = series[i][0] if since is None else min(since, series[i][0])
    return since


def lane_starved(ls, view: dict, cfg: Cfg) -> dict | None:
    """The lane's record of the fleet having run dry for it, while that is
    still so: rotation found no account in its pool with headroom
    (`Master.on_target`, which writes `ls["starved"]` = {since, account}),
    the lane is still on that account (or, given none, still has none), and
    that account is still spent.  A record that no longer holds — the lane
    moved, or its account's window reset — is ignored however old it is."""
    rec = ls.get("starved")
    if not isinstance(rec, dict) or rec.get("account") != ls.get("active"):
        return None
    acct = rec.get("account")
    if acct is not None and not is_exhausted(view.get(acct), cfg):
        return None
    return rec


def lane_demand(state, name: str) -> tuple[dict, str | None]:
    """What a lane the fleet has run dry for would burn, and how that figure
    was got.  Its live fit is censored — an account refusing requests burns
    nothing, so the 45-minute fit decays toward zero while the demand has
    not gone anywhere.  Taken instead, in order: the fit over the samples up
    to the moment the account started refusing (`refusing_since`), the burn
    the lane measured on the account before (`record_lane_burn`), or, with
    neither, the censored fit itself, flagged as a lower bound."""
    since = refusing_since(state, name)
    if since is None:
        return lane_fits(state, name), None          # still serving: the fit is real burn
    fits = lane_fits(state, name, until=since)
    if fits:
        return fits, f"burn before {name} began refusing at {fmt_clock(since)[:5]}"
    kept = {k: lane_burn(state, k) for k in ("session", "weekly", "scoped")}
    kept = {k: (r, BURN_SETTLED_SPAN_S) for k, r in kept.items() if r is not None}
    if kept:
        return kept, "burn measured on its previous account"
    return lane_fits(state, name), "censored — its account refuses requests, so this is a lower bound"


def combine_forecasts(fcs: list) -> dict | None:
    """Several lanes' forecasts as one fleet's: each lane burns its own
    account, so the demands add — work and handover on every weekly window,
    and the swaps per day — against the same capacity.  The cycle shown is
    the shortest lane's, the one that swaps most often."""
    fcs = [f for f in fcs if f]
    if len(fcs) <= 1:
        return fcs[0] if fcs else None
    windows = []
    for w0 in fcs[0]["windows"]:
        key, cap = w0["key"], w0["capacity"]
        rated = [w for f in fcs for w in f["windows"] if w["key"] == key and w.get("rate") is not None]
        if not rated:
            windows.append({"key": key, "rate": None, "capacity": cap})
            continue
        work = sum(w["work"] for w in rated)
        hand = sum(w["handover"] for w in rated)
        load = (work + hand) / cap if cap else float("inf")
        windows.append({"key": key, "rate": sum(w["rate"] for w in rated), "work": work,
                        "handover": hand, "capacity": cap, "load": load,
                        "sustainable_h": 24.0 / load if load > 1 else 24.0,
                        "blocked": 1 - 1 / load if load > 1 else 0.0})
    measured = any(f["preload_measured"] for f in fcs)
    g = windows[0]
    share = None
    if g.get("rate") is not None and measured and (g["work"] + g["handover"]) > 0:
        share = g["handover"] / (g["work"] + g["handover"])
    cycles = [(f["cycle_h"], f["cycle_kind"]) for f in fcs if f["cycle_h"]]
    cycle_h, kind = min(cycles) if cycles else (None, "idle")
    return {"windows": windows, "cycle_h": cycle_h, "cycle_kind": kind,
            "swaps_per_day": sum(f["swaps_per_day"] for f in fcs), "handover_share": share,
            "preload_measured": measured, "provisional": any(f["provisional"] for f in fcs),
            "accounts": fcs[0]["accounts"], "lanes": len(fcs),
            "demand_notes": [n for f in fcs for n in f.get("demand_notes", [])]}


def fleet_runway(fc: dict, usages: dict, cfg: Cfg, t: float | None = None,
                 starved: "list | None" = None) -> dict | None:
    """How long the current burn can go on before the whole fleet is spent:
    the complement of the forecast's rate comparison.  The forecast says
    whether this level of parallelism fits the accounts in steady state;
    the runway says how many hours of it are left right now.

    The demand is the forecast's own work plus handover per hour on each
    weekly window (r_k), so the two lines always agree.  The windows are
    not separate stocks: an account is retired the moment ANY of its
    windows reaches its threshold, so headroom on one window is only usable
    alongside headroom on the other.  An account with headroom h_k on each
    window carries the burn for T = min_k(h_k / r_k) hours and supplies
    r_k·T on window k; the rest of its headroom is stranded (an account at
    98% weekly·all with an empty Fable window supplies no Fable at all).  A
    window with no burn imposes no constraint.  Supply is counted in those
    hours of burn: it starts as Σ T over every readable account at its
    effective utilisation (a rolled-over or unopened window counts in full)
    and grows at each known reset, in time order, by what that window's
    refresh adds to the account's T — the whole fresh account once its last
    binding window has reset, nothing while another window still binds it.
    If the demand has not drained the supply by the time a reset arrives
    the count goes on; the first reset the demand beats is where the fleet
    runs dry.  Beyond the last known reset nothing more is known, so a
    runway that outlasts it is reported as "beyond" that horizon rather
    than as a number.  It is "sustained" only when it does AND the
    steady-state load is at or under 100% on every window — the larger of
    the two loads is the joint figure, since a fresh account yields
    min_k(threshold_k / r_k) hours a week.

    `binds` is the window whose limit costs the runway most: the one whose
    removal would lengthen it furthest.  `now`/`refreshed` are given in
    percent of that window (r_k times the hours); `windows` has both.

    `starved` lists the lanes the fleet has already run dry for
    (`lane_starved`, with their host): rotation found no account in their
    pool with headroom.  Then there is no runway left to report, whatever
    headroom other lanes' accounts still hold — `dry` names them, and the
    runway is never `sustained` or `beyond`.

    Session windows are deliberately left out.  They bind the rate of a
    single account, not the fleet's total: readable accounts times one
    session every five hours is far more than any plausible burn draws, so
    only the weekly windows can run the fleet dry."""
    t = now() if t is None else t
    accts = [u for n, u in usages.items() if n != LIVE_PSEUDO and has_reading(u)]
    if not accts:
        return None
    thr = {"weekly": cfg.weekly_threshold, "scoped": cfg.scoped_threshold}
    rates, loads = {}, {}
    for w in fc["windows"]:
        if w.get("rate") is None:
            continue
        rates[w["key"]] = (w["work"] + w["handover"]) / WEEK_H        # %/h on this window
        loads[w["key"]] = w["load"]
    if not rates:
        return None

    def window(u, key):
        return (u.weekly_pct, u.weekly_reset) if key == "weekly" else (u.scoped_pct, u.scoped_reset)

    def run(keys) -> dict:
        """The runway in hours with only `keys` constraining."""
        keys = [k for k in keys if rates[k] > 0]
        if not keys:
            return {"now_h": float("inf"), "hours": float("inf"), "exhausted": False, "horizon_h": 0.0}
        heads, supply, events = [], 0.0, []
        for i, u in enumerate(accts):
            head = {}
            for k in keys:
                pct, reset = window(u, k)
                head[k] = max(0.0, thr[k] - effective_pct(pct, reset, t))
                if reset and reset > t:
                    events.append(((reset - t) / 3600.0, i, k))
            heads.append(head)
            supply += min(head[k] / rates[k] for k in keys)
        now_h = supply
        events.sort()
        exhausted = False
        for r_h, i, k in events:
            if r_h >= supply:              # the burn has drained the stock before this reset
                exhausted = True
                break
            before = min(heads[i][j] / rates[j] for j in keys)
            heads[i][k] = thr[k]
            supply += min(heads[i][j] / rates[j] for j in keys) - before
        return {"now_h": now_h, "hours": supply, "exhausted": exhausted,
                "horizon_h": events[-1][0] if events else 0.0}

    keys = sorted(rates, key=lambda k: k != ("weekly" if cfg.mode == "weekly" else "scoped"))
    res = run(keys)
    binds = keys[0]
    if len(keys) > 1:
        gain = {k: run([j for j in keys if j != k])["hours"] for k in keys}
        binds = max(keys, key=lambda k: gain[k])    # the governing window wins a tie
    hours = res["hours"]
    out = {"hours": hours, "now_h": res["now_h"], "refreshed_h": hours - res["now_h"],
           "horizon_h": res["horizon_h"], "beyond": False, "sustained": False,
           "binds": binds, "load": max(loads.values()), "dry": list(starved or []),
           "windows": {k: {"now": rates[k] * res["now_h"],
                           "refreshed": rates[k] * (hours - res["now_h"]),
                           "demand": rates[k], "load": loads[k]} for k in rates}}
    out["now"] = out["windows"][binds]["now"] if hours != float("inf") else float("inf")
    out["refreshed"] = out["windows"][binds]["refreshed"] if hours != float("inf") else 0.0
    if out["dry"]:
        out["hours"] = 0.0
    elif hours == float("inf"):
        out["sustained"] = True                     # no window has a burn to drain it
    elif not res["exhausted"] and res["horizon_h"] and hours > res["horizon_h"]:
        out["beyond"] = True
        out["sustained"] = out["load"] <= 1.0
    return out


# --- account-switch signals -----------------------------------------------------
# A tiny protocol other Claude Code sessions on this machine tail so they can
# hold off spawning expensive work moments before a swap, and relaunch cheaply
# after one.  ccroll is the only writer; sessions only read.  Two files under
# the live config dir: an append-only `events.jsonl` (never rewritten, never
# truncated) and a `state.json` snapshot replaced atomically.  Three events
# only — no heartbeats, no countdowns: every line costs each reader a turn.
def _utc(t: float | None) -> str | None:
    """The protocol's time format: ISO-8601 UTC, second resolution, literal Z."""
    if t is None:
        return None
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def signal_paths(cfg: Cfg) -> tuple[str, str]:
    return (os.path.join(cfg.signal_dir, SIGNAL_EVENTS_FILE),
            os.path.join(cfg.signal_dir, SIGNAL_STATE_FILE))


def _max_seq_in_events(path: str) -> int:
    """Highest seq already in the log.  seq only ever increases, so the tail
    carries the maximum; the partial line the seek lands in is dropped."""
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as fh:
            if size > SIGNAL_TAIL_BYTES:
                fh.seek(-SIGNAL_TAIL_BYTES, os.SEEK_END)
                fh.readline()
            blob = fh.read()
    except OSError:
        return 0
    best = 0
    for line in blob.splitlines():
        try:
            seq = json.loads(line).get("seq")
        except (json.JSONDecodeError, UnicodeDecodeError, AttributeError):
            continue                      # a malformed line must not stop us
        if isinstance(seq, int) and seq > best:
            best = seq
    return best


def signal_init(cfg: Cfg, state: dict) -> None:
    """Fix the counter at or above every seq anyone has already seen, so a lost
    ccroll state can never rewind the feed for a session that is still tailing."""
    if not cfg.signal:
        return
    events_path, state_path = signal_paths(cfg)
    seen = [int(state.get("signal_seq") or 0), _max_seq_in_events(events_path)]
    snap = read_json(state_path) or {}
    if isinstance(snap.get("seq"), int):
        seen.append(snap["seq"])
    state["signal_seq"] = max(seen)


def signal_label(state: dict, name: str) -> str:
    """A stable opaque label per account (`acct-07`).  The feed is readable by
    every session on the machine, so it never carries an email.  Labels are
    persisted, so they do not shift when accounts are added or removed."""
    labels = state.setdefault("signal_labels", {})
    if name not in labels:
        used = set(labels.values())
        n = 1
        while f"acct-{n:02d}" in used:
            n += 1
        labels[name] = f"acct-{n:02d}"
    return labels[name]


def _signal_check_opaque(fields: dict) -> None:
    """Last line of defence: nothing address-shaped reaches the feed."""
    for key, value in fields.items():
        if isinstance(value, str) and "@" in value:
            raise CcrollError(f"refusing to write {key}={value!r} to the signal feed")


def signal_write(cfg: Cfg, state: dict, event: str, fields: dict,
                 snapshot: dict | None = None) -> None:
    """Append one protocol event, then replace the snapshot atomically."""
    if not cfg.signal:
        return
    _signal_check_opaque(fields)
    if isinstance(state, Lane) and state.sink:
        # a client's lane: its own machine writes the line, with its own seq
        _signal_mirror(state, snapshot or {})
        state.sink({"op": "write", "event": event, "fields": fields, "snapshot": snapshot})
        return
    if "signal_seq" not in state:
        signal_init(cfg, state)
    os.makedirs(cfg.signal_dir, mode=0o700, exist_ok=True)
    seq = int(state.get("signal_seq") or 0) + 1
    state["signal_seq"] = seq
    line = {"seq": seq, "ts": _utc(now()), "event": event}
    line.update(fields)
    events_path, _ = signal_paths(cfg)
    signal_io(event, _append_line, events_path, json.dumps(line, separators=(",", ":")) + "\n")
    _signal_snapshot(cfg, state, snapshot or {}, seq=seq)


def _append_line(path: str, text: str) -> None:
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(text)
        fh.flush()
        os.fsync(fh.fileno())            # a reader must never miss a written line


class SignalWriter:
    """The feed's file writes, off the UI thread: an fsync can take seconds
    on a busy disk, and a dashboard must never stall its keys on one.  One
    thread, one queue, so lines and snapshots land in exactly the order they
    were made — the seq and the content are fixed when they are queued, on
    the UI thread.  A failure is handed back (`errors`) to be logged the way
    signal_guard logs one; `close` drains the queue before the dashboard
    exits, since a reader must never miss a line that was written."""

    def __init__(self):
        self.q: queue.SimpleQueue = queue.SimpleQueue()
        self.errors: queue.SimpleQueue = queue.SimpleQueue()
        self.thread = threading.Thread(target=self._run, daemon=True, name="ccroll signal feed")
        self.thread.start()

    def _run(self) -> None:
        while True:
            item = self.q.get()
            if item is None:
                return
            what, fn, args = item
            try:
                fn(*args)
            except Exception as e:        # noqa: BLE001 — as signal_guard: logged, never fatal
                self.errors.put((what, e))

    def close(self) -> None:
        self.q.put(None)
        self.thread.join()


SIGNAL_WRITER: "SignalWriter | None" = None


def signal_io(what: str, fn, *args) -> None:
    """Run a feed write now, or queue it for the writer thread when one is
    running (a dashboard)."""
    if SIGNAL_WRITER is not None:
        SIGNAL_WRITER.q.put((what, fn, args))
    else:
        fn(*args)


def _signal_mirror(state, updates: dict) -> dict:
    snap = state.setdefault("signal_snapshot",
                            {"account": None, "next_switch_eta_utc": None,
                             "window_resets_utc": None})
    snap.update(updates)
    _signal_check_opaque(snap)
    return snap


def _signal_snapshot(cfg: Cfg, state: dict, updates: dict, seq: int | None = None) -> None:
    """Rewrite `state.json` — the latest view, atomically replaced."""
    if isinstance(state, Lane) and state.sink:
        _signal_mirror(state, updates)
        state.sink({"op": "snapshot", "updates": updates})
        return
    snap = _signal_mirror(state, updates)
    blob = {"seq": seq if seq is not None else int(state.get("signal_seq") or 0),
            "account": snap.get("account"),
            "next_switch_eta_utc": snap.get("next_switch_eta_utc"),
            "window_resets_utc": snap.get("window_resets_utc")}
    _, state_path = signal_paths(cfg)
    signal_io("snapshot", _write_snapshot, cfg.signal_dir, state_path, blob)


def _write_snapshot(signal_dir: str, path: str, blob: dict) -> None:
    os.makedirs(signal_dir, mode=0o700, exist_ok=True)
    write_json_atomic(path, blob)


@contextlib.contextmanager
def signal_guard(state: dict, what: str):
    """A signal must never break or delay a swap: a full disk or a read-only
    home is logged and swallowed."""
    try:
        yield
    except Exception as e:                # noqa: BLE001 — deliberately broad
        with contextlib.suppress(Exception):
            add_event(state, f"signal {what} failed: {e}")


def signal_switch_done(cfg: Cfg, state: dict, name: str, session_reset: float | None) -> None:
    """Sent once, immediately after the new account is live.  The reset is the
    new account's 5-hour session window; null when it has not opened yet.
    An account with no session window at all sends null too, and keeps it:
    sessions already read null as "no session reset to wait for", which is
    exactly so, and a weekly reset in that field would read as a session's."""
    label = signal_label(state, name)
    resets = _utc(session_reset) if session_reset and session_reset > now() else None
    signal_write(cfg, state, "switch_done", {"account": label, "window_resets_utc": resets},
                 snapshot={"account": label, "window_resets_utc": resets,
                           "next_switch_eta_utc": None})


def signal_switch_expected(cfg: Cfg, state: dict, eta_abs: float, usage_pct: int) -> None:
    """Sent once about three minutes ahead; re-sent only if the ETA moves."""
    eta = _utc(eta_abs)
    signal_write(cfg, state, "switch_expected", {"eta_utc": eta, "usage_pct": usage_pct},
                 snapshot={"next_switch_eta_utc": eta})


def signal_usage_threshold(cfg: Cfg, state: dict, usage_pct: int) -> None:
    signal_write(cfg, state, "usage_threshold", {"usage_pct": usage_pct})


def signal_after_swap(state: dict) -> None:
    """A swap resets what has been announced: the next approach signals afresh."""
    state["signal_expect_eta"] = None
    state["signal_crossed"] = []


def rotation_utilisation(u: "Usage | None", cfg: Cfg) -> float | None:
    """The highest effective utilisation across the windows that can trigger
    rotation — the one figure the protocol's `usage_pct` carries."""
    if u is None or u.error:
        return None
    pcts = [(u.session_pct, u.session_reset), (u.weekly_pct, u.weekly_reset),
            (u.scoped_pct, u.scoped_reset)]
    live = [effective_pct(p, r) for p, r in pcts if p is not None]
    return max(live) if live else None


def rounded_up(u: Usage) -> Usage:
    """`u` with every window at the top of its whole-percent step: the most
    it can be.  The endpoint reports integers, so a 97 may be 97.99."""
    out = copy.copy(u)
    for key in ("session", "weekly", "scoped"):
        pct = getattr(u, f"{key}_pct")
        if pct is not None:
            setattr(out, f"{key}_pct", min(100.0, pct + USAGE_PCT_STEP))
    return out


def maybe_signal_expected(cfg: Cfg, state: dict, name: str, u: "Usage | None",
                          rotating: bool, scheduled: float | None = None,
                          holding: bool = False) -> None:
    """Announce the coming switch once its predicted moment is about three
    minutes out.  Called every tick with the usage rotation acts on (the
    projected reading, or the conservative one when blind), so whatever
    makes a swap fire — a fresh reading, a projection crossing, a blackout
    margin — has announced it first.  The burn prediction needs an
    estimate, so that part stays quiet through the post-swap grace — and
    through a peak-hour hold, where the account is meant to be spent and no
    burn-driven swap will follow; `scheduled` is a moment ccroll already
    knows it will swap at (the hold starting, re-parking, or ending), which
    needs no estimate.  Whichever comes first is announced.  Stays quiet
    while rotation is paused.

    A reading is a whole percent, so the swap can come as early as the
    reading taken at the top of its step predicts (`rounded_up`): that
    soonest moment decides *whether* to announce, and the ETA sent is the
    reading's own prediction — the latest the swap can come at this burn,
    and the moment the projection fires it if no fresher reading does.  A
    swap at 97 → 98 one poll apart was otherwise announced in the same
    second it happened.  A blind reading already carries that step.  Once
    announced, a new line goes out only when the ETA moves outside what the
    reading allows — earlier than its soonest or later than its own
    prediction — by more than SIGNAL_ETA_DRIFT_S: the same prediction
    re-made every tick is the same announcement, and a switch announced,
    due and still due (every account spent, say) is not news either.  An
    announcement that has passed with nothing due any more is forgotten, so
    the next approach is announced afresh."""
    if not cfg.signal or not rotating or not name or name == LIVE_PSEUDO:
        return
    t = now()
    cands = []                            # (soonest, eta to announce, usage_pct)
    if u is not None and not u.error and not in_grace(state) and not holding:
        own = predicted_switch_eta(state, name, u, cfg)
        soon = own if u.projected_conservative else \
            predicted_switch_eta(state, name, rounded_up(u), cfg)
        if soon is not None and soon[0] <= SIGNAL_EXPECT_LEAD_S:
            eta, pct = own if own is not None else soon
            cands.append((t + soon[0], t + eta, pct))
    if scheduled is not None and scheduled - t <= SIGNAL_EXPECT_LEAD_S:
        cands.append((scheduled, scheduled, rotation_utilisation(u, cfg) or 0.0))
    last = state.get("signal_expect_eta")
    if not cands:
        if last is not None and last < t - SIGNAL_ETA_DRIFT_S:
            state["signal_expect_eta"] = None     # it passed and nothing is due: the next approach is new
        return
    soonest, eta_abs, pct = min(cands, key=lambda c: c[1])
    if last is not None and \
            min(max(soonest, t), eta_abs) - SIGNAL_ETA_DRIFT_S <= last <= eta_abs + SIGNAL_ETA_DRIFT_S:
        return                            # same prediction, already announced
    if last is not None and last <= t and eta_abs <= t + SIGNAL_ETA_DRIFT_S:
        return                            # announced, due, and still due: e.g. no account to go to
    state["signal_expect_eta"] = eta_abs
    with signal_guard(state, "switch_expected"):
        signal_switch_expected(cfg, state, eta_abs, int(round(pct)))


def signal_rotation_start(cfg: Cfg, state: dict, name: str, u: "Usage | None",
                          rotating: bool) -> None:
    """A rotation is starting now: make sure a switch_expected is out for
    it.  Usually one already is (`maybe_signal_expected`); this covers the
    swaps no prediction could see coming — a static threshold inside the
    grace, a second host on the account, a status the endpoint reports — so
    no automatic swap is unannounced.  Quiet while any announcement stands
    (`maybe_signal_expected` forgets one only once nothing is due)."""
    if not cfg.signal or not rotating or not name or name == LIVE_PSEUDO:
        return
    t = now()
    if state.get("signal_expect_eta") is not None:
        return
    state["signal_expect_eta"] = t
    with signal_guard(state, "switch_expected"):
        signal_switch_expected(cfg, state, t, int(round(rotation_utilisation(u, cfg) or 0.0)))


def maybe_signal_threshold(cfg: Cfg, state: dict, name: str, u: "Usage | None") -> None:
    """Announce crossing 75% and 90%, once each per account.  The protocol's
    event carries only a utilisation, so the figure is the highest across the
    windows that can trigger rotation; emitting one line per window would be
    indistinguishable noise."""
    if not cfg.signal or not name or name == LIVE_PSEUDO:
        return
    pct = rotation_utilisation(u, cfg)
    if pct is None:
        return
    # utilisation falling below a mark means a window reset: let it fire again
    crossed = {m for m in (state.get("signal_crossed") or []) if m <= pct}
    for mark in SIGNAL_MARKS:
        if pct >= mark and mark not in crossed:
            crossed.add(mark)
            with signal_guard(state, "usage_threshold"):
                signal_usage_threshold(cfg, state, int(round(pct)))
    state["signal_crossed"] = sorted(crossed)


def maybe_signal_reset(cfg: Cfg, state: dict, name: str, u: "Usage | None") -> None:
    """A freshly swapped-to account may not have opened its session window
    yet; fill the reset into the snapshot once a poll learns it."""
    if not cfg.signal or u is None or u.error or not name or name == LIVE_PSEUDO:
        return
    snap = state.get("signal_snapshot") or {}
    if snap.get("window_resets_utc") is not None or snap.get("account") is None:
        return
    if not u.session_reset or u.session_reset <= now():
        return
    with signal_guard(state, "snapshot"):
        _signal_snapshot(cfg, state, {"window_resets_utc": _utc(u.session_reset)})


def check_auto_continue(cfg: Cfg) -> str | None:
    """The protocol leans on the CLI waiting out a usage limit rather than
    prompting.  Report the setting; never edit it — it is the user's file."""
    blob = read_json(cfg.settings_path)
    if blob is None:
        return (f"{cfg.settings_path} is missing or unreadable — add "
                '"autoContinueAtUsageLimit": true to it')
    if blob.get("autoContinueAtUsageLimit") is not True:
        return (f'"autoContinueAtUsageLimit" is not true in {cfg.settings_path} — '
                "set it so the CLI waits out a usage limit instead of asking")
    return None


# --- rotation policy ------------------------------------------------------------
def window_rolled(reset: float | None, t: float | None = None) -> bool:
    """Has this window's reset already passed?  Then whatever percentage the
    endpoint still reports belongs to a window that no longer exists.

    This is the single predicate behind both the decisions and the display,
    so the two can never disagree about which windows have rolled."""
    return bool(reset) and reset <= (now() if t is None else t)


def effective_pct(pct: float | None, reset: float | None,
                  t: float | None = None) -> float:
    """The utilisation to act on, which is 0 once the window has rolled over.

    A percentage whose reset time has already passed is stale data: the
    window has reset and the endpoint simply has not caught up (an account
    reported at 100% with an expired reset reads 0% a minute later).  Every
    rule that compares a utilisation against a threshold must go through
    here, or a rolled-over account is judged on a number that no longer
    exists — which is exactly how ops@ was dropped from the candidate pool
    85 seconds after its session window reset, while it was the single most
    perishable account in the fleet.

    The dashboard goes through it too, and marks the result as inferred, so
    what is displayed is what rotation acts on.  The 0 is a deduction rather
    than a reading, but never an unchecked one: `verified_target` re-reads
    whichever account it picks before any swap commits."""
    if pct is None:
        return 0.0
    return 0.0 if window_rolled(reset, t) else pct


def window_spent(pct: float | None, reset: float | None, threshold: float,
                 t: float | None = None) -> bool:
    """Is this window over its threshold *and* still in force?"""
    return effective_pct(pct, reset, t) >= threshold


def pct_text(u: Usage, key: str, pct: float | None) -> str:
    """A window's utilisation as the rotation reason states it.  When the
    figure is a projection, say so and show what it was projected from:
    `≈96% (91% read 6m ago + 80%/h)`, or, blind,
    `≈98% conservative (93% read 7m ago + 1% rounding + 35%/h peak)`."""
    if pct is None:
        return "—"
    raw = (u.projected_from or {}).get(key)
    rate = (u.projected_rate or {}).get(key)
    if u.projected_conservative and raw is not None and round(pct) != round(raw):
        # blind: say so, and show both margins it added
        burn = f" + {rate:.0f}%/h peak" if rate is not None else ""
        return (f"≈{pct:.0f}% conservative ({raw:.0f}% read "
                f"{_fmt_eta_short(u.projected_age or 0)} ago + {USAGE_PCT_STEP:.0f}% rounding{burn})")
    if raw is None or rate is None or round(pct) == round(raw):
        return f"{pct:.0f}%"
    return (f"≈{pct:.0f}% ({raw:.0f}% read {_fmt_eta_short(u.projected_age or 0)} ago"
            f" + {rate:.0f}%/h)")


def is_exhausted(u: Usage | None, cfg: Cfg, t: float | None = None) -> str | None:
    """Return the reason the account counts as spent, or None.

    A failed read yields None — missing data never rotates.  The watch loop
    handles the one case where that is not enough (the *active* account
    going unreadable) by falling back to its last good snapshot, however
    old, projected forward by its age (`projected_usage`).

    `t` is the moment to judge at (default now): a window whose reset has
    passed by then no longer counts, so the same reading can be asked what
    it will look like once the fleet has recovered.

    Every window the endpoint reports can spend the account: the session,
    the all-models weekly and the per-model (scoped) weekly.  `--by` only
    says which weekly window picks the *next* account; it never exempts a
    window from rotation.  A full scoped window refuses every request for
    that model, and a session working on it hangs on the refusal exactly as
    it does on a full session — it does not fall back to another model, and
    does not recover without a hand."""
    if u is None or u.error:
        return None  # never rotate on missing data
    if (u.status or "").lower() in ("rejected", "exceeded", "blocked"):
        return f"status {u.status}"
    if window_spent(u.session_pct, u.session_reset, cfg.threshold, t):
        return "session " + pct_text(u, "session", u.session_pct)
    # both weekly windows spend the account; the governing one is named first
    weekly = (("weekly", u.weekly_pct, u.weekly_reset, cfg.weekly_threshold),
              ((u.scoped_label or "scoped").lower() + " weekly", u.scoped_pct, u.scoped_reset,
               cfg.scoped_threshold))
    for label, pct, reset, thr in (weekly if cfg.mode == "weekly" else weekly[::-1]):
        if window_spent(pct, reset, thr, t):
            key = "weekly" if label == "weekly" else "scoped"
            return f"{label} " + pct_text(u, key, pct)
    return None


def blocked_until(u: Usage | None, cfg: Cfg, t: float | None = None) -> float | None:
    """The moment an account that is *refusing requests now* stops doing so,
    or None if it is not refusing.  A window over ccroll's rotation
    threshold is spent for rotation's purposes but still serves requests;
    what holds a session is a window the endpoint reports full (FULL_PCT),
    and it holds until the latest such window resets.  The scoped window
    counts like the other two: it blocks that model's requests, which is
    what the sessions are making.  Judged at `t`, so
    the same reading can be asked whether the account will still be
    refusing a lead time from now."""
    if u is None or u.error:
        return None
    t = now() if t is None else t
    resets = []
    for pct, reset in ((u.session_pct, u.session_reset), (u.weekly_pct, u.weekly_reset),
                       (u.scoped_pct, u.scoped_reset)):
        if window_spent(pct, reset, FULL_PCT, t) and reset and reset > t:
            resets.append(reset)
    return max(resets) if resets else None


def parking_target(usages: dict, cfg: Cfg, exclude: str | None,
                   t: float | None = None) -> str | None:
    """The account to park on for a peak-hour hold: any that is refusing
    requests now.  Among several, the one that stays refused longest, so the
    hold needs the fewest re-parks; the name breaks ties so the same fleet
    always resolves the same way."""
    t = now() if t is None else t
    pool = [(blocked_until(u, cfg, t), n) for n, u in usages.items()
            if n != exclude and n != LIVE_PSEUDO and u and not u.error]
    pool = [(-until, n) for until, n in pool if until is not None]
    return min(pool)[1] if pool else None


def verified_parking(cfg: Cfg, usages: dict, active: str | None) -> str | None:
    """parking_target, confirmed by a fresh read: fleet data can be a scan
    old, and an account that has since reset would not hold anyone."""
    skip: set[str] = set()
    for _ in range(MAX_TARGET_TRIES):
        pool = {n: u for n, u in usages.items() if n not in skip}
        target = parking_target(pool, cfg, exclude=active)
        if not target:
            return None
        fresh = usage_for(get_account(cfg, target).cred_path, account=target)
        if not fresh.error:
            usages[target] = fresh
            seen = with_overrides(cfg, {target: fresh})[target]   # judged as the pool was
            if blocked_until(seen, cfg, now() + cfg.lead) is not None:
                return target
        skip.add(target)


def rotation_usage(last_good: dict, name: str, u: Usage | None) -> tuple[Usage | None, float | None]:
    """The usage to base the ACTIVE account's rotation decision on.

    A usage read that fails is exactly what a throttled or rate-limited
    account does, and refusing to act on it strands the live session on a
    dead account.  A window's percentage only ever rises until it resets, so
    a recent error-free snapshot is a *lower bound* on where the account is
    now — sound for "this account is spent", never for "it still has room".
    The caller projects it forward by its age (`projected_usage`) before
    judging it; `is_exhausted` ignores any window whose reset has since
    passed.  Returns (usage, age of the snapshot in seconds), age None when
    the current read is good.

    The snapshot stands in for as long as the blackout lasts: there is no
    age past which it stops counting.  Its floor property does not decay —
    a window still in force can only be at or above what was read, and one
    whose reset has passed is dropped per window by the same predicate the
    rules use (`window_rolled`), not by the snapshot's age.  An earlier
    version gave up after a fixed 15 minutes and returned nothing, which
    `is_exhausted` rightly never rotates on: zetor@ was read at 82% weekly,
    its reads failed for an hour while it burned at ~24%/h, and ccroll sat
    on it through 100% with requests hanging.  Dropping the floor could only
    ever make rotation *later* than the data allows; keeping it, projected
    at the measured burn, fires when a real reading would have."""
    if u is not None and not u.error:
        return u, None
    snap = last_good.get(name)
    if snap is None:
        return None, None
    return snap, now() - snap.fetched_at


def reading_blind(u: Usage | None, age: float | None, interval: float,
                  t: float | None = None, polling: bool = False) -> bool:
    """Is rotation judging the active account blind?  When the last read
    attempt failed — refused, held by a Retry-After (a held read is a failed
    one: nothing can land until the hold ends), or erred — `age` is set and
    the answer is yes.  Otherwise only when the reading is older than the
    interval *and* no poll for it is in flight (`polling`): a restart's kept
    reading before its first poll goes out, a poll that never went out.

    The age alone cannot say it.  A reading is stamped when its request is
    made, before the pacer slot and the round trip, and the next poll goes
    out an interval after the last one did; so a healthy lane's reading is
    routinely older than the interval while the next poll waits for its
    slot or its answer.  That poll ends in a good read or an error, within
    HTTP_TIMEOUT_S, and the error is what makes the lane blind."""
    if u is None:
        return False
    if age is not None:
        return True
    return not polling and (now() if t is None else t) - u.fetched_at > interval


def rotation_view(state: dict, name: str, u: Usage, blind: bool,
                  t: float | None = None) -> Usage:
    """The active account's reading as rotation acts on it: projected at
    the measured burn while reads land (`projected_usage`), conservatively
    once blind (`conservative=True`) — the reading taken at the top of its
    whole-percent step and advanced at the peak burn of this stint, so the
    margin grows with every second nobody can see the account."""
    return projected_usage(state, name, u, t, conservative=blind)


def judge_rotation(state: dict, name: str, live: "Usage | None", last_good: dict,
                   cfg: Cfg, t: float | None = None,
                   polling: bool = False) -> tuple["Usage | None", str | None]:
    """(the usage rotation acts on, the reason to rotate now or None) for a
    lane's active account — every rule but the peak-hour hold and a second
    host on the account, which the dashboard checks itself.  A failed read
    falls back to the last good snapshot (`rotation_usage`) and is judged
    blind (`reading_blind`), and the reason names the read error.
    `polling`: a poll of the account is in flight, so an old reading is
    about to be replaced rather than stale."""
    u_act, age = rotation_usage(last_good, name, live)
    if u_act is None:
        return None, None
    u_act = rotation_view(state, name, u_act,
                          reading_blind(u_act, age, cfg.interval, t, polling), t)
    reason = is_exhausted(u_act, cfg, t)
    if reason is None:
        reason = about_to_exhaust(state, name, u_act, cfg)
    if reason and age is not None:
        reason += f" · usage read: {live.error if live else 'unavailable'}"
    return u_act, reason


def settled_fit_rates(series: list) -> list:
    """Every burn the 45-minute fit has shown over `series`, one per sample
    (the fit as it stood when that sample landed), keeping only settled ones
    — a span of at least BURN_SETTLED_SPAN_S, the same line the dashboard
    draws between a fit and a provisional one: over a shorter span one
    whole-percent step is most of the slope.  A sliding least-squares, so a
    day of minute samples costs one pass."""
    out = []
    if len(series) < BURN_MIN_SAMPLES:
        return out
    t0 = series[0][0]
    j = 0
    st = sp = stt = stp = 0.0
    for i, (ti, pi) in enumerate(series):
        x = ti - t0
        st += x; sp += pi; stt += x * x; stp += x * pi
        while series[j][0] < ti - BURN_WINDOW_S:
            xj, pj = series[j][0] - t0, series[j][1]
            st -= xj; sp -= pj; stt -= xj * xj; stp -= xj * pj
            j += 1
        n = i - j + 1
        span = ti - series[j][0]
        if n < BURN_MIN_SAMPLES or span < max(BURN_MIN_SPAN_S, BURN_SETTLED_SPAN_S):
            continue
        denom = n * stt - st * st
        if denom > 0:
            out.append((n * stp - st * sp) / denom * 3600)
    return out


def peak_burn(state: dict, name: str, key: str) -> float | None:
    """The burn to assume while blind: the highest this account has shown
    since the swap onto it — every settled 45-minute fit over the stint's
    series, and the rate the rules act on now (`active_burn`, which also
    covers a burst its two last steps confirm, and the lane's pre-swap burn
    until the account has a fit).  The series restarts at every swap, so
    this is the same agents on the same account, and it needs no window of
    its own: a burn they reached once in this stint they can resume unseen,
    and one 45-minute fit is the shortest span the rules already trust.  In
    the blackout that let an account reach 100% the fit when reads stopped
    said 9%/h; the stint had run at 13%/h over its last 80 minutes and 35%/h
    at its peak."""
    rates = settled_fit_rates(burn_series(state, name, key))
    cur = active_burn(state, name, key)
    if cur is not None:
        rates.append(cur)
    return max(rates) if rates else None


def projected_usage(state: dict, name: str, u: Usage, t: float | None = None,
                    conservative: bool = False) -> Usage:
    """The active account's reading advanced to `t` at its measured burn.

    Every reading is a lower bound the moment it is taken: the agents keep
    consuming while ccroll waits for the next poll, and for as long as the
    endpoint refuses to answer.  A frozen 91% can never cross a 95%
    threshold, however long the blackout — which is how privacy@ was held at
    "91%" for eleven minutes while it burned through to 100%.  So each window
    is advanced by rate × age, using the same conservative rate the burn
    rules act on (`active_burn`: the account's own fit, or until it has one
    the burn its lane measured before the swap), and capped at 100.  The age
    is unbounded: the rate is the one measured before the blackout (the fit
    is anchored on the newest sample, which a failed read does not add), and
    a window keeps rising at it until its reset.  Windows without a burn
    estimate, or whose reset has passed by `t`, are left as read — the first
    stays at its lower bound, the second is judged as rolled over (0%) by
    `effective_pct`, never as the stale figure plus a projection.

    A spent account stops spending.  Once the session or the all-models
    weekly window projects full, the account refuses every request, so no
    window rises further until that window resets — the weekly figures of an
    account whose session filled an hour into a blackout stop there, rather
    than climbing on at a burn nothing is paying.  After such a reset the
    account burns again at the same rate, until a window fills again.

    A reading taken before the swap onto the account (the target's fresh
    read, standing in until the first poll answers) has not seen the swap's
    own cost, so once the grace is over — by when the preload has been paid
    — the measured preload is added to it.  Not before: adding it the
    moment the swap lands would judge a new account by a cost it has not
    incurred yet, and move on before the agents had re-primed on it.

    Blind (`conservative`, see `reading_blind`), the projection stops
    assuming the reading was exact and the burn steady: each window starts
    USAGE_PCT_STEP higher (the endpoint reports whole percents, so 93 can
    be 93.99) and rises at the peak burn of this stint (`peak_burn`) rather
    than the current estimate.  With reads landing it is never used, so
    those decisions are exactly as before.

    The copy records the raw reading, the rate and the age so a reason or a
    dashboard line can show its working."""
    t = now() if t is None else t
    age = max(0.0, t - u.fetched_at)
    out = copy.copy(u)
    if u.error or not name or name == LIVE_PSEUDO:
        return out
    f = u.fetched_at
    wins = {}                             # key -> [level, reset, rate]
    for key in ("session", "weekly", "scoped"):
        pct, reset = getattr(u, f"{key}_pct"), getattr(u, f"{key}_reset")
        if pct is None:
            continue
        rate = (peak_burn if conservative else active_burn)(state, name, key)
        level = 0.0 if window_rolled(reset, f) else float(pct)
        if conservative and not window_rolled(reset, f):
            level = min(100.0, level + USAGE_PCT_STEP)
        wins[key] = [level,
                     reset if reset and reset > f else None,
                     rate if rate is not None and rate >= BURN_MIN_RATE else None]
    swapped = state.get("last_swap") or 0
    pre = (preload_estimate(state) or {}) if (name == state.get("active") and f < swapped
                                              and not in_grace(state, t)) else {}
    for key, w in wins.items():
        if pre.get(key) and not window_rolled(w[1], swapped):
            w[0] = min(100.0, w[0] + pre[key])
    full_since = _advance_windows(wins, f, t)
    raw, rates, moved = {}, {}, False
    for key, w in wins.items():
        pct = getattr(u, f"{key}_pct")
        raw[key] = pct
        if window_rolled(getattr(u, f"{key}_reset"), t):
            continue
        if w[2] is not None:
            rates[key] = w[2]
        if w[0] != pct:
            setattr(out, f"{key}_pct", w[0])
            moved = True
    if moved:
        out.projected_from = raw
        out.projected_rate = rates
        out.projected_age = age
        out.projected_full = full_since
        out.projected_conservative = conservative
    return out


ACCOUNT_WIDE = ("session", "weekly")      # windows that, full, refuse every request


def _advance_windows(wins: dict, t0: float, t1: float) -> float | None:
    """Advance each window's [level, reset, rate] from t0 to t1, in place,
    event by event: a window filling, a window resetting.  While any
    account-wide window is full nothing rises; a window that resets starts
    again from 0 with its next reset unknown.  Returns the moment the
    account last became refused, when it still is at t1."""
    def refused() -> bool:
        return any(wins[k][0] >= 100.0 for k in ACCOUNT_WIDE if k in wins)

    c = t0
    since = t0 if refused() else None
    while c < t1:
        blocked = refused()
        events = [(t1, None)] + [(w[1], ("reset", k)) for k, w in wins.items() if w[1] and w[1] > c]
        if not blocked:
            events += [(c + (100.0 - w[0]) / w[2] * 3600, ("full", k))
                       for k, w in wins.items() if w[2] is not None and w[0] < 100.0]
        nxt, what = min(events, key=lambda e: e[0])
        if not blocked:
            for w in wins.values():
                if w[2] is not None:
                    w[0] = min(100.0, w[0] + w[2] * (nxt - c) / 3600)
        c = nxt
        if what and what[0] == "full":
            wins[what[1]][0] = 100.0          # exact, whatever the rounding
        for k, w in wins.items():
            if w[1] and w[1] <= c:
                w[0], w[1] = 0.0, None
        if not refused():
            since = None
        elif since is None:
            since = c
    return since


def active_burn(state: dict, name: str, key: str) -> float | None:
    """Conservative burn estimate for one window of the active account, %/h:
    the larger of the least-squares slope and the *sustained* recent slope,
    so a burst that just started is caught even though the 45-minute fit
    lags.  "Sustained" means the smaller of the last two step slopes: a
    single jump between two polls (the re-prime after a swap) does not count
    until the next poll confirms it.  The series restarts at every swap and
    the post-swap grace is skipped, so the account's own fit exists about 2
    minutes after the grace ends; until then the active account burns at
    the rate its lane measured before the swap (`record_lane_burn`), and
    None only when there is neither."""
    series = burn_series(state, name, key)
    fit = burn_fit(series)
    if fit is None:
        return lane_burn(state, key) if name and name == state.get("active") else None
    rate = fit[0]
    if len(series) >= 3:
        steps = []
        for (t0, p0), (t1, p1) in (series[-3:-1], series[-2:]):
            if t1 > t0:
                steps.append((p1 - p0) / (t1 - t0) * 3600)
        if len(steps) == 2:
            rate = max(rate, min(steps))
    return rate


def lane_burn(state: dict, key: str) -> float | None:
    """The burn this lane measured on its previous account, for `key`."""
    rate = (state.get("lane_burn") or {}).get(key)
    return float(rate) if isinstance(rate, (int, float)) and not isinstance(rate, bool) else None


def window_eta(state: dict, name: str, key: str, pct: float | None):
    """The one place a window's burn is turned into a decision: (rate, fit,
    eta, provisional).  `rate` is the conservative estimate ccroll acts on
    (active_burn), `fit` the plain least-squares slope for reference, `eta`
    the seconds to 100% at `rate` (None: no estimate or negligible burn),
    `provisional` whether the fit still covers a short span.  The dashboard,
    the early-rotation rule and the runway gate all read this, so what is
    shown is always what is acted on."""
    series = burn_series(state, name, key)
    fit = burn_fit(series)
    rate = active_burn(state, name, key)
    if fit is None:
        # the lane's pre-swap burn standing in: acted on, and shown dimmed
        return (rate, None, eta_to_limit(pct, rate), True) if rate is not None \
            else (None, None, None, False)
    return rate, fit[0], eta_to_limit(pct, rate), fit[1] < BURN_SETTLED_SPAN_S


def limit_etas(state: dict, name: str, u: Usage, cfg: Cfg) -> list:
    """(key, label, pct, rate, eta) for every window that can trigger
    rotation on the active account, in display order; `rate` is None when
    the window has no burn estimate yet."""
    windows = [("session", "session", u.session_pct, u.session_reset),
               ("weekly", "weekly", u.weekly_pct, u.weekly_reset),
               ("scoped", (u.scoped_label or "scoped").lower() + " weekly",
                u.scoped_pct, u.scoped_reset)]
    out = []
    for key, label, pct, reset in windows:
        if pct is None:
            continue
        pct = effective_pct(pct, reset)
        rate, _, eta, _ = window_eta(state, name, key, pct)
        if u.projected_conservative:
            rate = acting_burn(state, name, key, u)
            eta = eta_to_limit(pct, rate)
        out.append((key, label, pct, rate, eta))
    return out


def acting_burn(state: dict, name: str, key: str, u: Usage) -> float | None:
    """The burn a judgement of `u` assumes for `key`: the one its blind
    projection is rising at, so a prediction made from it agrees with the
    swap that projection will cause; otherwise the usual estimate."""
    if u.projected_conservative:
        return (u.projected_rate or {}).get(key)
    return active_burn(state, name, key)


def eta_to_threshold(pct: float | None, rate: float | None, threshold: float) -> float | None:
    """Seconds until a window reaches the value that *triggers rotation*, as
    opposed to `eta_to_limit`, which counts to 100%."""
    if pct is None or rate is None or rate < BURN_MIN_RATE:
        return None
    return max(0.0, threshold - pct) / rate * 3600


def threshold_etas(state: dict, name: str, u: Usage, cfg: Cfg) -> list:
    """(key, label, pct, rate, eta-to-threshold) per rotating window."""
    windows = [("session", "session", u.session_pct, u.session_reset, cfg.threshold),
               ("weekly", "weekly", u.weekly_pct, u.weekly_reset, cfg.weekly_threshold),
               ("scoped", (u.scoped_label or "scoped").lower() + " weekly",
                u.scoped_pct, u.scoped_reset, cfg.scoped_threshold)]
    out = []
    for key, label, pct, reset, thr in windows:
        if pct is None:
            continue
        pct = effective_pct(pct, reset)
        rate = acting_burn(state, name, key, u)
        out.append((key, label, pct, rate, eta_to_threshold(pct, rate, thr)))
    return out


def predicted_switch_eta(state: dict, name: str, u: Usage, cfg: Cfg):
    """(seconds until ccroll would actually rotate, utilisation of the window
    driving it), or None.  Rotation fires at the static threshold *or*
    `--lead` before 100%, whichever comes first, so the prediction honours
    both — otherwise the signal would disagree with the swap it announces."""
    best = None
    for _, _, pct, rate, eta_thr in threshold_etas(state, name, u, cfg):
        if rate is None:
            continue
        etas = [] if eta_thr is None else [eta_thr]
        if pct >= EARLY_MIN_PCT:
            hard = eta_to_limit(pct, rate)
            if hard is not None:
                etas.append(max(0.0, hard - cfg.lead))
        if not etas:
            continue
        eta = min(etas)
        if best is None or eta < best[0]:
            best = (eta, pct)
    return best


def _fmt_eta_short(secs: float) -> str:
    return "<1m" if secs < 60 else f"{secs / 60:.0f}m"


def about_to_exhaust(state: dict, name: str, u: Usage | None, cfg: Cfg) -> str | None:
    """Burn-based early exhaustion for the active account: the reason it is
    about to hit a limit within cfg.lead seconds at its current burn, or None.
    Only the active account has a burn series; missing data never rotates."""
    if u is None or u.error or not name or name == LIVE_PSEUDO or in_grace(state):
        return None
    for key, label, pct, rate, eta in limit_etas(state, name, u, cfg):
        if pct < EARLY_MIN_PCT:
            continue
        if eta is not None and eta <= cfg.lead:
            return (f"{label} {pct_text(u, key, pct)} · ≈{_fmt_eta_short(eta)} "
                    f"to limit at {rate:.0f}%/h")
    return None


def governing_window(u: Usage, cfg: Cfg) -> tuple[float | None, float | None]:
    """(pct, reset) of the weekly window that ranks the next account in this
    mode (`--by`).  Rotation itself fires on any window: `is_exhausted`."""
    if cfg.mode == "weekly":
        return u.weekly_pct, u.weekly_reset
    return u.scoped_pct, u.scoped_reset


def perish_rate(pct: float | None, reset: float | None, t: float | None = None) -> float | None:
    """How fast the unused part of a weekly window is being lost, in %/h.

    Weekly windows roll: they open on first use and reset a week later, so
    whatever headroom is still unused at the reset simply vanishes.  Spending
    from an account whose reset is near costs nothing in the long run, while
    spending from one that resets in six days eats reserve for six days.

    None means the window is not open (no reset pending, or a stale reset in
    the past): the account is fresh, and using it costs nothing either — it
    only starts the next week's clock, which the sooner the better."""
    t = now() if t is None else t
    if not reset or reset <= t:
        return None
    hours = max((reset - t) / 3600.0, 1.0 / 60)
    return (100.0 - (pct or 0)) / hours


def pick_target(usages: dict, cfg: Cfg, exclude: str | None, t: float | None = None,
                preload: dict | None = None, view: dict | None = None) -> str | None:
    """The account to swap to: the one the lane will stay on.

    There are two orderings, and which applies is decided by the same gates
    pre-emption uses, so the target is never a stopover.

    When pre-emption could act after the swap — `view` is the lane as
    `preempt_target` will judge it once the grace is over (`landing_view`),
    --preempt is on, and the measured preload is within --preempt-max-cost —
    the order is pre-emption's own: among the comfortable (strict)
    candidates, the open window with the earliest governing reset, once any
    open candidate's runway on that view clears --preempt-runway.  That
    earliest one need not clear it itself: pre-emption gates on the account
    it leaves, so from any candidate with runway it would move on to the
    earliest reset whatever that account's own runway — the earliest is
    where the lane comes to rest.  An unopened window resets
    a week after first use, later than any open one, so it comes last.
    Picking by perish rate here would land the lane on an account that
    `preempt_target` then leaves minutes later for the earliest reset,
    paying a second preload for nothing (the Nov 1 double hops).

    Otherwise — no view, --no-preempt, the preload too dear, or no open
    candidate with runway — the order is the perish rate.  Every account is
    ranked by one number: how fast its unused headroom is
    being lost, in % per hour.  For an open window that is headroom over
    hours until the reset, so the account that resets soonest with the most
    unused quota is drained first and distant resets are kept as reserve.
    A window that is not open has no deadline; what it loses by waiting is
    only the later start of its next week, worth a full window per seven
    days, so it is valued at FRESH_PERISH_RATE.  That puts it below any
    account with real quota about to expire and above a nearly spent one
    with a distant reset — with no special case.  Least loaded is the
    tie-break, and the key ends in the account name so equal usage always
    resolves the same way, whatever order the scan returned."""
    t = now() if t is None else t

    def key(item):
        name, u = item
        pct, reset = governing_window(u, cfg)
        rate = perish_rate(pct, reset, t)
        if rate is None:
            rate = FRESH_PERISH_RATE
        return (-rate, effective_pct(pct, reset, t),
                effective_pct(u.session_pct, u.session_reset, t), name)

    strict, ok = candidates(usages, cfg, exclude, preload, t)
    pool = strict or ok
    if view is not None and cfg.preempt and strict:
        cost = preload_cost(preload, cfg)
        if cost is None or cost <= cfg.preempt_max_cost:
            opened = []
            for n, u in strict:
                pct, reset = governing_window(u, cfg)
                if perish_rate(pct, reset, t) is None:
                    continue                 # unopened: resets a week after first use
                runway = runway_s(dict(view, active=n), n, u, cfg)
                opened.append((reset, n, runway is not None and runway > cfg.preempt_runway))
            if any(r for _, _, r in opened):
                return min(opened)[1]
    return min(pool, key=key)[0] if pool else None


def candidates(usages: dict, cfg: Cfg, exclude: str | None,
               preload: dict | None = None, t: float | None = None) -> tuple[list, list]:
    """(strict, ok): accounts that could take over.  `ok` is anyone not spent;
    `strict` is the subset comfortably clear of every threshold (hysteresis)
    and, when the preload is known, of what the swap itself will cost."""
    ok = [(n, u) for n, u in usages.items()
          if n != exclude and n != LIVE_PSEUDO
          and has_reading(u) and not is_exhausted(u, cfg, t)]
    strict = [(n, u) for n, u in ok if comfortable(u, cfg, preload, t)]
    return strict, ok


def comfortable(u: Usage, cfg: Cfg, preload: dict | None = None,
                t: float | None = None) -> bool:
    """Comfortably clear of every threshold — and, once the preload has been
    measured, with enough headroom that the swap itself (every agent
    re-priming its context on the new account) leaves room to work.

    Every figure here is the *effective* utilisation, so a window that has
    rolled over counts as free rather than as whatever the last scan saw.
    Promoting a stale account is safe because `verified_target` re-reads the
    account it picks and rejects it if the fresh read says it is spent."""
    sess = effective_pct(u.session_pct, u.session_reset, t)
    week = effective_pct(u.weekly_pct, u.weekly_reset, t)
    scoped = effective_pct(u.scoped_pct, u.scoped_reset, t)
    if not (sess < cfg.threshold - 15 and week < 95 and scoped < 90):
        return False
    if preload:
        need_s = preload.get("session")
        if need_s is not None and u.session_pct is not None and 100 - sess <= 1.2 * need_s + 5:
            return False
        gov_pct = week if cfg.mode == "weekly" else scoped
        need_g = preload_cost(preload, cfg)
        if need_g is not None and 100 - gov_pct <= 1.2 * need_g + 3:
            return False
    return True


def runway_s(state: dict, name: str, u: Usage, cfg: Cfg) -> float | None:
    """Seconds until the active account is expected to hit a limit at its
    current burn, across every window that can trigger rotation.  None when
    there is no burn estimate yet; inf when the burn is negligible."""
    etas, fitted = [], False
    for _, _, _, rate, eta in limit_etas(state, name, u, cfg):
        if rate is None:
            continue
        fitted = True
        if eta is not None:
            etas.append(eta)
    if not fitted:
        return None
    return min(etas) if etas else float("inf")


def preempt_target(cfg: Cfg, state: dict, usages: dict, active: str,
                   t: float | None = None) -> tuple[str, str] | None:
    """A better account to be on *before* the active one is spent, or None.

    In a Fable-bound fleet the account to sit on is the one whose governing
    window resets next: its unused headroom is the first to vanish, and being
    on it when it resets reopens its next week with no idle gap.  With
    --touch, an account whose window is not open at all is taken first, for
    one request, so its next week starts now rather than hours later.

    Gates: a burn estimate must exist and give the active account more than
    --preempt-runway of headroom (when sessions bind, runway is short and a
    pre-emptive swap would only add a cache re-prime); the active window must
    be open (a touch or reset is still taking effect); the post-swap grace
    must be over; the measured preload on the governing window must not
    exceed --preempt-max-cost; and the move must be worth its cost.

    Worth: a lead of `lead` hours on the reset can rescue at most burn × lead
    percent of headroom — the two accounts differ only in the order they are
    drained, and that order matters only during the interval where one window
    is still open and the other has already reset.  The swap costs the
    measured preload on that window.  So the move is made only when
    burn × lead exceeds the preload by at least the step the endpoint reports
    percentages in (a preload measured as 0 is below 1%, not free).  Both
    sides are measured, so the bar scales with the burn: at 5 %/h a lead
    pays from about twelve minutes, at 0.5 %/h from two hours.

    This is also what keeps the target from flapping.  The endpoint computes
    each reset relative to the read and rounds it to the minute, so two
    windows that truly reset within the same minute read as "one minute
    sooner" in either direction depending on the second they were polled
    at — the old strict comparison ping-ponged between such a pair every
    few minutes.  A lead worth a swap is many minutes at any burn the runway
    gate lets through (it caps the burn at 100 % / --preempt-runway), far
    beyond the rounding, so the order it acts on is stable; and every move
    still goes to a strictly earlier reset, so targets descend and run out.
    The one path that could chain is --touch, since touching a window opens
    it and the next fresh account inherits the target; that is held to one
    touch per natural cycle (state["touch_pending"], cleared by the next
    exhaustion-driven swap), which scales with the cycle instead of the clock."""
    t = now() if t is None else t
    u = usages.get(active)
    if u is None or u.error or active == LIVE_PSEUDO:
        return None
    if in_grace(state, t):
        return None
    preload = preload_estimate(state)
    cost = preload_cost(preload, cfg)
    if cost is not None and cost > cfg.preempt_max_cost:
        return None                      # a swap costs more than it can save
    a_pct, a_reset = governing_window(u, cfg)
    if perish_rate(a_pct, a_reset, t) is None:
        return None                      # our own window is not open yet
    runway = runway_s(state, active, u, cfg)
    if runway is None or runway <= cfg.preempt_runway:
        return None
    strict, _ = candidates(usages, cfg, exclude=active, preload=preload)
    label = scoped_label_of(usages).lower() if cfg.mode == "scoped" else "weekly"
    if cfg.touch and not state.get("touch_pending"):
        fresh = [n for n, c in strict if perish_rate(*governing_window(c, cfg), t) is None]
        if fresh:
            return min(fresh), f"{TOUCH_REASON} {label} week"
    opened = [(governing_window(c, cfg)[1], n) for n, c in strict
              if perish_rate(*governing_window(c, cfg), t) is not None]
    if not opened:
        return None
    reset, name = min(opened)
    if reset >= a_reset:
        return None
    lead_h = (a_reset - reset) / 3600.0
    rate = active_burn(state, active, "weekly" if cfg.mode == "weekly" else "scoped")
    gain = (rate or 0.0) * lead_h          # the most headroom the lead can rescue
    if gain <= (cost or 0.0) + USAGE_PCT_STEP:
        return None                      # the lead is not worth a swap at this burn
    return name, (f"{label} resets {fmt_dur(a_reset - reset)} sooner, in {fmt_dur(reset - t)}; "
                  f"up to {gain:.1f}% at stake for a {cost or 0:.0f}% swap")


def landing_view(state: "dict | Lane", leaving: str | None, t: float | None = None) -> dict:
    """The lane as preempt_target will judge it once a swap off `leaving`
    has finished its grace: the new account has no fit of its own yet, so
    it is paced at the burn the lane measured on `leaving` — exactly what
    the real swap records (`record_lane_burn`).  A few dict reads and one
    least-squares fit per window: cheap enough for every dashboard frame."""
    t = now() if t is None else t
    view = {"samples": state.get("samples", {}), "lane_burn": state.get("lane_burn"),
            "preload": state.get("preload"), "touch_pending": state.get("touch_pending"),
            "active": leaving, "grace_until": state.get("grace_until", 0)}
    if leaving:
        record_lane_burn(view, leaving)
    view.update(samples={}, grace_until=t, active=None)
    return view


def target_reason(u: Usage, cfg: Cfg, label: str) -> str:
    """Why this account is next, for the dashboard."""
    pct, reset = governing_window(u, cfg)
    name = "weekly" if cfg.mode == "weekly" else label.lower()
    rate = perish_rate(pct, reset)
    if rate is None:
        return f"{name} window not open — fresh week starts on use"
    return (f"{100 - (pct or 0):.0f}% {name} headroom expires in {fmt_dur(reset - now())}"
            + (f" · {u.session_pct:.0f}% session" if u.session_pct is not None else ""))


def verified_target(cfg: Cfg, usages: dict, active: str | None,
                    preload: dict | None = None, view: dict | None = None) -> str | None:
    """pick_target, but with the choice confirmed against a fresh read before we
    commit to it.  Fleet data can be up to `--scan` seconds old, and an account
    may have been consumed elsewhere in that time; never swap onto one that is
    already spent.  Rejected candidates stay rejected for this pass.

    `usages` comes in as the rules see it (`with_overrides`); a fresh read
    is judged the same way but kept in `usages` as the endpoint served it,
    so what the dashboard adopts from it is a reading, never a view."""
    skip: set[str] = set()
    for _ in range(MAX_TARGET_TRIES):
        pool = {n: u for n, u in usages.items() if n not in skip}
        target = pick_target(pool, cfg, exclude=active, preload=preload, view=view)
        if not target:
            return None
        fresh = usage_for(get_account(cfg, target).cred_path, account=target)
        if fresh.error:
            skip.add(target)          # unreadable now; try the next best
            continue
        usages[target] = fresh        # keep the dashboard honest either way
        if not is_exhausted(with_overrides(cfg, {target: fresh})[target], cfg):
            return target
        skip.add(target)
    return None


def recovery_moment(u: Usage, cfg: Cfg, t: float) -> float | None:
    """When this spent account frees up: the moment ALL of its binding limits
    have reset (max of its resets).  Only resets still in the future count.
    A reset already in the past has happened, so the moment it names is not
    a moment to wait for — returning it would schedule a rescan in the past
    and spin the watch loop."""
    resets = []
    if window_spent(u.session_pct, u.session_reset, cfg.threshold, t) and u.session_reset:
        resets.append(u.session_reset)
    if window_spent(u.scoped_pct, u.scoped_reset, cfg.scoped_threshold, t) and u.scoped_reset:
        resets.append(u.scoped_reset)
    if window_spent(u.weekly_pct, u.weekly_reset, cfg.weekly_threshold, t) and u.weekly_reset:
        resets.append(u.weekly_reset)
    resets = [r for r in resets if r > t]
    return max(resets) if resets else None


def earliest_recovery(usages: dict, cfg: Cfg, active: str | None = None,
                      preload: dict | None = None) -> tuple[float, str] | None:
    """When every account is spent: the first moment any of them frees up,
    and the account the fleet will actually be on once it has.

    The fleet recovers at the min of `recovery_moment` across accounts, and
    the watch loop rescans a settle buffer after that.  The account named
    here is the one that rescan will land on — judged by the same rules it
    uses, at the moment it runs — not merely whichever reset ticks first.
    Several windows often reset within the same minute; when a spent session
    and a fresh weekly window free up together, `pick_target` takes the
    fresh weekly one, and the notice must say so or it names an account the
    swap then never goes to.  If the active account itself is clear by then,
    the loop stays put, so it is the one waited for."""
    t = now()
    moments = {}
    for name, u in usages.items():
        if name == LIVE_PSEUDO or u is None or u.error or not is_exhausted(u, cfg):
            continue
        when = recovery_moment(u, cfg, t)
        if when is not None:
            moments[name] = when
    if not moments:
        return None
    first = min(moments.values())
    at = first + RESCAN_MIN_S
    if active in moments and moments[active] <= at:
        who = active
    else:
        who = pick_target(usages, cfg, exclude=active, t=at, preload=preload)
    if who is None or who not in moments:
        who = min(moments, key=lambda n: (moments[n], n))
    return moments[who], who


def merged_view(usages: dict, last_good: dict, state=None,
                interval: float | None = None, polling: "set | None" = None) -> dict:
    """Usages for display: an account whose read just failed keeps showing its
    last good numbers, with the error noted, rather than blanking its row.
    The active account is shown as rotation judges it — its last reading
    projected forward by its age — so a blackout shows the figure ccroll is
    acting on, not the one the endpoint last managed to serve.  `state` may
    be a list of lanes: each lane's active account is projected by its own
    burn — conservatively when blind (`reading_blind`, given the poll
    `interval` and the accounts whose poll is in flight), as rotation does."""
    view = {}
    lanes = state if isinstance(state, list) else ([state] if state is not None else [])
    owner = {ls.get("active"): ls for ls in lanes if ls.get("active")}
    for name, u in usages.items():
        snap = last_good.get(name)
        shown = u
        # For display a cached reading stands in for as long as there is one:
        # a window's figure only rises until it resets, and a window whose
        # reset has passed is drawn as rolled over anyway, so the reading is
        # never shown as more than it is — and its age is on the row.
        # Rotation follows the same rule for the active account
        # (`rotation_usage`): no age limit, rolled windows dropped.
        failed = u is not None and u.error and snap is not None
        if failed:
            shown = copy.copy(snap)
            shown.stale_note = u.error
        if name in owner and shown is not None and not shown.error:
            note = shown.stale_note
            blind = interval is not None and reading_blind(shown, 0.0 if failed else None, interval,
                                                           polling=name in (polling or ()))
            shown = rotation_view(owner[name], name, shown, blind)
            shown.stale_note = note
        view[name] = shown
    return view


# --- rendering ------------------------------------------------------------------
OVERRIDE_MARK = "*"                   # after a reset `ccroll reset-at` brought forward
OVERRIDE_LEGEND = (f"{OVERRIDE_MARK} reset set by `ccroll reset-at` — earlier than the usage API "
                   f"reports; rotation ranks the account by it")


def _pct_cell(a: Ansi, pct, reset, estimated: bool = False, overridden: bool = False):
    """One utilisation cell: the figure ccroll acts on, then its reset.

    A window whose reset has passed shows the inferred 0% and `↺rolled`
    rather than the stale reading the endpoint is still serving — dimmed,
    because it is a deduction awaiting the next read.  That is distinct
    from `↺—`, a window that was never opened and is genuinely idle.
    `estimated`: the figure is a cached reading projected at the measured
    burn through a read blackout, marked `≈` so it never passes for a
    reading.  `overridden`: the reset is a `ccroll reset-at` override,
    marked with a trailing `*` (the table adds the legend)."""
    if pct is None:
        return a.dim("—"), 1
    if window_rolled(reset):
        plain = f"{effective_pct(pct, reset):.0f}%"
        return (a.dim(f"{plain:>4}") + a.dim(" ↺") + a.dim(ROLLED_MARK),
                max(len(plain), 4) + 2 + len(ROLLED_MARK))
    plain = ("≈" if estimated else "") + f"{pct:.0f}%"
    dur, dur_len = fmt_dur3(a, (reset - now()) if reset else None)
    if overridden:
        dur, dur_len = dur + a.yellow(OVERRIDE_MARK), dur_len + len(OVERRIDE_MARK)
    return sev_color(a, pct)(f"{plain:>4}") + a.dim(" ↺") + dur, max(len(plain), 4) + 2 + dur_len


def _read_trouble(err: str) -> str:
    """A failed read in a word or two, for a row that shows its cached figures."""
    if _rate_limited(err):
        return "throttled"
    if err.startswith("network"):
        return "network"
    if err.startswith("auth") or "holder's refresh" in err:
        return "awaiting holder's refresh" if "holder" in err else "auth"
    return err if len(err) <= 20 else err[:19] + "…"


def _status_cell(a: Ansi, u: Usage):
    if u.stale_note:
        # the figures on the row are the last good reading: say how old, and
        # why the newer read failed — the numbers are sound, not an error
        msg = f"cached {fmt_age(now() - u.fetched_at)} · {_read_trouble(u.stale_note)}"
        return a.dim(msg), len(msg)
    if u.error:
        msg = u.error if len(u.error) <= 44 else u.error[:41] + "…"
        return a.red(msg), len(msg)
    s = (u.status or "—").lower()
    if s in ("ok", "allowed", "normal"):
        return a.green("ok"), 2
    if s in ("rejected", "exceeded", "blocked"):
        return a.red("BLOCKED"), 7
    return a.yellow(s), len(s)


def render_table(a: Ansi, rows: list, scoped_label: str) -> list[str]:
    """Rows are (name, usage, is-the-viewer's-live-account) and, in a fleet,
    a fourth (text, width) cell naming the host that is on the account."""
    hosts = any(len(r) > 3 for r in rows)
    headers = ["", "Account", "Session (5h)", "Weekly · all", f"Weekly · {scoped_label}", "Status"]
    if hosts:
        headers.insert(2, "Host")
    cells = [[(a.bold(h), len(h)) for h in headers]]
    marked = False
    for row_in in rows:
        name, u, active = row_in[:3]
        host = row_in[3] if len(row_in) > 3 else ("", 0)
        mark = ("►", 1) if active else ("", 0)
        label = (a.cyan(a.bold(name)) if active else name, len(name))
        if u is None:
            row = [mark, label, (a.dim("…"), 1), ("", 0), ("", 0), (a.dim("fetching"), 8)]
        else:
            def est(key: str) -> bool:
                raw = (u.projected_from or {}).get(key)
                cur = getattr(u, f"{key}_pct")
                return bool(u.stale_note) and raw is not None and cur is not None \
                    and round(cur) != round(raw)
            # a good read without a session window: no 5-hour limit at all,
            # unlike `↺—`, a session window that is there but not opened
            sess = ((a.dim("none"), 4) if has_reading(u) and u.session_pct is None
                    else _pct_cell(a, u.session_pct, u.session_reset, est("session")))
            moved = u.override_from or {}
            marked = marked or bool(moved)
            row = [mark, label, sess,
                   _pct_cell(a, u.weekly_pct, u.weekly_reset, est("weekly"), "weekly" in moved),
                   _pct_cell(a, u.scoped_pct, u.scoped_reset, est("scoped"), "scoped" in moved),
                   _status_cell(a, u)]
        if hosts:
            row.insert(2, host)
        cells.append(row)
    widths = [max(w for _, w in col) for col in zip(*cells)]
    lines = []
    for i, row in enumerate(cells):
        line = "  ".join(text + " " * (widths[c] - w) for c, (text, w) in enumerate(row))
        lines.append(line.rstrip())
        if i == 0:
            lines.append(a.dim("  ".join("─" * w for w in widths)))
    if marked:
        lines.append(a.dim(OVERRIDE_LEGEND))
    return lines


def render_burn(a: Ansi, state: dict, name: str, u: Usage | None, scoped_label: str) -> list[str]:
    if not u or u.error:
        return []
    lines = [a.bold(f"burn · {name}")]
    windows = [("session", u.session_pct, u.session_reset),
               ("weekly·all", u.weekly_pct, u.weekly_reset),
               (f"weekly·{scoped_label.lower()}", u.scoped_pct, u.scoped_reset)]
    keys = ["session", "weekly", "scoped"]
    for (label, pct, reset), key in zip(windows, keys):
        if pct is None:
            continue
        # the same conservative rate and the same utilisation the rotation
        # rules act on, so the ETA shown is the ETA ccroll will move on and a
        # rolled-over window reads as the 0% it is being judged as
        rolled = window_rolled(reset)
        pct = effective_pct(pct, reset)
        rate, fit_rate, eta, provisional = window_eta(state, name, key, pct)
        provisional = provisional or rolled
        reset_in = (reset - now()) if reset else None
        parts = [a.dim(f"{pct:5.1f}%") if rolled else f"{pct:5.1f}%"]
        # fixed-width burn cell ("0000.0%/h") so rows stay aligned as the
        # rate swings from single digits to hundreds or thousands
        if rate is None:
            burn = "—"
        elif rate < BURN_MIN_RATE:
            burn = "~0%/h"
        else:
            burn = f"{rate:.1f}%/h"
        parts.append(a.dim(f"burn {burn:>9}") if provisional else f"burn {burn:>9}")
        # duration cells are padded to "0d 00h 00m" so a "—" (no burn data,
        # or already at the limit) doesn't shift the columns after it
        def dur_cell(secs: float | None) -> str:
            text, width = fmt_dur3(a, secs)
            return text + " " * max(0, 10 - width)
        parts.append("limit in ≈" + dur_cell(eta))
        if reset_in is not None and reset_in > 0:
            parts.append("resets in " + dur_cell(reset_in))
        verdict = ""
        if eta is not None and reset_in is not None and reset_in > 0:
            verdict = a.green("✓ reset first") if reset_in < eta else a.red("⚠ limit first")
        # when the sustained recent slope is what drives the figure, keep the
        # plain fit visible so the smoothing is not a mystery
        note = ""
        if rolled:
            note = a.dim("↺ rolled over — 0% inferred, awaiting a fresh read")
        elif rate is not None and fit_rate is None:
            note = a.dim("(this host's burn before the swap, until a fit of its own)")
        elif rate is not None and fit_rate is not None and rate > max(fit_rate, BURN_MIN_RATE) * 1.2:
            note = a.dim(f"(fit {fit_rate:.1f}%/h)")
        moved = (u.override_from or {}).get(key)
        if moved and not rolled:
            note = " ".join(x for x in (note, a.dim(f"(reset{OVERRIDE_MARK} set by `ccroll reset-at`; "
                                                   f"the API says {fmt_dur(moved - now())})")) if x)
        tail = "  ".join(x for x in (verdict, note) if x)
        lines.append(f"  {label:<14}" + "  ·  ".join(parts) + ("  " + tail if tail else ""))
    if u.projected_from and u.stale_note:
        bits = []
        for key, label in (("session", "session"), ("weekly", "weekly·all"),
                           ("scoped", f"weekly·{scoped_label.lower()}")):
            raw = u.projected_from.get(key)
            rate = (u.projected_rate or {}).get(key)
            cur = getattr(u, f"{key}_pct")
            if raw is None or rate is None or cur is None or round(cur) == round(raw):
                continue
            how = (f"conservatively (+{USAGE_PCT_STEP:.0f}% rounding) at the {rate:.0f}%/h peak"
                   if u.projected_conservative else f"at {rate:.0f}%/h")
            bits.append(f"{label} {raw:.0f}% read, ≈{cur:.0f}% projected {how}")
        if bits:
            if u.projected_full is not None:
                bits.append(f"refused since ≈{fmt_clock(u.projected_full)[:5]}, so no longer rising")
            lines.append(a.yellow(f"  reading is {fmt_dur(u.projected_age)} old — "
                                  + " · ".join(bits)))
    if in_grace(state):
        lines.append(a.dim(f"  post-swap grace: {fmt_dur(state['grace_until'] - now())} left — "
                           "burn estimate and early rotation paused while agents re-prime"))
    est = preload_estimate(state)
    if est:
        bits = []
        # one decimal: the fleet forecast's handover term uses the unrounded
        # median, and "7%" next to a figure computed from 7.4% reads as wrong
        if est.get("session") is not None:
            bits.append(f"session {est['session']:.1f}%")
        if est.get("weekly") is not None:
            bits.append(f"weekly {est['weekly']:.1f}%")
        if est.get("scoped") is not None:
            bits.append(f"{scoped_label.lower()} {est['scoped']:.1f}%")
        lines.append(a.dim("  swap cost ≈ " + " · ".join(bits) + f" (n={est['n']})"))
    return lines


def render_fleet(a: Ansi, state: dict, name: str, u: Usage | None, cfg: Cfg,
                 n_accounts: int, scoped_label: str, usages: dict | None = None,
                 starved: "list | None" = None) -> list[str]:
    """The fleet forecast block: per weekly window, the load the current burn
    would put on the whole fleet around the clock, and the handover share
    of that demand — the figure that says whether there are too many lanes
    for the accounts.  With the fleet's usages to hand it ends with the
    runway: how long this burn can carry on before every account is spent.
    `starved`: the lanes the fleet has already run dry for (see
    `fleet_runway`); a dry lane's burn is taken from before it was held."""
    if not u or u.error:
        return []
    note = None
    fits = None
    if any(s.get("account") == name for s in starved or ()):
        fits, note = lane_demand(state, name)
    return render_fleet_fc(a, fleet_forecast(state, name, u, cfg, n_accounts, fits=fits,
                                             demand_note=note), cfg,
                           n_accounts, scoped_label, usages, starved=starved)


def render_fleet_fc(a: Ansi, fc: dict | None, cfg: Cfg, n_accounts: int, scoped_label: str,
                    usages: dict | None = None, lanes: int = 1,
                    starved: "list | None" = None, notes: "list | None" = None) -> list[str]:
    """render_fleet from a forecast already made — one lane's, or several
    lanes' combined (`combine_forecasts`).  `starved` as `fleet_runway`
    takes it; `notes` say where a lane's demand figure came from when it is
    not its live fit (beyond those the forecast carries)."""
    head = a.bold(f"fleet · {n_accounts} accounts · if this burn ran around the clock" if lanes <= 1
                  else f"fleet · {n_accounts} accounts · {lanes} lanes · if these burns ran around the clock")
    notes = list((fc or {}).get("demand_notes") or []) + list(notes or [])
    if fc is None:
        lines = [head, a.dim("  — no burn estimate yet (a fit needs ~2 min of samples after the grace)")]
        lines += [a.yellow(f"  demand: {n}") for n in notes]
        if starved:
            lines.append(a.red("  runway: " + dry_text(starved)))
        return lines
    dim = a.dim if fc["provisional"] else (lambda s: s)
    lines = [head]
    for w in fc["windows"]:
        label = f"weekly·{scoped_label.lower()}" if w["key"] == "scoped" else "weekly·all"
        if w.get("rate") is None:
            lines.append(dim(f"  {label:<14}load     —  ·  no burn on this window  ·  capacity {w['capacity']:5.0f}%/wk"))
            continue
        hand = (f"{w['handover']:5.0f}%/wk" if fc["preload_measured"] else "    —/wk")
        if w["load"] > 1:
            verdict = a.red(f"sustainable ≈{w['sustainable_h']:4.1f}h/day")
        else:
            verdict = a.green(f"slack {100 * (1 - w['load']):3.0f}%")
        lines.append(dim(f"  {label:<14}load {100 * w['load']:4.0f}%  ·  work {w['work']:5.0f}%/wk"
                         f" + handover {hand}  ·  capacity {w['capacity']:5.0f}%/wk  ·  ") + verdict)
    lines += [a.yellow(f"  demand: {n}") for n in notes]
    if fc["cycle_h"]:
        kind = {"session": "session-limited", "scoped": f"{scoped_label.lower()}-limited",
                "weekly": "weekly-limited"}[fc["cycle_kind"]]
        share = (f"handover {100 * fc['handover_share']:.0f}% of demand" if fc["handover_share"] is not None
                 else "handover share unknown — swap cost not measured yet")
        lines.append(a.dim(f"  {share}  ·  cycle ≈ {fmt_dur(fc['cycle_h'] * 3600)} {kind}"
                           f"  ·  {fc['swaps_per_day']:.1f} swaps/day"))
    else:
        lines.append(a.dim("  burn is idle on every window — no swaps at this rate"))
    if usages is not None:
        rw = fleet_runway(fc, usages, cfg, starved=starved)
        if rw:
            lines.append(render_runway(a, rw, fc, scoped_label))
        elif starved:
            lines.append(a.red("  runway: " + dry_text(starved)))
    return lines


def dry_text(starved: list) -> str:
    """The lanes the fleet has already run dry for, said plainly."""
    parts = []
    for s in starved:
        acct = s.get("account")
        why = (f"{acct} spent and no account in its pool has headroom" if acct
               else "no account in its pool has headroom to give it a login")
        parts.append(f"{s.get('host')} since {fmt_clock(s['since'])[:5]} ({why})")
    return "none — the fleet is already dry for " + "; ".join(parts)


def render_runway(a: Ansi, rw: dict, fc: dict, scoped_label: str) -> str:
    """One line: the fleet runway, which window binds, and what it is made of."""
    wname = f"{scoped_label.lower()}" if rw["binds"] == "scoped" else "weekly·all"
    stock = f"{rw['now']:.0f}% {wname} usable now"
    if rw["refreshed"] > 0:
        stock += f" + {rw['refreshed']:.0f}% refreshed before then"
    tail = "" if fc["preload_measured"] else "  ·  work only, swap cost not measured yet"
    if rw["dry"]:
        return a.red(f"  runway: {dry_text(rw['dry'])}  ·  {wname} binds  ·  {stock}{tail}")
    if rw["sustained"]:
        text = f"  runway: sustained at this burn  ·  load ≤ 100% on every window  ·  {wname} binds  ·  {stock}{tail}"
        return a.dim(text) if fc["provisional"] else a.green(text)
    if rw["beyond"]:
        text = (f"  runway > {fmt_dur(rw['horizon_h'] * 3600)} at this burn — beyond the resets we know"
                f"  ·  {wname} binds  ·  {stock}{tail}")
        return a.dim(text) if fc["provisional"] else text
    text = f"  runway ≈ {fmt_dur(rw['hours'] * 3600)} at this burn  ·  {wname} binds  ·  {stock}{tail}"
    if fc["provisional"]:
        return a.dim(text)
    return a.red(text) if rw["hours"] < 24 else text


# --- scanning -------------------------------------------------------------------
def scan_accounts(cfg: Cfg, accounts: list[Account], active: str | None,
                  held: "set | dict | None" = None, on_result=None) -> dict:
    """Fetch usage for every account.  The active account is read through
    the LIVE credentials file, which the running CLI keeps freshest.
    Accounts in `held` are live on a client machine: read with the token it
    last reported, never refreshed here.

    Every account has its own worker and every request its pacing slot
    (PACER), so the fleet reaches the endpoints one request a second however
    many accounts there are, and an account that is slow to answer holds up
    nobody else's read.  `on_result(name, usage)` is called as each account
    lands, in the order they land, so a dashboard can show them one by one."""
    held = held or ()

    def one(acc: Account) -> tuple[str, Usage]:
        try:
            if acc.name == active:
                return acc.name, usage_for(cfg.live_path, account=acc.name)
            return acc.name, usage_for(acc.cred_path, refresh=acc.name not in held, account=acc.name)
        except Exception as e:            # noqa: BLE001 — one account's surprise is its own
            u = Usage()
            u.error = f"read failed: {e}"
            return acc.name, u

    results: dict[str, Usage] = {}
    # Plain daemon threads rather than an executor: an executor's workers
    # are joined when the interpreter exits, so a dashboard asked to quit
    # would first sit out the rest of the scan (and any account that takes
    # its time to answer).  The queue hands results over as they complete.
    landed: queue.SimpleQueue = queue.SimpleQueue()
    for acc in accounts:
        threading.Thread(target=lambda acc=acc: landed.put(one(acc)), daemon=True,
                         name=f"ccroll scan {acc.name}").start()
    for _ in accounts:
        name, usage = landed.get()
        results[name] = usage
        if on_result is not None:
            on_result(name, usage)
    return results


def record_samples(state: dict, usages: dict) -> None:
    for name, u in usages.items():
        if u and not u.error:
            for window, pct in u.windows().items():
                append_sample(state, name, window, pct)


def scoped_label_of(usages: dict) -> str:
    for u in usages.values():
        if u and u.scoped_label:
            return u.scoped_label
    return "scoped"


ANSI_RE = re.compile(r"\033\[[0-9;?]*[A-Za-z]")


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def fit_line(line: str, cols: int) -> str:
    """Cut a line to `cols` visible characters, escape codes kept whole and
    colour reset at the cut, so a narrow terminal never wraps the layout."""
    out, seen, i = [], 0, 0
    while i < len(line):
        m = ANSI_RE.match(line, i)
        if m:
            out.append(m.group(0))
            i = m.end()
            continue
        if seen >= cols:
            return "".join(out) + "\033[0m"
        out.append(line[i])
        seen += 1
        i += 1
    return "".join(out)


def fit_frame(frame: str, cols: int, rows: int) -> str:
    """A frame cut to a terminal: lines to its width; when it is too short,
    lines dropped from the bottom but the last (the key help) kept."""
    lines = [fit_line(l, max(1, cols)) for l in frame.split("\n")]
    if rows > 1 and len(lines) > rows:
        lines = lines[:rows - 1] + lines[-1:]
    return "\n".join(lines)


def count_sessions(live_dir: str) -> int | None:
    """Running Claude Code processes on this machine that use `live_dir` as
    their config dir (Linux /proc), for the master's host list: sessions on
    another config dir run on another login and are none of this lane's.
    A process's dir is its CLAUDE_CONFIG_DIR, else ~/.claude of its HOME.
    One whose environment cannot be read (another user's) is not counted —
    it cannot be using this user's credentials file.  None where /proc is
    not there to ask."""
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return None
    want = os.path.realpath(live_dir)
    n = 0
    for pid in pids:
        try:
            with open(f"/proc/{pid}/comm", "r", encoding="utf-8") as fh:
                if fh.read().strip() != "claude":
                    continue
            with open(f"/proc/{pid}/environ", "rb") as fh:
                env = dict(kv.split(b"=", 1) for kv in fh.read().split(b"\0") if b"=" in kv)
        except (OSError, ValueError):
            continue
        conf = env.get(b"CLAUDE_CONFIG_DIR")
        if conf:
            conf = conf.decode(errors="replace")
        else:
            home = env.get(b"HOME")
            conf = os.path.join(home.decode(errors="replace") if home else os.path.expanduser("~"),
                                ".claude")
        if not os.path.isabs(conf):
            with contextlib.suppress(OSError):
                conf = os.path.join(os.readlink(f"/proc/{pid}/cwd"), conf)
        if os.path.realpath(os.path.expanduser(conf)) == want:
            n += 1
    return n


# --- live-file change monitor ---------------------------------------------------
class LiveMonitor:
    """Detects external changes to the live credentials file and classifies
    them: a token refresh by the CLI (harvest it), a manual /login to another
    known account (follow it), or an unknown login (pause rotation)."""

    def __init__(self, cfg: Cfg, state: dict):
        self.cfg = cfg
        self.state = state
        self.mtime = self._stat()
        self.expected_access = (oauth_of(read_json(cfg.live_path)) or {}).get("accessToken")

    def _stat(self) -> float:
        try:
            return os.stat(self.cfg.live_path).st_mtime
        except OSError:
            return 0.0

    def note_own_write(self) -> None:
        self.mtime = self._stat()
        self.expected_access = (oauth_of(read_json(self.cfg.live_path)) or {}).get("accessToken")

    def changed(self) -> dict | None:
        """The live credentials, when they changed to a token this monitor
        did not write and so must be named; None otherwise.  Only a stat and
        a small read: fit for the UI thread."""
        m = self._stat()
        if m == self.mtime:
            return None
        self.mtime = m
        oauth = oauth_of(read_json(self.cfg.live_path))
        if not oauth or oauth.get("accessToken") == self.expected_access:
            return None
        self.expected_access = oauth.get("accessToken")
        return oauth

    def apply(self, oauth: dict, email: str | None) -> str | None:
        """What the login `changed` found turned out to be (`identify_live`
        named it, and harvested it if it was the active account's refresh)."""
        state, cfg = self.state, self.cfg
        active = state.get("active")
        if email and active and email == state["emails"].get(active):
            return None                   # the CLI refreshed its token; harvested already
        if email:
            existing = {acc.name for acc in list_accounts(cfg)}
            for name, known in state["emails"].items():
                if known == email and name in existing:
                    state["active"] = name
                    state["active_since"] = now()
                    state["stray"] = None
                    settle_relogin(state)
                    # the store's login of it has never left the store: this
                    # one is older, is harvested nowhere, and is replaced
                    tag = login_tag(oauth)
                    if state.get("relogin") != name and behind_unissued(cfg, name, tag):
                        set_relogin(state, name, tag)
                    add_event(state, f"external login detected → {name}")
                    save_state(cfg, state)
                    return f"external login detected → {name}"
        state["active"] = None
        # which account it is, should `ccroll add` file it (`mark_relogin`)
        state["stray"] = {"email": email, "tag": login_tag(oauth)} if email else None
        settle_relogin(state)
        add_event(state, "unknown login in live config — rotation paused (run `ccroll adopt`)")
        save_state(cfg, state)
        return "unknown login — rotation paused"


def identify_live(cfg: Cfg, token: str, active: str | None,
                  active_email: str | None, file: bool = True) -> tuple[str | None, str | None]:
    """Name a live login by its profile (a request: a worker's job), and when
    it is the active account's own — the CLI refreshed its token — file the
    new tokens into the store straight away, so the refresh token the CLI
    just rotated is never lost.  Not with `file` off: the store holds a
    newer login of that account, and these are the one before.  Returns
    (email, a note when filing failed)."""
    email = fetch_email(token)
    note = None
    if file and email and active and email == active_email:
        try:
            harvest_into(cfg, active)
        except OSError as e:
            note = f"could not file the refreshed live tokens: {e.strerror or e}"
    return email, note


# --- keyboard -------------------------------------------------------------------
class Keyboard:
    def __init__(self):
        self.enabled = sys.stdin.isatty()
        self._saved = None

    def __enter__(self):
        if self.enabled:
            import termios, tty
            self._saved = termios.tcgetattr(sys.stdin.fileno())
            tty.setcbreak(sys.stdin.fileno())
        return self

    def __exit__(self, *exc):
        if self._saved is not None:
            import termios
            termios.tcsetattr(sys.stdin.fileno(), termios.TCSADRAIN, self._saved)

    def read(self, timeout: float) -> str | None:
        if not self.enabled:
            time.sleep(timeout)
            return None
        r, _, _ = select.select([sys.stdin], [], [], timeout)
        if r:
            return sys.stdin.read(1)
        return None


# --- commands -------------------------------------------------------------------
def readable_accounts(accounts: list, usages: dict) -> int:
    """How many accounts the fleet forecast may count on: those whose usage
    could be read (falling back to all of them before the first scan)."""
    n = sum(1 for acc in accounts if usages.get(acc.name) and not usages[acc.name].error)
    return n or len(accounts)


def build_rows(cfg: Cfg, state: dict, accounts: list[Account], usages: dict):
    """Rows for the table; when the live login matches no store, show it as a
    pseudo-account so the current session is always visible."""
    active = state.get("active")
    rows = [(acc.name, usages.get(acc.name), acc.name == active) for acc in accounts]
    if active is None and oauth_of(read_json(cfg.live_path)):
        rows.insert(0, (LIVE_PSEUDO, usages.get(LIVE_PSEUDO), True))
    return rows


def cmd_status(cfg: Cfg, a: Ansi) -> int:
    state = load_state(cfg)
    accounts = list_accounts(cfg)
    held = client_holdings(state)
    done = [0]

    def show(name, u):
        done[0] += 1
        sys.stderr.write(f"\rreading {len(accounts)} accounts · {done[0]} read ")
        sys.stderr.flush()
    # one read a second (the pacer): on a terminal, say how far along it is
    progress = show if sys.stderr.isatty() and accounts else None
    usages = scan_accounts(cfg, accounts, state.get("active"), held, on_result=progress)
    if progress is not None:
        sys.stderr.write("\r\033[K")
    if state.get("active") is None and oauth_of(read_json(cfg.live_path)):
        usages[LIVE_PSEUDO] = usage_for(cfg.live_path)
    record_samples(state, usages)
    if not master_running(cfg):
        # a running master owns state.json and rewrites it from memory; what
        # this scan would add is folded into a fresh read of the file instead
        latest = load_state(cfg)
        record_samples(latest, usages)
        save_state(cfg, latest)
    usages = with_overrides(cfg, usages)  # judged and shown as the master would
    label = scoped_label_of(usages)
    print(a.bold(f"ccroll {CCROLL_VERSION} · {len(accounts)} account(s) · {datetime.now().strftime('%Y-%m-%d %H:%M %Z')}"))
    print()
    for line in render_table(a, build_rows(cfg, state, accounts, usages), label):
        print(line)
    active = state.get("active")
    if active and usages.get(active):
        print()
        for line in render_burn(a, state, active, usages[active], label):
            print(line)
        print()
        starved = []
        lanes = [(socket.gethostname(), Lane(state, state, socket.gethostname()))]
        lanes += [(h, Lane(state, d, h)) for h, d in sorted((state.get("lanes") or {}).items())
                  if not d.get("offline_since")]
        for host, ls in lanes:
            rec = lane_starved(ls, usages, cfg)
            if rec:
                starved.append(dict(rec, host=host))
        for line in render_fleet(a, state, active, usages[active], cfg,
                                 readable_accounts(accounts, usages), label, usages=usages,
                                 starved=starved):
            print(line)
    pool = {n: u for n, u in usages.items() if n not in held}
    target = pick_target(pool, cfg, exclude=active, preload=preload_estimate(state),
                         view=landing_view(state, active))
    if target:
        u = usages[target]
        print()
        print(a.green(f"→ best fallback: {target} ({target_reason(u, cfg, label)})"))
    elif accounts:
        recovery = earliest_recovery(pool, cfg, active, preload_estimate(state))
        if recovery:
            when, who = recovery
            print()
            print(a.red(f"→ no account has headroom — {who} is next, in {fmt_dur(when - now())}"))
    for name, host in sorted(held.items()):
        print(a.dim(f"  {name} is live on client {host}"))
    if not accounts:
        print()
        print(a.yellow("No accounts yet — add them with:  ccroll add"))
    return 0


def client_holdings(state: dict) -> dict:
    """account -> client host, for every account a client machine is live on
    or being swapped to, as state.json records it.  Those accounts' refresh
    tokens belong to the client's Claude Code: nothing on the master may
    refresh them, and no other lane may be swapped onto them."""
    out = {}
    for host, lane in sorted((state.get("lanes") or {}).items()):
        for name in (lane.get("active"), (lane.get("pending") or {}).get("to")):
            if name:
                out.setdefault(name, host)
    return out


REMOVED_DIR = ".removed"               # under the store: `ccroll remove` moves accounts here


def live_is(cfg: Cfg, acc: Account) -> bool:
    """Do this machine's live credentials belong to `acc`?  The same tokens in
    both files say so whatever state.json remembers."""
    live, stored = oauth_of(read_json(cfg.live_path)), oauth_of(acc.read())
    if not live or not stored:
        return False
    return any(live.get(k) and live.get(k) == stored.get(k) for k in ("refreshToken", "accessToken"))


def removal_blocker(name: str, holder: str, local: bool = False) -> str:
    """Why `name` may not leave the store: `holder` (a host; this one when
    `local`) is live on it or being swapped to it."""
    if local:
        return (f"{name} is the live login on this machine — `ccroll switch <another account>` "
                f"first, then remove it")
    return (f"{name} is live on client {holder} — move that host off it first, or, if {holder} "
            f"is gone for good, `ccroll release {holder}`")


def stash_account(cfg: Cfg, name: str) -> str:
    """Move `name`'s store dir under <root>/.removed/, where no listing sees
    it, and return where it went.  One rename, under the account's lock, so
    no refresh can be writing its credentials meanwhile."""
    if not NAME_RE.match(name):
        raise CcrollError(f"{name!r} is not an account name")
    src = os.path.join(cfg.root, name)
    if not os.path.isfile(os.path.join(src, CRED_FILE)):
        raise CcrollError(f"no such account: {name!r}")
    bin_dir = os.path.join(cfg.root, REMOVED_DIR)
    os.makedirs(bin_dir, mode=0o700, exist_ok=True)
    dest = os.path.join(bin_dir, f"{name}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}")
    if os.path.exists(dest):
        raise CcrollError(f"{dest} already exists — try again in a second")
    with cred_lock(os.path.join(src, CRED_FILE)):
        os.rename(src, dest)
    return dest


# --- master socket --------------------------------------------------------------
def master_sock_path(cfg: Cfg) -> str:
    return os.path.join(cfg.root, ".ccroll", MASTER_SOCK)


def master_running(cfg: Cfg) -> bool:
    try:
        unix_connect(master_sock_path(cfg)).close()
    except OSError:
        return False
    return True


def _sock_addr(path: str) -> tuple[str, int | None]:
    """An AF_UNIX address for `path`.  Socket addresses are limited to about
    107 bytes; a store deeper than that is reached through an fd of its
    directory.  Returns (address, fd to close once bound or connected)."""
    if len(path.encode()) < 100:
        return path, None
    fd = os.open(os.path.dirname(path), os.O_RDONLY)
    return f"/proc/self/fd/{fd}/{os.path.basename(path)}", fd


def unix_connect(path: str) -> socket.socket:
    addr, fd = _sock_addr(path)
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        s.connect(addr)
    except OSError:
        s.close()
        raise
    finally:
        if fd is not None:
            os.close(fd)
    return s


def _str(v) -> str | None:
    """A message field that must be a string (or absent)."""
    if v is None:
        return None
    if not isinstance(v, str):
        raise ValueError(f"expected a string, got {type(v).__name__}")
    return v


def _obj(v) -> dict | None:
    """A message field that must be an object (or absent)."""
    if v is None:
        return None
    if not isinstance(v, dict):
        raise ValueError(f"expected an object, got {type(v).__name__}")
    return v


def frame_msg(msg: dict) -> bytes:
    """One protocol line: JSON, the protocol version in every message."""
    return (json.dumps(dict(msg, v=PROTO_V), separators=(",", ":")) + "\n").encode()


def _parse_lines(buf: bytes) -> tuple[list, bytes]:
    msgs = []
    while b"\n" in buf:
        line, buf = buf.split(b"\n", 1)
        if not line.strip():
            continue
        try:
            msg = json.loads(line)
        except (ValueError, RecursionError):  # garbled, or nested past any real message
            msg = {"type": "garbled"}
        if isinstance(msg, dict):
            msgs.append(msg)
    return msgs, buf


class Conn:
    """One connection to the master's socket: a client machine's relay, or a
    one-shot command (`ccroll release`)."""

    def __init__(self, sock: socket.socket):
        self.sock = sock
        self.inbuf = b""
        self.outbuf = b""
        self.closing = False          # close once everything queued has been written
        self.lane = None              # its LaneRt once the hello is through
        self.cols, self.rows, self.color = 100, 40, True
        self.interval = 60
        self.sessions = None
        self.heard = now()
        self.last_frame = None

    def send(self, msg: dict) -> None:
        self.outbuf += frame_msg(msg)

    def flush(self) -> bool:
        """Write what the socket takes now; False when the peer is gone."""
        try:
            while self.outbuf:
                n = self.sock.send(self.outbuf)
                self.outbuf = self.outbuf[n:]
        except BlockingIOError:
            pass
        except OSError:
            return False
        return True


class Server:
    """The master's socket, served from the watch loop: one select() over the
    keyboard and every connection, so a key or a message is handled the
    moment it arrives and neither waits on the other."""

    def __init__(self, cfg: Cfg, wake_r: int):
        self.path = master_sock_path(cfg)
        os.makedirs(os.path.dirname(self.path), mode=0o700, exist_ok=True)
        if os.path.exists(self.path):
            try:
                unix_connect(self.path).close()
            except OSError:
                os.unlink(self.path)              # left behind by a master that died
            else:
                raise CcrollError(f"another ccroll master is already serving {cfg.root} "
                                  f"({self.path}) — two masters on one store would race")
        addr, fd = _sock_addr(self.path)
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        mask = os.umask(0o177)                    # 0600 from the first instant
        try:
            self.sock.bind(addr)
        finally:
            os.umask(mask)
            if fd is not None:
                os.close(fd)
        os.chmod(self.path, 0o600)
        self.sock.listen()
        self.sock.setblocking(False)
        self.conns: list[Conn] = []
        self.wake_r = wake_r              # a worker finishing ends the wait at once

    def close(self) -> None:
        for c in list(self.conns):
            c.flush()
            with contextlib.suppress(OSError):
                c.sock.close()
        self.sock.close()
        with contextlib.suppress(OSError):
            os.unlink(self.path)

    def drop(self, c: Conn) -> None:
        if c in self.conns:
            self.conns.remove(c)
        with contextlib.suppress(OSError):
            c.sock.close()

    def wait(self, timeout: float, kb: "Keyboard") -> tuple[str | None, list]:
        """Block up to `timeout` for a key or a message.  Returns (key,
        [(conn, msg)]); a msg of None means that connection has closed."""
        got: list = []
        key = None
        for c in list(self.conns):
            if (c.outbuf and not c.flush()) or (c.closing and not c.outbuf):
                self.drop(c)
                got.append((c, None))
        rl = [self.sock, self.wake_r] + [c.sock for c in self.conns] + ([sys.stdin] if kb.enabled else [])
        wl = [c.sock for c in self.conns if c.outbuf]
        try:
            r, w, _ = select.select(rl, wl, [], timeout)
        except InterruptedError:
            return None, got
        by_sock = {c.sock: c for c in self.conns}
        for s in w:
            c = by_sock.get(s)
            if c is not None and not c.flush():
                self.drop(c)
                got.append((c, None))
        for s in r:
            if s is self.wake_r:
                with contextlib.suppress(OSError):
                    os.read(self.wake_r, 4096)
                continue
            if s is self.sock:
                with contextlib.suppress(OSError):
                    ns, _ = self.sock.accept()
                    ns.setblocking(False)
                    self.conns.append(Conn(ns))
                continue
            if s is sys.stdin:
                key = sys.stdin.read(1)
                continue
            c = by_sock.get(s)
            if c is None or c not in self.conns:
                continue
            try:
                data = s.recv(65536)
            except BlockingIOError:
                continue
            except OSError:
                data = b""
            if not data:
                self.drop(c)
                got.append((c, None))
                continue
            msgs, c.inbuf = _parse_lines(c.inbuf + data)
            got += [(c, m) for m in msgs]
            if len(c.inbuf) > MAX_MSG_BYTES:  # no line end in sight: not our protocol
                self.drop(c)
                got.append((c, {"type": "garbled", "why": "a message larger than any real one"}))
                got.append((c, None))
        return key, got


# --- master: the fleet's rotation engine ----------------------------------------
class LaneRt:
    """A lane at run time: its state view, its policy (the master's, with the
    signal switch of the machine the lane lives on), its banner, and — for a
    client's lane — the link it is reached through."""

    def __init__(self, ls: Lane, cfg: Cfg, local: bool):
        self.ls, self.cfg, self.local = ls, cfg, local
        self.notice = ""
        self.next_poll = 0.0
        self.polling: float | None = None     # when the poll in flight went out, if one is
        self.conn: Conn | None = None
        self.pending_snapshot: Usage | None = None
        self.want_rotate: str | None = None   # an [r] that came while the lane was busy
        self.renew_at = 0.0                   # when a re-login's hand-over is next tried
        self.key = f"lane:{ls.host}"          # its one slot for work in flight

    @property
    def host(self) -> str:
        return self.ls.host

    def online(self) -> bool:
        return self.local or self.conn is not None


def swap_live(cfg: Cfg, prev: str | None, target: Account) -> tuple[dict, dict, str | None]:
    """The file work of a swap on this machine, for a worker: harvest the
    account being left, prepare the target (a refresh, when its token is
    about to expire), write the live file, point the displayed identity at
    it when asked to.  Returns (the credentials written, the live oauth
    they replaced, an identity note for the log).  Nothing here touches
    the state: the caller commits the swap once this is done."""
    old = oauth_of(read_json(cfg.live_path)) or {}
    harvest_into(cfg, prev)
    creds = prepare_creds(cfg, target)
    issue_login(cfg, target.name, login_tag(oauth_of(creds)))
    write_json_atomic(cfg.live_path, creds)
    # from here the swap has happened, whatever else fails
    note = None
    if cfg.sync_identity:
        try:
            note = swap_identity(cfg, target)
        except OSError as e:
            note = f"identity left as-is: {e.strerror or e}"
    return creds, old, note


def renew_live(cfg: Cfg, target: Account) -> tuple[dict, dict]:
    """A re-login's file work on this machine, for a worker: the store's
    login of the account the live file is already on, written in place of
    the login before it.  Nothing is harvested — the live tokens are that
    older login's — and no identity changes: it is the same account.
    Returns (the credentials written, the live oauth they replaced)."""
    old = oauth_of(read_json(cfg.live_path)) or {}
    creds = prepare_creds(cfg, target)
    issue_login(cfg, target.name, login_tag(oauth_of(creds)))
    write_json_atomic(cfg.live_path, creds)
    return creds, old


def reassert_live(cfg: Cfg, creds: dict, old: dict, target: str) -> bool:
    """`reassert_now` for a worker, identity included."""
    again = reassert_now(cfg, creds, old)
    if again and cfg.sync_identity:
        with contextlib.suppress(OSError, CcrollError):
            swap_identity(cfg, get_account(cfg, target))
    return again


def _verify_in(fn, cfg: Cfg, pool: dict, *args):
    """verified_target / verified_parking on a worker: (its choice, the pool
    with the fresh reads it made)."""
    return fn(cfg, pool, *args), pool


class Master:
    """`ccroll watch`: the dashboard and every rotation decision, for this
    machine's live login and for each client machine linked to it.

    Every lane runs the same rules the single-machine ccroll always ran, on
    the accounts no other lane is on: an account a lane is live on (or being
    swapped to) is out of every other lane's pool, so no two machines are
    ever sent the same account, and each still takes the best one left.
    The store is the master's alone.  A client's account is read with the
    token the client last reported and never refreshed here — its Claude
    Code refreshes it, and reports the rotated tokens back — so a refresh
    token only ever has one owner.

    One thread reads the keys, serves the links, draws, decides and owns
    the state; it never waits on anything slow.  Every request, pacing
    slot, lock wait and swap step runs on a worker (`submit`), and its
    result comes back through a queue and is applied here, so the state
    only ever changes on this thread and a key is handled within one tick
    whatever is in flight.  Each lane has one slot for work — its poll, the
    fresh reads before a swap, the swap — so a lane's own steps never
    overlap, while the fleet scan, other lanes and the keys carry on."""

    def __init__(self, cfg: Cfg, a: Ansi):
        self.cfg, self.a = cfg, a
        self.state = load_state(cfg)
        self.accounts = list_accounts(cfg)
        self.login_ends: dict[str, float] = {}   # account -> refresh-token expiry, read by the scan
        self.usages: dict[str, Usage] = {}
        self.last_good: dict[str, Usage] = {}   # newest error-free read per account
        self.seed_view: dict[str, Usage] = {}   # last run's samples, shown until a read lands
        self.next_scan = 0.0
        self.paused = not cfg.rotate
        self.host = socket.gethostname()
        self.local = LaneRt(Lane(self.state, self.state, self.host), cfg, local=True)
        self.remote: dict[str, LaneRt] = {}
        for host in list(self.state["lanes"]):
            lr = self.remote_lane(host)
            if lr.ls.get("offline_since") is None:
                lr.ls["offline_since"] = now()    # whatever link it had died with the last master
        self.monitor = LiveMonitor(cfg, self.local.ls)
        self.server: Server | None = None
        self.kb: "Keyboard | None" = None
        self.backlog: list = []           # messages waiting on an account's lock
        self.printed = None
        self.tty_out = False
        # work in flight: key -> what it is (shown in the header); results
        # come back on `done`, and the pipe wakes the loop when one does
        self.tasks: dict[str, str] = {}
        self.done: queue.SimpleQueue = queue.SimpleQueue()
        self.wake_r, self.wake_w = os.pipe()
        os.set_blocking(self.wake_r, False)
        os.set_blocking(self.wake_w, False)
        self.scan_prog: list | None = None    # [accounts, read so far] while a scan runs
        self.claims: dict[str, str] = {}      # account -> host a swap to it is under way for
        self.timers: list = []                # [(when, fn)] — waits, as deadlines
        self.reassert: tuple | None = None    # the re-check a local swap is owed
        self.quitting = False
        self.seed()

    def seed(self) -> None:
        """Start from what the last run knew.  Every account's newest good
        reading is kept in state.json (`remember_good`); it stands in, marked
        with its age, until this run's scan reaches the account — so the
        table is filled from the first frame and the pool is whole from the
        first decision (a swap still confirms its target with a fresh read).
        For a lane's live account it is also what rotation projects from
        when the first reads fail: a restart in the middle of a blackout
        goes on projecting the reading the blackout began with, instead of
        having nothing to project.  An account with only burn samples kept
        (a state.json from before readings were) shows its newest samples,
        for display only: without reset times they cannot be judged."""
        names = {acc.name for acc in self.accounts}
        readings = self.state.get("readings") or {}
        for name in sorted(names):
            u = reading_of(readings.get(name))
            if u is not None:
                self.last_good[name] = u
                shown = copy.copy(u)
                shown.stale_note = "from last run"
                self.usages[name] = shown
                continue
            series = self.state.get("samples", {}).get(name) or {}
            u, newest = Usage(), None
            for key in ("session", "weekly", "scoped"):
                pts = series.get(key) or []
                if pts:
                    setattr(u, f"{key}_pct", pts[-1][1])
                    newest = max(newest or 0.0, pts[-1][0])
            if newest is not None and has_reading(u):
                u.fetched_at, u.stale_note = newest, "from last run"
                self.seed_view[name] = u

    # --- work off this thread ------------------------------------------------
    def wake(self) -> None:
        with contextlib.suppress(OSError):
            os.write(self.wake_w, b"x")

    def submit(self, key: str, what: str, fn, *args, then=None, urgent: bool = False) -> bool:
        """fn(*args) on a worker thread; then(value, error) back on this
        thread once it is done.  `key` is the slot it occupies — a lane's,
        "scan", … — and nothing else starts in that slot meanwhile (False:
        it is taken).  `urgent` puts its requests ahead of the scan's."""
        if key in self.tasks:
            return False
        self.tasks[key] = what

        def work():
            v = e = None
            try:
                if urgent:
                    with urgent_requests():
                        v = fn(*args)
                else:
                    v = fn(*args)
            except BaseException as ex:   # handed back to this thread
                e = ex
            self.done.put((key, then, v, e))
            self.wake()

        threading.Thread(target=work, daemon=True, name=f"ccroll {key}").start()
        return True

    def post(self, fn, *args) -> None:
        """From a worker: fn(*args) on this thread, at its next turn."""
        self.done.put((None, lambda v, e: fn(*args), None, None))
        self.wake()

    def drain(self) -> None:
        while True:
            try:
                key, then, v, e = self.done.get_nowait()
            except queue.Empty:
                return
            if key is not None:
                self.tasks.pop(key, None)
            if then is not None:
                then(v, e)
            elif e is not None:
                raise e

    def at(self, when: float, fn) -> None:
        """fn() on this thread once `when` has come: how a wait is done here."""
        self.timers.append((when, fn))

    def run_timers(self) -> None:
        due = [x for x in self.timers if x[0] <= now()]
        self.timers = [x for x in self.timers if x[0] > now()]
        for _, fn in sorted(due, key=lambda x: x[0]):
            fn()

    def busy(self, lr: LaneRt) -> bool:
        return lr.key in self.tasks

    def live_unsettled(self) -> bool:
        """This machine's live file is being named or re-checked: a decision
        about its lane waits for the answer."""
        return "live-id" in self.tasks or self.reassert is not None

    def lane_free(self, lr: LaneRt) -> bool:
        return not self.busy(lr) and not (lr.local and self.live_unsettled())

    def guard(self) -> None:
        """Tell the workers which store accounts they must not refresh: those
        a lane is live on or being swapped to, and those a swap has claimed.
        Set before a swap's work starts and whenever a link changes who
        holds what (under that account's lock), so a scan's refresh and a
        swap can never interleave on one refresh token."""
        global REFRESH_BLOCKED
        names = set(self.holdings()) | set(self.claims)
        REFRESH_BLOCKED = frozenset(os.path.realpath(os.path.join(self.cfg.root, n, CRED_FILE))
                                    for n in names)

    def log_trouble(self) -> None:
        """Feed writes that failed on the writer thread, and anything slow
        that ran on this thread, into the log."""
        if SIGNAL_WRITER is not None:
            while True:
                try:
                    what, e = SIGNAL_WRITER.errors.get_nowait()
                except queue.Empty:
                    break
                add_event(self.state, f"signal {what} failed: {e}")
        while UI_STALLS:
            add_event(self.state, f"internal: {UI_STALLS.pop(0)} ran on the dashboard's thread")

    # --- lanes ---------------------------------------------------------------
    def lanes(self) -> list:
        return [self.local] + [self.remote[h] for h in sorted(self.remote)]

    def remote_lane(self, host: str) -> LaneRt:
        data = self.state["lanes"].setdefault(host, new_lane_data())
        for k, v in new_lane_data().items():
            data.setdefault(k, v)
        lcfg = copy.copy(self.cfg)
        lcfg.signal = bool(data.get("signal", True))
        lr = LaneRt(Lane(self.state, data, host), lcfg, local=False)
        lr.ls.sink = lambda op, lr=lr: lr.conn.send(dict(op, type="signal")) if lr.conn else None
        self.remote[host] = lr
        return lr

    def holdings(self, but: "LaneRt | None" = None) -> dict:
        """account -> host for every account a lane other than `but` is live
        on or being swapped to."""
        out = {}
        for lr in self.lanes():
            if lr is but:
                continue
            for name in (lr.ls.get("active"), (lr.ls.get("pending") or {}).get("to")):
                if name and name != LIVE_PSEUDO:
                    out.setdefault(name, lr.host)
        return out

    def pool(self, lr: LaneRt) -> dict:
        """The usages this lane rotates within: every account but those the
        other lanes are on, each as the rules decide on it (`seen`)."""
        others = self.holdings(lr)
        return self.seen({n: u for n, u in self.usages.items() if n not in others})

    def seen(self, usages: dict) -> dict:
        """Readings as every decision and the dashboard take them: under
        the `ccroll reset-at` overrides in force now.  `self.usages` and
        `self.last_good` hold what the endpoint served, and are what is
        kept; this is the one view laid over them (a stat of the overrides
        file, and a read only when it changed)."""
        return with_overrides(self.cfg, usages)

    def adopt_reads(self, pool: dict) -> None:
        """Fresh reads a rotation made against a pool keep the dashboard
        honest — each only where it is newer than what has landed since.
        A pool's `reset-at` view is never a fresh read, and is never kept."""
        for n, u in pool.items():
            u = api_view(u)
            cur = self.usages.get(n)
            if n in self.usages and u is not None and u is not cur and not u.error \
                    and (cur is None or u.fetched_at > cur.fetched_at):
                self.usages[n] = u
                self.remember_good({n: u})

    def taken(self, lr: LaneRt) -> set:
        """Accounts out of this lane's reach right now: another lane is on
        one or being swapped to it, or a swap has claimed it."""
        return set(self.holdings(lr)) | set(self.claims)

    def still(self, lr: LaneRt, active: str | None, auto: bool) -> bool:
        """Is a decision made for this lane on `active` still the lane's to
        act on, now that its fresh reads are in?"""
        ls = lr.ls
        return (ls.get("active") == active and not ls.get("pending") and lr.online()
                and not (auto and self.paused))

    def displaced_by(self, lr: LaneRt) -> str | None:
        """Another host live on this lane's account, when this lane is the
        one to move off it: the later arrival (host name breaks a tie)."""
        active = lr.ls.get("active")
        if not active:
            return None
        mine = (lr.ls.get("active_since") or 0, lr.host)
        for other in self.lanes():
            if other is not lr and other.ls.get("active") == active \
                    and mine > (other.ls.get("active_since") or 0, other.host):
                return other.host
        return None

    def store_creds(self, name: str, creds: dict | None) -> bool:
        """File credentials a client reported for an account it is (or was
        until this very swap) live on — never called for one logged in
        afresh since (the lane's `relogin`): those are the login before.
        What a client reports is always the newest its machine has: it reads
        them off its live file as they change, and the stream keeps them in
        order.  The one message that can
        arrive late — a swap result resent after a lost link — is applied
        only while its swap is still pending (`on_swapped`), before the
        account could have been refreshed or handed on here, so nothing can
        roll a refresh token back."""
        oauth = oauth_of(creds)
        if not oauth or name not in {acc.name for acc in list_accounts(self.cfg)}:
            return False
        path = os.path.join(self.cfg.root, name, CRED_FILE)
        with cred_lock(path):              # held already: taken by `take_messages`
            if oauth_of(read_json(path)) != oauth:
                issue_login(self.cfg, name)   # a login in use somewhere
                write_json_atomic(path, creds)
        return True

    # --- reading usage -------------------------------------------------------
    def remember_good(self, fresh: dict) -> None:
        """Keep each account's newest good reading — in memory for the
        blackout rules, and in state.json for the next run (`seed`)."""
        for name, u in fresh.items():
            u = api_view(u)
            if has_reading(u):
                self.last_good[name] = u
                if name != LIVE_PSEUDO:
                    self.state["readings"][name] = reading_blob(u)

    def remember_swap_read(self, target: str, snapshot: "Usage | None") -> None:
        """At a swap, the target's fresh read becomes its last good reading
        and its current one: a reading exists from the swap moment on, and
        if every poll after the swap fails, that is what rotation projects
        (at the lane's burn until the account has a fit of its own)."""
        snapshot = api_view(snapshot)
        if not has_reading(snapshot):
            return
        cur = self.last_good.get(target)
        if cur is None or snapshot.fetched_at >= cur.fetched_at:
            self.remember_good({target: snapshot})
        u = self.usages.get(target)
        if u is None or u.error or u.fetched_at < snapshot.fetched_at:
            self.usages[target] = snapshot

    def live_names(self) -> set:
        """Accounts a lane is live on: each is read by its lane's own poll."""
        return {lr.ls.get("active") for lr in self.lanes() if lr.ls.get("active")}

    def rescan(self) -> None:
        """The fleet scan, on workers: each account shows on the dashboard
        the moment its read lands.  Lanes' live accounts are left to their
        lanes' polls, which read them the way the lane is on them, a minute
        apart; what the scan brings is every other account."""
        if "scan" in self.tasks:
            return
        cfg = self.cfg
        self.accounts[:] = list_accounts(cfg)
        names = {acc.name for acc in self.accounts}
        for gone in [n for n in self.usages if n != LIVE_PSEUDO and n not in names]:
            self.usages.pop(gone, None)
            self.last_good.pop(gone, None)
            self.state["readings"].pop(gone, None)
        self.submit("logins", "", login_ends, list(self.accounts), then=self.on_login_ends)
        live = self.live_names()
        todo = [acc for acc in self.accounts if acc.name not in live]
        held = set(self.holdings(self.local)) | set(self.claims)
        if not todo:
            self.next_scan = now() + cfg.scan
            return
        self.next_scan = float("inf")     # set again when this scan is done
        self.scan_prog = [len(todo), 0]
        self.submit("scan", f"scanning {len(todo)} accounts", scan_accounts, cfg, todo, None, held,
                    lambda name, u: self.post(self.on_scan_read, name, u),
                    then=self.on_scan_done)

    def on_scan_read(self, name: str, u: Usage) -> None:
        if self.scan_prog:
            self.scan_prog[1] += 1
        if name in self.live_names() or name not in {acc.name for acc in self.accounts}:
            return                        # a lane moved onto it meanwhile: its poll owns it now
        self.usages[name] = u
        self.remember_good({name: u})
        record_samples(self.state, {name: u})

    def on_login_ends(self, v, e) -> None:
        if e is not None:
            raise e
        self.login_ends = v

    def on_scan_done(self, _v, e) -> None:
        self.scan_prog = None
        self.next_scan = min(self.next_scan, now() + self.cfg.scan)
        save_state(self.cfg, self.state)
        if e is not None:
            raise e

    def poll(self, lr: LaneRt) -> None:
        """A lane's live account is polled at --interval, never faster, and a
        429 does not slow it down either (see `usage_for`).  What a limit
        needs when it is close is projection (rate × age) and the lead, not
        more reads — and not fewer.  This machine's is read through its live
        file; a client's through the store, with the token it reported.  On
        a worker, ahead of the scan's reads; while the lane's slot is taken
        (a swap under way) the poll waits for it."""
        if self.busy(lr):
            return
        cfg, ls = self.cfg, lr.ls
        name = ls.get("active")
        lr.next_poll = now() + cfg.interval
        if lr.local:
            if not oauth_of(read_json(cfg.live_path)):
                return
            key = name or LIVE_PSEUDO
            what, args = f"reading {key}", (cfg.live_path, True, name)
        else:
            if not name:
                return
            key = name
            what, args = f"reading {key} ({lr.host})", (os.path.join(cfg.root, name, CRED_FILE), False, name)
        if self.submit(lr.key, what, usage_for, *args, urgent=True,
                       then=lambda u, e: self.on_polled(lr, name, key, u, e)):
            lr.polling = now()

    def on_polled(self, lr: LaneRt, name: str | None, key: str, u: "Usage | None", e) -> None:
        lr.polling = None
        if e is not None:
            if not isinstance(e, Exception):
                raise e
            u = Usage()
            u.error = f"read failed: {e}"
        if lr.ls.get("active") != name:
            return                        # the lane moved while it was being read
        if u.held_until is not None:
            # nothing was sent: the first read the server allows goes out on
            # the second its hold ends, not at whichever poll comes after it
            lr.next_poll = min(lr.next_poll, u.held_until)
        self.usages[key] = u
        self.remember_good({key: u})
        self.take_reading(lr, name, u)

    def take_reading(self, lr: LaneRt, name: str | None, u: Usage) -> None:
        """What a lane does with a fresh reading of its live account: burn
        sample, swap-cost measurement, and the account-switch signals."""
        cfg, ls = self.cfg, lr.ls
        if name:
            record_samples(self.state, {name: u})
            measure_preload(ls, self.usages, lr.cfg)
            if not lr.online():
                # nobody would receive them: they fire once it links again
                save_state(cfg, self.state)
                return
            maybe_signal_threshold(lr.cfg, ls, name, u)
            maybe_signal_reset(lr.cfg, ls, name, u)
            # switch_expected is not decided here but every tick, from what
            # rotation acts on (`announce`), so a swap no reading triggers —
            # a projection crossing, a blackout — is announced too
            save_state(cfg, self.state)

    def announce(self, lr: LaneRt, active: str, u_act: "Usage | None",
                 hold: "tuple | None", starting: bool = False) -> None:
        """The account-switch announcements for this tick's judgement of the
        lane's live account: the predicted or scheduled switch, and, when a
        rotation starts now, the one it needs if nothing announced it.
        state.json is saved only when an announcement went out."""
        ls = lr.ls
        if not lr.online() or not lr.cfg.signal:
            return                        # nobody would receive them: they fire once it links again
        before = ls.get("signal_expect_eta")
        if starting:
            signal_rotation_start(lr.cfg, ls, active, u_act, not self.paused)
        else:
            maybe_signal_expected(lr.cfg, ls, active, u_act, not self.paused,
                                  scheduled=self.scheduled_swap(lr), holding=bool(hold))
        if ls.get("signal_expect_eta") != before:
            save_state(self.cfg, self.state)

    # --- peak-hour hold ------------------------------------------------------
    def hold_window(self, lr: LaneRt) -> tuple[float, float] | None:
        """The peak range to sit out right now, if any: inside the range,
        not released by [r] for this range, and rotation not paused (the
        hold is an automatic swap like any other)."""
        cfg = self.cfg
        if self.paused or not cfg.peak:
            return None
        win = peak_window(cfg)
        if not win or win[0] > now() or lr.ls.get("peak_released") == win[0]:
            return None
        return win

    def scheduled_swap(self, lr: LaneRt) -> float | None:
        """A moment ccroll already knows it will swap this lane at, for the
        switch_expected announcement: the coming hold's start (when there is
        something to park on and the active account is not blocked already),
        or during a hold the earlier of the parked account's release — a lead
        ahead of it, when ccroll re-parks — and the hold's end."""
        cfg, ls = self.cfg, lr.ls
        active = ls.get("active")
        if self.paused or not cfg.peak or not active:
            return None
        win = peak_window(cfg)
        if not win:
            return None
        start, end = win
        until = blocked_until(self.seen({active: self.usages.get(active)})[active], cfg)
        pool = self.pool(lr)
        if self.hold_window(lr):
            if until is None:
                return None               # the park itself is due on the next tick
            release = until - cfg.lead
            if release < end and not parking_target(pool, cfg, active):
                return None               # nothing to re-park on: no swap to announce
            return min(end, release)
        if start > now() and ls.get("peak_released") != start and until is None \
                and parking_target(pool, cfg, active):
            return start
        return None

    def hold_in_place(self, lr: LaneRt, active: str, u_act: "Usage | None",
                      start: float, end: float) -> None:
        """Peak-hour hold: the desired state is an active account that is
        refusing requests, so every session waits out a usage limit — the
        same thing they do for any spent account — until the hold ends by
        clock or [r].  Not blocked (or about to stop being, within the lead):
        park on one that is.  Missing data never swaps.  Parking is exclusive
        like any swap: two machines on one account would share its refresh
        token."""
        cfg, ls = self.cfg, lr.ls
        if u_act is None:
            return
        if blocked_until(u_act, cfg, now() + cfg.lead) is not None:
            if ls.get("peak_hold") != start:
                ls["peak_hold"] = start
                add_event(ls, f"peak-hour hold: {active} is refusing requests already; "
                              f"staying until {fmt_local(cfg, end)}")
                save_state(cfg, ls)
            self.clear_hold_notice(lr)
            return
        pool = self.pool(lr)
        if not parking_target(pool, cfg, exclude=active):
            self.no_parking(lr, active)       # nothing on paper: no reads needed to say so
            return
        self.submit(lr.key, f"finding an account to park {lr.host} on", _verify_in,
                    verified_parking, cfg, pool, active, urgent=True,
                    then=lambda v, e: self.on_parking(lr, active, start, end, v, e))

    def no_parking(self, lr: LaneRt, active: str) -> None:
        taken = parking_target(self.seen(self.usages), self.cfg, active)
        why = (f"every refusing account is held by another host ({taken} by "
               f"{self.holdings(lr).get(taken)})" if taken and taken in self.holdings(lr)
               else "no account is refusing requests")
        lr.notice = (f"peak-hour hold: {why}, so nothing to park on — "
                     f"{active} keeps working until one is")

    def on_parking(self, lr: LaneRt, active: str, start: float, end: float, v, e) -> None:
        if e is not None:
            if not isinstance(e, CcrollError):
                raise e
            lr.notice = f"peak-hour hold: {e}"
            return
        target, pool = v
        self.adopt_reads(pool)
        if not self.still(lr, active, auto=True) or self.hold_window(lr) is None:
            return
        if not target:
            self.no_parking(lr, active)
            return
        if target in self.taken(lr):
            return                        # another lane took it meanwhile: the next tick looks again
        self.clear_hold_notice(lr)
        reason = f"peak-hour hold until {fmt_local(self.cfg, end)}"
        if lr.ls.get("peak_hold") == start:
            reason = f"re-parked, {active} was about to free up · " + reason
        # preemptive: the account left was not spent, so its cycle goes on.
        # The snapshot goes in so switch_done carries the same fields as any
        # swap, and comes straight back out: nothing re-primes on an account
        # that refuses it, so a "preload" measured here would read 0 and skew
        # the median.
        self.swap(lr, target, reason, pool.get(target), preemptive=True,
                  parking=start, verb="parked on")

    def clear_hold_notice(self, lr: LaneRt) -> None:
        """Drop a stale "nothing has headroom" banner once that stops being
        true — it outlived its condition and read as a live state."""
        if lr.notice.startswith(("all accounts exhausted", "active account exhausted",
                                 "peak-hour hold:")):
            lr.notice = ""

    # --- rotation ------------------------------------------------------------
    def maybe_rotate(self, lr: LaneRt) -> None:
        """Every tick, for every lane that has nothing in flight: judge its
        live account, and when it has to move, start the fresh reads that
        pick where to.  Only the judging happens here; the reads and the
        swap run on workers and come back through `on_target`."""
        cfg, ls = self.cfg, lr.ls
        if self.paused or not lr.online() or ls.get("pending") or not self.lane_free(lr):
            return
        active = ls.get("active")
        if active is None:
            if not lr.local and ls.get("bare"):
                self.assign(lr)           # a client with no login at all: give it one
            return
        # A read that fails is what a throttled account does; fall back to the
        # last good snapshot rather than sitting on an account we cannot see.
        # Either way the reading is projected forward by its age: at the
        # measured burn while reads land, conservatively once blind (see
        # `judge_rotation`).  What was read is a lower bound on where the
        # account is now, and this runs every tick, so the swap fires at the
        # predicted moment rather than at whichever poll happens to land
        # after it — and the announcement is made from the same figures.
        u_act, why = judge_rotation(ls, active, self.seen({active: self.usages.get(active)})[active],
                                    self.seen(self.last_good), lr.cfg,
                                    polling=lr.polling is not None)
        hold = self.hold_window(lr)
        self.announce(lr, active, u_act, hold)
        if now() - ls.get("last_swap", 0) < cfg.cooldown:
            return
        if hold:
            self.hold_in_place(lr, active, u_act, *hold)
            return
        ended = ls.get("peak_hold") is not None
        if ended:
            ls["peak_hold"] = None        # the clock ended it; [r] clears it itself
            save_state(cfg, ls)
        other = self.displaced_by(lr)
        reason = f"also live on {other}" if other else why
        if reason and ended:
            reason = "peak-hour hold ended · " + reason
        if not reason:
            self.clear_hold_notice(lr)
            if ls.get("starved"):
                ls["starved"] = None      # its account serves again: no longer dry
            if cfg.preempt:
                self.maybe_preempt(lr, active)
            return
        self.announce(lr, active, u_act, hold, starting=True)
        self.start_rotation(lr, reason, auto=True)

    def start_rotation(self, lr: LaneRt, reason: str, auto: bool, first: bool = False) -> None:
        """The fresh reads that confirm a target (`verified_target`), on a
        worker, ahead of any scan read; `on_target` swaps once they are in."""
        ls = lr.ls
        active = ls.get("active")
        pool = self.pool(lr)
        self.submit(lr.key, f"choosing an account for {lr.host}", _verify_in, verified_target,
                    self.cfg, pool, active, preload_estimate(ls), landing_view(ls, active),
                    urgent=True,
                    then=lambda v, e: self.on_target(lr, active, reason, auto, first, v, e))

    def on_target(self, lr: LaneRt, active: str | None, reason: str, auto: bool, first: bool,
                  v, e) -> None:
        cfg, ls = self.cfg, lr.ls
        if e is not None:
            if not isinstance(e, CcrollError):
                raise e
            lr.notice = f"rotation failed: {e}"
            return
        target, pool = v
        self.adopt_reads(pool)
        if not self.still(lr, active, auto):
            return                        # the lane moved, lost its link or was paused meanwhile
        if not target:
            if first or auto:
                self.mark_starved(lr, active)
            if first:
                lr.notice = "no account has headroom for this host"
            elif not auto:
                lr.notice = "no fallback with headroom"
            else:
                # everyone is spent: hold position and rescan the moment the
                # first account's binding limits have reset (plus a small
                # settle buffer)
                pool = self.pool(lr)
                recovery = earliest_recovery(pool, cfg, active, preload_estimate(ls))
                if recovery:
                    when, who = recovery
                    lr.notice = (f"all accounts exhausted — waiting for {who} "
                                 f"(recovers in {fmt_dur(when - now())})")
                    self.next_scan = min(self.next_scan, max(when + RESCAN_MIN_S, now() + RESCAN_MIN_S))
                else:
                    lr.notice = "active account exhausted but no fallback has headroom"
                    self.next_scan = min(self.next_scan, now() + max(RESCAN_MIN_S, cfg.interval))
            return
        if target in self.taken(lr):
            return                        # another lane took it meanwhile: the next tick picks again
        self.clear_hold_notice(lr)
        lr.ls["starved"] = None           # somewhere to go again
        self.swap(lr, target, "first account for this host" if first else reason, pool.get(target))

    def mark_starved(self, lr: LaneRt, active: str | None) -> None:
        """Rotation found no account in this lane's pool with headroom: the
        fleet has run dry for it.  Kept in the lane's state (so a restart
        still knows since when), from the first time it was found; the
        record only counts while it holds (`lane_starved`), and is dropped
        once the lane's account serves again.  The fleet forecast reads it:
        a lane held like this burns nothing, which must not read as slack."""
        ls = lr.ls
        rec = ls.get("starved")
        if isinstance(rec, dict) and rec.get("account") == active:
            return
        ls["starved"] = {"since": now(), "account": active}
        save_state(self.cfg, ls)

    def starved_lanes(self, view: dict) -> list:
        """[{host, since, account}] for every linked lane the fleet has run
        dry for, as `fleet_runway` takes them."""
        out = []
        for lr in self.lanes():
            rec = lr.online() and lane_starved(lr.ls, view, self.cfg)
            if rec:
                out.append(dict(rec, host=lr.host))
        return out

    def maybe_preempt(self, lr: LaneRt, active: str) -> None:
        """Pre-emptive move while the active account still has headroom; the
        target is confirmed with a fresh read like any other swap."""
        cfg, ls = self.cfg, lr.ls
        choice = preempt_target(cfg, ls, self.pool(lr), active)
        if not choice:
            return
        try:
            path = get_account(cfg, choice[0]).cred_path
        except CcrollError:
            return
        self.submit(lr.key, f"checking {choice[0]} for {lr.host}", usage_for, path, True, choice[0],
                    urgent=True,
                    then=lambda fresh, e: self.on_preempt_read(lr, active, choice, fresh, e))

    def on_preempt_read(self, lr: LaneRt, active: str, choice: tuple, fresh, e) -> None:
        cfg, ls = self.cfg, lr.ls
        if e is not None:
            if not isinstance(e, Exception):
                raise e
            return
        target, why = choice
        if fresh.error or not self.still(lr, active, auto=True) or target in self.taken(lr):
            return                        # unreadable, or the fleet moved meanwhile
        self.adopt_reads({target: fresh})
        seen = self.seen({target: fresh})[target]    # judged as the choice was made
        if is_exhausted(seen, cfg) or not comfortable(seen, cfg, preload_estimate(ls)):
            return
        pool = dict(self.pool(lr), **{target: seen})
        if preempt_target(cfg, ls, pool, active) != choice:
            return                        # the fresh read changed the picture
        self.swap(lr, target, why, fresh, preemptive=True, verb="moved early to")

    def manual_rotate(self, lr: LaneRt, reason: str) -> None:
        """[r] on the master for its own lane, or a client asking for its own.
        While the lane has something in flight the request is not dropped:
        a swap already under way is said to be, anything else (a poll, the
        reads of an automatic rotation) is waited for and the rotation then
        starts (`step`)."""
        ls = lr.ls
        hold = self.hold_window(lr)
        if hold:
            # [r] ends the hold for this range: the rotation that follows is
            # the ordinary one, and no re-park until the next day's range
            ls["peak_released"] = hold[0]
            ls["peak_hold"] = None
            add_event(ls, "peak-hour hold ended by keypress")
            self.clear_hold_notice(lr)
        if ls.get("pending"):
            lr.notice = (f"the new login for {ls['pending'].get('to')} is being handed over — "
                         f"rotate once it has landed" if ls["pending"].get("renew")
                         else f"a swap to {ls['pending'].get('to')} is already under way")
            return
        what = self.tasks.get(lr.key)
        if what and what.startswith(("swapping", "preparing")):
            lr.notice = f"a rotation is already under way ({what})"
            return
        if not self.lane_free(lr):
            lr.want_rotate = reason
            lr.notice = f"rotation queued — it starts once {what or 'the live login is checked'} is done"
            return
        self.start_rotation(lr, reason, auto=False)

    def assign(self, lr: LaneRt) -> None:
        self.start_rotation(lr, "first account for this host", auto=True, first=True)

    def swap(self, lr: LaneRt, target: str, reason: str, snapshot: "Usage | None",
             preemptive: bool = False, parking: float | None = None, verb: str = "rotated to") -> None:
        """Move a lane to `target`.  The target is claimed first, so no scan
        refreshes it while the swap prepares it.  This machine's lane swaps
        on a worker and commits when it is done (`on_local_swapped`); a
        client's is sent the target's credentials once they are prepared,
        and commits when the client reports the swap done (`finish_swap`)."""
        cfg, ls = self.cfg, lr.ls
        try:
            acc = get_account(cfg, target)
        except CcrollError as e:
            lr.notice = f"rotation failed: {e}"
            add_event(ls, lr.notice)
            save_state(cfg, ls)
            return
        self.claims[target] = lr.host
        self.guard()
        prev = ls.get("active")
        args = (lr, prev, target, reason, snapshot, preemptive, parking, verb)
        if lr.local:
            # live tokens of an account logged in afresh since are the login
            # before: never harvested over the new one
            leaving = None if ls.get("relogin") == prev else prev
            ok = self.submit(lr.key, f"swapping to {target}", swap_live, cfg, leaving, acc, urgent=True,
                             then=lambda v, e: self.on_local_swapped(*args, v, e))
        else:
            ok = self.submit(lr.key, f"preparing {target} for {lr.host}", prepare_creds, cfg, acc,
                             urgent=True, then=lambda v, e: self.on_prepared(*args, v, e))
        if not ok:
            self.claims.pop(target, None)
            return
        lr.notice = f"swapping to {target} …"

    def swap_failed(self, lr: LaneRt, e) -> None:
        if not isinstance(e, (CcrollError, OSError)):
            raise e
        lr.notice = f"rotation failed: {e}"
        add_event(lr.ls, lr.notice)
        save_state(self.cfg, lr.ls)

    def on_local_swapped(self, lr: LaneRt, prev, target, reason, snapshot, preemptive, parking,
                         verb, v, e) -> None:
        self.claims.pop(target, None)
        cfg, ls = self.cfg, lr.ls
        if e is not None:
            self.swap_failed(lr, e)
            return
        creds, old, note = v
        detail = commit_swap(cfg, ls, target, reason, snapshot, preemptive)
        if login_tag(oauth_of(creds)) != stored_tag(cfg, target):
            # a re-login was filed as the swap read the store
            set_relogin(ls, target, login_tag(oauth_of(creds)))
        if note:
            add_event(ls, note)
        self.remember_swap_read(target, snapshot)
        self.monitor.note_own_write()
        if parking is not None:
            ls["swap_snapshot"] = None
            ls["peak_hold"] = parking
        save_state(cfg, ls)
        lr.notice = f"{verb} {target} ({detail})"
        lr.next_poll = 0.0
        # the re-check a moment later, as a deadline: nothing waits for it,
        # but this machine's live file is not judged until it has run
        self.reassert = (creds, old, target)
        self.at(now() + SWAP_VERIFY_DELAY_S, self.start_reassert)

    def start_reassert(self) -> None:
        if self.reassert is None:
            return
        creds, old, target = self.reassert[:3]
        if not self.submit("reassert", "re-checking the swap", reassert_live, self.cfg, creds, old,
                           target, then=self.on_reasserted):
            self.at(now() + SWAP_VERIFY_DELAY_S, self.start_reassert)

    def on_reasserted(self, again, e) -> None:
        done, self.reassert = self.reassert, None
        if e is not None and not isinstance(e, OSError):
            raise e
        if again:
            add_event(self.local.ls, "re-asserted swap over a concurrent write")
            save_state(self.cfg, self.state)
        if done is not None and len(done) > 3:    # a hand-over's re-check
            self.renew_rechecked(self.local, done[2], login_tag(oauth_of(done[0])), live_tag(self.cfg))
        self.monitor.note_own_write()

    def on_prepared(self, lr: LaneRt, prev, target, reason, snapshot, preemptive, parking,
                    verb, creds, e) -> None:
        self.claims.pop(target, None)
        cfg, ls = self.cfg, lr.ls
        if e is not None:
            self.swap_failed(lr, e)
            return
        if lr.conn is None or ls.get("active") != prev or ls.get("pending"):
            lr.notice = ""                # the link went or the lane moved meanwhile: decided afresh
            return
        sid = f"{lr.host}-{int(now() * 1000):x}"
        # `login`: which login was sent, should the account be logged in
        # afresh before this lands (`mark_relogin`) — or have been just now
        ls["pending"] = {"id": sid, "to": target, "reason": reason, "preemptive": preemptive,
                         "parking": parking, "verb": verb, "t": now(),
                         "login": login_tag(oauth_of(creds))}
        if ls["pending"]["login"] != stored_tag(cfg, target):
            set_relogin(ls, target, ls["pending"]["login"])
        issue_login(cfg, target, ls["pending"]["login"])
        self.guard()
        lr.pending_snapshot = snapshot
        lr.conn.send({"type": "swap", "id": sid, "to": target, "credentials": creds,
                      "identity": stored_identity(cfg, target)})
        lr.notice = f"swapping to {target} …"
        save_state(cfg, ls)

    def finish_swap(self, lr: LaneRt, pend: dict, result: dict) -> None:
        ls = lr.ls
        ls["pending"] = None
        if not result.get("ok"):
            lr.notice = f"rotation failed: {result.get('error') or 'the client could not swap'}"
            add_event(ls, lr.notice)
            save_state(self.cfg, ls)
            return
        target = pend["to"]
        ls["bare"] = False
        detail = commit_swap(lr.cfg, ls, target, pend.get("reason") or "", lr.pending_snapshot,
                             bool(pend.get("preemptive")))
        self.remember_swap_read(target, lr.pending_snapshot)
        lr.pending_snapshot = None
        if result.get("identity_note"):
            add_event(ls, result["identity_note"])
        if result.get("reasserted"):
            add_event(ls, "re-asserted swap over a concurrent write")
        if pend.get("parking") is not None:
            ls["swap_snapshot"] = None
            ls["peak_hold"] = pend["parking"]
        lr.notice = f"{pend.get('verb') or 'rotated to'} {target} ({detail})"
        save_state(self.cfg, ls)
        lr.next_poll = 0.0

    # --- a re-login of a lane's account ---------------------------------------
    def maybe_renew(self, lr: LaneRt) -> None:
        """A lane marked as running the login before a re-login (`relogin`)
        is handed the store's: written to this machine's live file, or sent
        to a client as a swap to the account it is already on — the message
        every client knows, carried out as any swap is.  It is not a
        rotation: nothing is committed, no signal goes out, and the sessions
        see what a token refresh shows them, a credentials file that
        changed.  Paused or not: this decides nothing about which account.

        Only ever to a lane whose tokens cannot come from the store's login
        (I1) — which a marked lane's cannot, until a hand-over to it goes
        out; one left in doubt (`relogin_lost`) is sent nothing more."""
        cfg, ls = self.cfg, lr.ls
        settle_relogin(ls)
        name = ls.get("relogin")
        if not name or ls.get("relogin_lost") or ls.get("active") != name or ls.get("pending") \
                or not lr.online() or not self.lane_free(lr) or now() < lr.renew_at:
            return
        try:
            acc = get_account(cfg, name)
        except CcrollError:
            return
        if lr.local:
            live = live_tag(cfg)
            if live == stored_tag(cfg, name):
                self.renewed(lr, name)    # written already, by a run that ended before saying so
                return
            tried, ls["relogin_try"] = ls.get("relogin_try"), None
            if tried and live != tried:
                # a write the last run began and never recorded, and the live
                # file is neither what it set out to replace nor the store's
                self.renew_lost(lr, name, {"login": stored_tag(cfg, name)})
                return
            # written ahead of the write, as a client's swap is (`client_swap_write`)
            ls["relogin_try"] = ls["relogin_was"] = live
            save_state(cfg, ls)
            self.submit(lr.key, f"renewing the login of {name}", renew_live, cfg, acc, urgent=True,
                        then=lambda v, e: self.on_local_renewed(lr, name, v, e))
        else:
            self.submit(lr.key, f"preparing the new login of {name} for {lr.host}", prepare_creds,
                        cfg, acc, urgent=True, then=lambda v, e: self.on_renew_prepared(lr, name, v, e))

    def renew_failed(self, lr: LaneRt, name: str, why) -> None:
        """Tried again at the lane's own cadence; the mark stays."""
        lr.renew_at = now() + self.cfg.interval
        note = f"new login for {name} not handed over yet: {why}"
        if note != lr.notice:
            add_event(lr.ls, note)
        lr.notice = note
        save_state(self.cfg, lr.ls)

    def renewed(self, lr: LaneRt, name: str) -> None:
        clear_relogin(lr.ls)
        lr.notice = f"now on the new login for {name}"
        add_event(lr.ls, lr.notice)
        save_state(self.cfg, lr.ls)

    def renew_lost(self, lr: LaneRt, name: str, lost: dict) -> None:
        """I3: a hand-over went out and it cannot be told whether the lane
        took it — its tokens are neither the ones sent nor the ones it was
        known to run.  Sending again could roll its login back, filing what
        it reports could put the store back on the old one: neither is done,
        the account stays held, and the owner is told what settles it — a
        login filed afresh, which no lane can be running (`mark_relogin`)."""
        lr.ls["relogin_lost"] = lost
        lr.notice = ""
        add_event(lr.ls, f"cannot tell whether {name} took its new login here (the hand-over was "
                         f"interrupted) — run `ccroll add` for {name} again")
        save_state(self.cfg, lr.ls)

    def on_local_renewed(self, lr: LaneRt, name: str, v, e) -> None:
        lr.ls["relogin_try"] = None
        if e is not None:
            if not isinstance(e, (CcrollError, OSError)):
                raise e
            self.renew_failed(lr, name, e)    # nothing was written: both writes are atomic
            return
        creds, old = v
        self.monitor.note_own_write()
        if login_tag(oauth_of(creds)) == stored_tag(self.cfg, name):
            self.renewed(lr, name)
        else:                             # a newer one still was filed meanwhile: it follows
            lr.ls["relogin_was"] = login_tag(oauth_of(creds))
            save_state(self.cfg, lr.ls)
        # the same re-check a swap is owed: a refresh of the login before,
        # finishing just now, must not be written back over this
        self.reassert = (creds, old, name, True)
        self.at(now() + SWAP_VERIFY_DELAY_S, self.start_reassert)

    def renew_rechecked(self, lr: LaneRt, name: str, sent: str | None, seen: str | None) -> None:
        """What the re-check a moment after this machine's hand-over found
        live (`seen`), against what was written (`sent`).  Other tokens — neither
        those nor the ones replaced, which the re-check itself writes over —
        are a refresh that landed in between: of the new login, or of the
        one before, finishing late.  Which, cannot be told (I3) — unless the
        store holds a login filed since, which both are older than."""
        ls = lr.ls
        if seen == sent or ls.get("active") != name:
            return
        if ls.get("relogin") == name:     # a newer login waits for it: this is what it runs
            ls["relogin_was"] = seen
            save_state(self.cfg, ls)
            return
        set_relogin(ls, name, None)
        self.renew_lost(lr, name, {"login": sent})

    def on_renew_prepared(self, lr: LaneRt, name: str, creds, e) -> None:
        ls = lr.ls
        if e is not None:
            if not isinstance(e, (CcrollError, OSError)):
                raise e
            self.renew_failed(lr, name, e)
            return
        if lr.conn is None or ls.get("active") != name or ls.get("relogin") != name or ls.get("pending"):
            return                        # the link went or the lane moved meanwhile: decided afresh
        sid = f"{lr.host}-{int(now() * 1000):x}"
        ls["pending"] = {"id": sid, "to": name, "renew": True, "t": now(),
                         "login": login_tag(oauth_of(creds))}
        issue_login(self.cfg, name, ls["pending"]["login"])
        lr.conn.send({"type": "swap", "id": sid, "to": name, "credentials": creds,
                      "identity": stored_identity(self.cfg, name)})
        lr.notice = f"handing {lr.host} the new login for {name} …"
        save_state(self.cfg, ls)

    def finish_renew(self, lr: LaneRt, pend: dict, result: dict) -> None:
        """The client's answer to a hand-over.  The tokens it returns are the
        login before and are filed nowhere; the mark goes when what it was
        sent is still what the store holds."""
        ls, name = lr.ls, pend["to"]
        ls["pending"] = None
        if not result.get("ok"):          # not written: it runs what it ran
            self.renew_failed(lr, name, result.get("error") or "the client could not write it")
            return
        lr.notice = ""
        if result.get("reasserted"):
            add_event(ls, "re-asserted the new login over a concurrent write")
        # a client that says what its own re-check left live (by tag): other
        # tokens than it wrote are a refresh that landed in between, of the
        # new login or of the one before — which, cannot be told (I3)
        sent = pend.get("login")
        seen = result.get("live") if isinstance(result.get("live"), str) and result.get("live") else sent
        if sent != stored_tag(self.cfg, name):
            ls["relogin_was"] = seen      # a newer one still was filed meanwhile: it follows
        elif seen == sent:
            self.renewed(lr, name)
        else:
            self.renew_lost(lr, name, {"login": sent})
        save_state(self.cfg, ls)

    def renew_unanswered(self, lr: LaneRt, pend: dict, holds: str | None, tag: str | None,
                         swaps: dict | None) -> None:
        """A hand-over whose answer never came, and the host is back: did it
        take the login?  Told from what is known, or not at all (I3).
        `tag`: the tokens it says it runs.  `swaps`: what a client that
        writes its swaps down ahead (`Client.recover`) says of them — it
        would have brought the result of any it carried out, so one it does
        not name as in doubt never began."""
        ls, name, sent = lr.ls, pend["to"], pend.get("login")
        if holds != name:
            return                        # off the account: the mark goes with it (`settle_relogin`)
        if sent != stored_tag(self.cfg, name):
            # the store holds another login than the one sent: when that is a
            # login filed since, and unsent, whatever the host took is older
            if not unissued(self.cfg, name):
                self.renew_lost(lr, name, {"id": pend.get("id"), "login": sent})
            return
        if tag == sent:
            return                        # it runs it: `adopt_login` drops the mark
        if swaps is not None:
            if swaps.get("unsure") != pend.get("id"):
                return                    # never begun there: sent again
        elif tag and tag == ls.get("relogin_was"):
            return                        # the very tokens it ran before: not written, sent again
        self.renew_lost(lr, name, {"id": pend.get("id"), "login": sent})

    def marked_lines(self, name: str, marked: list) -> tuple[str, list]:
        """The lanes `mark_relogin` marked, set going: (what the command
        prints about them, their hosts)."""
        hosts, said = [], []
        for host in marked:
            lr = self.local if host is None else self.remote.get(host)
            if lr is None:
                continue
            lr.renew_at = 0.0
            hosts.append(lr.host)
            add_event(lr.ls, f"new login for {name} filed — " + (
                "handing it over" if lr.online() else "handed over once this host links"))
            said.append(relogin_line(name, lr.host, lr.local, lr.online()))
        return " · ".join(said), hosts

    def file_relogin(self, name: str, creds: dict | None) -> tuple[bool, str, list]:
        """`ccroll add` logged an account of the store in afresh.  The login
        is filed here, by the master, in the same turn that marks the lanes
        running the one before — under the account's locks, which
        `take_messages` holds — so no report of theirs can land in between
        and be filed over it.  (done, a line for the command to print, the
        hosts marked.)"""
        oauth = oauth_of(creds)
        if not oauth or name not in {acc.name for acc in self.accounts}:
            return False, f"{name} is not an account of this store", []
        path = os.path.join(self.cfg.root, name, CRED_FILE)
        prior = stored_tag(self.cfg, name)
        try:
            file_unissued(path, creds, wait=False)    # held already: taken by `take_messages`
        except (CcrollError, OSError) as e:
            return False, str(e), []
        ends = oauth.get("refreshTokenExpiresAt")
        if isinstance(ends, (int, float)):
            self.login_ends[name] = ends / 1000.0
        said, hosts = self.marked_lines(name, mark_relogin(
            self.state, name, login_tag(oauth), prior, live_tag(self.cfg)))
        return True, said, hosts

    def file_added(self, name: str, creds: dict | None, profile: str | None) -> tuple[bool, str, list]:
        """`ccroll add` logged in an account the store does not hold.  Its
        login is moved into the store here, by the master, in the turn that
        records it as unsent (`unissued`) and marks a lane already live on
        that account — so that lane's next report, an older login of it, is
        never filed over this one.  (done, a line for the command to print,
        the hosts marked.)"""
        oauth = oauth_of(creds)
        if not oauth or not NAME_RE.match(name):
            return False, f"{name!r} with these credentials is not usable as an account", []
        if os.path.isfile(os.path.join(self.cfg.root, name, CRED_FILE)):
            return False, f"{name} is in the store already", []
        try:
            place_login(self.cfg, name, creds, profile, wait=False)
        except (CcrollError, OSError) as e:
            return False, str(e), []
        self.accounts[:] = list_accounts(self.cfg)
        ends = oauth.get("refreshTokenExpiresAt")
        if isinstance(ends, (int, float)):
            self.login_ends[name] = ends / 1000.0
        said, hosts = self.marked_lines(name, mark_relogin(
            self.state, name, login_tag(oauth), None, live_tag(self.cfg)))
        return True, said, hosts

    # --- this machine's live file ---------------------------------------------
    def check_live(self) -> None:
        """A change to the live file nobody here made — the CLI's own token
        refresh, or a /login by hand — is named by its profile on a worker,
        and applied (`LiveMonitor.apply`) once it is.  Not while this lane
        has work in flight: its own swap writes that file."""
        if self.busy(self.local) or self.live_unsettled():
            return
        oauth = self.monitor.changed()
        if oauth is None:
            return
        st = self.state
        active = st.get("active")
        # tokens of an account logged in afresh since are named, never filed
        self.submit("live-id", "naming the live login", identify_live, self.cfg,
                    oauth["accessToken"], active, st["emails"].get(active),
                    st.get("relogin") != active, urgent=True,
                    then=lambda email, e: self.on_live_named(oauth, email, e))

    def on_live_named(self, oauth: dict, v, e) -> None:
        if e is not None:
            raise e
        email, note = v
        if note:
            add_event(self.state, note)
        msg = self.monitor.apply(oauth, email)
        if msg:
            self.local.notice = msg

    # --- the link ------------------------------------------------------------
    def take_messages(self) -> None:
        """Apply what the links sent, in order per link.  A message that
        files an account's credentials or claims it for a host (a hello, a
        creds report, a swap result) is applied only while that account's
        locks can be had at once — never mid-way through a worker's refresh
        of it, and never with a wait: when they cannot, it stays in the
        backlog for the next turn, with everything after it from the same
        link.  Holding them, the change of who holds what reaches the
        workers (`guard`) before any of them can look again."""
        waiting, self.backlog = self.backlog, []
        stalled = set()
        for c, msg in waiting:
            if c in stalled:
                self.backlog.append((c, msg))
                continue
            with try_hold(self.msg_paths(msg)) as held:
                if not held:
                    stalled.add(c)
                    self.backlog.append((c, msg))
                    continue
                self.handle_message(c, msg)
                self.guard()

    def msg_paths(self, msg) -> list:
        """The store credentials a message would write, or change the owner of."""
        if not isinstance(msg, dict):
            return []
        kind, names = msg.get("type"), []
        if kind == "hello":
            names = [msg.get("holds")] + [r.get("from") for r in (msg.get("returns") or [])
                                          if isinstance(r, dict)]
        elif kind == "creds":
            names = [msg.get("email")]
        elif kind == "note":
            names = [msg.get("relogin"), msg.get("added")]
        elif kind == "swapped":
            names = [msg.get("from")]
        return [os.path.join(self.cfg.root, n, CRED_FILE) for n in names
                if isinstance(n, str) and NAME_RE.match(n)]

    def handle_message(self, c: Conn, msg: dict | None) -> None:
        """One message, and a link that sends one this master cannot act on
        is closed — never the master brought down by it."""
        try:
            if msg is not None and msg.get("type") == "garbled":
                raise ValueError(msg.get("why") or "a line that is not a JSON object")
            self.on_message(c, msg)
        except Exception as e:            # noqa: BLE001 — a peer's bad input, whatever it is
            who = c.lane.host if c.lane is not None else "a link"
            add_event(self.state, f"{who}: link closed — unusable message ({type(e).__name__}: "
                                  f"{str(e)[:60]})")
            c.send({"type": "error", "fatal": False, "msg": "the master could not use a message"})
            c.flush()
            if self.server is not None:
                self.server.drop(c)
            self.on_disconnect(c)
            save_state(self.cfg, self.state)

    def on_message(self, c: Conn, msg: dict | None) -> None:
        if msg is None:
            self.on_disconnect(c)
            return
        c.heard = now()
        if msg.get("v") != PROTO_V:
            who = msg.get("host") or "a client"
            c.send({"type": "error", "fatal": True,
                    "msg": f"protocol v{msg.get('v')} is not the master's v{PROTO_V} — "
                           f"run the same ccroll version on both machines"})
            c.closing = True
            add_event(self.state, f"{who}: link refused — it speaks protocol v{msg.get('v')}, "
                                  f"the master v{PROTO_V}")
            return
        kind = msg.get("type")
        if kind == "release":
            self.on_release(c, str(msg.get("host") or ""))
            return
        if kind == "remove":
            self.on_remove(c, str(msg.get("name") or ""))
            return
        if kind == "note":
            self.on_note(c, msg)
            return
        if kind == "hello":
            self.on_hello(c, msg)
            return
        lr = c.lane
        if lr is None or lr.conn is not c:
            c.send({"type": "error", "fatal": True, "msg": "no hello on this link"})
            c.closing = True
            return
        if kind == "beat":
            self.take_beat(c, msg)
        elif kind == "creds":
            email, pend = _str(msg.get("email")), lr.ls.get("pending") or {}
            if pend.get("unsure") and email:
                # the swap its host could not vouch for (`on_hello`): the login
                # it now names says whether it was written
                if email == pend.get("to"):
                    self.finish_swap(lr, pend, {"ok": True})
                else:
                    lr.ls["pending"] = None
                    add_event(lr.ls, f"swap to {pend.get('to')} never reached this host — it is on {email}")
            self.adopt_login(lr, email, _obj(msg.get("credentials")), True)
        elif kind == "swapped":
            self.on_swapped(lr, msg)
        elif kind == "rotate":
            self.manual_rotate(lr, f"manual (keypress on {lr.host})")

    def take_beat(self, c: Conn, msg: dict) -> None:
        for key in ("cols", "rows", "interval"):
            if isinstance(msg.get(key), int) and msg[key] > 0:
                setattr(c, key, msg[key])
        if "color" in msg:
            c.color = bool(msg["color"])
        if "sessions" in msg:
            c.sessions = msg["sessions"] if isinstance(msg["sessions"], int) else None

    def on_hello(self, c: Conn, msg: dict) -> None:
        host = str(msg.get("host") or "").strip()
        if not host or len(host) > 64 or not host.isprintable():
            c.send({"type": "error", "fatal": True, "msg": "the client sent no usable host name"})
            c.closing = True
            return
        if host == self.host:
            c.send({"type": "error", "fatal": True,
                    "msg": f"host name {host!r} is the master's own — start the client with --name"})
            c.closing = True
            return
        holds, creds = _str(msg.get("holds")), _obj(msg.get("creds"))
        returns = msg.get("returns") or []
        if not isinstance(returns, list) or not all(isinstance(r, dict) for r in returns):
            raise ValueError("returns must be a list of objects")
        for r in returns:                 # checked before anything is recorded for the host
            _str(r.get("id")), _str(r.get("from")), _obj(r.get("from_credentials"))
        machine = _str(msg.get("machine"))
        lr = self.remote.get(host)
        known = lr.ls.get("machine") if lr is not None else None
        if lr is not None and machine and known and machine != known \
                and (lr.conn is not None or lr.ls.get("active") or lr.ls.get("pending")):
            # two machines under one name would take turns replacing each
            # other's link, and each hello would say a different login is live
            where = "is linked" if lr.conn is not None else f"holds {lr.ls.get('active') or 'a swap'}"
            c.send({"type": "error", "fatal": True,
                    "msg": f"another machine named {host!r} {where} on this master — start this one "
                           f"with --name, or `ccroll release {host}` if that machine is gone"})
            c.closing = True
            add_event(self.state, f"refused a second machine calling itself {host}")
            return
        if machine and holds:
            # the same machine back under a new --name, on the login its old
            # name still holds: that hold is this link's, not a second machine's
            for old_host, old in list(self.remote.items()):
                if old_host != host and old.conn is None and old.ls.get("machine") == machine \
                        and old.ls.get("active") == holds and not old.ls.get("pending"):
                    del self.remote[old_host]
                    self.state["lanes"].pop(old_host, None)
                    add_event(self.state, f"{old_host} is now called {host} — its hold on {holds} moves with it")
        lr = lr or self.remote_lane(host)
        if machine:
            lr.ls["machine"] = machine
        if lr.conn is not None and lr.conn is not c:
            # the host linked again while its old link still looked open — a
            # half-open one left by a network split, say: the new link is the
            # one its machine is on.  The old one is told (if it can still
            # hear) and closed now, not left to drain into a peer that may
            # never read again.
            old = lr.conn
            old.lane = None
            old.send({"type": "error", "fatal": True, "msg": "replaced by a newer link from this host"})
            old.flush()
            self.server.drop(old)
            add_event(lr.ls, "linked again — the previous link was still open, closed it")
        lr.conn, c.lane = c, lr
        self.take_beat(c, msg)
        ls = lr.ls
        ls["signal"] = bool(msg.get("signal", True))
        lr.cfg.signal = ls["signal"]
        was = ls.get("offline_since")
        ls["offline_since"] = None
        # results that never got their ack come first: they carry the newest
        # tokens of the accounts this host left
        for result in returns:
            self.on_swapped(lr, result, reply=False)
        # a client that writes its swaps down ahead says which are under way
        # there right now, and which one it began and cannot vouch for
        swaps = msg.get("swaps") if isinstance(msg.get("swaps"), dict) else None
        under_way = (swaps or {}).get("open")
        unverified = bool(msg.get("unverified"))
        pend = ls.get("pending")
        if pend and isinstance(under_way, list) and pend.get("id") in under_way:
            pass                          # being carried out as it links: its result follows
        elif pend and pend.get("renew"):
            # a hand-over with no result: did it land?
            ls["pending"] = None
            self.renew_unanswered(lr, pend, holds,
                                  None if unverified else login_tag(oauth_of(creds)), swaps)
        elif pend:
            if holds == pend.get("to"):
                self.finish_swap(lr, pend, {"ok": True})   # it landed; its report was lost
            elif swaps is not None and swaps.get("unsure") == pend.get("id") and (unverified or not holds):
                # begun there, and the host can neither tell whether it was
                # written nor name its login just now: both accounts stay
                # held until it can (its next `creds`, or hello)
                ls["pending"] = dict(pend, unsure=True)
            else:
                ls["pending"] = None
                add_event(ls, f"swap to {pend.get('to')} never reached this host — "
                              f"it stays on {holds or 'no account'}")
        self.adopt_login(lr, holds, creds, bool(msg.get("live")), unverified)
        add_event(ls, "linked" + (f" (offline since {fmt_clock(was)})" if was else ""))
        c.last_frame = None
        c.send({"type": "welcome", "host": host, "master": self.host})
        save_state(self.cfg, self.state)

    def on_swapped(self, lr: LaneRt, result: dict, reply: bool = True) -> None:
        """A client's swap result.  Only the swap still pending is acted on:
        a result seen before (resent because its ack was lost) was filed
        then, and filing its tokens again could undo a refresh made since."""
        _str(result.get("id")), _str(result.get("from")), _obj(result.get("from_credentials"))
        _str(result.get("error")), _str(result.get("identity_note"))
        pend = lr.ls.get("pending") or {}
        lost = lr.ls.get("relogin_lost") or {}
        if pend and pend.get("id") == result.get("id") and pend.get("renew"):
            self.finish_renew(lr, pend, result)
        elif pend and pend.get("id") == result.get("id"):
            name = result.get("from")
            # the account left, with the newest tokens the client had for it —
            # unless another lane is on it, whose own copy is the live one, or
            # it was logged in afresh since, and these are the login before
            if result.get("ok") and name and name not in self.holdings(lr) \
                    and name != lr.ls.get("relogin") \
                    and not behind_unissued(self.cfg, name,
                                            login_tag(oauth_of(result.get("from_credentials")))):
                self.store_creds(name, result.get("from_credentials"))
            self.finish_swap(lr, pend, result)
        elif result.get("id") and lost.get("id") == result.get("id") and lr.ls.get("relogin"):
            # the answer, after all, to a hand-over given up as in doubt
            name = lr.ls["relogin"]
            if not result.get("ok"):
                lr.ls["relogin_lost"] = None       # not written: it is sent again
            elif lost.get("login") == stored_tag(self.cfg, name):
                self.renewed(lr, name)
            save_state(self.cfg, lr.ls)
        if reply and lr.conn:
            lr.conn.send({"type": "ack", "id": result.get("id")})

    def adopt_login(self, lr: LaneRt, email: str | None, creds: dict | None, live: bool,
                    unverified: bool = False) -> None:
        """What a client says its live login is.  Its report wins: it is what
        that machine's sessions are actually running on.

        `unverified`: the client could not name its live login just now (the
        profile read failed after its CLI refreshed the tokens) and `email`
        is only the last one it knew.  That keeps the account held — freeing
        it would let this master refresh it, rotating the token out from
        under that machine's sessions — but files no credentials: they are
        not known to be that account's."""
        ls = lr.ls
        prev = ls.get("active")
        note, stray = None, None
        tag = login_tag(oauth_of(creds))
        if unverified and email:
            if email != prev and email in {acc.name for acc in list_accounts(self.cfg)} \
                    and email not in self.holdings(lr):
                ls["active"], ls["active_since"], ls["bare"] = email, now(), False
            note = f"live login there not confirmed yet — {ls.get('active') or email} stays held"
            if note != ls.get("login_note"):
                add_event(ls, note)
            ls["login_note"] = note
            settle_relogin(ls)
            save_state(self.cfg, self.state)
            return
        if not email:
            ls["active"] = None
            ls["bare"] = not live
            if live:
                note = "an unknown login is live there — this host is not rotated until it is one of the store's"
            elif prev:
                note = f"{prev} is no longer live there"
        elif email not in {acc.name for acc in list_accounts(self.cfg)}:
            ls["active"], ls["bare"] = None, False
            # which account, and on which tokens, should `ccroll add` file it
            stray = {"email": email, "tag": tag}
            note = f"live login {email} is not in the store — this host is not rotated (add it on the master)"
        else:
            ls["bare"] = False
            other = self.holdings(lr).get(email)
            if other is None and ls.get("relogin") != email \
                    and behind_unissued(self.cfg, email, tag):
                # the store's login of it has left the store for nobody: this
                # host, which nothing said was on the account, runs an older one
                set_relogin(ls, email, tag)
                lr.renew_at = 0.0
                add_event(ls, f"runs an older login of {email} than the one `ccroll add` filed — "
                              f"it is handed the store's")
            if ls.get("relogin") == email:
                # an account logged in afresh since: what this host runs is
                # filed nowhere (`maybe_renew` hands it the new login) — unless
                # it is the store's own, handed over with the result lost
                if tag and tag == stored_tag(self.cfg, email) and not ls.get("pending"):
                    self.renewed(lr, email)
                elif tag:
                    ls["relogin_was"] = tag
            if other is None and ls.get("relogin") != email:
                self.store_creds(email, creds)
            if prev != email:
                ls["active"] = email
                ls["active_since"] = now()
                note = f"live login is {email}" + (f" (was {prev})" if prev else "")
            if other:
                note = f"⚠ {email} is live on {other} too"
        if note and note != ls.get("login_note"):
            add_event(ls, note)
        ls["login_note"] = note
        ls["stray"] = stray
        settle_relogin(ls)
        save_state(self.cfg, self.state)

    def on_disconnect(self, c: Conn) -> None:
        lr = c.lane
        if lr is None or lr.conn is not c:
            return
        lr.conn, c.lane = None, None
        ls = lr.ls
        ls["offline_since"] = now()
        held = ls.get("active")
        add_event(ls, "link lost" + (f" — keeps {held} until it links again or "
                                     f"`ccroll release {lr.host}`" if held else ""))
        save_state(self.cfg, self.state)

    def on_release(self, c: Conn, host: str) -> None:
        lr = self.remote.get(host)
        if lr is None:
            ok, text = False, f"no client host {host!r} is known here"
        elif lr.conn is not None:
            ok, text = False, f"{host} is linked right now — only an offline host can be released"
        else:
            held = lr.ls.get("active") or (lr.ls.get("pending") or {}).get("to")
            del self.remote[host]
            self.state["lanes"].pop(host, None)
            text = f"released {host}" + (f" — {held} is free for the other hosts" if held else "")
            ok = True
            add_event(self.state, text + " (by command)")
            save_state(self.cfg, self.state)
        c.send({"type": "released", "ok": ok, "msg": text})
        c.closing = True

    def on_remove(self, c: Conn, name: str) -> None:
        """`ccroll remove` while this master runs: the store is its own, so it
        makes the move — never while a lane is on the account or a swap has
        claimed it, and only with the account's locks free (no refresh of it
        in flight).  The rename is all it does here; `--purge` deletes the
        moved dir in the command, off this thread."""
        ok, dest, text = False, None, None
        holder = self.holdings().get(name) or self.claims.get(name)
        if holder is not None:
            text = removal_blocker(name, holder, local=holder == self.host)
        else:
            with try_hold([os.path.join(self.cfg.root, name, CRED_FILE)]) as held:
                if not held:
                    text = f"{name} is being refreshed or read right now — try again in a moment"
                else:
                    try:
                        dest = stash_account(self.cfg, name)
                        ok, text = True, f"account removed: {name}"
                    except (CcrollError, OSError) as e:
                        text = str(e)
        if ok:
            self.accounts[:] = list_accounts(self.cfg)
            self.usages.pop(name, None)
            self.last_good.pop(name, None)
            self.seed_view.pop(name, None)
            self.login_ends.pop(name, None)
            add_event(self.state, text + " (by command)")
            save_state(self.cfg, self.state)
        c.send({"type": "removed", "ok": ok, "msg": text, "dest": dest})
        c.closing = True

    def on_note(self, c: Conn, msg: dict) -> None:
        """A local command's line for the log — and, from `ccroll add` and
        `ccroll adopt`, the account it filed, and from `adopt` that it is the
        live login here: the running master owns state.json and rewrites it
        from memory, so a command saving it directly would be undone."""
        text, email, live = _str(msg.get("event")), _str(msg.get("email")), _str(msg.get("live"))
        relogin, creds = _str(msg.get("relogin")), _obj(msg.get("credentials"))
        added, profile = _str(msg.get("added")), _str(msg.get("profile"))
        self.accounts[:] = list_accounts(self.cfg)
        ok, reply, hosts = True, "recorded", []
        if relogin or added:
            ok, reply, hosts = (self.file_relogin(relogin, creds) if relogin
                                else self.file_added(added, creds, profile))
            if not ok:                    # nothing filed, nothing logged: the command is told
                c.send({"type": "noted", "ok": False, "msg": reply})
                c.closing = True
                return
        if email:
            self.state["emails"][email] = email
        if text:
            add_event(self.state, text[:300])
        if live and self.state.get("active") != live:
            other = self.holdings(self.local).get(live)
            if other:
                ok, reply = False, f"{live} is live on {other} — not marked live here"
            elif live in {acc.name for acc in self.accounts}:
                self.state["active"], self.state["active_since"] = live, now()
                self.state["stray"] = None
                settle_relogin(self.state)
                mark_if_behind(self.cfg, self.state, live)
                add_event(self.state, f"live login is {live}")
        save_state(self.cfg, self.state)
        # `relogin` / `added` back: the word that this master filed the login itself
        c.send({"type": "noted", "ok": ok, "msg": reply, "relogin": relogin, "added": added,
                "hosts": hosts})
        c.closing = True

    def push_views(self) -> None:
        """Each linked client is sent its fleet view whenever it changes —
        rendered here at that client's terminal size, with its own lane as
        the one marked — and nothing while it does not."""
        for lr in self.remote.values():
            c = lr.conn
            if c is None:
                continue
            frame = fit_frame(self.render(lr, Ansi(c.color), clock=False, keys=False),
                              c.cols, max(1, c.rows - CLIENT_CHROME_LINES))
            if frame != c.last_frame:
                c.last_frame = frame
                c.send({"type": "view", "frame": frame, "active": lr.ls.get("active"),
                        "paused": self.paused})

    # --- the dashboard -------------------------------------------------------
    def host_cell(self, a: Ansi, lr: "LaneRt | None", going: "LaneRt | None",
                  viewer: LaneRt) -> tuple[str, int]:
        if lr is None:
            if going is None:
                return "", 0
            text = f"→ {going.host}"
            return a.yellow(text), len(text)
        if not lr.online():
            text = f"{lr.host} ✗ offline"
            return a.red(text), len(text)
        text = lr.host
        return (a.cyan(a.bold(text)) if lr is viewer else text), len(text)

    def table_rows(self, viewer: LaneRt, view: dict, a: Ansi) -> list:
        fleet = bool(self.remote)
        on, going = {}, {}
        for lr in self.lanes():
            if lr.ls.get("active"):
                on.setdefault(lr.ls["active"], lr)
            to = (lr.ls.get("pending") or {}).get("to")
            if to and to != lr.ls.get("active"):      # not a re-login's hand-over
                going.setdefault(to, lr)
        rows = []
        for acc in self.accounts:
            lr = on.get(acc.name)
            row = (acc.name, view.get(acc.name), lr is viewer)
            if fleet:
                row += (self.host_cell(a, lr, going.get(acc.name), viewer),)
            rows.append(row)
        if self.local.ls.get("active") is None and oauth_of(read_json(self.cfg.live_path)):
            row = (LIVE_PSEUDO, view.get(LIVE_PSEUDO), viewer.local)
            if fleet:
                row += (self.host_cell(a, self.local, None, viewer),)
            rows.insert(0, row)
        return rows

    def render_hosts(self, viewer: LaneRt, a: Ansi, view: dict) -> list[str]:
        """Every lane on one line: where it runs, what it is on, whether the
        master can reach it, when its account hits a limit at its own burn,
        and when it last swapped."""
        cfg = self.cfg
        cells = [[(a.bold(h), len(h)) for h in
                  ("", "Host", "Live account", "Link", "Next limit at its burn", "Session burn", "Last swap")]]
        for lr in self.lanes():
            ls = lr.ls
            name = ls.get("active")
            mark = ("►", 1) if lr is viewer else ("", 0)
            host = lr.host + (" (master)" if lr.local else "")
            hostc = (a.cyan(a.bold(host)) if lr is viewer else host, len(host))
            if name:
                acct = name
            elif lr.local and oauth_of(read_json(cfg.live_path)):
                acct = LIVE_PSEUDO
            elif ls.get("bare"):
                acct = "(no login yet)"
            else:
                acct = "(unknown login)" if lr.online() else "—"
            to = (ls.get("pending") or {}).get("to")
            if (ls.get("pending") or {}).get("renew"):
                to = None                 # a re-login's hand-over: the same account
            acctc = (acct + a.yellow(f" → {to}"), len(acct) + 3 + len(to)) if to else (acct, len(acct))
            if lr.local:
                link = (a.dim("this machine"), 12)
            elif lr.conn is not None:
                c = lr.conn
                if now() - c.heard > 2 * max(c.interval, 1):
                    text = f"silent since {fmt_clock(c.heard)}"
                    link = (a.yellow(text), len(text))
                else:
                    text = "linked" + (f" · {c.sessions} session{'' if c.sessions == 1 else 's'}"
                                       if c.sessions is not None else "")
                    link = (a.green(text), len(text))
            elif any(isinstance(m, dict) and m.get("type") == "hello" and m.get("host") == lr.host
                     for _, m in self.backlog):
                link = (a.yellow("linking…"), 8)    # its hello waits on an account's lock
            else:
                off = ls.get("offline_since")
                text = f"offline since {fmt_clock(off)}" if off else "offline"
                link = (a.red(text), len(text))
            u = view.get(name) if name else None
            lim, burn = (a.dim("—"), 1), (a.dim("—"), 1)
            if u is not None and not u.error:
                etas = [(eta, label) for _, label, _, _, eta in limit_etas(ls, name, u, cfg)
                        if eta is not None]
                if etas:
                    eta, label = min(etas)
                    dur, dlen = fmt_dur3(a, eta)
                    lim = (f"{label} in ≈" + dur, len(label) + 5 + dlen)
                elif in_grace(ls):
                    lim = (a.dim("post-swap grace"), 15)
                rate = active_burn(ls, name, burn_key(u, cfg))
                if rate is not None:
                    text = f"{rate:.1f}%/h" if rate >= BURN_MIN_RATE else "idle"
                    burn = (text, len(text))
            elif u is not None:
                text = u.error if len(u.error) <= 32 else u.error[:31] + "…"
                lim = (a.yellow(text), len(text))
            last = (fmt_clock(ls["last_swap"]), 8) if ls.get("last_swap") else (a.dim("—"), 1)
            cells.append([mark, hostc, acctc, link, lim, burn, last])
        widths = [max(w for _, w in col) for col in zip(*cells)]
        lines = [a.bold(f"hosts · {len(self.lanes())} lanes")]
        for i, row in enumerate(cells):
            lines.append("  ".join(t + " " * (widths[c] - w) for c, (t, w) in enumerate(row)).rstrip())
            if i == 0:
                lines.append(a.dim("  ".join("─" * w for w in widths)))
        for lr in self.lanes():
            if lr is not viewer and lr.notice:
                lines.append(a.dim(f"  {lr.host}: ") + a.yellow(lr.notice))
        return lines

    def render(self, viewer: LaneRt, a: Ansi, clock: bool = True, keys: bool = True) -> str:
        cfg, ls = self.cfg, viewer.ls
        label = scoped_label_of(self.usages)
        active = ls.get("active")
        fleet = bool(self.remote)
        govern = (f"weekly·all≥{cfg.weekly_threshold:.0f}% / {label.lower()}≥{cfg.scoped_threshold:.0f}%"
                  f" · next by {label.lower() if cfg.mode == 'scoped' else 'weekly·all'}")
        early = (f" · early to next reset when runway>{cfg.preempt_runway / 3600:g}h"
                 + (" +touch" if cfg.touch else "")) if cfg.preempt else ""
        win = peak_window(cfg)
        peak = (a.dim("  ·  ") + a.dim(f"peak hold {fmt_local(cfg, win[0])[:5]}–{fmt_local(cfg, win[1])}")
                if win else "")
        mode = (a.red("rotation PAUSED") if self.paused
                else a.green(f"auto-rotate at session≥{cfg.threshold:.0f}% / {govern} "
                             f"or ≤{cfg.lead:.0f}s from a limit{early}")) + peak
        # what the master is waiting on goes up front: the line is cut to
        # the terminal's width, and this is what explains a pause
        busy = self.busy_text()
        busy = (a.yellow(f"⟳ {busy}") + a.dim("  ·  ")) if busy else ""
        head = a.bold(f"ccroll {CCROLL_VERSION}") + a.dim("  ·  ") + busy + mode
        if clock:
            head += a.dim("  ·  ") + fmt_clock(now())
        role = ""
        if fleet:
            linked = sum(1 for lr in self.remote.values() if lr.conn is not None)
            where = (f"master {self.host}" if viewer.local
                     else f"this host: {viewer.host}  ·  master {self.host}")
            role = a.cyan(where) + a.dim(f"  ·  {linked} of {len(self.remote)} client hosts linked")
        lines = [head, role]
        usages = self.seen(self.usages)
        view = merged_view(usages, self.seen(self.last_good), [lr.ls for lr in self.lanes()],
                           self.cfg.interval,
                           {lr.ls.get("active") for lr in self.lanes() if lr.polling is not None})
        for name, u in self.seed_view.items():
            view.setdefault(name, u)      # last run's samples, until this run reads it
        lines += render_table(a, self.table_rows(viewer, view, a), label)
        if fleet:
            lines += [""] + self.render_hosts(viewer, a, view)
        if active and view.get(active) and not view[active].error:
            # the burn panel and the early-rotation warning read the same
            # projected figures rotation acts on, blackout or not
            lines += [""] + render_burn(a, ls, active, view[active], label)
            soon = about_to_exhaust(ls, active, view[active], cfg)
            if soon:
                lines.append(a.red(f"  ⚠ rotating early: {soon}"))
        n = readable_accounts(self.accounts, self.usages)
        starved = self.starved_lanes(view)
        dry = {s["host"] for s in starved}
        burning = [lr for lr in self.lanes() if lr.ls.get("active")]
        burning = [lr for lr in burning
                   if view.get(lr.ls["active"]) and not view[lr.ls["active"]].error]
        if burning or starved:
            fcs, notes = [], []
            for lr in burning:
                nm, fits, note = lr.ls["active"], None, None
                if lr.host in dry:
                    # held, so burning ~nothing: forecast it at what it burned before
                    fits, note = lane_demand(lr.ls, nm)
                f = fleet_forecast(lr.ls, nm, view[nm], cfg, n, fits=fits,
                                   demand_note=note and f"{lr.host}: {note}")
                if f is None and lr.host in dry:
                    notes.append(f"{lr.host}: no burn measured before it was held — "
                                 "its demand is missing from these figures")
                fcs.append(f)
            fc = combine_forecasts(fcs)
            lines += [""] + render_fleet_fc(a, fc, cfg, n, label, usages=usages,
                                            lanes=max(1, len(burning)), starved=starved,
                                            notes=notes)
        hold = self.hold_window(viewer)
        if hold and active:
            until = blocked_until(view.get(active), cfg)
            held = (f"parked on {active} · refuses requests for {fmt_dur(until - now())}"
                    if until else f"{active} is not refusing requests — looking for an account that is")
            lines += ["", a.inverse(a.yellow(" PEAK-HOUR HOLD ")) + a.yellow(
                f"  {held}  ·  resumes at {fmt_local(cfg, hold[1])} "
                f"(in {fmt_dur(hold[1] - now())}) or on [r]")]
        pool = self.pool(viewer)
        target = pick_target(pool, cfg, exclude=active, preload=preload_estimate(ls),
                             view=landing_view(ls, active))
        if target:
            lines += ["", a.dim("next in line: ") + a.green(target)
                      + a.dim(f"  ({target_reason(pool[target], cfg, label)})")]
        lapsing = sorted((t, n) for n, t in self.login_ends.items() if t - now() < LOGIN_WARN_S)
        if lapsing:
            lines += ["", a.red(f"⚠ {len(lapsing)} login{'s' if len(lapsing) > 1 else ''} "
                              f"expire within {LOGIN_WARN_S / 86400:g}d — renew with `ccroll add`")]
            cells = [f"{n} {'EXPIRED' if t <= now() else fmt_dur(t - now())}" for t, n in lapsing]
            for i in range(0, len(cells), 3):
                lines.append(a.yellow("  " + "  ·  ".join(cells[i:i + 3])))
        for lr in self.lanes():
            if lr.ls.get("relogin_lost") and lr.ls.get("relogin"):
                name = lr.ls["relogin"]
                lines += ["", a.red(f"⚠ {lr.host}: cannot tell whether {name} took its new login "
                                    f"(the hand-over was interrupted)"),
                          a.yellow(f"  nothing is sent to it or filed from it meanwhile — run "
                                   f"`ccroll add` for {name} again")]
        if viewer.notice:
            lines += ["", a.yellow(viewer.notice)]
        events = self.state.get("events", [])[-(6 if fleet else 4):]
        if events:
            lines += ["", a.bold("events")]
            tags = [event_host(self.state, e) or self.host for e in events]
            width = max((len(h) for h in tags), default=0)
            for e, tag in zip(events, tags):
                where = f"{tag:<{width}}  " if fleet else ""
                lines.append(a.dim(f"  {fmt_clock(e[0])}  {where}{e[1]}"))
        if keys:
            lines += ["", a.dim("[q]uit  [r]otate now  [s]can  [p]ause auto-rotate")]
        return "\n".join(lines)

    def busy_text(self) -> str:
        """What is in flight, for the header: the scan's progress first."""
        parts = []
        if self.scan_prog:
            parts.append(f"scanning {self.scan_prog[0]} accounts · {self.scan_prog[1]} read")
        parts += [f"{what}…" for key, what in self.tasks.items() if what and key != "scan"]
        return "  ·  ".join(parts)

    # --- the loop ------------------------------------------------------------
    def step(self) -> None:
        """One turn of everything but the keys and the links: results that
        came back, deadlines that came, then what is due — the scan, each
        lane's poll, the live file, each lane's rotation.  Never waits."""
        self.drain()
        self.run_timers()
        self.guard()
        self.log_trouble()
        if self.quitting:
            return
        if now() >= self.next_scan:
            self.rescan()
        for lr in self.lanes():
            if now() >= lr.next_poll:
                self.poll(lr)
        self.check_live()
        for lr in self.lanes():
            self.maybe_renew(lr)
            if lr.want_rotate and self.lane_free(lr):
                reason, lr.want_rotate = lr.want_rotate, None
                self.manual_rotate(lr, reason)
            else:
                self.maybe_rotate(lr)

    def tick(self) -> float:
        """How long the loop may wait for a key or a message: a second, or
        less when a deadline comes sooner."""
        soon = min((when for when, _ in self.timers), default=None)
        return 1.0 if soon is None else max(0.0, min(1.0, soon - now()))

    def wait(self, timeout: float) -> tuple[str | None, list]:
        """A key or messages, whichever comes first, or a worker finishing."""
        if self.server is not None:
            return self.server.wait(timeout, self.kb)
        rl = [self.wake_r] + ([sys.stdin] if self.kb.enabled else [])
        try:
            r, _, _ = select.select(rl, [], [], timeout)
        except InterruptedError:
            return None, []
        if self.wake_r in r:
            with contextlib.suppress(OSError):
                os.read(self.wake_r, 4096)
        return (sys.stdin.read(1) if sys.stdin in r else None), []

    def quit_waits(self) -> str:
        """What quitting has to wait for — a refresh token the server has
        rotated but not yet been written down, or a swap between its live
        write and its commit, would each lose an account's login — or ""."""
        n = refreshes_in_flight()
        what = self.tasks.get(self.local.key) or ""
        if what.startswith("swapping"):
            return what.replace("swapping", "the swap", 1) + " to land"
        if n:
            return f"{n} refreshed token{'s' if n > 1 else ''} to be saved"
        return ""

    def on_key(self, key: str) -> bool:
        """One key, at once, whatever is in flight.  True: quit now."""
        if key in ("q", "\x03"):
            if self.quitting:
                return True               # asked twice: now
            self.quitting = True
            waits = self.quit_waits()
            if waits:
                self.local.notice = f"quitting once {waits} — press q again to quit now"
        elif key == "s":
            if self.scan_prog:
                self.local.notice = (f"a scan is already under way "
                                     f"({self.scan_prog[1]} of {self.scan_prog[0]} read)")
            else:
                self.next_scan = 0
        elif key == "p":
            self.paused = not self.paused
            self.local.notice = "auto-rotation paused" if self.paused else "auto-rotation resumed"
        elif key == "r":
            self.manual_rotate(self.local, "manual (keypress)")
        return False

    def run(self) -> int:
        global UI_THREAD, SIGNAL_WRITER
        cfg, a = self.cfg, self.a
        if not self.accounts:
            print(a.yellow("No accounts under " + cfg.root))
            print("Add each subscription account with:  ccroll add")
            return 1
        if cfg.signal:
            signal_init(cfg, self.state)
            warn = check_auto_continue(cfg)
            if warn:
                print(a.yellow("⚠ " + warn))
                print(a.dim("  (it applies after a CLI restart; ccroll never edits your settings)"))
                time.sleep(2)             # before the dashboard: time to read it
        try:
            self.server = Server(cfg, self.wake_r)
        except OSError as e:
            # a filesystem that cannot hold a Unix socket: this machine is
            # still rotated as ever, only no client can link
            self.server = None
            self.local.notice = (f"no client can link: cannot serve {master_sock_path(cfg)} "
                                 f"({e.strerror or e})")
        self.tty_out = sys.stdout.isatty()
        if self.tty_out:
            sys.stdout.write("\033[?1049h\033[?25l")
            sys.stdout.flush()
        UI_THREAD = threading.current_thread()
        SIGNAL_WRITER = SignalWriter()
        try:
            with Keyboard() as kb:
                self.kb = kb
                while True:
                    self.step()
                    self.draw()
                    self.push_views()
                    if self.quitting and not self.quit_waits():
                        break
                    key, msgs = self.wait(self.tick())
                    self.backlog += msgs
                    self.take_messages()
                    if key and self.on_key(key):
                        break
        finally:
            if self.tty_out:
                sys.stdout.write("\033[?25h\033[?1049l")
                sys.stdout.flush()
            if self.server is not None:
                self.server.close()
            if self.reassert is not None:
                # the re-check is owed: file work only, so it is done now
                with contextlib.suppress(Exception):
                    if reassert_live(cfg, *self.reassert):
                        add_event(self.state, "re-asserted swap over a concurrent write")
            save_state(cfg, self.state)
            writer, SIGNAL_WRITER, UI_THREAD = SIGNAL_WRITER, None, None
            writer.close()                # every queued feed line lands before we go
            for fd in (self.wake_r, self.wake_w):
                with contextlib.suppress(OSError):
                    os.close(fd)
        return 0

    def draw(self) -> None:
        """This machine's screen: the dashboard on a terminal, a line per
        new reading otherwise."""
        a = self.a
        if self.tty_out:
            size = shutil.get_terminal_size()
            frame = fit_frame(self.render(self.local, a), size.columns, size.lines)
            sys.stdout.write("\033[H" + frame.replace("\n", "\033[K\n") + "\033[K\033[J")
            sys.stdout.flush()
            return
        act = self.local.ls.get("active") or LIVE_PSEUDO
        u = self.usages.get(act)
        notice = self.local.notice
        if u is None or (u.fetched_at, notice) == self.printed:
            return
        self.printed = (u.fetched_at, notice)
        if not u.error:
            sess = "—" if u.session_pct is None else f"{u.session_pct:.0f}%"
            print(f"{fmt_clock(now())} active={act} session={sess} "
                  f"weekly={u.weekly_pct or 0:.0f}% scoped={u.scoped_pct or 0:.0f}%"
                  + (f" · {notice}" if notice else ""), flush=True)
        else:
            print(f"{fmt_clock(now())} active={act} error: {u.error}", flush=True)


def cmd_watch(cfg: Cfg, a: Ansi, as_master: bool = False) -> int:
    link = saved_link(cfg)
    if link and not as_master:
        # a second, independent master would rotate this machine's login
        # against the real master's: two engines handing out one pool
        print(a.yellow(f"⚠ this machine is set up as a client of {link.get('master_host') or link_label(link)}"
                       f" (saved in {client_state_path(cfg)})."))
        print("  Its login is meant to be rotated by `ccroll client`; starting a master here runs a "
              "second, independent rotation engine.")
        if not sys.stdin.isatty():
            print("  Pass --as-master to start one anyway, or `ccroll client --forget` to stop being a client.")
            return 1
        try:
            answer = input("  Start a master here anyway? [y/N] ")
        except EOFError:
            answer = ""
        if answer.strip().lower() not in ("y", "yes"):
            print("  not started — run `ccroll client` instead")
            return 1
    return Master(cfg, a).run()


# --- client ---------------------------------------------------------------------
class Client:
    """`ccroll client`: this machine's live login, rotated by a master
    elsewhere.  It keeps no store and makes no decisions: it reports what
    its live login is (and every token the CLI refreshes), carries out the
    swaps the master sends, writes the account-switch feed for its own
    sessions, and shows the fleet view the master renders for it.

    Like the master's, its loop never waits on anything slow: naming a
    login (a profile request), a swap's file work and its re-check a moment
    later all run on workers or as deadlines, and the link to ssh is
    written without blocking, so a key is handled within one tick."""

    def __init__(self, cfg: Cfg, a: Ansi, master: str, cmd: list, host: str,
                 link: dict | None = None):
        self.cfg, self.a, self.master, self.cmd, self.host = cfg, a, master, cmd, host
        self.link = link or {}                 # how this run reaches the master
        self.said: list[str] = []              # what to print once the screen is back
        self.path = os.path.join(cfg.root, ".ccroll", CLIENT_STATE_FILE)
        self.cs = read_json(self.path) or {}
        self.cs.setdefault("held", None)       # the account the live file is, as far as we know
        self.cs.setdefault("returns", [])      # swap results not yet acknowledged
        self.cs.setdefault("unsure", None)     # a swap begun, and whether it was written unknown
        self.journal = os.path.join(cfg.root, ".ccroll", CLIENT_SWAP_FILE)
        self.machine = machine_id(self.cs)     # tells this machine from another of the same name
        self.fatal = False                     # the master refused this client: no retrying
        self.proc: subprocess.Popen | None = None
        self.inbuf = b""
        self.errtail = ""
        self.linked = False
        self.frame: str | None = None
        self.frame_t: float | None = None
        self.down_since: float | None = now()
        self.next_try = 0.0
        self.tries = 0
        self.problem: str | None = None        # why the link is not up, for the header
        self.notice = ""
        self.next_beat = 0.0
        self.size = None
        self.unknown = False                   # a live login we could not name yet
        self.recheck_at = 0.0
        self.live_mtime = _mtime_ns(cfg.live_path)
        self.expected = (oauth_of(read_json(cfg.live_path)) or {}).get("accessToken")
        self.outbuf = b""                      # to the link, as the pipe takes it
        self.gen = 0                           # which link a late answer was meant for
        self.done: queue.SimpleQueue = queue.SimpleQueue()
        self.wake_r, self.wake_w = os.pipe()
        os.set_blocking(self.wake_r, False)
        os.set_blocking(self.wake_w, False)
        self.task_n = itertools.count()
        self.tasks: set = set()
        self.timers: list = []
        self.swapping: dict | None = None      # the swap between its write and its report
        self.swaps_waiting: list = []
        self.quitting = False
        self.recover()

    def save(self) -> None:
        write_json_atomic(self.path, self.cs)

    def recover(self) -> None:
        """A swap the last run began and never reported (`client_swap_write`
        wrote it down ahead): what became of it is read off the live file,
        by tag.  The login it was writing is there — it was written: the
        result the master is owed is rebuilt, with the tokens it replaced.
        The tokens it set out to replace are there — it never was.  Neither
        (the CLI refreshed, or someone logged in, while no client ran): this
        machine cannot tell, and says exactly that in its hello (`unsure`),
        so the master does not have to infer it."""
        j = read_json(self.journal)
        if not isinstance(j, dict):
            return
        live = oauth_of(read_json(self.cfg.live_path))
        tag = login_tag(live)
        if any(r.get("id") == j.get("id") for r in self.cs["returns"]):
            pass                          # reported already; only the journal was left
        elif tag and tag == j.get("login"):
            left, old = j.get("from"), j.get("from_credentials")
            self.cs["returns"].append({
                "type": "swapped", "id": j.get("id"), "ok": True, "to": j.get("to"), "from": left,
                "from_credentials": old if left and oauth_of(old) else None,
                "identity_note": None, "reasserted": False, "recovered": True})
            self.cs["held"] = j.get("to")
            self.cs["held_refresh"], self.cs["held_access"] = live.get("refreshToken"), live.get("accessToken")
        elif tag != j.get("was"):
            self.cs["unsure"] = {"id": j.get("id"), "to": j.get("to")}
        self.save()
        with contextlib.suppress(OSError):
            os.unlink(self.journal)

    # --- work off this thread ------------------------------------------------
    def submit(self, fn, *args, then) -> None:
        """fn(*args) on a worker; then(value, error) back on this thread."""
        key = next(self.task_n)
        self.tasks.add(key)

        def work():
            v = e = None
            try:
                with urgent_requests():   # this machine's only reads: nothing to be ahead of
                    v = fn(*args)
            except BaseException as ex:
                e = ex
            self.done.put((key, then, v, e))
            with contextlib.suppress(OSError):
                os.write(self.wake_w, b"x")

        threading.Thread(target=work, daemon=True, name="ccroll client").start()

    def drain(self) -> None:
        while True:
            try:
                key, then, v, e = self.done.get_nowait()
            except queue.Empty:
                break
            self.tasks.discard(key)
            then(v, e)
        due = [x for x in self.timers if x[0] <= now()]
        self.timers = [x for x in self.timers if x[0] > now()]
        for _, fn in due:
            fn()

    def tick(self) -> float:
        soon = min((when for when, _ in self.timers), default=None)
        return 1.0 if soon is None else max(0.0, min(1.0, soon - now()))

    def note_held(self, email: str, oauth: dict | None) -> None:
        self.cs["held"] = email
        self.cs["held_refresh"] = (oauth or {}).get("refreshToken")
        self.cs["held_access"] = (oauth or {}).get("accessToken")
        self.save()

    def identify(self, then) -> None:
        """Which account the live credentials are, and the credentials,
        handed to then(email, creds).  The tokens we last knew for it answer
        at once; otherwise the account's own profile endpoint names it (a
        read, no refresh) — on a worker, and `then` runs once it answers."""
        creds = read_json(self.cfg.live_path)
        oauth = oauth_of(creds)
        if not oauth:
            self.unknown = False
            then(None, None)
            return
        held = self.cs.get("held")
        if held and (oauth.get("accessToken") == self.cs.get("held_access")
                     or (oauth.get("refreshToken")
                         and oauth.get("refreshToken") == self.cs.get("held_refresh"))):
            self.named(held, oauth, creds, then)
            return
        self.submit(fetch_email, oauth["accessToken"],
                    then=lambda email, e: self.named(email if e is None else None, oauth, creds, then))

    def named(self, email: str | None, oauth: dict, creds: dict, then) -> None:
        self.unknown = email is None
        if email is None:
            self.recheck_at = now() + self.cfg.interval
            then(None, creds)
            return
        self.expected = oauth["accessToken"]
        if email != self.cs.get("held") or oauth.get("accessToken") != self.cs.get("held_access"):
            self.note_held(email, oauth)
        then(email, creds)

    # --- the link ------------------------------------------------------------
    def send(self, msg: dict) -> None:
        if self.proc is None:
            return
        self.outbuf += frame_msg(msg)
        self.flush_out()

    def flush_out(self) -> None:
        """Write what the pipe to ssh takes now; the rest waits for `pump`."""
        try:
            while self.outbuf:
                n = os.write(self.proc.stdin.fileno(), self.outbuf)
                self.outbuf = self.outbuf[n:]
        except BlockingIOError:
            pass
        except (BrokenPipeError, OSError, ValueError):
            self.drop("the link broke")

    def connect(self) -> None:
        self.tries += 1
        self.inbuf, self.errtail, self.outbuf = b"", "", b""
        self.gen += 1
        try:
            self.proc = subprocess.Popen(self.cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                         stderr=subprocess.PIPE, bufsize=0, start_new_session=True)
        except OSError as e:
            self.proc = None
            self.problem = f"cannot start {self.cmd[0]}: {e.strerror or e}"
            self.next_try = now() + self.cfg.interval
            return
        for pipe in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            os.set_blocking(pipe.fileno(), False)
        gen = self.gen
        self.identify(lambda email, creds: self.hello(gen, email, creds))

    def hello(self, gen: int, email: str | None, creds: dict | None) -> None:
        if gen != self.gen or self.proc is None:
            return                        # named for a link that is gone
        # a live login we cannot name right now (the profile read failed) is
        # most likely still the one we last knew: claim it as unverified, so
        # the master keeps it held rather than free to be refreshed elsewhere
        unverified = email is None and creds is not None and bool(self.cs.get("held"))
        size = self.size or shutil.get_terminal_size()
        self.send({"type": "hello", "host": self.host, "version": CCROLL_VERSION,
                   "machine": self.machine,
                   "holds": email or (self.cs.get("held") if unverified else None),
                   "unverified": unverified, "live": creds is not None,
                   "creds": creds if email else None, "returns": self.cs["returns"],
                   # optional, for a master that knows it: swaps are written
                   # down ahead here, so every one begun is in `returns`, under
                   # way right now (`open`), or the one in doubt (`unsure`)
                   "swaps": {"open": [x.get("id") for x in [self.swapping or {}] + self.swaps_waiting
                                      if x.get("id")],
                             "unsure": (self.cs.get("unsure") or {}).get("id")},
                   "signal": self.cfg.signal, "interval": self.cfg.interval,
                   "cols": size.columns, "rows": size.lines, "color": self.a.enabled,
                   "sessions": count_sessions(self.cfg.live_dir)})

    def drop(self, reason: str) -> None:
        proc, self.proc = self.proc, None
        self.outbuf = b""
        self.gen += 1
        if proc is not None:
            with contextlib.suppress(OSError):
                proc.kill()
            with contextlib.suppress(Exception):
                rest = proc.stderr.read() or b""
                self.errtail = (self.errtail + rest.decode(errors="replace"))[-2000:]
            with contextlib.suppress(Exception):
                proc.wait(timeout=5)
        err = [l for l in self.errtail.splitlines() if l.strip()]
        if not self.problem or self.linked:
            self.problem = err[-1].strip() if err else reason
        if self.linked:
            self.down_since = now()
        self.linked = False
        # once straight away after losing a link that was up, then at the
        # client's own cadence; never after the master refused this client
        if self.fatal:
            self.next_try = float("inf")
        else:
            self.next_try = now() if self.tries == 0 else now() + self.cfg.interval

    def handle(self, msg: dict) -> None:
        if msg.get("v") != PROTO_V:
            self.problem = (f"the master speaks protocol v{msg.get('v')}, this client v{PROTO_V} — "
                            f"run the same ccroll version on both machines")
            self.drop(self.problem)
            return
        kind = msg.get("type")
        if kind == "welcome":
            self.linked, self.tries, self.problem, self.down_since = True, 0, None, None
            self.master = str(msg.get("master") or self.master)
            self.cs["returns"] = []           # the hello carried them; the master has them
            self.cs["unsure"] = None
            self.remember_link()
            self.save()
            self.next_beat = 0.0
        elif kind == "view":
            self.frame, self.frame_t = msg.get("frame"), now()
        elif kind == "swap":
            self.carry_out(msg)
        elif kind == "signal":
            self.apply_signal(msg)
        elif kind == "ack":
            self.cs["returns"] = [r for r in self.cs["returns"] if r.get("id") != msg.get("id")]
            self.save()
        elif kind == "error":
            self.problem = str(msg.get("msg") or "the master refused the link")
            if msg.get("fatal"):
                self.fatal = True             # retrying would only be refused again

    def remember_link(self) -> None:
        """Saved only once a link has worked, so a mistyped host is never
        remembered; from then on a plain `ccroll client` uses it."""
        if not self.link:
            return
        saved = self.cs.get("link") if isinstance(self.cs.get("link"), dict) else {}
        link = {"master": self.link.get("master"), "relay_cmd": self.link.get("relay_cmd"),
                "name": self.link.get("name"), "master_host": self.master}
        changes = link_changes(saved, link)
        if not changes and saved.get("master_host") == self.master:
            return
        self.cs["link"] = dict(link, saved_at=now())
        if changes:
            what = ("saved: " if not saved else "saved link updated: ") + " · ".join(changes)
            self.notice = what
            self.said.append(what + " — from now on a plain `ccroll client` uses it")

    def carry_out(self, msg: dict) -> None:
        """The swap the master decided, done here exactly as the master does
        its own; the previous account's newest tokens go back with the
        result, which is kept until acknowledged.  The write and naming the
        account left run on a worker, the re-check a moment later is a
        deadline, and the result goes out once both are done."""
        if self.swapping is not None:
            self.swaps_waiting.append(msg)
            return
        to = msg.get("to")
        # the tokens going back are filed as the account they are: the one we
        # hold when the live file is still that account's lineage, else
        # whatever the live login turns out to be (someone may have run
        # /login by hand) — and nothing, when it cannot be named
        live = oauth_of(read_json(self.cfg.live_path)) or {}
        held = self.cs.get("held")
        left, name_token = None, None
        if held and live and (live.get("accessToken") == self.cs.get("held_access")
                              or live.get("refreshToken") == self.cs.get("held_refresh")):
            left = held
        elif live:
            name_token = live.get("accessToken")
        self.swapping = {"to": to, "id": msg.get("id")}
        journal = {"path": self.journal, "id": msg.get("id"), "from": left}
        self.submit(client_swap_step, self.cfg, to, msg.get("credentials"), msg.get("identity"),
                    name_token, journal, then=lambda v, e: self.swap_written(msg, left, v, e))

    def swap_written(self, msg: dict, left: str | None, v, e) -> None:
        to = msg.get("to")
        if e is not None:
            if not isinstance(e, (CcrollError, OSError)):
                raise e
            self.notice = f"swap to {to} failed: {e}"
            with contextlib.suppress(OSError):
                os.unlink(self.journal)   # nothing was written: the live write is atomic
            self.swap_reported({"type": "swapped", "id": msg.get("id"), "ok": False, "error": str(e)})
            return
        old_creds, note, named = v
        oauth = oauth_of(msg.get("credentials"))
        self.note_held(to, oauth)
        self.expected = (oauth or {}).get("accessToken")
        self.live_mtime = _mtime_ns(self.cfg.live_path)
        self.unknown = False
        self.notice = f"swapped to {to}"

        def recheck():
            self.submit(client_swap_recheck, self.cfg, to, msg.get("credentials"), old_creds,
                        msg.get("identity"),
                        then=lambda v2, e2: self.swap_checked(msg, left or named, old_creds, note,
                                                              v2, e2))
        self.timers.append((now() + SWAP_VERIFY_DELAY_S, recheck))

    def swap_checked(self, msg: dict, left: str | None, old_creds, note, v, e) -> None:
        if e is not None:
            raise e
        note2, again = v
        result = {"type": "swapped", "id": msg.get("id"), "ok": True, "to": msg.get("to"),
                  "from": left, "from_credentials": old_creds if left and oauth_of(old_creds) else None,
                  "identity_note": note2 or note, "reasserted": again,
                  # optional: what the re-check left live, for a master that asks
                  "live": live_tag(self.cfg)}
        self.live_mtime = _mtime_ns(self.cfg.live_path)
        self.cs["returns"].append(result)
        self.save()
        with contextlib.suppress(OSError):
            os.unlink(self.journal)       # reported, or kept in `returns` until it is
        self.swap_reported(result)

    def swap_reported(self, result: dict) -> None:
        self.swapping = None
        self.send(result)
        if self.swaps_waiting:
            self.carry_out(self.swaps_waiting.pop(0))

    def apply_signal(self, msg: dict) -> None:
        if not self.cfg.signal:
            return
        with contextlib.suppress(Exception):  # a signal must never break the client
            if msg.get("op") == "write":
                signal_write(self.cfg, self.cs, str(msg.get("event")), msg.get("fields") or {},
                             msg.get("snapshot"))
            elif msg.get("op") == "snapshot":
                _signal_snapshot(self.cfg, self.cs, msg.get("updates") or {})
            self.save()

    def watch_live(self) -> None:
        """The CLI refreshing the live token, or a manual login: tell the
        master, so its copy of the tokens is always the newest.  Not while
        a swap is between its write and its report: that change is ours."""
        if self.swapping is not None:
            return
        m = _mtime_ns(self.cfg.live_path)
        due = self.unknown and now() >= self.recheck_at
        if m == self.live_mtime and not due:
            return
        self.live_mtime = m
        oauth = oauth_of(read_json(self.cfg.live_path))
        if not oauth or (oauth.get("accessToken") == self.expected and not due):
            return
        def report(email, creds):
            if email and self.linked:
                self.send({"type": "creds", "email": email, "credentials": creds})
        self.identify(report)

    def beat(self, size) -> None:
        self.size = size
        self.next_beat = now() + self.cfg.interval
        self.send({"type": "beat", "live_mtime": _mtime_ns(self.cfg.live_path),
                   "sessions": count_sessions(self.cfg.live_dir), "cols": size.columns, "rows": size.lines,
                   "color": self.a.enabled, "interval": self.cfg.interval})

    def pump(self, timeout: float, kb: "Keyboard") -> str | None:
        rl = [self.wake_r] + ([sys.stdin] if kb.enabled else [])
        wl = []
        if self.proc is not None:
            rl += [self.proc.stdout, self.proc.stderr]
            if self.outbuf:
                wl.append(self.proc.stdin)
        try:
            r, w, _ = select.select(rl, wl, [], timeout)
        except InterruptedError:
            return None
        if w and self.proc is not None:
            self.flush_out()
        key = None
        for f in r:
            if f == self.wake_r:
                with contextlib.suppress(OSError):
                    os.read(self.wake_r, 4096)
            elif f is sys.stdin:
                key = sys.stdin.read(1)
            elif self.proc is not None and f is self.proc.stderr:
                with contextlib.suppress(BlockingIOError):
                    data = os.read(f.fileno(), 65536)
                    self.errtail = (self.errtail + data.decode(errors="replace"))[-2000:]
            elif self.proc is not None and f is self.proc.stdout:
                try:
                    data = os.read(f.fileno(), 65536)
                except BlockingIOError:
                    continue
                if not data:
                    self.drop("the master closed the link")
                    continue
                msgs, self.inbuf = _parse_lines(self.inbuf + data)
                for msg in msgs:
                    try:
                        self.handle(msg)
                    except Exception as e:    # noqa: BLE001 — never let a bad line end the client
                        self.problem = f"unusable message from the master ({type(e).__name__})"
                        self.drop(self.problem)
                    if self.proc is None:
                        break
                if self.proc is not None and len(self.inbuf) > MAX_MSG_BYTES:
                    self.drop("the master sent a message larger than any real one")
        return key

    # --- the display ---------------------------------------------------------
    def render(self, size) -> str:
        """The client's chrome around the master's view: who and what this
        machine is on, then the link — and when the link is down, the last
        view dimmed under a STALE banner, since it is no longer current."""
        a = self.a
        held = self.cs.get("held") if not self.unknown else None
        if held is None:
            held = "(unknown login)" if self.unknown else (
                "(no login)" if not oauth_of(read_json(self.cfg.live_path)) else "…")
        via = self.link.get("master")
        via = f" ({via})" if via and via != self.master else ""
        head = (a.bold("ccroll client") + a.dim("  ·  ") + f"{self.host} → master {self.master}{via}"
                + a.dim("  ·  ") + "live: " + a.cyan(held) + a.dim("  ·  ") + fmt_clock(now()))
        if self.linked:
            status = a.green("● linked") + a.dim(
                "  ·  fleet view from the master"
                + (f", updated {fmt_clock(self.frame_t)}" if self.frame_t else ""))
            if self.notice:
                status += a.dim("  ·  ") + a.yellow(self.notice)
        else:
            since = f" since {fmt_clock(self.down_since)}" if self.down_since else ""
            retry = (" · not retrying — fix it and start `ccroll client` again" if self.fatal
                     else f" · retry in {max(0.0, self.next_try - now()):.0f}s")
            # the reason first: the line is cut to the terminal's width
            status = (a.red(f"✗ {'refused by the master' if self.fatal else 'master unreachable'}{since}")
                      + (a.dim(": ") + a.red(self.problem) if self.problem else "")
                      + a.dim(retry))
        if self.frame is None:
            body = a.dim("waiting for the master's view…")
        elif self.linked:
            body = self.frame
        else:
            rest = self.frame.split("\n")[1:]
            banner = (a.inverse(a.yellow(" STALE ")) + " " + a.yellow(
                f"view from {fmt_clock(self.frame_t)} · this machine keeps working on {held}; "
                f"rotation resumes when the master is back"))
            body = "\n".join([banner] + [a.dim(strip_ansi(l)) for l in rest])
        frame = "\n".join([head, status, body, "", a.dim("[q]uit  [r]otate this host now")])
        return fit_frame(frame, size.columns, size.lines)

    def quit_waits(self) -> str:
        """A swap between its live write and its report would lose the
        previous account's newest tokens if the client went now."""
        return f"the swap to {self.swapping['to']} is reported" if self.swapping else ""

    def run(self) -> int:
        global UI_THREAD, SIGNAL_WRITER
        cfg, a = self.cfg, self.a
        if cfg.signal:
            signal_init(cfg, self.cs)
            warn = check_auto_continue(cfg)
            if warn:
                print(a.yellow("⚠ " + warn))
                print(a.dim("  (it applies after a CLI restart; ccroll never edits your settings)"))
                time.sleep(2)             # before the dashboard: time to read it
        tty_out = sys.stdout.isatty()
        printed = None
        if tty_out:
            sys.stdout.write("\033[?1049h\033[?25l")
            sys.stdout.flush()
        UI_THREAD = threading.current_thread()
        SIGNAL_WRITER = SignalWriter()
        try:
            with Keyboard() as kb:
                while True:
                    self.drain()
                    if self.quitting and not self.quit_waits():
                        break
                    if self.proc is None and now() >= self.next_try and not self.quitting:
                        self.connect()
                    self.watch_live()
                    size = shutil.get_terminal_size()
                    if self.linked and (now() >= self.next_beat or size != self.size):
                        self.beat(size)
                    if tty_out:
                        frame = self.render(size)
                        sys.stdout.write("\033[H" + frame.replace("\n", "\033[K\n") + "\033[K\033[J")
                        sys.stdout.flush()
                    else:
                        line = (f"{'linked' if self.linked else 'unlinked'} "
                                f"live={self.cs.get('held')} {self.problem or ''}".rstrip())
                        if (line, self.frame_t) != printed:
                            printed = (line, self.frame_t)
                            print(f"{fmt_clock(now())} {line}", flush=True)
                    key = self.pump(self.tick(), kb)
                    if key in ("q", "\x03"):
                        if self.quitting:
                            break                 # asked twice: now
                        self.quitting = True
                        if self.quit_waits():
                            self.notice = f"quitting once {self.quit_waits()} — press q again to quit now"
                    elif key == "r":
                        if self.linked:
                            self.send({"type": "rotate"})
                            self.notice = "asked the master to rotate this host"
                        else:
                            self.notice = "not linked — the master decides every rotation"
        finally:
            if tty_out:
                sys.stdout.write("\033[?25h\033[?1049l")
                sys.stdout.flush()
            if self.proc is not None:
                with contextlib.suppress(OSError):
                    self.proc.kill()
            self.save()
            writer, SIGNAL_WRITER, UI_THREAD = SIGNAL_WRITER, None, None
            writer.close()
            for fd in (self.wake_r, self.wake_w):
                with contextlib.suppress(OSError):
                    os.close(fd)
            for line in self.said:
                print(line)
        return 0


def client_state_path(cfg: Cfg) -> str:
    return os.path.join(cfg.root, ".ccroll", CLIENT_STATE_FILE)


def saved_link(cfg: Cfg) -> dict:
    """The master this machine was set up as a client of, if any."""
    link = (read_json(client_state_path(cfg)) or {}).get("link")
    return link if isinstance(link, dict) and (link.get("master") or link.get("relay_cmd")) else {}


def link_label(link: dict) -> str:
    return link.get("master") or f"--relay-cmd {link.get('relay_cmd')!r}"


def link_changes(saved: dict, link: dict) -> list[str]:
    """What `link` changes against the saved one, for the user to read."""
    out = []
    for key, label in (("master", "master"), ("relay_cmd", "relay command"), ("name", "name")):
        if saved.get(key) != link.get(key):
            was = saved.get(key)
            out.append(f"{label} {link.get(key) or '(none)'}" + (f" (was {was})" if was else ""))
    return out


def relay_command(cfg: Cfg, link: dict) -> list:
    if link.get("relay_cmd"):
        return shlex.split(link["relay_cmd"])
    # ssh probes a silent link at the client's own cadence and gives up after
    # two unanswered probes: one lost probe (a dropped packet on Wi-Fi) is
    # tolerated, a second in a row is a dead link.  So a network split is
    # noticed within about three --interval, the relay exits, and the client
    # links again — the master then replaces the half-open old link.
    return ["ssh", "-T", "-o", "BatchMode=yes",
            "-o", f"ServerAliveInterval={cfg.interval}", "-o", "ServerAliveCountMax=2",
            link["master"], "ccroll", "relay"]


def machine_id(cs: dict) -> str:
    """This machine's identity for the master: /etc/machine-id where there
    is one, else an id made once and kept in the client's state."""
    for path in ("/etc/machine-id", "/var/lib/dbus/machine-id"):
        with contextlib.suppress(OSError):
            with open(path, encoding="ascii") as fh:
                mid = fh.read().strip()
            if mid:
                return mid
    if not isinstance(cs.get("machine_id"), str):
        cs["machine_id"] = os.urandom(16).hex()
    return cs["machine_id"]


def cmd_client(cfg: Cfg, a: Ansi, master: str | None, relay_cmd: str | None, name: str | None,
               forget: bool = False) -> int:
    """Set up once with --master (or --relay-cmd); the link is saved on the
    first successful hello, and a plain `ccroll client` uses it from then on.
    Options given override the saved ones and are saved in turn."""
    saved = saved_link(cfg)
    if forget:
        path = client_state_path(cfg)
        cs = read_json(path) or {}
        if not saved:
            print("no master link is saved on this machine")
            return 0
        # only the link goes: the rest of the file carries swap results the
        # master may not have acknowledged yet, and the signal feed's state
        cs.pop("link", None)
        write_json_atomic(path, cs)
        print(f"forgot the saved link to {link_label(saved)} — "
              f"`ccroll client --master HOST` sets up a new one")
        return 0
    if master or relay_cmd:
        link = {"master": master, "relay_cmd": relay_cmd}
    elif saved:
        link = {"master": saved.get("master"), "relay_cmd": saved.get("relay_cmd")}
    else:
        raise CcrollError("no master is saved on this machine — run `ccroll client --master HOST` "
                          "once (it is remembered after the first successful link)")
    link["name"] = name or saved.get("name")
    return Client(cfg, a, link["master"] or "(via --relay-cmd)", relay_command(cfg, link),
                  link["name"] or socket.gethostname(), link=link).run()


def _write_all(fd: int, data: bytes) -> None:
    while data:
        data = data[os.write(fd, data):]


def cmd_relay(cfg: Cfg) -> int:
    """stdin/stdout <-> the master's socket: what a client runs through ssh."""
    path = master_sock_path(cfg)
    out = sys.stdout.buffer.fileno()
    try:
        s = unix_connect(path)
    except OSError as e:
        _write_all(out, frame_msg({"type": "error", "fatal": False,
                                   "msg": f"no ccroll master is running on {socket.gethostname()} "
                                          f"({path}: {e.strerror or e})"}))
        return 1
    fin = sys.stdin.buffer.fileno()
    reading = True
    try:
        while True:
            r, _, _ = select.select([fin, s] if reading else [s], [], [])
            if fin in r:
                data = os.read(fin, 65536)
                if data:
                    s.sendall(data)
                else:                     # the client is done talking: let the master answer
                    reading = False
                    s.shutdown(socket.SHUT_WR)
            if s in r:
                data = s.recv(65536)
                if not data:
                    break
                _write_all(out, data)
    except OSError:
        return 1
    finally:
        s.close()
    return 0


def cmd_release(cfg: Cfg, a: Ansi, host: str, yes: bool) -> int:
    state = load_state(cfg)
    lane = (state.get("lanes") or {}).get(host)
    held = (lane or {}).get("active") or ((lane or {}).get("pending") or {}).get("to")
    print(a.yellow(f"⚠ releasing client host {host}" + (f", which holds {held}" if held else "")))
    print(f"  Do this only when {host} is gone for good, or its Claude Code sessions are stopped.")
    if held:
        print(f"  If it is still running on {held}, it and whichever host gets {held} next would")
        print("  share one refresh token, and the first refresh by either logs the other out.")
    if not yes:
        try:
            ok = input("Release it? [y/N] ").strip().lower() in ("y", "yes")
        except EOFError:
            ok = False
        if not ok:
            print("nothing changed")
            return 1
    try:
        s = unix_connect(master_sock_path(cfg))
    except OSError:
        s = None
    if s is not None:                        # the running master owns the state: ask it
        with s:
            s.sendall(frame_msg({"type": "release", "host": host}))
            buf = b""
            while b"\n" not in buf:
                data = s.recv(65536)
                if not data:
                    break
                buf += data
        msgs, _ = _parse_lines(buf)
        reply = msgs[0] if msgs else {"ok": False, "msg": "the master did not answer"}
        print((a.green("✓ ") if reply.get("ok") else a.red("✗ ")) + str(reply.get("msg")))
        return 0 if reply.get("ok") else 1
    state = load_state(cfg)                # afresh: the prompt may have waited a while
    lane = (state.get("lanes") or {}).get(host)
    held = (lane or {}).get("active") or ((lane or {}).get("pending") or {}).get("to")
    if lane is None:
        raise CcrollError(f"no client host {host!r} is known in {cfg.state_path}")
    state["lanes"].pop(host, None)
    add_event(state, f"released {host}" + (f" — {held} is free for the other hosts" if held else "")
              + " (by command)")
    save_state(cfg, state)
    print(a.green(f"✓ released {host}"))
    return 0


def cmd_remove(cfg: Cfg, a: Ansi, name: str, purge: bool, yes: bool) -> int:
    """Take an account out of the store: moved under <root>/.removed/ (or,
    with `purge`, deleted).  The login itself is not revoked, and its signal
    label is kept, so a re-added account comes back under the same one."""
    acc = get_account(cfg, name)
    name = acc.name
    state = load_state(cfg)
    if live_is(cfg, acc) or state.get("active") == name:
        raise CcrollError(removal_blocker(name, "", local=True))
    held = client_holdings(state).get(name)
    if held:
        raise CcrollError(removal_blocker(name, held))
    verb = "delete" if purge else "remove"
    print(a.yellow(f"⚠ {verb} {name} from the store ({acc.dir})"))
    if purge:
        print("  Its stored login is deleted; getting it back takes `ccroll add`.")
    else:
        print(f"  It is moved under {os.path.join(cfg.root, REMOVED_DIR)}/ and can be moved back.")
    print("  The login is not revoked on the server.")
    if not yes:
        if not sys.stdin.isatty():
            raise CcrollError("not a terminal to confirm on — pass --yes")
        try:
            ok = input(f"{verb.capitalize()} it? [y/N] ").strip().lower() in ("y", "yes")
        except EOFError:
            ok = False
        if not ok:
            print("nothing changed")
            return 1
    try:
        s = unix_connect(master_sock_path(cfg))
    except OSError:
        s = None
    if s is not None:                        # the running master owns the store: ask it
        with s:
            s.sendall(frame_msg({"type": "remove", "name": name}))
            buf = b""
            s.settimeout(10)
            with contextlib.suppress(OSError):
                while b"\n" not in buf:
                    data = s.recv(65536)
                    if not data:
                        break
                    buf += data
        msgs, _ = _parse_lines(buf)
        reply = msgs[0] if msgs else {"ok": False, "msg": "the master did not answer"}
        if not reply.get("ok"):
            print(a.red(f"✗ {reply.get('msg')}"))
            return 1
        dest = str(reply.get("dest"))
    else:
        state = load_state(cfg)            # afresh: the prompt may have waited a while
        if state.get("active") == name or live_is(cfg, acc):
            raise CcrollError(removal_blocker(name, "", local=True))
        held = client_holdings(state).get(name)
        if held:
            raise CcrollError(removal_blocker(name, held))
        dest = stash_account(cfg, name)
        add_event(state, f"account removed: {name} (by command)")
        save_state(cfg, state)
    if purge:
        shutil.rmtree(dest, ignore_errors=True)
        print(a.green(f"✓ {name} deleted"))
    else:
        print(a.green(f"✓ {name} removed — moved to {dest}"))
        print(a.dim(f"  restore with: mv {shlex.quote(dest)} {shlex.quote(os.path.join(cfg.root, name))}"))
    return 0


LOGIN_HELP = """\
Claude Code will now open with a fresh, isolated profile.
  1. Complete the login it offers (choose the Claude subscription account).
  2. When the normal prompt appears, quit: /exit (or Ctrl+C twice).
     Do NOT use /logout — it revokes the login on the server, not just here.
Nothing you do in that window affects your real sessions.  The account is
named by its own email address, read from the account after login.
"""

# Environment a parent Claude Code session (or the shell) can carry that would
# make the login child authenticate or store its login somewhere other than
# its own fresh profile: token / API-key variables, the session-sharing and
# background-session markers, gateway and custom OAuth endpoints.
_LOGIN_ENV_DROP_PREFIXES = ("CLAUDE_CODE_", "ANTHROPIC_", "CLAUDE_BG_", "CCR_")
_LOGIN_ENV_DROP = {"CLAUDECODE", "CLAUDE_PID", "CLAUDE_JOB_DIR", "CLAUDE_EFFORT"}


def _login_env(profile_dir: str) -> dict:
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(_LOGIN_ENV_DROP_PREFIXES) and k not in _LOGIN_ENV_DROP}
    env["CLAUDE_CONFIG_DIR"] = profile_dir
    return env


class _LoginWatch(threading.Thread):
    """Keeps the newest login the child writes into its profile while it
    runs.  Claude Code stores the login in <profile>/.credentials.json (plain
    file on Linux) and its identity in <profile>/.claude.json; /logout deletes
    both before the child exits, so reading them only afterwards loses a
    login that did complete."""

    def __init__(self, profile_dir: str):
        super().__init__(daemon=True)
        self.cred_path = os.path.join(profile_dir, CRED_FILE)
        self.conf_path = os.path.join(profile_dir, CONFIG_FILE)
        self.done = threading.Event()
        self.creds: dict | None = None      # last valid credentials seen
        self.account: dict | None = None     # oauthAccount seen alongside them
        self.gone = False                   # they were there, then removed

    def poll(self) -> None:
        creds = read_json(self.cred_path)
        if oauth_of(creds):
            self.creds, self.gone = creds, False
            ident = (read_json(self.conf_path) or {}).get("oauthAccount")
            if isinstance(ident, dict):
                self.account = ident
        elif self.creds is not None and not os.path.exists(self.cred_path):
            self.gone = True

    def run(self) -> None:
        while not self.done.wait(0.25):
            self.poll()

    def finish(self) -> None:
        self.done.set()
        self.join()
        self.poll()


def _record(cfg: Cfg, text: str, email: str | None = None, live: bool = False) -> str | None:
    """Log `text` (and file `email` in state["emails"]; with `live`, also
    mark it this machine's live login) where it will stick: through the
    running master, which owns state.json and rewrites it from memory, else
    into a freshly read state.json.  Returns the master's objection, if it
    had one."""
    reply = _note_master(cfg, {"event": text, "email": email, "live": email if live else None})
    if reply is not None:
        return None if reply.get("ok") else str(reply.get("msg"))
    state = load_state(cfg)
    if email:
        state["emails"][email] = email
        if live:
            state["active"] = email
            state["stray"] = None
            settle_relogin(state)
            mark_if_behind(cfg, state, email)
    add_event(state, text)
    save_state(cfg, state)
    return None


def _note_master(cfg: Cfg, note: dict) -> dict | None:
    """A note to the running master and its answer; None when no master
    runs, or none that answered."""
    try:
        s = unix_connect(master_sock_path(cfg))
    except OSError:
        return None
    with s:
        buf = b""
        s.settimeout(10)
        with contextlib.suppress(OSError):
            s.sendall(frame_msg(dict(note, type="note")))
            while b"\n" not in buf:
                data = s.recv(65536)
                if not data:
                    break
                buf += data
    msgs, _ = _parse_lines(buf)
    return msgs[0] if msgs and msgs[0].get("type") == "noted" else None


def file_login(cfg: Cfg, email: str, creds: dict, profile: str | None = None) -> tuple[list, str | None]:
    """File a login `ccroll add` captured — a new login of an account the
    store holds, or the first of one it does not, `profile` being the dir it
    was logged in into: (lines about the hosts live on the account, a
    warning).

    A lane on that account runs an older login, and what it reports from now
    on must not be filed over this one (`mark_relogin`) — true of an account
    new to the store too, which a client may have been live on all along.
    So a running master does the filing itself, in the turn it marks its
    lanes, and says so by naming the account back; a master that does not —
    an older ccroll still running — would let the next report replace the
    login, and the warning says how to get out of that.  With no master, the
    login is filed and the lanes marked in state.json, for the master's next
    run."""
    known = os.path.isfile(os.path.join(cfg.root, email, CRED_FILE))
    key = "relogin" if known else "added"
    text = (f"account re-logged in: {email}" if os.path.isdir(os.path.join(cfg.root, email))
            else f"account added: {email}")
    reply = _note_master(cfg, {"event": text, "email": email, key: email, "credentials": creds,
                               "profile": None if known else profile})
    if reply is not None and reply.get("ok") and reply.get(key) == email:
        return [l for l in str(reply.get("msg") or "").split(" · ") if l], None
    prior = stored_tag(cfg, email)
    if known:
        file_unissued(os.path.join(cfg.root, email, CRED_FILE), creds)
    else:
        place_login(cfg, email, creds, profile)
    state = load_state(cfg)
    state["emails"][email] = email
    hosts = mark_relogin(state, email, login_tag(oauth_of(creds)), prior, live_tag(cfg))
    if reply is None or not reply.get("ok"):
        add_event(state, text)            # else the master logged it
    save_state(cfg, state)
    lines = [relogin_line(email, h or "", h is None, None) for h in hosts]
    warn = None
    if reply is not None or master_running(cfg):
        why = ("it is an older ccroll" if reply is not None and reply.get("ok")
               else str(reply.get("msg")) if reply is not None else "it did not answer")
        warn = (f"the running master did not take the new login ({why}) — it was filed directly, and "
                f"a host live on {email} may yet replace it with its older one: restart the master, "
                f"then run `ccroll add` for {email} again")
    return lines, warn


def _keep_or_drop(tmp: str, a: Ansi) -> None:
    """A failed login's profile is left for inspection when the CLI wrote
    anything into it beyond the seed config; an untouched one is removed.
    Dot-named, so no account listing ever picks it up."""
    if set(os.listdir(tmp)) - {CONFIG_FILE}:
        print(a.dim(f"  its profile is kept for inspection: {tmp} (delete it when done)"))
    else:
        shutil.rmtree(tmp, ignore_errors=True)


def _email_of_creds(oauth: dict, retries: int = 3) -> str | None:
    for i in range(retries):
        email = fetch_email(oauth["accessToken"])
        if email:
            return email
        if i < retries - 1:
            time.sleep(2)
    return None


def login_email(oauth: dict, ident: dict | None) -> tuple[str | None, str | None]:
    """(email, note) for a login just completed.

    The account's own profile endpoint is asked first.  When it does not
    answer — it shares the per-account limiter with the usage endpoint, so a
    busy night is exactly when it will not — the identity the CLI wrote into
    the profile at login is the same account's own word for who it is, and
    stands in.  A completed login is never discarded for a transient read;
    the note says which source named the account."""
    email = _email_of_creds(oauth)
    if email:
        return email, None
    email = ident.get("emailAddress") if isinstance(ident, dict) else None
    if isinstance(email, str) and "@" in email:
        return email, "profile endpoint did not answer; named from the login's stored identity"
    return None, None


def _register(cfg: Cfg, state: dict | None, email: str, creds: dict) -> None:
    """File credentials under the account's email (the enforced identity)."""
    if not NAME_RE.match(email):
        raise CcrollError(f"account email {email!r} is not usable as a directory name")
    d = os.path.join(cfg.root, email)
    os.makedirs(d, mode=0o700, exist_ok=True)
    path = os.path.join(d, CRED_FILE)
    with cred_lock(path):
        issue_login(cfg, email)           # a login from a live file: in use
        write_json_atomic(path, creds)
    if state is not None:
        state["emails"][email] = email


def _capture_login(cfg: Cfg, a: Ansi, claude_bin: str, tmp: str) -> tuple[dict | None, dict | None]:
    """Run the login child on `tmp`; (credentials, identity), or (None, None)
    with the reason printed and logged."""
    cred_path = os.path.join(tmp, CRED_FILE)
    watch = _LoginWatch(tmp)
    watch.start()
    try:
        subprocess.run([claude_bin], env=_login_env(tmp))
    finally:
        watch.finish()
    creds, ident = watch.creds, watch.account
    if creds is None:
        print(a.red(f"✗ no login was ever written to {cred_path} — login not completed?"))
        _record(cfg, "add: login discarded — no credentials stored")
        return None, None
    if not watch.gone:
        return creds, ident
    # /logout ran after the login: Claude Code revokes the refresh token on
    # the server as it deletes the file, so the snapshot is only good if that
    # revoke did not go through.  A refresh answers which; its result is the
    # token to keep (the old refresh token may rotate away with it).
    try:
        creds = dict(creds, claudeAiOauth=oauth_refresh(oauth_of(creds)))
    except Throttled as e:
        # no answer either way: keeping a login that may be revoked costs a
        # re-add later; discarding one that is good costs it now
        print(a.yellow("⚠ /logout removed the login, and whether it revoked it could not be "
                       f"checked ({e}) — kept it; re-add it if its reads fail with auth"))
        return creds, ident
    except CcrollError as e:
        print(a.red("✗ the login was revoked by /logout — run `ccroll add` again, log in, "
                    "and quit with /exit, not /logout"))
        print(a.dim(f"  (checked by refreshing the captured login: {e})"))
        _record(cfg, "add: login discarded — revoked by /logout")
        return None, None
    print(a.yellow("⚠ /logout removed the login, but it still refreshes — kept it"))
    return creds, ident


def cmd_add(cfg: Cfg, a: Ansi) -> int:
    claude_bin = shutil.which("claude")
    if not claude_bin:
        raise CcrollError("`claude` not found on PATH")
    os.makedirs(cfg.root, mode=0o700, exist_ok=True)
    while True:
        # log in into a temp profile first — the account's email, read from the
        # account itself, then becomes the name (no chance of mislabeling)
        tmp = tempfile.mkdtemp(prefix=".login-", dir=cfg.root)
        write_json_atomic(os.path.join(tmp, CONFIG_FILE), {"hasCompletedOnboarding": True})
        print(a.bold("── add account ") + a.dim("─" * 45))
        print(LOGIN_HELP)
        creds, ident = _capture_login(cfg, a, claude_bin, tmp)
        oauth = oauth_of(creds)
        if not oauth:
            _keep_or_drop(tmp, a)
        else:
            if "user:profile" not in (oauth.get("scopes") or []):
                print(a.yellow("⚠ token lacks user:profile scope (console login?) — "
                               "usage cannot be read; use the Claude-account login instead"))
            email, note = login_email(oauth, ident)
            if note:
                print(a.yellow(f"⚠ {note}"))
            if not email:
                print(a.red("✗ could not read the account's email (network?) — nothing saved, try again"))
                _record(cfg, "add: login discarded — account email unreadable")
                _keep_or_drop(tmp, a)
            else:
                dest = os.path.join(cfg.root, email)
                known = os.path.isfile(os.path.join(dest, CRED_FILE))
                there = os.path.isdir(dest)   # known, or a dir left without a login
                if not there and not NAME_RE.match(email):
                    _keep_or_drop(tmp, a)
                    raise CcrollError(f"account email {email!r} is not usable as a directory name")
                lines, unkept = file_login(cfg, email, creds, tmp)
                warn = None
                if there:
                    # the temp profile is about to go: keep its identity, or the
                    # account can never be identity-synced on a swap
                    warn = store_identity(cfg, email, ident)
                    shutil.rmtree(tmp, ignore_errors=True)
                print(a.green(f"↻ {email} — new login stored (account already existed)" if known
                              else f"↻ {email} — credentials updated (account already existed)" if there
                              else f"✓ {email} added"))
                for line in lines:
                    print(a.dim(f"  {line}"))
                for w in (unkept, warn):
                    if w:
                        print(a.yellow(f"⚠ {w}"))
        try:
            again = input("Add another account? [y/N] ").strip().lower()
        except EOFError:
            again = ""
        if again not in ("y", "yes"):
            break
    print()
    print("Run `ccroll` for the dashboard, or `ccroll adopt` to register the live login.")
    return 0


def cmd_adopt(cfg: Cfg, a: Ansi) -> int:
    live = read_json(cfg.live_path)
    oauth = oauth_of(live)
    if not oauth:
        raise CcrollError(f"no live login found at {cfg.live_path}")
    email = _email_of_creds(oauth)
    if not email:
        raise CcrollError("could not read the live account's email — check network and retry")
    state = load_state(cfg)
    behind = login_tag(oauth) != stored_tag(cfg, email)
    if behind and state.get("relogin") == email:
        raise CcrollError(f"the store holds a newer login of {email} than the live one (`ccroll add` "
                          f"filed it) — the dashboard moves this machine onto it; nothing to adopt")
    # a login `ccroll add` filed that has left the store for nobody: the live
    # one is older, and is marked active without being filed over it
    behind = behind and unissued(cfg, email)
    if not behind:
        _register(cfg, None, email, live)
    # the live config names the account that logged in, which after a swap is
    # not necessarily the one these credentials belong to — copy it only when
    # the two agree
    ident = (read_json(cfg.live_config_path) or {}).get("oauthAccount")
    shown = (ident or {}).get("emailAddress")
    warn = None
    if isinstance(ident, dict) and shown and shown != email:
        warn = (f"live config still names {shown} — identity not stored for {email}; "
                f"re-run `ccroll add` for it to enable --sync-identity")
    else:
        warn = store_identity(cfg, email, ident)
    # through the master when one runs: it owns state.json (see `_record`)
    objection = _record(cfg, f"adopted live login: {email}", email, live=True)
    if objection:
        print(a.yellow(f"✓ live login saved as {email}, but not marked active: {objection}"))
        return 1
    if behind:
        print(a.green(f"✓ {email} marked active — the store holds a newer login of it (`ccroll add` "
                      f"filed it), and the dashboard moves this machine onto that"))
    else:
        print(a.green(f"✓ live login saved as {email} and marked active"))
    if warn:
        print(a.yellow(f"⚠ {warn}"))
    return 0


def cmd_switch(cfg: Cfg, a: Ansi, name: str) -> int:
    state = load_state(cfg)
    signal_init(cfg, state)
    target = get_account(cfg, name)
    host = client_holdings(state).get(target.name)
    if host:
        raise CcrollError(f"{target.name} is live on client {host} — two machines on one "
                          f"account would share its refresh token")
    do_swap(cfg, state, target, "manual")
    print(a.green(f"✓ live credentials now {target.name} — running sessions pick this up automatically"))
    if cfg.sync_identity:
        for ev in state.get("events", [])[-2:]:
            msg = ev[1]
            if msg.startswith("identity "):
                print(a.dim(f"  {msg}"))
    return 0


def _iso(t: float | None) -> str | None:
    if not isinstance(t, (int, float)) or isinstance(t, bool):
        return None
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _ms_to_s(ms) -> float | None:
    return ms / 1000.0 if isinstance(ms, (int, float)) and not isinstance(ms, bool) else None


def _reading_dict(u: "Usage | None") -> dict | None:
    if u is None:
        return None
    out = {"fetched_at": _iso(u.fetched_at), "age_s": round(now() - u.fetched_at),
           "error": u.error, "status": u.status}
    for key in ("session", "weekly", "scoped"):
        out[key] = {"pct": getattr(u, f"{key}_pct"), "resets_at": _iso(getattr(u, f"{key}_reset"))}
    out["scoped"]["label"] = u.scoped_label
    return out


def account_details(cfg: Cfg, acc: Account, live_usage: "Usage | None" = None) -> dict:
    """Everything ccroll keeps about one account, from the store and
    state.json as they are on disk — nothing refreshed, nothing written."""
    state = load_state(cfg)
    creds = acc.read() or {}
    oauth = creds.get("claudeAiOauth") if isinstance(creds.get("claudeAiOauth"), dict) else {}
    access_exp, refresh_exp = _ms_to_s(oauth.get("expiresAt")), _ms_to_s(oauth.get("refreshTokenExpiresAt"))
    t = now()
    extra = {k: v for k, v in oauth.items()
             if k not in ("accessToken", "refreshToken", "expiresAt", "refreshTokenExpiresAt",
                          "scopes", "subscriptionType", "rateLimitTier")}
    kept = reading_of((state.get("readings") or {}).get(acc.name))
    judge = live_usage if has_reading(live_usage) else kept
    return {
        "name": acc.name,
        "store_dir": acc.dir,
        "identity": stored_identity(cfg, acc.name),
        "live_here": live_is(cfg, acc) or state.get("active") == acc.name,
        "marked_active": state.get("active") == acc.name,
        "held_by_client": client_holdings(state).get(acc.name),
        "signal_label": (state.get("signal_labels") or {}).get(acc.name),
        "subscription": oauth.get("subscriptionType"),
        "rate_limit_tier": oauth.get("rateLimitTier"),
        "scopes": oauth.get("scopes"),
        "access_token": oauth.get("accessToken"),
        "access_expires_at": _iso(access_exp),
        "access_expires_in_s": None if access_exp is None else round(access_exp - t),
        "refresh_token": oauth.get("refreshToken"),
        "login_lapses_at": _iso(refresh_exp),
        "login_lapses_in_s": None if refresh_exp is None else round(refresh_exp - t),
        "other_credential_fields": extra or None,
        "credentials_modified_at": _iso(_mtime(acc.cred_path)),
        "last_good_reading": _reading_dict(kept),
        "live_reading": _reading_dict(live_usage),
        "reset_override": override_details(
            reset_overrides(cfg).get(acc.name), judge,
            None if judge is None else ("live reading" if judge is live_usage else "last good reading")),
    }


def _mtime(path: str) -> float | None:
    try:
        return os.stat(path).st_mtime
    except OSError:
        return None


def cmd_show(cfg: Cfg, a: Ansi, name: str, as_json: bool, usage: bool) -> int:
    acc = get_account(cfg, name)
    live = None
    if usage:
        # the stored token as it is (never refreshed): the same path a
        # client-held account is read through, so nothing rotates
        live = usage_for(acc.cred_path, refresh=False, account=acc.name)
    d = account_details(cfg, acc, live)
    print(a.dim("⚠ the output below contains this account's tokens in full — treat it as a secret"),
          file=sys.stderr)
    if as_json:
        print(json.dumps(d, indent=2))
        return 0

    def row(label: str, value) -> None:
        print(f"  {label:<24} {value}")

    def when(iso: str | None, left: int | None) -> str:
        if iso is None:
            return a.dim("—")
        rel = f"in {fmt_dur(left)}" if left is not None and left > 0 else a.red("passed")
        return f"{iso}  ({rel})"

    print(a.bold(d["name"]))
    row("store", d["store_dir"])
    if d["held_by_client"]:
        where = a.yellow(f"live on client {d['held_by_client']}")
    elif d["live_here"]:
        where = a.green("live on this machine")
    else:
        where = "not live anywhere"
    row("status", where)
    row("signal label", d["signal_label"] or a.dim("none yet (no swap has involved it)"))
    ident = d["identity"] or {}
    if ident:
        print("  identity")
        for k in sorted(ident):
            row(f"  {k}", json.dumps(ident[k]) if isinstance(ident[k], (dict, list)) else ident[k])
    else:
        row("identity", a.dim("none stored (re-add with `ccroll add`)"))
    row("subscription", d["subscription"] or a.dim("—"))
    row("rate limit tier", d["rate_limit_tier"] or a.dim("—"))
    row("scopes", " ".join(d["scopes"] or []) or a.dim("—"))
    row("access token", d["access_token"] or a.dim("—"))
    row("access expires", when(d["access_expires_at"], d["access_expires_in_s"]))
    row("refresh token", d["refresh_token"] or a.dim("—"))
    row("login lapses", when(d["login_lapses_at"], d["login_lapses_in_s"]))
    for k, v in sorted((d["other_credential_fields"] or {}).items()):
        row(k, json.dumps(v) if isinstance(v, (dict, list)) else v)
    row("credentials saved", d["credentials_modified_at"] or a.dim("—"))
    for label, r in (("last good reading", d["last_good_reading"]), ("live reading", d["live_reading"])):
        if r is None:
            if label == "last good reading":
                row(label, a.dim("none kept"))
            continue
        row(label, f"{r['fetched_at']}  ({fmt_dur(r['age_s']).strip()} ago)"
            + (a.red(f"  error: {r['error']}") if r["error"] else ""))
        for key in ("session", "weekly", "scoped"):
            w = r[key]
            if w["pct"] is None:
                continue
            tag = f"{key} ({w['label']})" if key == "scoped" and w.get("label") else key
            row(f"  {tag}", f"{w['pct']:g}%  resets {w['resets_at'] or '—'}")
    ov = reset_overrides(cfg).get(d["name"])
    if ov is not None:
        o = d["reset_override"]
        row("reset override", override_text(a, ov, o["state"])
            + (a.dim(f"  (judged by the {o['judged_by']})") if o["judged_by"] else ""))
    return 0


def _local(t: float) -> str:
    return datetime.fromtimestamp(t).astimezone().strftime("%Y-%m-%d %H:%M %Z")


def override_details(ov: dict | None, u: "Usage | None", judged_by: str | None) -> dict | None:
    """An override as `show` and `reset-at` report it, judged against `u`."""
    if not ov:
        return None
    t = now()
    return {"at": _iso(ov["at"]), "in_s": round(ov["at"] - t),
            "set_at": _iso(ov.get("set_at")),
            "api_weekly_reset": _iso(ov.get("weekly_reset")),
            "api_scoped_reset": _iso(ov.get("scoped_reset")),
            "state": override_state(ov, u, t), "judged_by": judged_by}


def override_text(a: Ansi, ov: dict, state: str) -> str:
    """One line: when, how it stands, and the resets it was set against."""
    colour = {"active": a.green, "expired": a.dim, "stale": a.yellow}.get(state, lambda x: x)
    left = ov["at"] - now()
    when = f"{_local(ov['at'])} ({'in ' + fmt_dur(left) if left > 0 else 'passed'})"
    api = [f"{label} {_local(ov[f'{key}_reset'])}" for key, label in
           (("weekly", "weekly·all"), ("scoped", "per-model")) if ov.get(f"{key}_reset")]
    return (f"{when}  {colour(state)}"
            + (a.dim(f"  · set against the API's reset: {', '.join(api)}") if api else ""))


def _override_reading(cfg: Cfg, acc: Account) -> Usage:
    """The reading to set an override against: the account's last good
    reading as the store keeps it, or, when there is none or none of its
    weekly resets is still ahead, a read now with the stored token as it is
    (never refreshed, as `show --usage` does)."""
    u = reading_of((load_state(cfg).get("readings") or {}).get(acc.name))
    t = now()
    if u is not None and any(r and r > t for r in (u.weekly_reset, u.scoped_reset)):
        return u
    live = usage_for(acc.cred_path, refresh=False, account=acc.name)
    if live.error or not has_reading(live):
        raise CcrollError(f"no current usage reading for {acc.name}, and reading it now failed: "
                          f"{live.error or 'no limit data'}")
    return live


def _edit_overrides(cfg: Cfg, edit) -> None:
    """Read-modify-write of the overrides file, under a lock (flock on its
    directory), replaced atomically: a running master's next stat sees it."""
    path = overrides_path(cfg)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with cred_lock(path):
        blob = read_json(path)
        blob = blob if isinstance(blob, dict) else {}
        edit(blob)
        write_json_atomic(path, blob)


def cmd_reset_at(cfg: Cfg, a: Ansi, name: str, when: list, clear: bool) -> int:
    """`ccroll reset-at <email> [WHEN | --clear]`: tell ccroll an account's
    weekly windows really reset at WHEN — an extra reset the usage API
    cannot see.  It is only a reset time: the rules that drain the soonest
    reset first do the rest."""
    acc = get_account(cfg, name)
    ov = reset_overrides(cfg).get(acc.name)
    if clear:
        if when:
            raise CcrollError("give a time or --clear, not both")
        if ov is None:
            print(a.dim(f"{acc.name} has no reset override"))
            return 0
        _edit_overrides(cfg, lambda blob: blob.pop(acc.name, None))
        print(a.green(f"✓ {acc.name}: reset override cleared — its weekly windows go by the usage API again"))
        return 0
    if not when:
        if ov is None:
            print(f"{acc.name}: no reset override (set one with `ccroll reset-at {acc.name} HH:MM`)")
            return 0
        u = reading_of((load_state(cfg).get("readings") or {}).get(acc.name))
        print(f"{acc.name}: weekly windows reset at " + override_text(a, ov, override_state(ov, u)))
        return 0
    t = now()
    at = parse_when(" ".join(when), t)
    if at <= t:
        raise CcrollError(f"{_local(at)} is in the past")
    u = _override_reading(cfg, acc)
    open_ = {key: getattr(u, f"{key}_reset") for key in ("weekly", "scoped")
             if getattr(u, f"{key}_reset") and getattr(u, f"{key}_reset") > t}
    if not open_:
        raise CcrollError(f"no weekly window is open on {acc.name} (the usage API reports no reset "
                          f"pending): there is no reset to bring forward")
    moved = [key for key, reset in open_.items() if at < reset]
    if not moved:
        raise CcrollError(f"{_local(at)} is not earlier than the usage API's own reset "
                          f"({_local(min(open_.values()))}): an override can only bring a reset forward")
    rec = {"at": at, "weekly_reset": open_.get("weekly"), "scoped_reset": open_.get("scoped"),
           "set_at": t}
    _edit_overrides(cfg, lambda blob: blob.__setitem__(acc.name, rec))
    print(a.green(f"✓ {acc.name}: weekly windows reset at {_local(at)} (in {fmt_dur(at - t)})"))
    label = (u.scoped_label or "per-model").lower()
    for key in ("weekly", "scoped"):
        if key in open_:
            what = "weekly·all" if key == "weekly" else f"weekly·{label}"
            how = "brought forward" if key in moved else a.yellow("unchanged (the API's reset is sooner)")
            print(a.dim(f"  {what:<16} the API says {_local(open_[key])} — ") + how)
    print(a.dim("  rotation ranks the account by this reset while it is ahead and the API still reports "
                "the same window; a running master picks it up on its next tick"))
    return 0


def cmd_list(cfg: Cfg, a: Ansi) -> int:
    state = load_state(cfg)
    accounts = list_accounts(cfg)
    if not accounts:
        print("no accounts — add with `ccroll add`")
        return 0
    width = max(len(acc.name) for acc in accounts) + 2
    for acc in accounts:
        oauth = oauth_of(acc.read()) or {}
        mark = "► " if state.get("active") == acc.name else "  "
        access, alen = fmt_dur3(a, expires_in_s(oauth))
        rms = oauth.get("refreshTokenExpiresAt")
        refresh, _ = fmt_dur3(a, rms / 1000.0 - now() if isinstance(rms, (int, float)) else None)
        print(f"{mark}{acc.name:<{width}} access ↺" + access
              + " " * max(1, 13 - alen) + "refresh ↺" + refresh)
    return 0


# --- entry ----------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv) or ["watch"]
    p = argparse.ArgumentParser(prog="ccroll", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--version", action="version", version=f"ccroll {CCROLL_VERSION}")
    p.add_argument("--root", help="account store dir (default ~/.claude-accounts)")
    p.add_argument("--claude-dir", help="live Claude config dir (default $CLAUDE_CONFIG_DIR or ~/.claude)")
    p.add_argument("--no-color", action="store_true")
    p.add_argument("--by", choices=("scoped", "weekly"), default="weekly",
                   help="which weekly limit picks the next account (and paces pre-emption): "
                        "'scoped' = the per-model weekly limit (Fable on current Max plans), "
                        "'weekly' = the all-models weekly limit (default: weekly). "
                        "Rotation fires on any of the three windows in either mode.")
    sub = p.add_subparsers(dest="cmd")

    w = sub.add_parser("watch", help="live dashboard + auto-rotation (default)")
    w.add_argument("--threshold", type=float, default=98, help="rotate when session %% reaches this (default 98)")
    w.add_argument("--scoped-threshold", type=float, default=97,
                   help="rotate when the per-model weekly %% reaches this (default 97)")
    w.add_argument("--weekly-threshold", type=float, default=98,
                   help="rotate when the all-models weekly %% reaches this (default 98)")
    w.add_argument("--interval", type=int, default=60, help="active-account poll seconds (default 60)")
    w.add_argument("--lead", type=float, default=None, metavar="SECONDS",
                   help="rotate early once the active account's predicted time to any limit at its "
                        "current burn drops under this (default 60, or one poll interval if longer); the static "
                        "thresholds remain the latest point")
    w.add_argument("--scan", type=int, default=600, help="all-accounts scan seconds (default 600)")
    w.add_argument("--cooldown", type=int, default=0,
                   help="min seconds between swaps (default 0: none needed, a swap "
                        "requires the source to be spent and the target not to be)")
    w.add_argument("--no-rotate", action="store_true", help="dashboard only, never swap")
    w.add_argument("--as-master", action="store_true",
                   help="start even though this machine is saved as a client of another master")
    w.add_argument("--no-preempt", action="store_true",
                   help="only rotate when the active account is spent; never move early "
                        "to the account whose weekly window resets next")
    w.add_argument("--preempt-runway", type=float, default=3.0, metavar="HOURS",
                   help="move early only while the active account's estimated time to any "
                        "limit exceeds this (default 3; keeps pre-emption off when sessions bind)")
    w.add_argument("--touch", action="store_true",
                   help="also open freshly reset weekly windows at once (one request there, "
                        "then move on); worth it only when a swap costs little quota")
    w.add_argument("--grace", type=float, default=300, metavar="SECONDS",
                   help="after a swap, ignore the burn and never rotate early or pre-empt for "
                        "this long while every agent re-primes its context (default 300); "
                        "the static thresholds still apply")
    w.add_argument("--preempt-max-cost", type=float, default=5.0, metavar="PERCENT",
                   help="skip pre-emption when the measured swap cost (preload) on the governing "
                        "weekly window exceeds this (default 5)")
    w.add_argument("--signal-dir", metavar="DIR",
                   help="where to write the account-switch feed other Claude Code sessions "
                        "tail (default <claude-dir>/account-switch)")
    w.add_argument("--no-signal", action="store_true",
                   help="do not write the account-switch feed at all")
    w.add_argument("--peak-hold", metavar="HH:MM-HH:MM", default=None,
                   help="daily clock range to sit out (off unless given; the peak hours are "
                        f"{PEAK_HOLD_EXAMPLE} in {PEAK_TZ_DEFAULT}): at its start ccroll parks the live "
                        "credentials on an account that is already refusing requests, so every "
                        "session waits out a usage limit as usual, and rotates on normally at its "
                        "end or when you press r")
    w.add_argument("--peak-tz", metavar="ZONE", default=PEAK_TZ_DEFAULT,
                   help=f"IANA time zone the --peak-hold clock is read in (default {PEAK_TZ_DEFAULT})")
    w.add_argument("--sync-identity", action="store_true", help="also point Claude Code's displayed identity (the `oauthAccount` block in its global config) at the account swapped to, so /status stops naming the previous one; auth already follows the swap without this. Off by default: running sessions cache that config in memory, so the correction usually shows up only in newly started sessions, and a session that rewrites the file from memory undoes it")

    sub.add_parser("status", help="one-shot usage table for all accounts")
    sub.add_parser("add", help="log account(s) in interactively; each is named by its own email",
                   aliases=["login"])
    sub.add_parser("adopt", help="save the current live login into the store under its email")
    sp = sub.add_parser("switch", help="hot-swap the live credentials now")
    sp.add_argument("name", help="account email (a unique prefix is enough)")
    sp.add_argument("--signal-dir", metavar="DIR",
                   help="where to write the account-switch feed other Claude Code sessions "
                        "tail (default <claude-dir>/account-switch)")
    sp.add_argument("--no-signal", action="store_true",
                   help="do not write the account-switch feed at all")
    sp.add_argument("--sync-identity", action="store_true", help="also point Claude Code's displayed identity (the `oauthAccount` block in its global config) at the account swapped to, so /status stops naming the previous one; auth already follows the swap without this. Off by default: running sessions cache that config in memory, so the correction usually shows up only in newly started sessions, and a session that rewrites the file from memory undoes it")
    sub.add_parser("list", help="accounts and token expiries")
    shp = sub.add_parser("show", help="everything ccroll keeps about one account, "
                                      "its tokens in full (secret!)")
    shp.add_argument("name", help="account email (a unique prefix is enough)")
    shp.add_argument("--json", action="store_true", help="print the details as JSON")
    shp.add_argument("--usage", action="store_true",
                     help="also read its usage now, with the stored token as it is (never refreshed)")
    rap = sub.add_parser("reset-at", help="tell ccroll an account's weekly windows really reset "
                                          "at a time the usage API cannot see (a reset by hand)")
    rap.add_argument("name", help="account email (a unique prefix is enough)")
    rap.add_argument("when", nargs="*", metavar="WHEN",
                     help="local time: HH:MM (its next occurrence), YYYY-MM-DD HH:MM, or +10h / +90m; "
                          "none prints the current override")
    rap.add_argument("--clear", action="store_true", help="remove the account's override")
    cp = sub.add_parser("client", help="let a ccroll master on another machine rotate this "
                                       "machine's live login (the master keeps the store)")
    cp.add_argument("--master", metavar="HOST",
                    help="the master's host, reached as `ssh HOST ccroll relay` (key-based ssh)")
    cp.add_argument("--relay-cmd", metavar="CMD",
                    help="command that speaks to the master's socket on stdin/stdout, instead of "
                         "the ssh default (e.g. 'ssh -p 2222 me@host ~/bin/ccroll --root X relay')")
    cp.add_argument("--name", help="this host's name on the master (default: the hostname)")
    cp.add_argument("--forget", action="store_true",
                    help="forget the saved master link (set up again with --master)")
    cp.add_argument("--interval", type=int, default=60,
                    help="seconds between heartbeats and between reconnect attempts (default 60)")
    cp.add_argument("--signal-dir", metavar="DIR",
                    help="where to write the account-switch feed this machine's sessions tail "
                         "(default <claude-dir>/account-switch)")
    cp.add_argument("--no-signal", action="store_true",
                    help="do not write the account-switch feed at all")
    cp.add_argument("--sync-identity", action="store_true",
                    help="also point the displayed identity at the account swapped to "
                         "(see `watch --sync-identity`)")
    sub.add_parser("relay", help="pipe stdin/stdout to this machine's master socket "
                                 "(what a client runs through ssh)")
    rp = sub.add_parser("release", help="free the account an offline client host holds")
    rp.add_argument("host", help="the client host, as the master's dashboard names it")
    rp.add_argument("--yes", action="store_true", help="do not ask for confirmation")
    mp = sub.add_parser("remove", help="take an account out of the store (moved to "
                                       "<root>/.removed/, or deleted with --purge)")
    mp.add_argument("name", help="account email (a unique prefix is enough)")
    mp.add_argument("--purge", action="store_true",
                    help="delete the account's stored login instead of moving it aside")
    mp.add_argument("-y", "--yes", action="store_true", help="do not ask for confirmation")

    args = p.parse_args(argv)
    a = Ansi(enabled=sys.stdout.isatty() and not args.no_color)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    try:
        cfg = Cfg(args)                   # can reject a --peak-hold range or --peak-tz
        cmd = args.cmd or "watch"
        if cmd == "watch":
            return cmd_watch(cfg, a, bool(getattr(args, "as_master", False)))
        if cmd == "status":
            return cmd_status(cfg, a)
        if cmd in ("add", "login"):
            return cmd_add(cfg, a)
        if cmd == "adopt":
            return cmd_adopt(cfg, a)
        if cmd == "switch":
            return cmd_switch(cfg, a, args.name)
        if cmd == "list":
            return cmd_list(cfg, a)
        if cmd == "show":
            return cmd_show(cfg, a, args.name, args.json, args.usage)
        if cmd == "reset-at":
            return cmd_reset_at(cfg, a, args.name, args.when, args.clear)
        if cmd == "client":
            return cmd_client(cfg, a, args.master, args.relay_cmd, args.name, args.forget)
        if cmd == "relay":
            return cmd_relay(cfg)
        if cmd == "release":
            return cmd_release(cfg, a, args.host, args.yes)
        if cmd == "remove":
            return cmd_remove(cfg, a, args.name, args.purge, args.yes)
        p.error(f"unknown command {cmd!r}")
    except CcrollError as e:
        print(a.red(f"error: {e}"), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
