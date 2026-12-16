"""`ccroll reset-at`: an account's weekly windows really reset at a time the
usage API cannot see (an extra reset applied by hand).

The override is nothing but a reset time.  Laid over the endpoint's resets
as a view, it makes the existing rules drain the account first — perish rate
and pre-emption both read the reset — with no rule of its own.  It counts
only while its moment is ahead and the endpoint still reports the window it
was set against, and it is never written into a kept reading."""
import contextlib
import io
import json
import os
import sys
import unittest
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _ccroll as T  # noqa: E402

H = 3600.0
DAY = 86400.0


def usage(mod, t, weekly, reset, session=None):
    """Both weekly windows at `weekly`, resetting at `reset` (a Fable plan)."""
    u = mod.Usage()
    u.fetched_at = t
    u.weekly_pct = u.scoped_pct = float(weekly)
    u.weekly_reset = u.scoped_reset = reset
    u.session_pct = None if session is None else float(session)
    u.session_reset = None if session is None else t + 3 * H
    u.scoped_label = "Fable"
    u.status = "ok"
    return u


class ResetOverride(unittest.TestCase):
    def setUp(self):
        self.m = T.load()
        self.clock = T.Clock().attach(self.m)
        self.t = self.clock.t
        self.cfg = T.cfg(self.m, no_signal=True)
        self.api = self.t + 6 * DAY + 22 * H          # what the endpoint says for point@ and stripe@
        self.at = self.t + 10 * H                     # when the user really resets them

    # --- helpers ---------------------------------------------------------
    def fleet(self):
        t = self.t
        return {"point": usage(self.m, t, 0, self.api),
                "stripe": usage(self.m, t, 0, self.api + 40),     # the endpoint's minute rounding
                "a": usage(self.m, t, 40, t + 2 * DAY),
                "b": usage(self.m, t, 60, t + 1 * DAY)}

    def override(self, name, at=None, base=None):
        base = self.api if base is None else base
        rec = {"at": self.at if at is None else at, "weekly_reset": base, "scoped_reset": base,
               "set_at": self.t}
        self.m._edit_overrides(self.cfg, lambda blob: blob.__setitem__(name, rec))

    def lane_on(self, name, rate=2.0):
        """A lane on `name` for two hours, its last half hour burning `rate` %/h."""
        st = T.lane_state(self.m, name, self.t - 2 * H)
        st["samples"] = {name: {k: [[self.t - 1800 + 60 * i, 40 + rate * i / 60] for i in range(31)]
                                for k in ("weekly", "scoped")}}
        return st

    def seen(self, usages):
        return self.m.with_overrides(self.cfg, usages)

    # --- ranking -------------------------------------------------------
    def test_perish_rate_ranks_the_overridden_account_first(self):
        us = self.fleet()
        # as the API reports it, point@ is deep reserve: 100 % over a week
        self.assertEqual(self.m.pick_target(us, self.cfg, exclude=None), "b")
        self.override("point")
        seen = self.seen(us)
        self.assertEqual(seen["point"].weekly_reset, self.at)
        self.assertEqual(seen["point"].scoped_reset, self.at)
        self.assertEqual(seen["point"].override_from, {"weekly": self.api, "scoped": self.api})
        self.assertIs(seen["a"], us["a"])                  # untouched readings are the same objects
        self.assertIsNone(us["point"].override_from)       # the reading itself is never changed
        self.assertEqual(self.m.pick_target(seen, self.cfg, exclude=None), "point")

    def test_preemption_moves_to_the_overridden_account_and_rotation_lands_there(self):
        us = self.fleet()
        st = self.lane_on("a")
        # without the override pre-emption would sit on b@ (resets in a day)
        hop = self.m.preempt_target(self.cfg, st, us, "a")
        self.assertEqual(hop and hop[0], "b")
        self.override("point")
        hop = self.m.preempt_target(self.cfg, st, self.seen(us), "a")
        self.assertEqual(hop and hop[0], "point")
        # rotating off a@ goes straight where pre-emption would rest
        view = self.m.landing_view(st, "a", self.t)
        self.assertEqual(self.m.pick_target(self.seen(us), self.cfg, exclude="a", view=view), "point")

    def test_two_accounts_on_the_same_override_do_not_ping_pong(self):
        us = self.fleet()
        self.override("point")
        self.override("stripe")
        seen = self.seen(us)
        self.assertEqual(seen["point"].weekly_reset, seen["stripe"].weekly_reset)
        for active, other in (("point", "stripe"), ("stripe", "point")):
            st = self.lane_on(active)
            hop = self.m.preempt_target(self.cfg, st, seen, active)
            self.assertIsNone(hop, f"{active} -> {hop}")
        # leaving a@, the pair resolves the same way every time
        st = self.lane_on("a")
        view = self.m.landing_view(st, "a", self.t)
        self.assertEqual(self.m.pick_target(seen, self.cfg, exclude="a", view=view), "point")

    # --- when it stops counting -------------------------------------------
    def test_ignored_once_its_moment_has_passed(self):
        us = self.fleet()
        us["point"] = usage(self.m, self.t, 100, self.api)   # spent, and not reset after all
        self.override("point")
        seen = self.seen(us)
        self.assertEqual(seen["point"].weekly_reset, self.at)
        self.assertTrue(self.m.is_exhausted(seen["point"], self.cfg))
        self.clock.t = self.at + 1
        later = self.seen(us)
        self.assertIs(later["point"], us["point"])          # the API's reading governs again
        self.assertEqual(later["point"].weekly_reset, self.api)
        self.assertTrue(self.m.is_exhausted(later["point"], self.cfg))   # still spent, not "rolled"
        self.assertEqual(self.m.override_state(self.m.reset_overrides(self.cfg)["point"],
                                               us["point"]), "expired")

    def test_ignored_once_the_endpoint_reports_a_new_window(self):
        self.override("point")
        ov = self.m.reset_overrides(self.cfg)["point"]
        # the same window, read a few seconds apart: rounded to the minute either way
        for drift in (-60, -30, 0, 30, 60):
            same = usage(self.m, self.t, 5, self.api + drift)
            self.assertEqual(self.m.overridden_resets(ov, same), {"weekly": self.at, "scoped": self.at})
        # the reset happened (by hand): the next week's window resets later
        fresh = usage(self.m, self.t + 11 * H, 0, self.t + 11 * H + 7 * DAY)
        self.assertEqual(self.m.overridden_resets(ov, fresh), {})
        self.assertIs(self.seen({"point": fresh})["point"], fresh)
        self.assertEqual(self.m.override_state(ov, fresh), "stale")
        # or the window is not open at all any more
        idle = usage(self.m, self.t, 0, None)
        self.assertEqual(self.m.overridden_resets(ov, idle), {})

    def test_an_api_reset_already_sooner_is_left_alone(self):
        self.override("point")
        ov = self.m.reset_overrides(self.cfg)["point"]
        u = usage(self.m, self.t, 5, self.api)
        u.weekly_reset = self.t + 5 * H                    # sooner than the override
        self.assertEqual(self.m.overridden_resets(ov, u), {"scoped": self.at})

    # --- a view, never kept -----------------------------------------------
    def test_kept_readings_stay_as_the_endpoint_served_them(self):
        us = self.fleet()
        self.override("point")
        view = self.seen(us)["point"]
        blob = self.m.reading_blob(view)
        self.assertEqual(blob["weekly_reset"], self.api)
        self.assertEqual(blob["scoped_reset"], self.api)
        m = T.bare_master(self.m, self.cfg, "a")
        m.usages = dict(us)
        m.remember_good({"point": view})
        self.assertEqual(m.last_good["point"].weekly_reset, self.api)
        self.assertIsNone(m.last_good["point"].override_from)
        self.assertEqual(m.state["readings"]["point"]["weekly_reset"], self.api)
        # a pool's view is never adopted as a reading
        m.adopt_reads(m.pool(m.local))
        self.assertIs(m.usages["point"], us["point"])

    def test_a_running_master_picks_up_changes_without_a_restart(self):
        m = T.bare_master(self.m, self.cfg, "a")
        m.usages = self.fleet()
        self.assertEqual(m.pool(m.local)["point"].weekly_reset, self.api)
        self.override("point")
        self.assertEqual(m.pool(m.local)["point"].weekly_reset, self.at)
        self.m._edit_overrides(self.cfg, lambda blob: blob.pop("point", None))
        self.assertEqual(m.pool(m.local)["point"].weekly_reset, self.api)

    def test_verified_target_judges_the_fresh_read_under_the_override(self):
        us = self.fleet()
        self.override("point")
        fresh = usage(self.m, self.t + 1, 1, self.api + 20)
        self.m.usage_for = lambda path, *a, **k: fresh
        self.m.get_account = lambda cfg, name: type("A", (), {"cred_path": name})()
        pool = self.seen(us)
        self.assertEqual(self.m.verified_target(self.cfg, pool, "a"), "point")
        self.assertIs(pool["point"], fresh)                 # kept as read, for the dashboard

    def test_tables_mark_an_overridden_reset(self):
        a = self.m.Ansi(False)
        us = self.fleet()
        plain = self.m.render_table(a, [(n, u, False) for n, u in us.items()], "Fable")
        self.assertFalse(any("reset-at" in line for line in plain))
        self.override("point")
        seen = self.seen(us)
        lines = self.m.render_table(a, [(n, u, False) for n, u in seen.items()], "Fable")
        point = next(line for line in lines if line.startswith("  point") or " point " in line)
        self.assertEqual(point.count(self.m.OVERRIDE_MARK), 2)
        self.assertIn("ccroll reset-at", lines[-1])

    # --- the command -----------------------------------------------------
    def test_when_parses_clock_iso_and_relative_times(self):
        pw = self.m.parse_when
        t = datetime(2026, 12, 5, 22, 0).timestamp()
        self.assertEqual(pw("+10h", t), t + 10 * H)
        self.assertEqual(pw("+90m", t), t + 90 * 60)
        self.assertEqual(pw("+1d2h30m", t), t + DAY + 2.5 * H)
        self.assertEqual(pw("09:00", t), datetime(2026, 12, 6, 9, 0).timestamp())   # next occurrence
        self.assertEqual(pw("23:15", t), datetime(2026, 12, 5, 23, 15).timestamp())
        self.assertEqual(pw("2026-12-06 09:00", t), datetime(2026, 12, 6, 9, 0).timestamp())
        self.assertEqual(pw("2026-12-06T09:00", t), datetime(2026, 12, 6, 9, 0).timestamp())
        for bad in ("", "tomorrow", "25:00", "9", "+", "+10x"):
            with self.assertRaises(self.m.CcrollError, msg=bad):
                pw(bad, t)

    def cli(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc = self.m.main(["--root", self.cfg.root, "--claude-dir", self.cfg.live_dir,
                              "--no-color", "reset-at", *argv])
        self.output = out.getvalue()
        return rc

    def store(self, name, reading=None):
        d = os.path.join(self.cfg.root, name)
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, ".credentials.json"), "w") as fh:
            json.dump({"claudeAiOauth": {"accessToken": "x", "refreshToken": "y"}}, fh)
        if reading is not None:
            state = self.m.load_state(self.cfg)
            state["readings"][name] = self.m.reading_blob(reading)
            self.m.save_state(self.cfg, state)

    def test_command_sets_against_the_kept_reading_and_rejects_past_or_later_times(self):
        self.store("point@getpoint.ai", usage(self.m, self.t - 300, 0, self.api))
        self.m.usage_for = lambda *a, **k: self.fail("the kept reading is enough")
        ovs = lambda: self.m.reset_overrides(self.cfg)     # noqa: E731
        self.assertEqual(self.cli("point", "+30d"), 1)       # later than the API's reset
        self.assertIn("only bring a reset forward", self.output)
        self.assertEqual(self.cli("point", "2020-01-01", "09:00"), 1)   # in the past
        self.assertIn("in the past", self.output)
        self.assertEqual(ovs(), {})
        self.assertEqual(self.cli("point", "+10h"), 0)        # a unique prefix is enough
        ov = ovs()["point@getpoint.ai"]
        self.assertEqual(ov["at"], self.at)
        self.assertEqual((ov["weekly_reset"], ov["scoped_reset"]), (self.api, self.api))
        self.assertEqual(self.cli("point"), 0)                # prints it
        self.assertIn("active", self.output)
        details = self.m.account_details(self.cfg, self.m.get_account(self.cfg, "point"))
        self.assertEqual(details["reset_override"]["state"], "active")
        self.assertEqual(self.cli("point", "--clear"), 0)
        self.assertEqual(ovs(), {})
        self.assertIsNone(self.m.account_details(
            self.cfg, self.m.get_account(self.cfg, "point"))["reset_override"])

    def test_command_reads_the_account_when_no_reading_is_kept(self):
        self.store("stripe@getpoint.ai")
        self.m.usage_for = lambda path, refresh=True, account=None: (
            self.assertFalse(refresh) or usage(self.m, self.t, 0, self.api))
        self.assertEqual(self.cli("stripe", "+10h"), 0)
        self.assertEqual(self.m.reset_overrides(self.cfg)["stripe@getpoint.ai"]["weekly_reset"], self.api)

    def test_command_refuses_an_account_with_no_open_weekly_window(self):
        self.store("idle@x", usage(self.m, self.t - 300, 0, None))
        self.m.usage_for = lambda *a, **k: usage(self.m, self.t, 0, None)
        self.assertEqual(self.cli("idle", "+10h"), 1)
        self.assertEqual(self.m.reset_overrides(self.cfg), {})


if __name__ == "__main__":
    unittest.main()
