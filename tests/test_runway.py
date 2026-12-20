"""The fleet runway: how long the current burn can go on before every
account is spent.

Two things it must get right.  The weekly windows are not separate stocks:
an account is retired the moment ANY of its windows reaches its threshold,
so headroom on one window counts only alongside headroom on the other
(`fleet_runway` counts each account as min_k(h_k / r_k) hours of burn).
And a lane the fleet has already run dry for — rotation found no account
in its pool with headroom — burns nothing, which must not read as slack:
while one exists the runway is "none", never "sustained"."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _ccroll as T  # noqa: E402

H = 3600.0
WEEK_H = 168.0


def usage(mod, t, weekly, fable, reset=None, fable_reset=None, session=None):
    u = mod.Usage()
    u.fetched_at = t
    u.weekly_pct, u.scoped_pct = float(weekly), float(fable)
    u.weekly_reset = reset
    u.scoped_reset = reset if fable_reset is None else fable_reset
    u.session_pct = None if session is None else float(session)
    u.session_reset = None if session is None else t + 3 * H
    u.scoped_label = "Fable"
    u.status = "ok"
    return u


def forecast(n, weekly_rate, fable_rate, weekly_thr=98.0, fable_thr=97.0):
    """A fleet forecast with the given demand (%/h, work only) per window;
    None for a window with no burn."""
    ws = []
    for key, rate, thr in (("weekly", weekly_rate, weekly_thr), ("scoped", fable_rate, fable_thr)):
        cap = n * thr
        if rate is None:
            ws.append({"key": key, "rate": None, "capacity": cap})
            continue
        work = rate * WEEK_H
        ws.append({"key": key, "rate": rate, "work": work, "handover": 0.0, "capacity": cap,
                   "load": work / cap, "sustainable_h": 24.0, "blocked": 0.0})
    return {"windows": ws, "cycle_h": 3.0, "cycle_kind": "session", "swaps_per_day": 1.0,
            "handover_share": 0.0, "preload_measured": True, "provisional": False,
            "accounts": n}


class JointSupply(unittest.TestCase):
    def setUp(self):
        self.m = T.load()
        self.clock = T.Clock().attach(self.m)
        self.t = self.clock.t
        self.cfg = T.cfg(self.m, no_signal=True)        # thresholds: weekly·all 98, fable 97
        self.far = self.t + 160 * H                      # a reset well past any runway here

    def runway(self, fleet, wr, fr, **kw):
        return self.m.fleet_runway(forecast(len(fleet), wr, fr), fleet, self.cfg, **kw)

    def test_fable_room_on_weekly_spent_accounts_is_stranded(self):
        """The 1922% case: accounts spent on weekly·all with an empty Fable
        window supply no Fable at all — counted per window they did."""
        t = self.t
        fleet = {f"spent{i}": usage(self.m, t, 98, 0, self.far) for i in range(5)}
        fleet["fresh"] = usage(self.m, t, 0, 0, self.far)
        rw = self.runway(fleet, 10.0, 10.0)
        # the fresh account alone: min(98/10, 97/10) = 9.7 h of burn
        self.assertAlmostEqual(rw["now_h"], 9.7)
        self.assertAlmostEqual(rw["windows"]["scoped"]["now"], 97.0)
        self.assertAlmostEqual(rw["windows"]["weekly"]["now"], 97.0)
        self.assertAlmostEqual(rw["hours"], 9.7)           # no reset before it runs out
        self.assertFalse(rw["sustained"] or rw["beyond"])
        # counted per window, Fable alone would have claimed 6 × 97% = 58 h
        self.assertEqual(rw["binds"], "weekly")

    def test_account_limited_by_fable_while_weekly_has_room(self):
        t = self.t
        fleet = {"a": usage(self.m, t, 10, 90, self.far)}
        rw = self.runway(fleet, 10.0, 10.0)
        # weekly·all would carry 8.8 h, Fable only 0.7 h
        self.assertAlmostEqual(rw["now_h"], 0.7)
        self.assertAlmostEqual(rw["windows"]["weekly"]["now"], 7.0)
        self.assertEqual(rw["binds"], "scoped")

    def test_the_ratio_of_the_burns_decides_which_window_binds(self):
        """Same account, the burn mix decides: scale-free, no fixed split."""
        t = self.t
        fleet = {"a": usage(self.m, t, 50, 50, self.far)}
        self.assertEqual(self.runway(fleet, 10.0, 1.0)["binds"], "weekly")
        self.assertEqual(self.runway(fleet, 1.0, 10.0)["binds"], "scoped")
        rw = self.runway(fleet, 10.0, 1.0)
        self.assertAlmostEqual(rw["now_h"], 4.8)          # 48 / 10, Fable 47 / 1 has room

    def test_window_with_no_burn_imposes_no_constraint(self):
        t = self.t
        fleet = {"a": usage(self.m, t, 50, 100, self.far)}
        rw = self.runway(fleet, 10.0, None)
        self.assertAlmostEqual(rw["now_h"], 4.8)           # the full Fable window does not count
        self.assertEqual(rw["binds"], "weekly")
        self.assertEqual(set(rw["windows"]), {"weekly"})
        self.assertIsNone(self.runway(fleet, None, None))  # nothing burns: no runway to give

    def test_a_reset_adds_the_whole_fresh_account(self):
        """Spent on weekly·all with Fable room: at its reset the account comes
        back as a fresh one, min(98/r, 97/r) hours, not just its weekly share."""
        t = self.t
        fleet = {"spent": usage(self.m, t, 98, 0, t + 5 * H),
                 "b": usage(self.m, t, 38, 37, self.far)}
        rw = self.runway(fleet, 10.0, 10.0)
        self.assertAlmostEqual(rw["now_h"], 6.0)            # b: min(60/10, 60/10)
        self.assertAlmostEqual(rw["hours"], 6.0 + 9.7)      # the reset at 5 h beats the burn
        self.assertAlmostEqual(rw["refreshed_h"], 9.7)

    def test_a_reset_the_burn_does_not_reach_adds_nothing(self):
        t = self.t
        fleet = {"spent": usage(self.m, t, 98, 0, t + 20 * H),
                 "b": usage(self.m, t, 38, 37, self.far)}
        rw = self.runway(fleet, 10.0, 10.0)
        self.assertAlmostEqual(rw["hours"], 6.0)            # dry at 6 h, the reset is at 20 h
        self.assertFalse(rw["beyond"] or rw["sustained"])

    def test_windows_resetting_apart_add_only_once_both_have(self):
        """Weekly·all resets first while Fable is still spent: nothing until
        the Fable window resets too."""
        t = self.t
        fleet = {"x": usage(self.m, t, 98, 97, t + 2 * H, fable_reset=t + 8 * H),
                 "b": usage(self.m, t, 0, 0, self.far)}
        rw = self.runway(fleet, 10.0, 10.0)
        # b carries 9.7 h; at 2 h x's weekly·all resets — still Fable-spent, +0;
        # at 8 h its Fable resets — now fresh, +9.7 h
        self.assertAlmostEqual(rw["now_h"], 9.7)
        self.assertAlmostEqual(rw["hours"], 19.4)

    def test_sustained_needs_the_horizon_and_every_load_under_100(self):
        t = self.t
        # resets at 1 h on every account, so the burn always reaches past them
        fleet = {f"a{i}": usage(self.m, t, 0, 0, t + 1 * H) for i in range(3)}
        rw = self.runway(fleet, 1.0, 1.0)
        self.assertTrue(rw["beyond"])
        self.assertTrue(rw["sustained"])                    # loads 168/294, 168/291
        # one window over capacity: past the horizon, but not sustained
        rw = self.runway(fleet, 1.0, 2.0)
        self.assertTrue(rw["beyond"])
        self.assertFalse(rw["sustained"])
        self.assertGreater(rw["load"], 1.0)

    def test_owners_dashboard(self):
        """The fleet the owner saw (Dec 19, 21:49): per-window supply said
        "1922% now + 897% refreshed" (Σ 97 − Fable used, with most accounts
        spent on weekly·all), the joint supply is 432% Fable (403% weekly·all),
        about 34 hours of this burn.  Still sustained: 29 accounts at 76%
        load, with resets every few hours, carry it."""
        t = self.t
        table = {  # weekly·all %, Fable %, hours to both windows' reset
            "agent": (98, 0, 28.07), "anakin": (100, 39, 125.07), "aws": (98, 11, 70.07),
            "claude": (82, 97, 107.07), "cto": (96, 97, 34.07), "demo": (34, 38, 162.07),
            "hello": (98, 59, 22.07), "legal": (82, 0, 152.07), "matrix": (100, 0, 60.07),
            "mrsmith": (98, 94, 61.07), "neo": (98, 57, 122.07), "nora.winter": (89, 100, 107.07),
            "oncall": (100, 7, 89.07), "ops": (36, 5, 144.07), "pat.sender": (100, 18, 108.07),
            "peppa.pig": (98, 0, 106.07), "point": (0, 0, 167.07), "privacy": (2, 2, 166.07),
            "rebecca.rabbit": (98, 6, 2.07), "stripe": (0, 0, 166.07), "support": (98, 92, 93.07),
            "tero.heinonen@cv": (98, 5, 81.07), "tero.heinonen@gp": (98, 2, 92.07),
            "tero@cv": (98, 3, 100.07), "the@cv": (100, 0, 33.07), "yoda": (92, 100, 153.07),
            "zap": (98, 63, 13.07), "zetor": (98, 0, 45.07), "zor": (98, 2, 56.07)}
        fleet = {n: usage(self.m, t, w, f, t + r * H) for n, (w, f, r) in table.items()}
        self.assertEqual(sum(max(0, 97 - f) for _, f, _ in table.values()), 1922)
        fc = forecast(29, None, None)
        for w, (work, hand) in zip(fc["windows"], ((1986, 5), (2105, 30))):
            w.update(rate=work / WEEK_H, work=work, handover=hand, load=(work + hand) / w["capacity"])
        rw = self.m.fleet_runway(fc, fleet, self.cfg)
        self.assertAlmostEqual(rw["now_h"], 33.97, places=2)
        self.assertAlmostEqual(rw["windows"]["scoped"]["now"], 431.6, places=1)
        self.assertAlmostEqual(rw["windows"]["weekly"]["now"], 402.5, places=1)
        self.assertTrue(rw["sustained"])
        line = self.m.strip_ansi(self.m.render_runway(self.m.Ansi(False), rw, fc, "Fable"))
        self.assertIn("runway: sustained", line)
        self.assertIn("432% fable usable now", line)


class DryLane(unittest.TestCase):
    """A lane rotation could not move: its account spent, nothing with
    headroom in its pool."""

    def setUp(self):
        self.m = T.load()
        self.clock = T.Clock().attach(self.m)
        self.t = self.clock.t
        self.cfg = T.cfg(self.m, no_signal=True)

    def fleet(self):
        t, far = self.t, self.t + 100 * H
        return {"spent": usage(self.m, t, 98, 40, far),
                "other": usage(self.m, t, 98, 10, far),
                "held": usage(self.m, t, 20, 20, t + 1 * H)}   # live on another host

    def test_a_dry_lane_is_never_sustained(self):
        fleet = self.fleet()
        fc = forecast(3, 0.2, 0.2)          # the censored burn: next to nothing
        rw = self.m.fleet_runway(fc, fleet, self.cfg)
        self.assertTrue(rw["sustained"])    # what the low burn alone would say
        dry = [{"host": "ziv", "since": self.t - 2 * H, "account": "spent"}]
        rw = self.m.fleet_runway(fc, fleet, self.cfg, starved=dry)
        self.assertFalse(rw["sustained"] or rw["beyond"])
        self.assertEqual(rw["hours"], 0.0)
        line = self.m.strip_ansi(self.m.render_runway(self.m.Ansi(False), rw, fc, "Fable"))
        self.assertIn("runway: none — the fleet is already dry for ziv since", line)
        self.assertIn("spent spent and no account in its pool has headroom", line)
        self.assertNotIn("sustained", line)

    def test_record_counts_only_while_it_holds(self):
        m, fleet = self.m, self.fleet()
        ls = {"active": "spent", "starved": {"since": self.t, "account": "spent"}}
        self.assertIsNotNone(m.lane_starved(ls, fleet, self.cfg))
        # the lane moved on
        self.assertIsNone(m.lane_starved(dict(ls, active="held"), fleet, self.cfg))
        # its account's window reset
        fleet["spent"] = usage(m, self.t, 0, 0, self.t + 100 * H)
        self.assertIsNone(m.lane_starved(ls, fleet, self.cfg))
        self.assertIsNone(m.lane_starved({"active": "spent"}, fleet, self.cfg))

    def test_on_target_with_nowhere_to_go_marks_the_lane_dry(self):
        m = self.m
        master = T.bare_master(m, self.cfg, "spent")
        master.next_scan = float("inf")
        master.usages = self.fleet()
        del master.usages["held"]
        lr = master.local
        master.on_target(lr, "spent", "weekly 98%", True, False, (None, {}), None)
        self.assertEqual(lr.ls.get("starved"), {"since": self.t, "account": "spent"})
        self.assertEqual([s["host"] for s in master.starved_lanes(master.usages)], ["host"])
        # found again later: still dry since the first time
        self.clock.t += 600
        master.on_target(lr, "spent", "weekly 98%", True, False, (None, {}), None)
        self.assertEqual(lr.ls["starved"]["since"], self.t)
        # a manual [r] with nowhere to go is not the fleet running dry
        lr.ls["starved"] = None
        master.on_target(lr, "spent", "manual", False, False, (None, {}), None)
        self.assertIsNone(lr.ls.get("starved"))

    def series(self, pts):
        return [[self.t + dt, p] for dt, p in pts]

    def test_dry_lane_demand_is_its_burn_before_the_refusal(self):
        """The 45-minute fit of a refusing account decays to nothing; the
        lane's demand is what it burned up to the moment it began refusing."""
        m, t = self.m, self.t
        rising = [(-3 * H + i * 600, 70 + i * 2.0) for i in range(16)]        # 12 %/h
        flat = [(-0.5 * H + i * 600, 100.0) for i in range(4)]
        ls = {"active": "spent", "grace_until": 0,
              "samples": {"spent": {"weekly": self.series(rising + flat)}}}
        live = m.burn_fit(m.burn_series(ls, "spent", "weekly"))[0]
        self.assertLess(live, 8.0)                       # censored by the flat tail
        fits, note = m.lane_demand(ls, "spent")
        self.assertAlmostEqual(fits["weekly"][0], 12.0, places=1)
        self.assertIn("before spent began refusing", note)

    def test_dry_lane_demand_falls_back_then_says_lower_bound(self):
        m = self.m
        flat = [(-0.5 * H + i * 600, 100.0) for i in range(4)]
        ls = {"active": "spent", "grace_until": 0,
              "samples": {"spent": {"weekly": self.series(flat)}},
              "lane_burn": {"weekly": 9.0, "scoped": 4.0}}
        fits, note = m.lane_demand(ls, "spent")
        self.assertEqual({k: v[0] for k, v in fits.items()}, {"weekly": 9.0, "scoped": 4.0})
        self.assertIn("previous account", note)
        ls["lane_burn"] = None
        fits, note = m.lane_demand(ls, "spent")
        self.assertIn("lower bound", note)

    def test_serving_lane_keeps_its_live_fit(self):
        m = self.m
        rising = [(-1 * H + i * 600, 90 + i * 1.0) for i in range(7)]
        ls = {"active": "spent", "grace_until": 0,
              "samples": {"spent": {"weekly": self.series(rising)}}}
        fits, note = m.lane_demand(ls, "spent")
        self.assertIsNone(note)
        self.assertAlmostEqual(fits["weekly"][0], 6.0, places=1)


if __name__ == "__main__":
    unittest.main()
