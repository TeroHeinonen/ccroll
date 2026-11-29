"""`ccroll add` for an account a lane is live on: the new login is a second
line of tokens beside the one that lane still runs.  The store keeps the new
one whatever the lane reports — on its hello, as its CLI refreshes, when it
leaves the account — and the lane is handed it: a swap to the account it is
already on for a client, a write to the live file here.  That is no
rotation: nothing is committed and no signal goes out."""
import contextlib
import io
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _ccroll as T  # noqa: E402

ZETOR, OPS, NEO = "zetor@x.io", "ops@x.io", "neo@x.io"
TRIN = "trin@x.io"                      # an account the store does not hold


def creds(tag: str) -> dict:
    return {"claudeAiOauth": {"accessToken": f"at-{tag}", "refreshToken": f"rt-{tag}",
                              "expiresAt": 4_000_000_000_000,
                              "refreshTokenExpiresAt": 4_100_000_000_000}}


class FakeConn:
    def __init__(self):
        self.sent, self.closing, self.lane = [], False, None
        self.heard, self.last_frame = 0.0, None
        self.cols, self.rows, self.color, self.interval, self.sessions = 100, 40, False, 60, None

    def send(self, msg):
        self.sent.append(msg)

    def flush(self):
        return True

    def of(self, kind: str) -> list:
        return [m for m in self.sent if m.get("type") == kind]


class Base(unittest.TestCase):
    def setUp(self):
        self.m = T.load()
        self.cfg = T.cfg(self.m)
        for name in (OPS, ZETOR, NEO):
            self.m._register(self.cfg, None, name, creds(f"{name}-old"))
        os.makedirs(self.cfg.live_dir, exist_ok=True)
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-old"))
        state = self.m.load_state(self.cfg)
        state["active"] = NEO
        state["emails"] = {n: n for n in (OPS, ZETOR, NEO)}
        self.m.save_state(self.cfg, state)
        self.requests = []
        self.m._http = lambda *a, **k: self.requests.append(a) or (0, b"", "no network in tests", {})

    def tearDown(self):
        self.assertEqual(self.requests, [], "a request went out")

    def stored(self, name: str) -> dict:
        return self.m.read_json(os.path.join(self.cfg.root, name, self.m.CRED_FILE))

    def disk(self) -> dict:
        return self.m.read_json(self.cfg.state_path)


class MasterCase(Base):
    """A real Master, its messages taken the way its loop takes them (under
    the account's locks), its workers waited out — and nothing it does may
    wait on the thread that stands in for its UI thread."""

    def setUp(self):
        super().setUp()
        self.start()

    def start(self):
        self.master = self.m.Master(self.cfg, self.m.Ansi(enabled=False))
        self.local = self.master.local
        self.m.UI_THREAD = threading.current_thread()

    def tearDown(self):
        self.assertEqual(self.m.UI_STALLS, [])
        self.m.UI_THREAD = None
        super().tearDown()

    def take(self, c, msg) -> None:
        self.master.backlog.append((c, None if msg is None else dict(msg, v=self.m.PROTO_V)))
        self.master.take_messages()
        self.assertEqual(self.master.backlog, [])
        bad = [e[1] for e in self.master.state["events"] if "unusable message" in e[1]]
        self.assertEqual(bad, [])

    def settle(self) -> None:
        end = time.time() + 5
        while self.master.tasks and time.time() < end:
            self.master.drain()
            time.sleep(0.002)
        self.master.drain()
        self.assertEqual(self.master.tasks, {})

    def hello(self, host: str, holds: str | None, cr: dict | None, returns=()) -> FakeConn:
        c = FakeConn()
        self.take(c, {"type": "hello", "host": host, "machine": f"machine-{host}", "holds": holds,
                      "creds": cr, "live": cr is not None, "returns": list(returns), "signal": True,
                      "interval": 60, "cols": 100, "rows": 40, "color": False, "sessions": 1})
        self.assertEqual(len(c.of("welcome")), 1, c.sent)
        return c

    def relogin(self, name: str, new: dict) -> dict:
        c = FakeConn()
        self.take(c, {"type": "note", "event": f"account re-logged in: {name}", "email": name,
                      "relogin": name, "credentials": new})
        self.assertTrue(c.closing)
        return c.sent[-1]

    def link(self, msg: dict) -> FakeConn:
        """A hello as a client built it."""
        c = FakeConn()
        self.take(c, msg)
        self.assertEqual(len(c.of("welcome")), 1, c.sent)
        return c

    def profile(self) -> str:
        """The dir `ccroll add` logs a new account in into."""
        d = tempfile.mkdtemp(prefix=".login-", dir=self.cfg.root)
        self.m.write_json_atomic(os.path.join(d, self.m.CONFIG_FILE), {"hasCompletedOnboarding": True})
        return d

    def added(self, name: str, new: dict) -> dict:
        c = FakeConn()
        self.take(c, {"type": "note", "event": f"account added: {name}", "email": name,
                      "added": name, "credentials": new, "profile": self.profile()})
        self.assertTrue(c.closing)
        return c.sent[-1]

    def by_another_hand(self, name: str, cr: dict) -> None:
        """The store's file replaced by something that is not ccroll."""
        self.m.write_json_atomic(os.path.join(self.cfg.root, name, self.m.CRED_FILE), cr)

    def unsent(self, name: str) -> str | None:
        """The login of `name` recorded as filed and sent to nobody, by its tag."""
        fact = self.m.read_json(os.path.join(self.cfg.root, name, self.m.UNISSUED_FILE))
        return fact and fact["now"]

    def tag(self, cr: dict) -> str:
        return self.m.login_tag(cr["claudeAiOauth"])

    def screen(self) -> str:
        return self.master.render(self.master.local, self.m.Ansi(enabled=False))

    def renew(self, lr) -> None:
        self.master.maybe_renew(lr)
        self.settle()

    def answer(self, c: FakeConn, swap: dict, was_live: dict, ok: bool = True) -> None:
        """What a client sends back for `swap`: the tokens it had been on."""
        self.take(c, {"type": "swapped", "id": swap["id"], "ok": ok, "to": swap["to"],
                      "from": self.lane(c).get("active"),
                      "from_credentials": was_live, "identity_note": None, "reasserted": False})

    def lane(self, c: FakeConn):
        return c.lane.ls

    def events(self) -> list:
        return [e[1] for e in self.master.state["events"]]


class LinkedClient(MasterCase):
    def setUp(self):
        super().setUp()
        self.c = self.hello("doris", ZETOR, creds(f"{ZETOR}-old"))
        self.lr = self.master.remote["doris"]
        self.new = creds(f"{ZETOR}-new")

    def test_handed_the_new_login_and_nothing_older_is_filed(self):
        ls = self.lr.ls
        before = {k: ls.get(k) for k in ("last_swap", "grace_until", "active_since", "preload",
                                         "swap_snapshot", "touch_pending")}
        reply = self.relogin(ZETOR, self.new)
        self.assertTrue(reply["ok"], reply)
        self.assertEqual(reply["relogin"], ZETOR)
        self.assertEqual(reply["hosts"], ["doris"])
        self.assertIn("live on doris — it is being handed the new login", reply["msg"])
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertEqual(ls.get("relogin"), ZETOR)
        self.assertEqual(self.disk()["lanes"]["doris"]["relogin"], ZETOR)
        self.assertEqual(self.master.login_ends[ZETOR], 4_100_000_000.0)
        # its CLI refreshes the login it still runs, and says so
        self.take(self.c, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-old-r1")})
        self.assertEqual(self.stored(ZETOR), self.new)
        self.renew(self.lr)
        [swap] = self.c.of("swap")
        self.assertEqual((swap["to"], swap["credentials"]), (ZETOR, self.new))
        self.assertTrue(ls["pending"]["renew"])
        self.master.maybe_renew(self.lr)            # under way: not sent twice
        self.settle()
        self.assertEqual(len(self.c.of("swap")), 1)
        self.answer(self.c, swap, creds(f"{ZETOR}-old-r1"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertIsNone(ls.get("pending"))
        self.assertIsNone(ls.get("relogin"))
        self.assertIsNone(self.disk()["lanes"]["doris"]["relogin"])
        self.assertEqual(len(self.c.of("ack")), 1)
        # not a rotation: no signal, and nothing a swap would have reset
        self.assertEqual(self.c.of("signal"), [])
        self.assertEqual(T.feed_events(self.cfg), [])
        self.assertEqual({k: ls.get(k) for k in before}, before)
        self.assertEqual(ls.get("active"), ZETOR)
        self.assertIn("now on the new login for " + ZETOR, self.events())
        self.assertFalse([e for e in self.events() if e.startswith("→")])
        # from here its reports are the new login's, and are filed again
        self.take(self.c, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-new-r1")})
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-new-r1"))
        self.renew(self.lr)
        self.assertEqual(len(self.c.of("swap")), 1)

    def test_without_a_relogin_reports_are_filed_as_ever(self):
        self.take(self.c, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-old-r1")})
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-old-r1"))
        self.take(self.c, None)
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-old-r2"))
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-old-r2"))
        self.assertIsNone(self.lr.ls.get("relogin"))
        self.renew(self.lr)
        self.assertEqual(c2.of("swap"), [])
        # and leaving it files what the client had for it
        self.master.swap(self.lr, OPS, "test", None)
        self.settle()
        [swap] = c2.of("swap")
        self.assertEqual(self.lr.ls["pending"]["login"], self.m.login_tag(creds(f"{OPS}-old")["claudeAiOauth"]))
        self.answer(c2, swap, creds(f"{ZETOR}-old-r3"))
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-old-r3"))
        self.assertEqual(self.lr.ls.get("active"), OPS)

    def test_relogin_of_an_account_nobody_is_on_marks_nobody(self):
        reply = self.relogin(OPS, creds(f"{OPS}-new"))
        self.assertTrue(reply["ok"])
        self.assertEqual((reply["hosts"], reply["msg"]), ([], ""))
        self.assertEqual(self.stored(OPS), creds(f"{OPS}-new"))
        self.assertIsNone(self.lr.ls.get("relogin"))
        self.assertIsNone(self.master.state.get("relogin"))

    def test_rotating_away_first_never_files_the_older_login(self):
        self.relogin(ZETOR, self.new)
        self.master.swap(self.lr, OPS, "test", None)
        self.settle()
        [swap] = self.c.of("swap")
        self.assertEqual(swap["to"], OPS)
        self.answer(self.c, swap, creds(f"{ZETOR}-old-r1"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertEqual(self.lr.ls.get("active"), OPS)
        self.assertIsNone(self.lr.ls.get("relogin"))
        self.renew(self.lr)
        self.assertEqual(len(self.c.of("swap")), 1)

    def test_rotating_away_with_the_result_resent_on_the_next_hello(self):
        self.relogin(ZETOR, self.new)
        self.master.swap(self.lr, OPS, "test", None)
        self.settle()
        [swap] = self.c.of("swap")
        self.take(self.c, None)                     # the link goes before the result arrives
        result = {"type": "swapped", "id": swap["id"], "ok": True, "to": OPS, "from": ZETOR,
                  "from_credentials": creds(f"{ZETOR}-old-r1"), "identity_note": None,
                  "reasserted": False}
        self.hello("doris", OPS, creds(f"{OPS}-old"), returns=[result])
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertEqual(self.lr.ls.get("active"), OPS)
        self.assertIsNone(self.lr.ls.get("relogin"))

    def test_a_login_by_hand_to_another_account_drops_the_mark(self):
        self.relogin(ZETOR, self.new)
        self.take(self.c, {"type": "creds", "email": OPS, "credentials": creds(f"{OPS}-byhand")})
        self.assertEqual(self.lr.ls.get("active"), OPS)
        self.assertIsNone(self.lr.ls.get("relogin"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertEqual(self.stored(OPS), creds(f"{OPS}-byhand"))

    def test_a_second_relogin_while_the_first_is_on_its_way(self):
        self.relogin(ZETOR, self.new)
        self.renew(self.lr)
        [first] = self.c.of("swap")
        newer = creds(f"{ZETOR}-newer")
        reply = self.relogin(ZETOR, newer)
        self.assertEqual(reply["hosts"], ["doris"])
        self.answer(self.c, first, creds(f"{ZETOR}-old"))
        self.assertEqual(self.stored(ZETOR), newer)
        self.assertEqual(self.lr.ls.get("relogin"), ZETOR)      # it runs the first, not the newest
        self.take(self.c, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-new-r1")})
        self.assertEqual(self.stored(ZETOR), newer)
        self.renew(self.lr)
        second = self.c.of("swap")[-1]
        self.assertEqual(second["credentials"], newer)
        self.answer(self.c, second, creds(f"{ZETOR}-new-r1"))
        self.assertIsNone(self.lr.ls.get("relogin"))
        self.assertEqual(self.stored(ZETOR), newer)

    def test_what_it_runs_after_a_first_hand_over_is_known_for_the_second(self):
        """It took the first new login; a newer one's hand-over then loses
        its answer, and the host is back on exactly what the first gave it:
        the second never landed, and is sent again."""
        self.relogin(ZETOR, self.new)
        self.renew(self.lr)
        [first] = self.c.of("swap")
        newer = creds(f"{ZETOR}-newer")
        self.relogin(ZETOR, newer)
        self.answer(self.c, first, creds(f"{ZETOR}-old"))
        self.assertEqual(self.lr.ls.get("relogin_was"), self.tag(self.new))
        self.renew(self.lr)
        self.assertEqual(self.c.of("swap")[-1]["credentials"], newer)
        self.take(self.c, None)
        c2 = self.hello("doris", ZETOR, self.new)
        self.assertIsNone(self.lr.ls.get("relogin_lost"))
        self.assertEqual(self.stored(ZETOR), newer)
        self.renew(self.lr)
        self.assertEqual(c2.of("swap")[0]["credentials"], newer)

    def test_a_swap_to_the_account_in_flight_at_the_relogin(self):
        """The lane is being swapped to the account with the login before:
        once it lands there, it is still behind, and is handed the new one."""
        c = self.hello("ziv", OPS, creds(f"{OPS}-old"))
        ziv = self.master.remote["ziv"]
        self.lr.ls["active"] = None                 # doris is off zetor, however it left
        self.master.swap(ziv, ZETOR, "test", None)
        self.settle()
        [swap] = c.of("swap")
        self.assertEqual(swap["credentials"], creds(f"{ZETOR}-old"))
        reply = self.relogin(ZETOR, self.new)
        self.assertEqual(reply["hosts"], ["ziv"])
        self.assertEqual(ziv.ls.get("relogin"), ZETOR)
        self.renew(ziv)                             # not before the swap has landed
        self.assertEqual(len(c.of("swap")), 1)
        self.answer(c, swap, creds(f"{OPS}-old-r1"))
        self.assertEqual(self.stored(OPS), creds(f"{OPS}-old-r1"))   # the account it left: filed
        self.assertEqual(ziv.ls.get("active"), ZETOR)
        self.assertEqual(ziv.ls.get("relogin"), ZETOR)
        self.take(c, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-old-r1")})
        self.assertEqual(self.stored(ZETOR), self.new)
        self.renew(ziv)
        self.assertEqual(c.of("swap")[-1]["credentials"], self.new)

    def test_a_relogin_filed_while_a_swap_was_reading_the_store(self):
        """The swap's credentials were read, then the login filed, then the
        swap sent: the lane is marked as it is sent."""
        c = self.hello("ziv", OPS, creds(f"{OPS}-old"))
        ziv = self.master.remote["ziv"]
        self.lr.ls["active"] = None
        read = self.m.prepare_creds

        def read_then_relogin(cfg, acc):
            got = read(cfg, acc)
            # lands before the result is applied
            self.m.file_unissued(os.path.join(cfg.root, ZETOR, self.m.CRED_FILE), self.new)
            return got
        self.m.prepare_creds = read_then_relogin
        self.master.swap(ziv, ZETOR, "test", None)
        self.settle()
        self.m.prepare_creds = read
        [swap] = c.of("swap")
        self.assertEqual(swap["credentials"], creds(f"{ZETOR}-old"))
        self.assertEqual(ziv.ls.get("relogin"), ZETOR)
        self.assertEqual(ziv.ls.get("relogin_was"), self.tag(creds(f"{ZETOR}-old")))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertEqual(self.unsent(ZETOR), self.tag(self.new))    # what left was the older one

    def test_result_lost_then_hello_tells_whether_it_landed(self):
        self.relogin(ZETOR, self.new)
        self.renew(self.lr)
        self.take(self.c, None)
        self.assertTrue(self.lr.ls["pending"]["renew"])
        # it never arrived: the host still runs the very tokens it ran before
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-old"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertIsNone(self.lr.ls.get("pending"))
        self.assertEqual(self.lr.ls.get("relogin"), ZETOR)
        self.assertEqual(c2.of("signal"), [])       # and no swap was committed for it
        self.assertFalse([e for e in self.events() if e.startswith("→")])
        self.renew(self.lr)
        [again] = c2.of("swap")
        self.assertEqual(again["credentials"], self.new)
        # this time it lands, and only the answer is lost
        self.take(c2, None)
        c3 = self.hello("doris", ZETOR, self.new)
        self.assertIsNone(self.lr.ls.get("pending"))
        self.assertIsNone(self.lr.ls.get("relogin"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertEqual(c3.of("signal"), [])
        self.assertFalse([e for e in self.events() if e.startswith("→")])
        self.renew(self.lr)
        self.assertEqual(c3.of("swap"), [])

    def test_a_refused_hand_over_is_tried_again_at_the_lanes_cadence(self):
        clock = T.Clock().attach(self.m)
        self.relogin(ZETOR, self.new)
        good = self.m.prepare_creds

        def throttled(cfg, acc):
            raise self.m.CcrollError("token refresh throttled")
        self.m.prepare_creds = throttled
        self.renew(self.lr)
        self.assertEqual(self.c.of("swap"), [])
        self.assertEqual(self.lr.renew_at, clock.t + self.cfg.interval)
        self.assertIn("not handed over yet", self.lr.notice)
        self.m.prepare_creds = good
        self.renew(self.lr)                         # not before its next turn
        self.assertEqual(self.c.of("swap"), [])
        clock.t += self.cfg.interval
        self.renew(self.lr)
        [swap] = self.c.of("swap")
        self.answer(self.c, swap, creds(f"{ZETOR}-old"), ok=False)
        self.assertEqual(self.lr.ls.get("relogin"), ZETOR)
        self.assertIsNone(self.lr.ls.get("pending"))
        self.assertEqual(self.stored(ZETOR), self.new)


    # --- a hand-over whose answer never came -----------------------------------
    def lose(self) -> dict:
        """A hand-over sent, and the link gone before any answer."""
        self.relogin(ZETOR, self.new)
        self.renew(self.lr)
        [swap] = self.c.of("swap")
        self.take(self.c, None)
        return swap

    def test_lost_and_then_other_tokens_cannot_be_told_and_nothing_is_done(self):
        """The host comes back on tokens that are neither the ones sent nor
        the ones it ran: its CLI refreshed — the old login, or the new one.
        Sending again could roll the new one back; filing could put the old
        one in the store.  Neither happens, and the owner is told."""
        swap = self.lose()
        ls = self.lr.ls
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-refreshed"))
        self.assertEqual(ls.get("relogin_lost"), {"id": swap["id"], "login": self.tag(self.new)})
        self.assertIsNone(ls.get("pending"))
        self.assertEqual((ls.get("active"), ls.get("relogin")), (ZETOR, ZETOR))    # still held
        self.assertIn(ZETOR, self.master.holdings())
        self.assertEqual(self.stored(ZETOR), self.new)
        said = [e for e in self.events() if "cannot tell whether" in e]
        self.assertEqual(len(said), 1)
        self.assertIn(f"run `ccroll add` for {ZETOR} again", said[0])
        self.assertIn(f"⚠ doris: cannot tell whether {ZETOR} took its new login", self.screen())
        self.assertIn(f"run `ccroll add` for {ZETOR} again", self.screen())
        for _ in range(3):
            self.renew(self.lr)
        self.assertEqual(c2.of("swap"), [])
        # whatever it reports from here is filed nowhere, and changes nothing
        self.take(c2, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-refreshed-2")})
        self.assertEqual(self.stored(ZETOR), self.new)
        self.renew(self.lr)
        self.assertEqual(c2.of("swap"), [])
        self.assertEqual(len([e for e in self.events() if "cannot tell whether" in e]), 1)
        # it outlives the master
        self.take(c2, None)
        self.start()
        self.lr = self.master.remote["doris"]
        ls = self.lr.ls
        self.assertEqual(ls.get("relogin_lost")["login"], self.tag(self.new))
        c3 = self.hello("doris", ZETOR, creds(f"{ZETOR}-refreshed-3"))
        self.renew(self.lr)
        self.assertEqual(c3.of("swap"), [])
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertIn("⚠ doris: cannot tell", self.screen())
        # a login filed afresh settles it: nobody can be running that one
        newer = creds(f"{ZETOR}-newer")
        reply = self.relogin(ZETOR, newer)
        self.assertEqual(reply["hosts"], ["doris"])
        self.assertIsNone(ls.get("relogin_lost"))
        self.assertNotIn("⚠ doris: cannot tell", self.screen())
        self.renew(self.lr)
        [swap] = c3.of("swap")
        self.assertEqual(swap["credentials"], newer)
        self.answer(c3, swap, creds(f"{ZETOR}-refreshed-3"))
        self.assertEqual(self.stored(ZETOR), newer)
        self.assertEqual([ls.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)
        self.take(c3, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-newer-r1")})
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-newer-r1"))

    def test_the_tokens_it_ran_are_followed_through_its_reports(self):
        """Its CLI refreshes the login before while it is marked: that is
        what it runs, and coming back on exactly that after a lost answer
        proves the hand-over never landed."""
        self.relogin(ZETOR, self.new)
        self.assertEqual(self.lr.ls.get("relogin_was"), self.tag(creds(f"{ZETOR}-old")))
        self.take(self.c, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-old-r1")})
        self.assertEqual(self.lr.ls.get("relogin_was"), self.tag(creds(f"{ZETOR}-old-r1")))
        self.assertEqual(self.disk()["lanes"]["doris"]["relogin_was"], self.tag(creds(f"{ZETOR}-old-r1")))
        self.renew(self.lr)
        self.take(self.c, None)
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-old-r1"))
        self.assertIsNone(self.lr.ls.get("relogin_lost"))
        self.renew(self.lr)
        [again] = c2.of("swap")
        self.assertEqual(again["credentials"], self.new)
        self.assertEqual(self.stored(ZETOR), self.new)

    def test_offline_refresh_before_anything_was_sent_is_no_doubt(self):
        """Nothing had been sent: whatever it comes back on is the login
        before, however often refreshed."""
        self.relogin(ZETOR, self.new)
        self.take(self.c, None)
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-old-r7"))
        self.assertIsNone(self.lr.ls.get("relogin_lost"))
        self.assertEqual(self.lr.ls.get("relogin_was"), self.tag(creds(f"{ZETOR}-old-r7")))
        self.renew(self.lr)
        self.assertEqual(c2.of("swap")[0]["credentials"], self.new)

    def test_the_answer_coming_after_all_settles_the_doubt(self):
        swap = self.lose()
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-refreshed"))
        self.assertTrue(self.lr.ls.get("relogin_lost"))
        self.answer(c2, swap, creds(f"{ZETOR}-old"))            # it did write it
        self.assertEqual([self.lr.ls.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)
        self.assertEqual(self.stored(ZETOR), self.new)
        self.take(c2, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-new-r1")})
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-new-r1"))

    def test_the_answer_coming_after_all_that_it_was_not_written(self):
        swap = self.lose()
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-refreshed"))
        self.answer(c2, swap, creds(f"{ZETOR}-refreshed"), ok=False)
        self.assertIsNone(self.lr.ls.get("relogin_lost"))
        self.assertEqual(self.lr.ls.get("relogin"), ZETOR)
        self.renew(self.lr)
        self.assertEqual(c2.of("swap")[0]["credentials"], self.new)

    def test_a_newer_login_filed_while_the_answer_was_out_leaves_no_doubt(self):
        """Whatever the host took of the first hand-over, it is older than a
        login filed since, which has left the store for nobody."""
        self.lose()
        newer = creds(f"{ZETOR}-newer")
        self.relogin(ZETOR, newer)
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-refreshed"))
        self.assertIsNone(self.lr.ls.get("relogin_lost"))
        self.renew(self.lr)
        self.assertEqual(c2.of("swap")[0]["credentials"], newer)

    def test_another_login_in_the_store_that_nobody_filed_is_doubt(self):
        self.lose()
        self.by_another_hand(ZETOR, creds(f"{ZETOR}-by-another-hand"))
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-refreshed"))
        self.assertTrue(self.lr.ls.get("relogin_lost"))
        self.renew(self.lr)
        self.assertEqual(c2.of("swap"), [])
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-by-another-hand"))

    def test_leaving_the_account_in_doubt_files_nothing_and_says_so(self):
        self.lose()
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-refreshed"))
        self.master.swap(self.lr, OPS, "test", None)
        self.settle()
        [swap] = c2.of("swap")
        self.assertEqual(swap["to"], OPS)
        self.answer(c2, swap, creds(f"{ZETOR}-refreshed-2"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.assertEqual(self.lr.ls.get("active"), OPS)
        self.assertEqual([self.lr.ls.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)
        self.assertTrue([e for e in self.events() if "hand-over never confirmed" in e])
        self.assertNotIn("⚠ doris: cannot tell", self.screen())

    def test_a_client_whose_re_check_found_other_tokens_live(self):
        self.relogin(ZETOR, self.new)
        self.renew(self.lr)
        [swap] = self.c.of("swap")
        self.take(self.c, {"type": "swapped", "id": swap["id"], "ok": True, "to": ZETOR, "from": ZETOR,
                           "from_credentials": creds(f"{ZETOR}-old"), "identity_note": None,
                           "reasserted": False, "live": self.tag(creds(f"{ZETOR}-late"))})
        self.assertEqual(self.lr.ls.get("relogin"), ZETOR)
        self.assertEqual(self.lr.ls.get("relogin_lost"), {"login": self.tag(self.new)})
        self.assertEqual(self.stored(ZETOR), self.new)
        self.take(self.c, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-late-r1")})
        self.assertEqual(self.stored(ZETOR), self.new)
        self.renew(self.lr)
        self.assertEqual(len(self.c.of("swap")), 1)

    def test_a_client_whose_re_check_found_what_it_wrote(self):
        self.relogin(ZETOR, self.new)
        self.renew(self.lr)
        [swap] = self.c.of("swap")
        self.take(self.c, {"type": "swapped", "id": swap["id"], "ok": True, "to": ZETOR, "from": ZETOR,
                           "from_credentials": creds(f"{ZETOR}-old"), "identity_note": None,
                           "reasserted": False, "live": self.tag(self.new)})
        self.assertEqual([self.lr.ls.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)

    # --- a client that writes its swaps down ahead says what it knows -----------
    def journaled(self, holds, cr, open_=(), unsure=None, unverified=False) -> FakeConn:
        return self.link({"type": "hello", "host": "doris", "machine": "machine-doris",
                          "holds": holds, "creds": None if unverified else cr, "live": True,
                          "unverified": unverified, "returns": [], "signal": True, "interval": 60,
                          "swaps": {"open": list(open_), "unsure": unsure}})

    def test_a_journaling_client_that_never_began_it_is_sent_it_again(self):
        """It would have brought the result of a swap it carried out: none,
        and none in doubt, means the message never reached it — whatever its
        CLI refreshed meanwhile."""
        self.lose()
        c2 = self.journaled(ZETOR, creds(f"{ZETOR}-old-r4"))
        self.assertIsNone(self.lr.ls.get("relogin_lost"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.renew(self.lr)
        self.assertEqual(c2.of("swap")[0]["credentials"], self.new)

    def test_a_journaling_client_in_doubt_says_so(self):
        swap = self.lose()
        c2 = self.journaled(ZETOR, creds(f"{ZETOR}-refreshed"), unsure=swap["id"])
        self.assertEqual(self.lr.ls.get("relogin_lost")["id"], swap["id"])
        self.renew(self.lr)
        self.assertEqual(c2.of("swap"), [])
        self.assertEqual(self.stored(ZETOR), self.new)

    def test_a_swap_under_way_as_the_host_links_is_waited_for(self):
        swap = self.lose()
        c2 = self.journaled(ZETOR, creds(f"{ZETOR}-old-r4"), open_=[swap["id"]])
        self.assertEqual(self.lr.ls["pending"]["id"], swap["id"])
        self.renew(self.lr)
        self.assertEqual(c2.of("swap"), [])
        self.answer(c2, swap, creds(f"{ZETOR}-old-r4"))
        self.assertIsNone(self.lr.ls.get("relogin"))
        self.assertEqual(self.stored(ZETOR), self.new)

    def test_a_swap_in_doubt_on_a_host_that_cannot_name_its_login_keeps_both_held(self):
        """An ordinary swap: the client began it, cannot tell whether it
        wrote it, and its profile read failed.  Freeing the target would
        hand it to another machine while this one may be on it."""
        self.master.swap(self.lr, OPS, "test", None)
        self.settle()
        [swap] = self.c.of("swap")
        self.take(self.c, None)
        c2 = self.journaled(ZETOR, None, unsure=swap["id"], unverified=True)
        self.assertTrue(self.lr.ls["pending"]["unsure"])
        self.assertEqual(self.master.holdings().get(OPS), "doris")
        self.assertEqual(self.lr.ls.get("active"), ZETOR)
        self.take(c2, {"type": "creds", "email": OPS, "credentials": creds(f"{OPS}-old-r1")})
        self.assertIsNone(self.lr.ls.get("pending"))
        self.assertEqual(self.lr.ls.get("active"), OPS)
        self.assertEqual(self.stored(OPS), creds(f"{OPS}-old-r1"))

    def test_a_swap_in_doubt_that_turns_out_unwritten(self):
        self.master.swap(self.lr, OPS, "test", None)
        self.settle()
        [swap] = self.c.of("swap")
        self.take(self.c, None)
        c2 = self.journaled(ZETOR, None, unsure=swap["id"], unverified=True)
        self.take(c2, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-old-r1")})
        self.assertIsNone(self.lr.ls.get("pending"))
        self.assertEqual(self.lr.ls.get("active"), ZETOR)
        self.assertNotIn(OPS, self.master.holdings())
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-old-r1"))


class OfflineClient(MasterCase):
    def test_offline_at_the_relogin_handed_over_when_it_links(self):
        c = self.hello("doris", ZETOR, creds(f"{ZETOR}-old"))
        lr = self.master.remote["doris"]
        self.take(c, None)
        new = creds(f"{ZETOR}-new")
        reply = self.relogin(ZETOR, new)
        self.assertIn("doris, which is offline — it is handed the new login when it links", reply["msg"])
        self.renew(lr)
        self.assertEqual(c.of("swap"), [])
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-old-r1"))
        self.assertEqual(self.stored(ZETOR), new)
        self.assertEqual(lr.ls.get("relogin"), ZETOR)
        self.renew(lr)
        [swap] = c2.of("swap")
        self.assertEqual((swap["to"], swap["credentials"]), (ZETOR, new))
        self.answer(c2, swap, creds(f"{ZETOR}-old-r1"))
        self.assertIsNone(lr.ls.get("relogin"))
        self.assertEqual(self.stored(ZETOR), new)
        self.assertEqual(c2.of("signal"), [])

    def test_the_mark_outlives_the_master(self):
        c = self.hello("doris", ZETOR, creds(f"{ZETOR}-old"))
        new = creds(f"{ZETOR}-new")
        self.relogin(ZETOR, new)
        self.take(c, None)
        self.start()                                # another master, from state.json
        lr = self.master.remote["doris"]
        self.assertEqual(lr.ls.get("relogin"), ZETOR)
        c2 = self.hello("doris", ZETOR, creds(f"{ZETOR}-old-r1"))
        self.assertEqual(self.stored(ZETOR), new)
        self.renew(lr)
        self.assertEqual(c2.of("swap")[0]["credentials"], new)


class NoMasterAtAdd(MasterCase):
    def start(self):
        self.master = None                          # not until the test starts one

    def tearDown(self):
        if self.master is None:
            self.m.UI_STALLS[:] = []
        super().tearDown()

    def add(self, name: str, new: dict):
        def nobody(path):
            raise ConnectionRefusedError(path)
        self.m.unix_connect = nobody
        return self.m.file_login(self.cfg, name, new)

    def test_marked_in_state_json_then_handed_over_by_the_next_master(self):
        state = self.m.load_state(self.cfg)
        state["lanes"] = {"doris": dict(self.m.new_lane_data(), active=ZETOR, machine="machine-doris"),
                          "ziv": dict(self.m.new_lane_data(), active=OPS, machine="machine-ziv")}
        self.m.save_state(self.cfg, state)
        new = creds(f"{ZETOR}-new")
        lines, warn = self.add(ZETOR, new)
        self.assertIsNone(warn)
        self.assertEqual(lines, [f"{ZETOR} is live on doris — the master hands it the new login "
                                 f"once both run"])
        disk = self.disk()
        self.assertEqual(disk["lanes"]["doris"]["relogin"], ZETOR)
        self.assertIsNone(disk["lanes"]["ziv"]["relogin"])
        self.assertIsNone(disk["relogin"])
        self.assertIn(f"account re-logged in: {ZETOR}", [e[1] for e in disk["events"]])
        self.assertEqual(self.stored(ZETOR), new)
        MasterCase.start(self)
        lr = self.master.remote["doris"]
        c = self.hello("doris", ZETOR, creds(f"{ZETOR}-old-r1"))
        self.assertEqual(self.stored(ZETOR), new)
        self.renew(lr)
        [swap] = c.of("swap")
        self.assertEqual(swap["credentials"], new)
        self.answer(c, swap, creds(f"{ZETOR}-old-r1"))
        self.assertIsNone(lr.ls.get("relogin"))
        self.assertEqual(self.stored(ZETOR), new)

    def test_this_machines_own_login_is_marked_too(self):
        lines, warn = self.add(NEO, creds(f"{NEO}-new"))
        self.assertIsNone(warn)
        self.assertEqual(len(lines), 1)
        self.assertIn("live login on this machine", lines[0])
        self.assertEqual(self.disk()["relogin"], NEO)

    def test_a_one_shot_switch_away_never_harvests_the_older_login(self):
        new = creds(f"{NEO}-new")
        self.add(NEO, new)
        # the CLI refreshes the login it runs: the live file is the newer file now
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-old-r1"))
        later = os.stat(os.path.join(self.cfg.root, NEO, self.m.CRED_FILE)).st_mtime + 5
        os.utime(self.cfg.live_path, (later, later))
        self.m.SWAP_VERIFY_DELAY_S = 0
        state = self.m.load_state(self.cfg)
        self.m.do_swap(self.cfg, state, self.m.get_account(self.cfg, OPS), "manual")
        self.assertEqual(self.stored(NEO), new)
        self.assertIsNone(self.disk()["relogin"])
        self.assertEqual(self.m.read_json(self.cfg.live_path), creds(f"{OPS}-old"))

    def test_adopt_does_not_file_the_older_live_login(self):
        new = creds(f"{NEO}-new")
        self.add(NEO, new)
        self.m._email_of_creds = lambda oauth, retries=3: NEO
        with self.assertRaises(self.m.CcrollError):
            self.m.cmd_adopt(self.cfg, self.m.Ansi(enabled=False))
        self.assertEqual(self.stored(NEO), new)

    def test_an_older_master_that_only_logs_the_note_is_not_trusted_with_it(self):
        """A master from before this change answers "recorded" and files
        nothing: the command files the login itself, and says what to do."""
        sent = []
        self.m._note_master = lambda cfg, note: sent.append(note) or {"type": "noted", "ok": True,
                                                                     "msg": "recorded"}
        new = creds(f"{ZETOR}-new")
        lines, warn = self.m.file_login(self.cfg, ZETOR, new)
        self.assertEqual(sent[0]["relogin"], ZETOR)
        self.assertEqual(self.stored(ZETOR), new)
        self.assertIn("older ccroll", warn)
        self.assertIn("restart the master", warn)


class LocalLane(MasterCase):
    """The master's own live login: the same bug by another road — its CLI's
    next refresh was harvested into the store, over the new login."""

    def setUp(self):
        super().setUp()
        self.new = creds(f"{NEO}-new")
        self.m.fetch_email = lambda token: NEO

    def test_cli_refresh_is_not_harvested_and_the_live_file_is_renewed(self):
        st = self.master.state
        before = {k: st.get(k) for k in ("last_swap", "grace_until", "active_since", "preload",
                                         "swap_snapshot", "touch_pending")}
        reply = self.relogin(NEO, self.new)
        self.assertEqual(reply["hosts"], [self.master.host])
        self.assertIn("its sessions are being moved onto the new login", reply["msg"])
        self.assertEqual(st.get("relogin"), NEO)
        # the CLI refreshes the login it runs; the live file is now the newer file
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-old-r1"))
        later = os.stat(os.path.join(self.cfg.root, NEO, self.m.CRED_FILE)).st_mtime + 5
        os.utime(self.cfg.live_path, (later, later))
        self.master.check_live()
        self.settle()
        self.assertEqual(self.stored(NEO), self.new)
        self.assertEqual(st.get("active"), NEO)
        self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), self.new)
        self.assertEqual(self.stored(NEO), self.new)
        self.assertIsNone(st.get("relogin"))
        self.assertIsNone(self.disk()["relogin"])
        self.assertEqual(T.feed_events(self.cfg), [])
        self.assertEqual({k: st.get(k) for k in before}, before)
        self.assertFalse([e for e in self.events() if e.startswith("→")])
        self.assertIn("now on the new login for " + NEO, self.events())
        # the re-check a swap gets is owed, and the monitor knows the write as ours
        self.assertEqual(self.master.reassert[2], NEO)
        self.master.reassert = None
        self.assertIsNone(self.master.monitor.changed())
        # from here its refreshes are the new login's, and are harvested again
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-new-r1"))
        later += 5
        os.utime(self.cfg.live_path, (later, later))
        self.master.check_live()
        self.settle()
        self.assertEqual(self.stored(NEO), creds(f"{NEO}-new-r1"))

    def test_rotating_away_first_does_not_harvest_the_older_login(self):
        self.relogin(NEO, self.new)
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-old-r1"))
        later = os.stat(os.path.join(self.cfg.root, NEO, self.m.CRED_FILE)).st_mtime + 5
        os.utime(self.cfg.live_path, (later, later))
        self.master.swap(self.local, OPS, "test", None)
        self.settle()
        self.assertEqual(self.master.state.get("active"), OPS)
        self.assertEqual(self.stored(NEO), self.new)
        self.assertIsNone(self.master.state.get("relogin"))
        self.master.reassert = None

    def test_a_write_the_last_run_made_but_never_recorded(self):
        self.relogin(NEO, self.new)
        self.m.write_json_atomic(self.cfg.live_path, self.new)
        self.master.maybe_renew(self.local)
        self.assertEqual(self.master.tasks, {})     # nothing to write: only the mark to drop
        self.assertIsNone(self.master.state.get("relogin"))

    def test_the_write_is_written_down_ahead_and_struck_once_done(self):
        self.relogin(NEO, self.new)
        seen = []
        write = self.m.renew_live

        def watched(cfg, acc):
            seen.append((self.disk()["relogin_try"], self.unsent(NEO)))
            return write(cfg, acc)
        self.m.renew_live = watched
        self.renew(self.local)
        self.assertEqual(seen, [(self.tag(creds(f"{NEO}-old")), self.tag(self.new))])
        self.assertIsNone(self.unsent(NEO))         # it left the store
        self.assertIsNone(self.disk()["relogin_try"])
        self.assertEqual(self.m.read_json(self.cfg.live_path), self.new)
        self.master.reassert = None

    def recheck(self) -> None:
        """The re-check a moment after the write, run now."""
        self.master.start_reassert()
        self.settle()
        self.assertIsNone(self.master.reassert)

    def test_a_late_refresh_landing_before_the_re_check_is_doubt(self):
        """A refresh the CLI had under way finishes just after the write —
        of the login before, with its token rotated, which the re-check
        cannot recognise: the live file is on tokens nobody can place."""
        self.relogin(NEO, self.new)
        self.renew(self.local)
        st = self.master.state
        self.assertIsNone(st.get("relogin"))
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-late"))
        self.recheck()
        self.assertEqual((st.get("relogin"), st.get("relogin_lost")), (NEO, {"login": self.tag(self.new)}))
        self.assertEqual(self.m.read_json(self.cfg.live_path), creds(f"{NEO}-late"))
        self.assertIn(f"⚠ {self.master.host}: cannot tell whether {NEO}", self.screen())
        # and what the CLI writes from here is harvested nowhere
        later = os.stat(os.path.join(self.cfg.root, NEO, self.m.CRED_FILE)).st_mtime + 5
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-late-r1"))
        os.utime(self.cfg.live_path, (later, later))
        self.master.check_live()
        self.settle()
        self.assertEqual(self.stored(NEO), self.new)
        self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), creds(f"{NEO}-late-r1"))

    def test_the_re_check_finding_what_was_written_changes_nothing(self):
        self.relogin(NEO, self.new)
        self.renew(self.local)
        self.recheck()
        self.assertEqual([self.master.state.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)
        self.master.swap(self.local, OPS, "test", None)     # and an ordinary swap's is as ever
        self.settle()
        self.m.write_json_atomic(self.cfg.live_path, creds("someone-else"))
        self.recheck()
        self.assertIsNone(self.master.state.get("relogin"))

    def test_a_newer_login_filed_during_the_write_follows_without_doubt(self):
        self.relogin(NEO, self.new)
        newer = creds(f"{NEO}-newer")
        write = self.m.renew_live

        def write_then_relogin(cfg, acc):
            got = write(cfg, acc)
            self.m.file_unissued(os.path.join(cfg.root, NEO, self.m.CRED_FILE), newer)
            return got
        self.m.renew_live = write_then_relogin
        self.renew(self.local)
        self.m.renew_live = write
        st = self.master.state
        self.assertEqual(self.m.read_json(self.cfg.live_path), self.new)
        self.assertEqual((st.get("relogin"), st.get("relogin_try")), (NEO, None))
        self.assertEqual(st.get("relogin_was"), self.tag(self.new))
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-new-r1"))
        self.recheck()                              # whatever it runs is older than the newer one
        self.assertIsNone(st.get("relogin_lost"))
        self.assertEqual(st.get("relogin_was"), self.tag(creds(f"{NEO}-new-r1")))
        self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), newer)
        self.assertEqual([st.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)
        self.master.reassert = None

    def test_a_write_begun_by_the_last_run_that_never_happened_is_made(self):
        self.relogin(NEO, self.new)
        self.master.state["relogin_try"] = self.tag(creds(f"{NEO}-old"))    # what the live file still is
        self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), self.new)
        self.assertEqual([self.master.state.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)
        self.master.reassert = None

    def test_a_write_begun_by_the_last_run_and_a_live_file_that_is_neither(self):
        """The last run set out to replace tokens the live file no longer
        holds, and it is not the store's login either: written and then
        refreshed, or refreshed and never written.  Not written again."""
        self.relogin(NEO, self.new)
        self.master.state["relogin_try"] = self.tag(creds(f"{NEO}-old"))
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-refreshed"))
        for _ in range(2):
            self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), creds(f"{NEO}-refreshed"))
        self.assertEqual(self.stored(NEO), self.new)
        self.assertEqual(self.master.state.get("relogin_lost"), {"login": self.tag(self.new)})
        self.assertEqual(self.disk()["relogin_lost"], {"login": self.tag(self.new)})
        self.assertEqual(self.master.state.get("active"), NEO)
        self.assertIn(f"⚠ {self.master.host}: cannot tell whether {NEO}", self.screen())
        self.assertEqual(len([e for e in self.events() if "cannot tell whether" in e]), 1)
        # its CLI's refreshes are harvested nowhere meanwhile
        later = os.stat(os.path.join(self.cfg.root, NEO, self.m.CRED_FILE)).st_mtime + 5
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-refreshed-2"))
        os.utime(self.cfg.live_path, (later, later))
        self.master.check_live()
        self.settle()
        self.assertEqual(self.stored(NEO), self.new)
        # a login filed afresh settles it
        newer = creds(f"{NEO}-newer")
        self.relogin(NEO, newer)
        self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), newer)
        self.assertEqual([self.master.state.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)
        self.master.reassert = None

    def test_command_reaches_the_master_over_its_socket(self):
        """What `ccroll add` sends is what the master takes: it files the
        login, the command files nothing itself."""
        ours, theirs = socket.socketpair()
        wire = []

        def serve():
            buf = b""
            while b"\n" not in buf:
                buf += theirs.recv(65536)
            msg = json.loads(buf.split(b"\n")[0])
            wire.append(msg)
            c = FakeConn()
            with self.m.try_hold(self.master.msg_paths(msg)) as held:
                assert held
                self.master.on_message(c, msg)
            theirs.sendall(b"".join(self.m.frame_msg(m) for m in c.sent))
            theirs.close()
        t = threading.Thread(target=serve)
        t.start()
        self.m.unix_connect = lambda path: ours
        registered = []
        register = self.m._register
        self.m._register = lambda *a: registered.append(a) or register(*a)
        self.m.UI_THREAD = None                     # the command is another process
        lines, warn = self.m.file_login(self.cfg, NEO, self.new)
        t.join(5)
        self.assertEqual(registered, [])
        self.assertIsNone(warn)
        self.assertEqual(wire[0]["relogin"], NEO)
        self.assertEqual(self.master.msg_paths(wire[0]),
                         [os.path.join(self.cfg.root, NEO, self.m.CRED_FILE)])
        self.assertEqual(lines, [f"{NEO} is the live login on this machine — its sessions are "
                                 f"being moved onto the new login"])
        self.assertEqual(self.stored(NEO), self.new)
        self.assertEqual(self.master.state.get("relogin"), NEO)


class Unissued(MasterCase):
    """A login `ccroll add` filed has left the store for nobody: tokens any
    lane reports for that account are an older login's — a lane the master
    never knew to be on it included — and are never filed over it."""

    def fact(self, name):
        return self.unsent(name)

    def test_first_add_of_an_account_a_client_is_live_on(self):
        c = self.hello("doris", TRIN, creds(f"{TRIN}-old"))
        lr = self.master.remote["doris"]
        self.assertIsNone(lr.ls.get("active"))
        self.assertEqual(lr.ls.get("stray"), {"email": TRIN, "tag": self.tag(creds(f"{TRIN}-old"))})
        new = creds(f"{TRIN}-new")
        reply = self.added(TRIN, new)
        self.assertTrue(reply["ok"], reply)
        self.assertEqual((reply["added"], reply["hosts"]), (TRIN, ["doris"]))
        self.assertIn(f"{TRIN} is live on doris — it is being handed the new login", reply["msg"])
        self.assertEqual(self.stored(TRIN), new)
        self.assertIn(TRIN, [acc.name for acc in self.master.accounts])
        self.assertFalse([d for d in os.listdir(self.cfg.root) if d.startswith(".login-")])
        self.assertEqual(self.master.login_ends[TRIN], 4_100_000_000.0)
        self.assertEqual((lr.ls.get("active"), lr.ls.get("relogin")), (TRIN, TRIN))
        self.assertIsNone(lr.ls.get("stray"))
        self.assertEqual(self.master.holdings().get(TRIN), "doris")
        self.assertEqual(self.fact(TRIN), self.tag(new))
        # its CLI refreshes the login it runs: filed nowhere
        self.take(c, {"type": "creds", "email": TRIN, "credentials": creds(f"{TRIN}-old-r1")})
        self.assertEqual(self.stored(TRIN), new)
        self.renew(lr)
        [swap] = c.of("swap")
        self.assertEqual((swap["to"], swap["credentials"]), (TRIN, new))
        self.assertIsNone(self.fact(TRIN))          # it has left the store now
        self.answer(c, swap, creds(f"{TRIN}-old-r1"))
        self.assertEqual(self.stored(TRIN), new)
        self.assertIsNone(lr.ls.get("relogin"))
        self.assertEqual(c.of("signal"), [])
        self.take(c, {"type": "creds", "email": TRIN, "credentials": creds(f"{TRIN}-new-r1")})
        self.assertEqual(self.stored(TRIN), creds(f"{TRIN}-new-r1"))

    def test_first_add_and_a_client_nothing_said_was_on_it(self):
        """The lane is not known to be on the account (a state from before
        this was recorded): its next report is what marks it."""
        c = self.hello("doris", TRIN, creds(f"{TRIN}-old"))
        lr = self.master.remote["doris"]
        lr.ls["stray"] = None
        new = creds(f"{TRIN}-new")
        reply = self.added(TRIN, new)
        self.assertEqual((reply["ok"], reply["hosts"], reply["msg"]), (True, [], ""))
        self.assertIsNone(lr.ls.get("relogin"))
        self.take(c, {"type": "creds", "email": TRIN, "credentials": creds(f"{TRIN}-old-r1")})
        self.assertEqual(self.stored(TRIN), new)
        self.assertEqual((lr.ls.get("active"), lr.ls.get("relogin")), (TRIN, TRIN))
        self.assertEqual(lr.ls.get("relogin_was"), self.tag(creds(f"{TRIN}-old-r1")))
        self.assertTrue([e for e in self.events() if "runs an older login of " + TRIN in e])
        self.renew(lr)
        self.assertEqual(c.of("swap")[0]["credentials"], new)

    def test_a_dir_left_without_a_login_is_filled_and_guarded_the_same(self):
        os.makedirs(os.path.join(self.cfg.root, TRIN))
        c = self.hello("doris", TRIN, creds(f"{TRIN}-old"))
        new = creds(f"{TRIN}-new")
        reply = self.added(TRIN, new)
        self.assertEqual(reply["hosts"], ["doris"])
        self.assertEqual(self.stored(TRIN), new)
        self.take(c, None)
        self.hello("doris", TRIN, creds(f"{TRIN}-old-r1"))
        self.assertEqual(self.stored(TRIN), new)

    def test_an_add_the_master_cannot_place_is_refused_and_nothing_recorded(self):
        elsewhere = tempfile.mkdtemp(prefix=".login-")      # a profile, but not one of this store
        self.m.write_json_atomic(os.path.join(elsewhere, self.m.CONFIG_FILE), {})
        c = FakeConn()
        self.take(c, {"type": "note", "event": f"account added: {TRIN}", "email": TRIN, "added": TRIN,
                      "credentials": creds(f"{TRIN}-new"), "profile": elsewhere})
        self.assertFalse(c.sent[-1]["ok"])
        self.assertNotIn("added", c.sent[-1])
        self.assertFalse(os.path.exists(os.path.join(self.cfg.root, TRIN)))
        self.assertFalse([e for e in self.events() if "account added" in e])
        self.assertEqual(os.listdir(elsewhere), [self.m.CONFIG_FILE])

    def test_relogin_with_nobody_on_it_then_a_host_turns_up_on_the_older_login(self):
        new = creds(f"{OPS}-new")
        self.relogin(OPS, new)
        self.assertEqual(self.fact(OPS), self.tag(new))
        self.start()                                # the fact outlives the master
        self.assertEqual(self.fact(OPS), self.tag(new))
        c = self.hello("ziv", OPS, creds(f"{OPS}-older"))
        ziv = self.master.remote["ziv"]
        self.assertEqual(self.stored(OPS), new)
        self.assertEqual((ziv.ls.get("active"), ziv.ls.get("relogin")), (OPS, OPS))
        self.assertEqual(self.master.holdings().get(OPS), "ziv")
        self.renew(ziv)
        [swap] = c.of("swap")
        self.assertEqual((swap["to"], swap["credentials"]), (OPS, new))
        self.answer(c, swap, creds(f"{OPS}-older"))
        self.assertEqual(self.stored(OPS), new)
        self.assertIsNone(ziv.ls.get("relogin"))

    def test_a_host_leaving_an_account_it_was_never_known_on_files_nothing_older(self):
        """A swap's result names the account left: tokens for one whose
        store login is still unsent are older, whatever the lane was
        thought to be on."""
        c = self.hello("ziv", ZETOR, creds(f"{ZETOR}-old"))
        ziv = self.master.remote["ziv"]
        new = creds(f"{OPS}-new")
        self.relogin(OPS, new)
        self.master.swap(ziv, NEO, "test", None)
        self.local.ls["active"] = None
        self.settle()
        [swap] = c.of("swap")
        self.take(c, {"type": "swapped", "id": swap["id"], "ok": True, "to": NEO, "from": OPS,
                      "from_credentials": creds(f"{OPS}-older"), "identity_note": None,
                      "reasserted": False})
        self.assertEqual(self.stored(OPS), new)

    def test_the_fact_follows_the_masters_own_refresh(self):
        new, r1 = creds(f"{OPS}-new"), creds(f"{OPS}-new-r1")
        self.relogin(OPS, new)
        path = os.path.join(self.cfg.root, OPS, self.m.CRED_FILE)
        ui, self.m.UI_THREAD = self.m.UI_THREAD, None       # a worker's refresh
        self.assertTrue(self.m.write_refreshed(path, new["claudeAiOauth"], r1))
        self.m.UI_THREAD = ui
        self.assertEqual(self.fact(OPS), self.tag(r1))
        self.start()                                # whichever ccroll made the refresh
        self.hello("ziv", OPS, creds(f"{OPS}-older"))
        self.assertEqual(self.stored(OPS), r1)
        self.assertEqual(self.master.remote["ziv"].ls.get("relogin"), OPS)

    def test_the_fact_goes_when_the_login_is_sent_to_a_client(self):
        c = self.hello("ziv", ZETOR, creds(f"{ZETOR}-old"))
        ziv = self.master.remote["ziv"]
        new = creds(f"{OPS}-new")
        self.relogin(OPS, new)
        self.master.swap(ziv, OPS, "test", None)
        self.settle()
        [swap] = c.of("swap")
        self.assertEqual(swap["credentials"], new)
        self.assertIsNone(self.fact(OPS))
        self.answer(c, swap, creds(f"{ZETOR}-old"))
        # its refreshes of it are the store's to keep, as ever
        self.take(c, {"type": "creds", "email": OPS, "credentials": creds(f"{OPS}-new-r1")})
        self.assertEqual(self.stored(OPS), creds(f"{OPS}-new-r1"))
        self.assertIsNone(ziv.ls.get("relogin"))
        self.renew(ziv)
        self.assertEqual(len(c.of("swap")), 1)

    def test_the_fact_goes_before_this_machine_is_swapped_to_it(self):
        new = creds(f"{OPS}-new")
        self.relogin(OPS, new)
        seen = []
        write = self.m.write_json_atomic

        def watched(path, blob):
            if path == self.cfg.live_path:
                seen.append(self.fact(OPS))
            return write(path, blob)
        self.m.write_json_atomic = watched
        self.master.swap(self.local, OPS, "test", None)
        self.settle()
        self.m.write_json_atomic = write
        self.assertEqual(seen, [None])              # struck before the live file is written
        self.assertIsNone(self.fact(OPS))
        self.assertEqual(self.m.read_json(self.cfg.live_path), new)
        self.master.reassert = None

    def test_a_store_changed_by_another_hand_is_presumed_nothing_of(self):
        self.relogin(OPS, creds(f"{OPS}-new"))
        self.by_another_hand(OPS, creds(f"{OPS}-other"))
        self.hello("ziv", OPS, creds(f"{OPS}-reported"))
        self.assertEqual(self.stored(OPS), creds(f"{OPS}-reported"))    # as ever
        self.assertIsNone(self.master.remote["ziv"].ls.get("relogin"))
        self.assertIsNone(self.fact(OPS))

    def test_a_refresh_cut_short_before_its_tokens_were_filed(self):
        """The fact is written ahead of a refresh's tokens, naming both: it
        holds whichever of the two the store is then found with."""
        new, r1 = creds(f"{OPS}-new"), creds(f"{OPS}-new-r1")
        self.relogin(OPS, new)
        path = os.path.join(self.cfg.root, OPS, self.m.CRED_FILE)
        self.m.follow_unissued(path, self.tag(new), self.tag(r1))    # … and the run ended there
        self.assertEqual(self.stored(OPS), new)
        self.hello("ziv", OPS, creds(f"{OPS}-older"))
        self.assertEqual(self.stored(OPS), new)
        self.assertEqual(self.master.remote["ziv"].ls.get("relogin"), OPS)

    def test_a_refresh_of_other_tokens_than_the_facts_strikes_it(self):
        self.relogin(OPS, creds(f"{OPS}-new"))
        self.by_another_hand(OPS, creds(f"{OPS}-other"))
        path = os.path.join(self.cfg.root, OPS, self.m.CRED_FILE)
        ui, self.m.UI_THREAD = self.m.UI_THREAD, None
        self.assertTrue(self.m.write_refreshed(path, creds(f"{OPS}-other")["claudeAiOauth"],
                                               creds(f"{OPS}-other-r1")))
        self.m.UI_THREAD = ui
        self.assertIsNone(self.fact(OPS))

    def test_a_host_that_reports_the_very_login_has_it(self):
        """However it came by it: the login is in use, and its reports are
        filed like any holder's."""
        new = creds(f"{OPS}-new")
        self.relogin(OPS, new)
        same = {"claudeAiOauth": dict(new["claudeAiOauth"], accessToken="at-refreshed-in-place")}
        self.hello("ziv", OPS, same)
        self.assertEqual(self.stored(OPS), same)
        self.assertIsNone(self.fact(OPS))
        self.assertIsNone(self.master.remote["ziv"].ls.get("relogin"))

    def test_removing_the_account_takes_the_fact_with_it(self):
        self.relogin(OPS, creds(f"{OPS}-new"))
        c = FakeConn()
        self.take(c, {"type": "remove", "name": OPS})
        self.assertTrue(c.sent[-1]["ok"], c.sent)
        self.assertFalse(os.path.exists(os.path.join(self.cfg.root, OPS)))
        self.assertTrue(os.path.exists(os.path.join(c.sent[-1]["dest"], self.m.UNISSUED_FILE)))

    # --- this machine's own live login ------------------------------------------
    def stray_here(self, cr: dict) -> None:
        """A login by hand here to an account the store does not hold."""
        self.m.fetch_email = lambda token: TRIN
        self.m.write_json_atomic(self.cfg.live_path, cr)
        self.later = getattr(self, "later", time.time()) + 5
        os.utime(self.cfg.live_path, (self.later, self.later))
        self.master.check_live()
        self.settle()

    def test_first_add_of_the_account_this_machine_is_live_on(self):
        self.stray_here(creds(f"{TRIN}-old"))
        st = self.master.state
        self.assertIsNone(st.get("active"))
        self.assertEqual(st.get("stray"), {"email": TRIN, "tag": self.tag(creds(f"{TRIN}-old"))})
        new = creds(f"{TRIN}-new")
        reply = self.added(TRIN, new)
        self.assertEqual(reply["hosts"], [self.master.host])
        self.assertIn("its sessions are being moved onto the new login", reply["msg"])
        self.assertEqual((st.get("active"), st.get("relogin")), (TRIN, TRIN))
        # its CLI refreshes the login it runs: harvested nowhere
        self.stray_here(creds(f"{TRIN}-old-r1"))
        self.assertEqual(self.stored(TRIN), new)
        self.assertEqual(st.get("active"), TRIN)
        self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), new)
        self.assertEqual(self.stored(TRIN), new)
        self.assertIsNone(st.get("relogin"))
        self.assertEqual(T.feed_events(self.cfg), [])
        self.master.reassert = None

    def test_a_stray_login_here_that_is_no_longer_the_live_one_is_not_assumed(self):
        self.stray_here(creds(f"{TRIN}-old"))
        self.m.write_json_atomic(self.cfg.live_path, creds("somebody-else"))    # not yet looked at
        reply = self.added(TRIN, creds(f"{TRIN}-new"))
        self.assertEqual(reply["hosts"], [])
        self.assertIsNone(self.master.state.get("active"))
        self.assertIsNone(self.master.state.get("relogin"))
        self.master.monitor.note_own_write()

    def test_added_while_unnamed_here_then_detected_on_its_next_refresh(self):
        """Nothing recorded which account the live login was: the first
        change the monitor names is what marks the lane — and is not
        harvested over the login just added."""
        st = self.master.state
        st["active"] = None
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{TRIN}-old"))
        self.master.monitor.note_own_write()
        new = creds(f"{TRIN}-new")
        self.assertEqual(self.added(TRIN, new)["hosts"], [])
        self.stray_here(creds(f"{TRIN}-old-r1"))
        self.assertEqual((st.get("active"), st.get("relogin")), (TRIN, TRIN))
        self.assertEqual(self.stored(TRIN), new)
        self.stray_here(creds(f"{TRIN}-old-r2"))
        self.assertEqual(self.stored(TRIN), new)
        self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), new)
        self.master.reassert = None

    def test_adopt_through_the_master_marks_instead_of_filing(self):
        st = self.master.state
        st["active"] = None
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{TRIN}-old"))
        self.master.monitor.note_own_write()
        new = creds(f"{TRIN}-new")
        self.added(TRIN, new)
        c = FakeConn()
        self.take(c, {"type": "note", "event": f"adopted live login: {TRIN}", "email": TRIN,
                      "live": TRIN})
        self.assertTrue(c.sent[-1]["ok"])
        self.assertEqual((st.get("active"), st.get("relogin")), (TRIN, TRIN))
        self.renew(self.local)
        self.assertEqual(self.m.read_json(self.cfg.live_path), new)
        self.assertEqual(self.stored(TRIN), new)
        self.master.reassert = None


class UnissuedNoMaster(NoMasterAtAdd):
    def profile(self) -> str:
        return MasterCase.profile(self)

    def add_new(self, name: str, new: dict):
        def nobody(path):
            raise ConnectionRefusedError(path)
        self.m.unix_connect = nobody
        return self.m.file_login(self.cfg, name, new, self.profile())

    def test_first_add_with_a_client_live_on_it_then_the_next_master(self):
        state = self.m.load_state(self.cfg)
        old = creds(f"{TRIN}-old")
        state["lanes"] = {"doris": dict(self.m.new_lane_data(), machine="machine-doris",
                                        stray={"email": TRIN, "tag": self.tag(old)})}
        self.m.save_state(self.cfg, state)
        new = creds(f"{TRIN}-new")
        lines, warn = self.add_new(TRIN, new)
        self.assertIsNone(warn)
        self.assertEqual(lines, [f"{TRIN} is live on doris — the master hands it the new login "
                                 f"once both run"])
        disk = self.disk()
        self.assertEqual(self.stored(TRIN), new)
        self.assertEqual(self.unsent(TRIN), self.tag(new))
        self.assertEqual((disk["lanes"]["doris"]["active"], disk["lanes"]["doris"]["relogin"]), (TRIN, TRIN))
        self.assertIn(f"account added: {TRIN}", [e[1] for e in disk["events"]])
        MasterCase.start(self)
        lr = self.master.remote["doris"]
        c = self.hello("doris", TRIN, creds(f"{TRIN}-old-r1"))
        self.assertEqual(self.stored(TRIN), new)
        self.renew(lr)
        [swap] = c.of("swap")
        self.assertEqual(swap["credentials"], new)

    def test_relogin_with_nobody_on_it_is_recorded_for_the_next_master(self):
        new = creds(f"{OPS}-new")
        self.add(OPS, new)
        self.assertEqual(self.unsent(OPS), self.tag(new))
        MasterCase.start(self)
        self.hello("ziv", OPS, creds(f"{OPS}-older"))
        self.assertEqual(self.stored(OPS), new)
        self.assertEqual(self.master.remote["ziv"].ls.get("relogin"), OPS)

    def test_adopt_marks_the_older_live_login_instead_of_filing_it(self):
        state = self.m.load_state(self.cfg)
        state["active"] = None
        self.m.save_state(self.cfg, state)
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{TRIN}-old"))
        new = creds(f"{TRIN}-new")
        self.add_new(TRIN, new)
        self.m._email_of_creds = lambda oauth, retries=3: TRIN
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(self.m.cmd_adopt(self.cfg, self.m.Ansi(enabled=False)), 0)
        self.assertEqual(self.stored(TRIN), new)
        disk = self.disk()
        self.assertEqual((disk["active"], disk["relogin"]), (TRIN, TRIN))
        self.assertEqual(disk["relogin_was"], self.tag(creds(f"{TRIN}-old")))

    def test_a_login_filed_from_a_live_file_is_a_login_in_use(self):
        self.add(OPS, creds(f"{OPS}-new"))
        self.m._register(self.cfg, None, OPS, creds(f"{OPS}-adopted"))
        self.assertIsNone(self.unsent(OPS))

    def test_a_harvest_never_lands_on_a_login_nobody_was_sent(self):
        """The lowest rung: whatever the caller believed of the lane, live
        tokens are not written over a login that has left the store for
        nobody — and are, as ever, over any other."""
        new = creds(f"{NEO}-new")
        self.m.file_unissued(os.path.join(self.cfg.root, NEO, self.m.CRED_FILE), new)
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{NEO}-old-r1"))
        later = os.stat(os.path.join(self.cfg.root, NEO, self.m.CRED_FILE)).st_mtime + 5
        os.utime(self.cfg.live_path, (later, later))
        self.m.harvest_into(self.cfg, NEO)
        self.assertEqual(self.stored(NEO), new)
        self.assertEqual(self.unsent(NEO), self.tag(new))
        self.m.harvest_into(self.cfg, OPS)
        self.assertEqual(self.stored(OPS), creds(f"{NEO}-old-r1"))

    def test_adopt_of_an_account_nothing_was_added_for_files_it_as_ever(self):
        state = self.m.load_state(self.cfg)
        state["active"] = None
        self.m.save_state(self.cfg, state)
        self.m.write_json_atomic(self.cfg.live_path, creds(f"{OPS}-byhand"))
        self.m._email_of_creds = lambda oauth, retries=3: OPS
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(self.m.cmd_adopt(self.cfg, self.m.Ansi(enabled=False)), 0)
        self.assertEqual(self.stored(OPS), creds(f"{OPS}-byhand"))
        self.assertIsNone(self.disk()["relogin"])

    def test_a_one_shot_switch_to_it_issues_it(self):
        new = creds(f"{OPS}-new")
        self.add(OPS, new)
        self.m.SWAP_VERIFY_DELAY_S = 0
        state = self.m.load_state(self.cfg)
        self.m.do_swap(self.cfg, state, self.m.get_account(self.cfg, OPS), "manual")
        self.assertIsNone(self.unsent(OPS))
        self.assertEqual(self.m.read_json(self.cfg.live_path), new)

    def test_an_older_master_is_not_trusted_with_a_first_add_either(self):
        sent = []
        self.m._note_master = lambda cfg, note: sent.append(note) or {"type": "noted", "ok": True,
                                                                     "msg": "recorded"}
        new = creds(f"{TRIN}-new")
        lines, warn = self.m.file_login(self.cfg, TRIN, new, self.profile())
        self.assertEqual(sent[0]["added"], TRIN)
        self.assertEqual(self.stored(TRIN), new)
        self.assertIn("restart the master", warn)


class JournalingClient(MasterCase):
    """The client's half: a swap is written down ahead of the live write,
    so a run ended between the write and its report leaves the next one able
    to say what happened — from the files, with no request and no guess."""

    def setUp(self):
        super().setUp()
        self.clock = T.Clock(time.time()).attach(self.m)
        self.ccfg = T.cfg(self.m)
        os.makedirs(self.ccfg.live_dir, exist_ok=True)
        os.makedirs(os.path.join(self.ccfg.root, ".ccroll"), exist_ok=True)
        self.was = creds(f"{ZETOR}-old-r1")
        self.m.write_json_atomic(self.ccfg.live_path, self.was)
        self.client = self.boot()
        self.client.note_held(ZETOR, self.was["claudeAiOauth"])
        self.c = self.link(self.says(self.client))
        self.lr = self.master.remote["doris"]
        self.new = creds(f"{ZETOR}-new")
        self.relogin(ZETOR, self.new)
        self.renew(self.lr)
        [self.swap] = self.c.of("swap")
        self.journal = {"path": self.client.journal, "id": self.swap["id"], "from": ZETOR}

    def boot(self):
        return self.m.Client(self.ccfg, self.m.Ansi(enabled=False), "master", ["true"], "doris")

    def says(self, client) -> dict:
        """The hello it sends as it links."""
        sent = []
        client.proc, client.send = object(), sent.append
        client.identify(lambda email, cr: client.hello(client.gen, email, cr))
        end = time.time() + 5
        while not sent and time.time() < end:
            client.drain()
            time.sleep(0.002)
        client.proc = None
        del client.send
        return sent[0]

    def carry(self, client, swap: dict) -> None:
        client.handle(dict(swap, v=self.m.PROTO_V))
        end = time.time() + 5
        while (client.tasks or client.timers or client.swapping) and time.time() < end:
            self.clock.t += self.m.SWAP_VERIFY_DELAY_S
            client.drain()
            time.sleep(0.002)
        self.assertIsNone(client.swapping)

    def live(self) -> dict:
        return self.m.read_json(self.ccfg.live_path)

    def test_a_swap_carried_out_leaves_no_journal(self):
        seen = []
        write = self.m.write_json_atomic

        def watched(path, blob):
            if path == self.ccfg.live_path:         # the journal is there before the live write
                seen.append(self.m.read_json(self.client.journal))
            return write(path, blob)
        self.m.write_json_atomic = watched
        self.carry(self.client, self.swap)
        self.m.write_json_atomic = write
        self.assertEqual(seen[0], {"id": self.swap["id"], "to": ZETOR, "login": self.tag(self.new),
                                   "was": self.tag(self.was), "from": ZETOR,
                                   "from_credentials": self.was})
        self.assertFalse(os.path.exists(self.client.journal))
        self.assertEqual(self.live(), self.new)
        [result] = self.client.cs["returns"]
        self.assertNotIn("recovered", result)
        self.assertEqual(result["live"], self.tag(self.new))
        self.take(self.c, result)
        self.assertIsNone(self.lr.ls.get("relogin"))
        self.assertEqual(self.stored(ZETOR), self.new)

    def test_the_run_ended_after_the_write_and_before_its_report(self):
        self.m.client_swap_write(self.ccfg, ZETOR, self.new, None, self.journal)
        self.take(self.c, None)
        again = self.boot()                         # the next run
        self.assertFalse(os.path.exists(again.journal))
        [result] = again.cs["returns"]
        self.assertEqual((result["id"], result["ok"], result["from"], result["to"]),
                         (self.swap["id"], True, ZETOR, ZETOR))
        self.assertEqual(result["from_credentials"], self.was)
        self.assertEqual((again.cs["held"], again.cs["held_refresh"]),
                         (ZETOR, self.new["claudeAiOauth"]["refreshToken"]))
        self.assertIsNone(again.cs["unsure"])
        self.assertEqual(self.m.read_json(again.path)["returns"], [result])   # on disk before the hello
        hello = self.says(again)
        self.assertEqual(hello["swaps"], {"open": [], "unsure": None})
        c2 = self.link(hello)
        self.assertEqual([self.lr.ls.get(k) for k in self.m.RELOGIN_KEYS], [None] * 4)
        self.assertIsNone(self.lr.ls.get("pending"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.renew(self.lr)
        self.assertEqual(c2.of("swap"), [])
        self.assertEqual(c2.of("signal"), [])

    def test_the_run_ended_before_the_write(self):
        self.m.write_json_atomic(self.client.journal, {
            "id": self.swap["id"], "to": ZETOR, "login": self.tag(self.new),
            "was": self.tag(self.was), "from": ZETOR, "from_credentials": self.was})
        self.take(self.c, None)
        again = self.boot()
        self.assertFalse(os.path.exists(again.journal))
        self.assertEqual((again.cs["returns"], again.cs["unsure"]), ([], None))
        self.assertEqual(self.live(), self.was)
        c2 = self.link(self.says(again))
        self.assertIsNone(self.lr.ls.get("relogin_lost"))
        self.assertEqual(self.stored(ZETOR), self.new)
        self.renew(self.lr)
        [swap] = c2.of("swap")
        self.assertEqual(swap["credentials"], self.new)
        self.carry(again, swap)
        self.assertEqual(self.live(), self.new)

    def test_the_run_ended_and_the_cli_refreshed_before_the_next(self):
        """Written, then refreshed while no client ran — or never written,
        and the old login refreshed: the files cannot say, and the client
        does not pretend they can."""
        self.m.client_swap_write(self.ccfg, ZETOR, self.new, None, self.journal)
        self.take(self.c, None)
        refreshed = creds(f"{ZETOR}-new-r1")
        self.m.write_json_atomic(self.ccfg.live_path, refreshed)
        self.m.fetch_email = lambda token: ZETOR    # its login is named by its profile
        again = self.boot()
        self.assertEqual(again.cs["returns"], [])
        self.assertEqual(again.cs["unsure"], {"id": self.swap["id"], "to": ZETOR})
        self.assertFalse(os.path.exists(again.journal))
        hello = self.says(again)
        self.assertEqual(hello["swaps"]["unsure"], self.swap["id"])
        c2 = self.link(hello)
        self.assertEqual(self.lr.ls.get("relogin_lost"), {"id": self.swap["id"], "login": self.tag(self.new)})
        self.assertEqual(self.stored(ZETOR), self.new)
        self.renew(self.lr)
        self.assertEqual(c2.of("swap"), [])
        self.assertEqual(self.live(), refreshed)    # and nothing rolled it back
        again.handle({"type": "welcome", "v": self.m.PROTO_V, "master": "m"})
        self.assertIsNone(again.cs["unsure"])       # said once, and the master has it

    def test_an_ordinary_swap_cut_short_is_named_from_the_journal_not_a_request(self):
        """Before the journal, a run ended right after the live write came
        back still believing in the account it had left, and had to ask the
        profile endpoint — whose silence left the target free for another
        machine.  Now the files say it, and the tokens of the account left
        are in the result."""
        ops = creds(f"{OPS}-old")
        self.m.client_swap_write(self.ccfg, OPS, ops, None,
                                 {"path": self.client.journal, "id": "doris-77", "from": ZETOR})
        again = self.boot()
        [result] = again.cs["returns"]
        self.assertEqual((result["from"], result["to"], result["from_credentials"]), (ZETOR, OPS, self.was))
        self.assertEqual(again.cs["held"], OPS)
        hello = self.says(again)                    # tearDown: no request went out
        self.assertEqual((hello["holds"], hello["unverified"]), (OPS, False))

    def test_a_failed_write_leaves_no_journal(self):
        write = self.m.write_json_atomic

        def full_disk(path, blob):
            if path == self.ccfg.live_path:
                raise OSError(28, "No space left on device")
            return write(path, blob)
        self.m.write_json_atomic = full_disk
        self.carry(self.client, self.swap)
        self.m.write_json_atomic = write
        self.assertFalse(os.path.exists(self.client.journal))
        self.assertEqual(self.live(), self.was)
        self.assertEqual(self.client.cs["returns"], [])
        self.assertEqual((self.boot().cs["returns"], self.boot().cs["unsure"]), ([], None))

    def test_its_hello_names_the_swaps_under_way(self):
        self.client.swapping = {"to": OPS, "id": "doris-1"}
        self.client.swaps_waiting = [{"type": "swap", "id": "doris-2", "to": NEO}]
        self.assertEqual(self.says(self.client)["swaps"], {"open": ["doris-1", "doris-2"], "unsure": None})
        self.client.swapping, self.client.swaps_waiting = None, []

    def test_a_master_from_before_takes_the_new_hello_and_a_recovered_result(self):
        old = released_ccroll()
        if old is None:
            self.skipTest("no git history to take the released master from")
        old._http = lambda *a, **k: (0, b"", "no network in tests", {})
        ocfg = T.cfg(old)
        for name in (OPS, ZETOR):
            old._register(ocfg, None, name, creds(f"{name}-old"))
        master = old.Master(ocfg, old.Ansi(enabled=False))
        old.UI_THREAD = threading.current_thread()
        try:
            self.m.client_swap_write(self.ccfg, OPS, creds(f"{OPS}-old"), None,
                                     {"path": self.client.journal, "id": "doris-77", "from": ZETOR})
            again = self.boot()
            c = FakeConn()
            master.backlog.append((c, dict(self.says(again), v=old.PROTO_V)))
            master.take_messages()
            self.assertEqual(len(c.of("welcome")), 1, c.sent)
            self.assertEqual(c.of("error"), [])
            self.assertEqual(master.remote["doris"].ls.get("active"), OPS)
            self.assertFalse([e for e in master.state["events"] if "unusable message" in e[1]])
        finally:
            old.UI_THREAD = None
            old.UI_STALLS[:] = []


def released_ccroll():
    """ccroll.py as committed — what a client machine not yet updated runs."""
    try:
        src = subprocess.run(["git", "-C", T.REPO, "show", "HEAD:ccroll.py"], check=True,
                             capture_output=True).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    fd, path = tempfile.mkstemp(prefix="ccroll_head_", suffix=".py")
    with os.fdopen(fd, "wb") as fh:
        fh.write(src)
    return T.load(path)


class UnmodifiedClient(MasterCase):
    """The hand-over is the swap message every client already knows, to the
    account it holds: a client from before this change carries it out, and
    its answer leaves the master's store on the new login."""

    def test_a_client_from_before_the_change_carries_it_out(self):
        old = released_ccroll()
        if old is None:
            self.skipTest("no git history to take the released client from")
        self.assertEqual(old.PROTO_V, self.m.PROTO_V)
        clock = T.Clock(time.time()).attach(old)
        asked = []
        old._http = lambda *a, **k: asked.append(a) or (0, b"", "no network in tests", {})
        ccfg = T.cfg(old)
        os.makedirs(ccfg.live_dir, exist_ok=True)
        os.makedirs(os.path.join(ccfg.root, ".ccroll"), exist_ok=True)
        was = creds(f"{ZETOR}-old-r1")
        old.write_json_atomic(ccfg.live_path, was)
        client = old.Client(ccfg, old.Ansi(enabled=False), "master", ["true"], "doris")
        client.note_held(ZETOR, was["claudeAiOauth"])

        c = self.hello("doris", ZETOR, was)
        lr = self.master.remote["doris"]
        new = creds(f"{ZETOR}-new")
        self.relogin(ZETOR, new)
        self.renew(lr)
        [swap] = c.of("swap")

        client.handle(dict(swap, v=old.PROTO_V))
        end = time.time() + 5
        while (client.tasks or client.timers or client.swapping) and time.time() < end:
            clock.t += old.SWAP_VERIFY_DELAY_S
            client.drain()
            time.sleep(0.002)
        self.assertIsNone(client.swapping)
        self.assertEqual(old.read_json(ccfg.live_path), new)
        self.assertEqual(client.cs["held"], ZETOR)
        self.assertEqual(client.cs["held_refresh"], new["claudeAiOauth"]["refreshToken"])
        [result] = client.cs["returns"]
        self.assertTrue(result["ok"])
        self.assertEqual((result["from"], result["to"]), (ZETOR, ZETOR))
        self.assertEqual(result["from_credentials"], was)
        self.assertEqual(asked, [])                 # it knew the login it held: nothing to name
        self.assertEqual(T.feed_events(ccfg), [])   # and wrote no signal of its own

        self.take(c, result)
        self.assertEqual(self.stored(ZETOR), new)
        self.assertIsNone(lr.ls.get("relogin"))
        self.assertEqual(c.of("signal"), [])
        # the client's next report — its CLI refreshing the new login — is filed
        client.watch_live()                         # nothing changed: nothing to report
        self.take(c, {"type": "creds", "email": ZETOR, "credentials": creds(f"{ZETOR}-new-r1")})
        self.assertEqual(self.stored(ZETOR), creds(f"{ZETOR}-new-r1"))


if __name__ == "__main__":
    unittest.main()
