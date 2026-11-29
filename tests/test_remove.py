"""`ccroll remove`: an account leaves the store — moved under .removed/ (or
deleted with --purge) — never while a machine is live on it, and through the
running master when there is one, since the store is the master's alone."""
import contextlib
import io
import json
import os
import socket
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _ccroll as T  # noqa: E402


def creds(tag: str) -> dict:
    return {"claudeAiOauth": {"accessToken": f"at-{tag}", "refreshToken": f"rt-{tag}",
                              "expiresAt": 4_000_000_000_000}}


class Base(unittest.TestCase):
    def setUp(self):
        self.m = T.load()
        self.cfg = T.cfg(self.m)
        for name in ("ops@x.io", "oncall@x.io", "neo@x.io"):
            self.m._register(self.cfg, None, name, creds(name))
        os.makedirs(self.cfg.live_dir, exist_ok=True)
        self.m.write_json_atomic(self.cfg.live_path, creds("neo@x.io"))
        state = self.m.load_state(self.cfg)
        state["active"] = "neo@x.io"
        self.m.save_state(self.cfg, state)

    def names(self) -> list:
        return [acc.name for acc in self.m.list_accounts(self.cfg)]

    def run_cmd(self, *argv) -> tuple[int, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = self.m.main(["--root", self.cfg.root, "--claude-dir", self.cfg.live_dir,
                              "--no-color", *argv])
        return rc, out.getvalue() + err.getvalue()

    def removed(self) -> list:
        d = os.path.join(self.cfg.root, self.m.REMOVED_DIR)
        return sorted(os.listdir(d)) if os.path.isdir(d) else []


class WithoutMaster(Base):
    def test_moves_aside_and_restore_hint(self):
        rc, out = self.run_cmd("remove", "ops", "--yes")
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.names(), ["neo@x.io", "oncall@x.io"])
        [moved] = self.removed()
        self.assertTrue(moved.startswith("ops@x.io-"))
        dest = os.path.join(self.cfg.root, self.m.REMOVED_DIR, moved)
        self.assertEqual(self.m.read_json(os.path.join(dest, self.m.CRED_FILE)), creds("ops@x.io"))
        self.assertIn("restore with: mv", out)
        events = [e[1] for e in self.m.load_state(self.cfg)["events"]]
        self.assertIn("account removed: ops@x.io (by command)", events)

    def test_purge_deletes(self):
        rc, out = self.run_cmd("remove", "ops@x.io", "--purge", "-y")
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.names(), ["neo@x.io", "oncall@x.io"])
        self.assertEqual(self.removed(), [])

    def test_ambiguous_and_unknown(self):
        rc, out = self.run_cmd("remove", "o", "--yes")
        self.assertEqual(rc, 1)
        self.assertIn("ambiguous", out)
        rc, out = self.run_cmd("remove", "nobody", "--yes")
        self.assertEqual(rc, 1)
        self.assertIn("no such account", out)
        self.assertEqual(len(self.names()), 3)

    def test_refuses_live_login_by_tokens(self):
        state = self.m.load_state(self.cfg)
        state["active"] = None                # state.json forgot; the tokens still say so
        self.m.save_state(self.cfg, state)
        rc, out = self.run_cmd("remove", "neo", "--yes")
        self.assertEqual(rc, 1)
        self.assertIn("live login on this machine", out)
        self.assertIn("ccroll switch", out)
        self.assertIn("neo@x.io", self.names())

    def test_refuses_active_by_state(self):
        self.m.write_json_atomic(self.cfg.live_path, creds("refreshed-since"))
        rc, out = self.run_cmd("remove", "neo", "--yes")
        self.assertEqual(rc, 1)
        self.assertIn("neo@x.io", self.names())

    def test_refuses_client_held(self):
        state = self.m.load_state(self.cfg)
        state["lanes"] = {"laptop": {"active": "ops@x.io"},
                          "tower": {"active": None, "pending": {"to": "oncall@x.io"}}}
        self.m.save_state(self.cfg, state)
        for name, host in (("ops", "laptop"), ("oncall", "tower")):
            rc, out = self.run_cmd("remove", name, "--yes")
            self.assertEqual(rc, 1)
            self.assertIn(f"live on client {host}", out)
            self.assertIn(f"ccroll release {host}", out)
        self.assertEqual(len(self.names()), 3)

    def test_no_terminal_needs_yes(self):
        rc, out = self.run_cmd("remove", "ops")
        self.assertEqual(rc, 1)
        self.assertIn("--yes", out)
        self.assertIn("ops@x.io", self.names())


class FakeConn:
    def __init__(self):
        self.sent, self.closing = [], False

    def send(self, msg):
        self.sent.append(msg)


class ThroughMaster(Base):
    def setUp(self):
        super().setUp()
        self.master = self.m.Master(self.cfg, self.m.Ansi(enabled=False))

    def ask(self, name: str) -> dict:
        c = FakeConn()
        self.master.on_message(c, {"type": "remove", "name": name, "v": self.m.PROTO_V})
        self.assertTrue(c.closing)
        return c.sent[-1]

    def test_master_moves_and_forgets(self):
        self.master.usages["ops@x.io"] = self.m.Usage()
        reply = self.ask("ops@x.io")
        self.assertTrue(reply["ok"], reply)
        self.assertTrue(os.path.isdir(reply["dest"]))
        self.assertNotIn("ops@x.io", [a.name for a in self.master.accounts])
        self.assertNotIn("ops@x.io", self.master.usages)
        self.assertEqual(self.names(), ["neo@x.io", "oncall@x.io"])

    def test_master_refuses_own_lane_client_lane_and_claim(self):
        reply = self.ask("neo@x.io")
        self.assertFalse(reply["ok"])
        self.assertIn("live login on this machine", reply["msg"])
        lr = self.master.remote_lane("laptop")
        lr.ls["active"] = "ops@x.io"
        reply = self.ask("ops@x.io")
        self.assertFalse(reply["ok"])
        self.assertIn("ccroll release laptop", reply["msg"])
        self.master.claims["oncall@x.io"] = "tower"
        reply = self.ask("oncall@x.io")
        self.assertFalse(reply["ok"])
        self.assertEqual(len(self.names()), 3)

    def test_master_refuses_while_account_locked(self):
        path = os.path.join(self.cfg.root, "ops@x.io", self.m.CRED_FILE)
        held, release = threading.Event(), threading.Event()

        def refresher():
            with self.m.account_lock(path):
                held.set()
                release.wait(5)
        t = threading.Thread(target=refresher)
        t.start()
        held.wait(5)
        try:
            reply = self.ask("ops@x.io")
        finally:
            release.set()
            t.join()
        self.assertFalse(reply["ok"])
        self.assertIn("try again", reply["msg"])
        self.assertIn("ops@x.io", self.names())

    def test_command_goes_through_the_running_master(self):
        """With a master on the socket, the command does not touch the store
        itself: the master moves the dir, and --purge deletes what it moved."""
        ours, theirs = socket.socketpair()

        def serve():
            buf = b""
            while b"\n" not in buf:
                buf += theirs.recv(65536)
            c = FakeConn()
            self.master.on_message(c, json.loads(buf.split(b"\n")[0]))
            theirs.sendall(b"".join(self.m.frame_msg(m) for m in c.sent))
            theirs.close()
        t = threading.Thread(target=serve)
        t.start()
        self.m.unix_connect = lambda path: ours
        rc, out = self.run_cmd("remove", "oncall", "--purge", "--yes")
        t.join(5)
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.names(), ["neo@x.io", "ops@x.io"])
        self.assertEqual(self.removed(), [])
        self.assertNotIn("oncall@x.io", [a.name for a in self.master.accounts])


if __name__ == "__main__":
    unittest.main()
