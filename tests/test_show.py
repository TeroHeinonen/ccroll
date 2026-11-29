"""`ccroll show`: everything kept about one account, tokens in full, read-only."""
import contextlib
import io
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _ccroll as T  # noqa: E402

T0 = 1_800_000_000.0


def creds(tag: str) -> dict:
    return {"claudeAiOauth": {"accessToken": f"sk-ant-oat01-{tag}-ACCESS",
                              "refreshToken": f"sk-ant-ort01-{tag}-REFRESH",
                              "expiresAt": (T0 + 3600) * 1000,
                              "refreshTokenExpiresAt": (T0 + 20 * 86400) * 1000,
                              "scopes": ["user:inference", "user:profile"],
                              "subscriptionType": "max", "rateLimitTier": "default_claude_max_20x"}}


class Show(unittest.TestCase):
    def setUp(self):
        self.m = T.load()
        T.Clock(T0).attach(self.m)
        self.cfg = T.cfg(self.m)
        for name in ("ops@x.io", "oncall@x.io", "neo@x.io"):
            self.m._register(self.cfg, None, name, creds(name))
        self.m.store_identity(self.cfg, "ops@x.io", {"emailAddress": "ops@x.io",
                                                     "organizationUuid": "org-123",
                                                     "organizationName": "X"})
        os.makedirs(self.cfg.live_dir, exist_ok=True)
        self.m.write_json_atomic(self.cfg.live_path, creds("neo@x.io"))
        state = self.m.load_state(self.cfg)
        state["active"] = "neo@x.io"
        state["signal_labels"] = {"ops@x.io": "acct-03"}
        state["lanes"] = {"laptop": {"active": "oncall@x.io"}}
        state["readings"] = {"ops@x.io": {"session_pct": 12, "session_reset": T0 + 7200,
                                          "weekly_pct": 40, "weekly_reset": T0 + 86400,
                                          "scoped_pct": 55, "scoped_reset": T0 + 86400,
                                          "scoped_label": "Fable", "status": "ok",
                                          "fetched_at": T0 - 300}}
        self.m.save_state(self.cfg, state)
        self.m.oauth_refresh = lambda *a: self.fail("show must never refresh")
        self.m._http = lambda *a, **k: self.fail("show must not touch the network")

    def snapshot(self) -> dict:
        out = {}
        for d, _, files in os.walk(os.path.dirname(self.cfg.root)):
            for f in files:
                p = os.path.join(d, f)
                with open(p, "rb") as fh:
                    out[p] = fh.read()
        return out

    def run_cmd(self, *argv) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = self.m.main(["--root", self.cfg.root, "--claude-dir", self.cfg.live_dir,
                              "--no-color", *argv])
        return rc, out.getvalue(), err.getvalue()

    def test_text_has_everything_and_tokens_in_full(self):
        before = self.snapshot()
        rc, out, err = self.run_cmd("show", "ops")
        self.assertEqual(rc, 0, out + err)
        for want in ("ops@x.io", "sk-ant-oat01-ops@x.io-ACCESS", "sk-ant-ort01-ops@x.io-REFRESH",
                     "acct-03", "org-123", "max", "user:profile", "not live anywhere",
                     "40%", "Fable", "2027-02-04T08:00:00Z", "in 0d 01h 00m", "organizationUuid", "in 20d 00h 00m"):
            self.assertIn(want, out)
        self.assertIn("contains this account's tokens", err)
        self.assertEqual(self.snapshot(), before)        # read-only: nothing written

    def test_json(self):
        rc, out, _ = self.run_cmd("show", "ops@x.io", "--json")
        self.assertEqual(rc, 0)
        d = json.loads(out)
        self.assertEqual(d["access_token"], "sk-ant-oat01-ops@x.io-ACCESS")
        self.assertEqual(d["refresh_token"], "sk-ant-ort01-ops@x.io-REFRESH")
        self.assertEqual(d["login_lapses_in_s"], 20 * 86400)
        self.assertEqual(d["identity"]["organizationUuid"], "org-123")
        self.assertEqual(d["last_good_reading"]["age_s"], 300)
        self.assertEqual(d["last_good_reading"]["scoped"]["label"], "Fable")
        self.assertIsNone(d["held_by_client"])
        self.assertFalse(d["live_here"])

    def test_live_and_held(self):
        _, out, _ = self.run_cmd("show", "neo", "--json")
        self.assertTrue(json.loads(out)["live_here"])
        _, out, _ = self.run_cmd("show", "oncall", "--json")
        d = json.loads(out)
        self.assertEqual(d["held_by_client"], "laptop")
        self.assertIsNone(d["signal_label"])               # none assigned, and none invented
        self.assertNotIn("oncall@x.io", self.m.load_state(self.cfg).get("signal_labels", {}))

    def test_usage_reads_with_the_stored_token_unrefreshed(self):
        seen = []

        def fetch(token):
            seen.append(token)
            u = self.m.Usage()
            u.session_pct, u.weekly_pct = 7, 30
            return u
        self.m.fetch_usage = fetch
        rc, out, _ = self.run_cmd("show", "ops", "--usage", "--json")
        self.assertEqual(rc, 0)
        self.assertEqual(seen, ["sk-ant-oat01-ops@x.io-ACCESS"])
        self.assertEqual(json.loads(out)["live_reading"]["weekly"]["pct"], 30)

    def test_ambiguous(self):
        rc, _, err = self.run_cmd("show", "o")
        self.assertEqual(rc, 1)
        self.assertIn("ambiguous", err)


if __name__ == "__main__":
    unittest.main()
