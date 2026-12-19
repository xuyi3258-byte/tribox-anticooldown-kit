"""Turnkey runtime integration tests: fake platform, end-to-end ticks."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from runtime import KeeperRunner, check_adapter, rotation_slot  # noqa: E402


def cfg(anchor=0):
    return {
        "platform": {"type": "instabox"},
        "machines": [
            {"id": "machine-a", "role": "service", "account": "A",
             "base_url": "https://a.example.org"},
            {"id": "machine-b", "role": "service", "account": "B",
             "base_url": "https://b.example.org"},
            {"id": "machine-c", "role": "service", "account": "C",
             "base_url": "https://c.example.org"},
        ],
        "shift_minutes": 180, "run_cap_minutes": 120,
        "idle_pause_minutes": 30, "cooldown_minutes": 60,
        "prewarm_minutes": 5,
        "pad_skip": {"pad_minutes": 15, "guard_minutes": 45},
        "rotation": {"anchor_epoch": anchor},
        "keeper": {"fail_closed": True, "tick_seconds": 60,
                   "suspend_after_minutes": 5},
        "sentinel": {"enabled": False},
        "entry": {},
    }


class FakePlatform:
    def __init__(self, states):
        self.states = dict(states)
        self.calls = []
        self.fail = False

    def get_state(self, mid):
        if self.fail:
            raise RuntimeError("api down")
        return self.states[mid]

    def get_all_states(self):
        if self.fail:
            return {m: "unknown" for m in self.states}
        return dict(self.states)

    def resume(self, mid):
        self.calls.append(("resume", mid)); self.states[mid] = "running"

    def suspend(self, mid):
        self.calls.append(("suspend", mid)); self.states[mid] = "suspended"

    def start(self, mid):
        self.calls.append(("start", mid)); self.states[mid] = "running"


class TestRotationSlot(unittest.TestCase):
    def test_duty_rotates_and_timings(self):
        ids = ["a", "b", "c"]
        s0 = rotation_slot(ids, eff_duty=105, anchor_epoch=0, now=0)
        self.assertEqual((s0.duty_id, s0.next_duty_id, s0.prev_duty_id),
                         ("a", "b", "c"))
        s1 = rotation_slot(ids, eff_duty=105, anchor_epoch=0, now=105 * 60)
        self.assertEqual(s1.duty_id, "b")
        self.assertAlmostEqual(s1.minutes_into_shift, 0)
        s2 = rotation_slot(ids, eff_duty=105, anchor_epoch=0, now=100 * 60)
        self.assertAlmostEqual(s2.minutes_until_handover, 5)

    def test_negative_time_before_anchor(self):
        s = rotation_slot(["a", "b"], eff_duty=60, anchor_epoch=3600, now=0)
        self.assertEqual(s.duty_id, "b")  # floor division, no crash


class TestRunner(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def runner(self, fake, execute=False, **kw):
        return KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                            execute=execute, clock=lambda: 0.0, **kw)

    def test_shadow_never_executes(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        r = self.runner(fake).tick(now=0)
        self.assertTrue(r["shadow"])
        self.assertEqual(fake.calls, [])
        self.assertTrue(any("cold_start" in p for p in r["plan"]))

    def test_execute_cold_start_then_handover_prewarm_suspend(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, execute=True)
        run.tick(now=0)
        self.assertEqual(fake.calls, [("resume", "machine-a")])
        # 100 min in: prewarm window (5 left) resumes b only
        run.tick(now=100 * 60)
        self.assertIn(("resume", "machine-b"), fake.calls)
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        # 110 min: b duty running, a prev running -> suspend a
        run.tick(now=110 * 60)
        self.assertIn(("suspend", "machine-a"), fake.calls)
        # resting c never touched
        self.assertFalse(any(m == "machine-c" for _, m in fake.calls))

    def test_api_failure_fail_closed(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        fake.fail = True
        r = self.runner(fake, execute=True).tick(now=0)
        self.assertFalse(r["api_ok"])
        self.assertEqual(fake.calls, [])

    def test_heartbeat_and_entry_push(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        c = cfg()
        c["sentinel"] = {"enabled": True,
                         "base_url": "https://sentinel.invalid-test.org",
                         "token_env": "SENTINEL_TOKEN"}
        import os
        os.environ["SENTINEL_TOKEN"] = "test-token"
        posts, entries = [], []
        run = KeeperRunner(
            c, fake, state_dir=self.tmp.name, execute=False,
            clock=lambda: 0.0,
            heartbeat_post=lambda u, b, s: posts.append((u, b)) or 200,
            entry_push=entries.append)
        run.tick(now=0)
        run.tick(now=60)
        self.assertEqual(len(posts), 2)
        self.assertLess(posts[0][1]["seq"], posts[1][1]["seq"])
        self.assertEqual(posts[0][1]["dutyId"], "machine-a")
        self.assertEqual(len(entries), 1)  # deduped until duty/fence change

    def test_check_read_only(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "cooldown"})
        result = check_adapter(cfg(), fake)
        self.assertTrue(result["ok"])
        self.assertEqual(fake.calls, [])

    def test_seq_survives_restart(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        r1 = self.runner(fake)
        self.assertEqual(r1._next_seq(), 1)
        r2 = self.runner(fake)
        self.assertEqual(r2._next_seq(), 2)


class TestInitWizard(unittest.TestCase):
    def test_init_generates_loadable_config(self):
        import keeper_main
        with tempfile.TemporaryDirectory() as td:
            rc = keeper_main.main([
                "--init", "--config", f"{td}/config.json",
                "--env-file", f"{td}/.env", "--machines", "3"])
            self.assertEqual(rc, 0)
            data = json.loads(Path(f"{td}/config.json").read_text())
            self.assertEqual(len(data["machines"]), 3)
            self.assertIn("ACCOUNT_A_API_KEY",
                          Path(f"{td}/.env").read_text())
            # second init refuses overwrite
            self.assertEqual(keeper_main.main([
                "--init", "--config", f"{td}/config.json",
                "--env-file", f"{td}/.env"]), 1)

    def test_generate_sentinel(self):
        import keeper_main
        with tempfile.TemporaryDirectory() as td:
            keeper_main.main(["--init", "--config", f"{td}/config.json",
                              "--env-file", f"{td}/.env"])
            rc = keeper_main.main([
                "--config", f"{td}/config.json",
                "--generate-sentinel", f"{td}/wrangler.toml"])
            self.assertEqual(rc, 0)
            self.assertIn("SENTINEL_MACHINES_JSON",
                          Path(f"{td}/wrangler.toml").read_text())


if __name__ == "__main__":
    unittest.main()
