"""Feasibility-formula checks + simulation regression assertions.

The sim assertions pin the headline claim (extreme scenario: zero
dual/all cooldown at N=2 and N=3, fixed seed) so CI catches a
scheduling change that silently reintroduces simultaneous cooldown.
"""
import importlib.util
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from scheduler import rotation_feasibility  # noqa: E402


class FeasibilityTest(unittest.TestCase):
    def test_default_example_feasible_at_n3(self):
        r = rotation_feasibility(3, 180, 120)
        self.assertTrue(r["feasible"], r)
        self.assertEqual(r["eff_duty_minutes"], 105)
        self.assertEqual(r["rest_window_minutes"], 205)

    def test_n2_short_eff_duty_infeasible(self):
        # eff duty 40 -> resting window 35, barely above idle+prewarm.
        r = rotation_feasibility(2, 180, 55)
        self.assertFalse(r["feasible"])
        self.assertTrue(any("resting window" in p for p in r["problems"]))

    def test_long_cooldown_not_coverable_at_n2(self):
        r = rotation_feasibility(2, 180, 120, cooldown_minutes=135)
        self.assertFalse(r["feasible"])
        self.assertTrue(any("cooldown" in p for p in r["problems"]))

    def test_pad_must_absorb_scheduler_jitter(self):
        r = rotation_feasibility(
            3, 180, 120, scheduler_max_delay_minutes=20)
        self.assertFalse(r["feasible"])
        self.assertTrue(any("jitter" in p for p in r["problems"]))
        ok = rotation_feasibility(
            3, 180, 120, pad_minutes=35, prewarm_minutes=25,
            scheduler_max_delay_minutes=20)
        self.assertTrue(ok["feasible"], ok)


class SimRegressionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location(
            "sim_n", ROOT / "sim" / "sim_n.py")
        cls.sim = importlib.util.module_from_spec(spec)
        sys.modules["sim_n"] = cls.sim  # dataclasses resolve via sys.modules
        spec.loader.exec_module(cls.sim)

    def test_extreme_no_dual_or_all_cooldown_n2_n3(self):
        for n in (2, 3):
            r = self.sim.simulate(n, crawler=False, seed=42)
            self.assertEqual(r.dual_cooldown_events, 0, f"N={n}")
            self.assertEqual(r.all_cooldown_events, 0, f"N={n}")


if __name__ == "__main__":
    unittest.main()
