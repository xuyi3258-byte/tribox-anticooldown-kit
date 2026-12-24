"""Production-repair decision helpers (framework layer, pure functions).

Covers: inventory completeness, pending reconciliation, multi-signature
alert dedup, just-woken unreachable grace, observation counters, and
stale status-enum parsing.  No network, no alert channel, no probing.
"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from scheduler import (  # noqa: E402
    ObservationCounters,
    alert_dedup_decision,
    inventory_completeness,
    load_config,
    parse_generated_at_epoch,
    parse_status_enum,
    pending_reconcile_decision,
    unreachable_alert_decision,
)


class InventoryCompletenessTests(unittest.TestCase):
    def test_missing_one_node_is_degraded(self):
        r = inventory_completeness(["a", "b", "c"], ["a", "b"])
        self.assertTrue(r["degraded"])
        self.assertEqual(r["missing"], ["c"])

    def test_self_plus_peer_receivers_complete(self):
        r = inventory_completeness(["machine-a", "machine-b"],
                                   ["machine-a", "machine-b"])
        self.assertFalse(r["degraded"])
        self.assertTrue(r["complete"])

    def test_self_only_receiver_missing_peer_alerts(self):
        r = inventory_completeness(["machine-a", "machine-b"], ["machine-a"])
        self.assertTrue(r["degraded"])
        self.assertEqual(r["missing"], ["machine-b"])

    def test_unexpected_and_duplicate_and_malformed_degraded(self):
        self.assertTrue(inventory_completeness(["a"], ["a", "x"])["degraded"])
        self.assertTrue(inventory_completeness(["a", "b"], ["a", "a", "b"])["degraded"])
        self.assertTrue(inventory_completeness("ab", ["a"])["degraded"])
        self.assertTrue(inventory_completeness([], [])["degraded"])
        self.assertTrue(inventory_completeness(["a"], None)["degraded"])

    def test_load_config_expected_inventory_mismatch_refused(self):
        cfg = {"machines": [
                   {"id": "a", "role": "service", "account": "A"},
                   {"id": "b", "role": "service", "account": "B"}],
               "expected_machine_ids": ["a", "b", "c"]}
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "c.json"
            p.write_text(json.dumps(cfg))
            with self.assertRaises(ValueError):
                load_config(p)
            cfg["expected_machine_ids"] = ["a", "b"]
            p.write_text(json.dumps(cfg))
            self.assertEqual(load_config(p)["expected_machine_ids"], ["a", "b"])
            del cfg["expected_machine_ids"]  # legacy configs still load
            p.write_text(json.dumps(cfg))
            load_config(p)


class PendingReconcileTests(unittest.TestCase):
    def test_peer_at_or_after_owed_clears_without_resend(self):
        for peer in (1000, 1001):
            r = pending_reconcile_decision(
                1000, [{"generatedAt": peer}], in_handover_window=True)
            self.assertEqual(r["action"], "clear")
            self.assertTrue(r["clear"])
            self.assertFalse(r["resend"])

    def test_peer_behind_or_empty_resends(self):
        r = pending_reconcile_decision(
            1000, [{"generatedAt": 999}], peer_is_effective_duty=True)
        self.assertEqual(r["action"], "resend")
        r = pending_reconcile_decision(1000, [], in_handover_window=True)
        self.assertEqual(r["action"], "resend")

    def test_parse_failure_never_clears(self):
        for owed, records in (("garbage", [{"generatedAt": 2000}]),
                              (1000, [{"generatedAt": "garbage"}]),
                              (1000, [{"nope": 1}]),
                              (1000, "garbage"),
                              (1000, None)):
            r = pending_reconcile_decision(
                owed, records, in_handover_window=True)
            self.assertEqual(r["action"], "keep", (owed, records))
            self.assertFalse(r["clear"])

    def test_outside_window_never_probes_peer(self):
        # Even with records that would clear, outside the handover
        # window / effective-duty condition the answer is wait.
        r = pending_reconcile_decision(1000, [{"generatedAt": 2000}])
        self.assertEqual(r["action"], "wait")
        self.assertFalse(r["probe_allowed"])
        self.assertFalse(r["clear"])

    def test_generated_at_formats_compare_as_epoch(self):
        self.assertEqual(parse_generated_at_epoch(1000), 1000.0)
        self.assertEqual(parse_generated_at_epoch(1_700_000_000_000),
                         1_700_000_000.0)  # milliseconds
        self.assertEqual(
            parse_generated_at_epoch("2023-11-14T22:13:20Z"), 1_700_000_000.0)
        for bad in (True, -1, float("nan"), "", None, [], "2023-13-99"):
            self.assertIsNone(parse_generated_at_epoch(bad), bad)
        r = pending_reconcile_decision(
            "2023-11-14T22:13:20Z",
            {"pushRecords": [{"generatedAt": 1_700_000_000}]},
            in_handover_window=True)
        self.assertEqual(r["action"], "clear")


class AlertDedupTests(unittest.TestCase):
    def test_per_signature_independent_and_detail_carried(self):
        r1 = alert_dedup_decision({}, "sig-a", "unhealthy", now=100,
                                  detail={"machine": "machine-a"})
        self.assertTrue(r1["notify"])
        self.assertEqual(r1["detail"], {"machine": "machine-a"})
        r2 = alert_dedup_decision(r1["last_notified"], "sig-a",
                                  "unhealthy", now=200)
        self.assertFalse(r2["notify"])  # same signature deduped
        r3 = alert_dedup_decision(r2["last_notified"], "sig-b",
                                  "unhealthy", now=200)
        self.assertTrue(r3["notify"])  # other signature independent

    def test_only_explicit_healthy_clears(self):
        state = {"sig-a": 100.0, "sig-b": 100.0}
        for obs in ("unchecked", "sleeping", "unreachable"):
            r = alert_dedup_decision(state, "sig-a", obs, now=500)
            self.assertFalse(r["notify"], obs)
            self.assertFalse(r["cleared"], obs)
            self.assertEqual(r["last_notified"], state, obs)
        r = alert_dedup_decision(state, "sig-a", "healthy", now=500)
        self.assertTrue(r["cleared"])
        self.assertNotIn("sig-a", r["last_notified"])
        self.assertIn("sig-b", r["last_notified"])  # only this signature
        # After a real recovery, a new fault notifies again.
        r2 = alert_dedup_decision(r["last_notified"], "sig-a",
                                  "unhealthy", now=600)
        self.assertTrue(r2["notify"])

    def test_renotify_interval_and_bad_input(self):
        state = {"s": 100.0}
        self.assertFalse(alert_dedup_decision(
            state, "s", "unhealthy", now=150,
            renotify_after_seconds=100)["notify"])
        self.assertTrue(alert_dedup_decision(
            state, "s", "unhealthy", now=200,
            renotify_after_seconds=100)["notify"])
        with self.assertRaises(ValueError):
            alert_dedup_decision({}, "s", "maybe", now=0)
        with self.assertRaises(ValueError):
            alert_dedup_decision({}, "", "unhealthy", now=0)


class UnreachableGraceTests(unittest.TestCase):
    def test_inside_grace_log_only(self):
        r = unreachable_alert_decision(woke_at=1000, now=1100,
                                       consecutive_unreachable_rounds=1)
        self.assertFalse(r["alert"])
        self.assertTrue(r["log_only"])
        self.assertEqual(r["unreachable_for_seconds"], 100.0)

    def test_past_grace_or_two_rounds_alerts_with_duration(self):
        r = unreachable_alert_decision(woke_at=1000, now=1181,
                                       consecutive_unreachable_rounds=1,
                                       first_unreachable_at=1010)
        self.assertTrue(r["alert"])
        self.assertEqual(r["unreachable_for_seconds"], 171.0)
        r = unreachable_alert_decision(woke_at=1000, now=1060,
                                       consecutive_unreachable_rounds=2)
        self.assertTrue(r["alert"])  # two rounds, still inside grace
        r = unreachable_alert_decision(woke_at=1000, now=1180,
                                       consecutive_unreachable_rounds=1)
        self.assertFalse(r["alert"])  # exactly at grace: not past it
        r = unreachable_alert_decision(woke_at=1000, now=2000,
                                       consecutive_unreachable_rounds=0)
        self.assertFalse(r["alert"])


class ObservationCounterTests(unittest.TestCase):
    def test_window_counts_and_unknown_name(self):
        c = ObservationCounters(window_seconds=600)
        c.record("status_fetch_failed", at=1000)
        c.record("status_fetch_failed", at=1200)
        c.record("eff_unconfirmed", at=1200)
        counts = c.counts(now=1300)
        self.assertEqual(counts["status_fetch_failed"], 2)
        self.assertEqual(counts["pad_probe_failed"], 0)
        self.assertEqual(counts["eff_unconfirmed"], 1)
        self.assertEqual(c.counts(now=2000)["status_fetch_failed"], 0)
        with self.assertRaises(ValueError):
            c.record("takeover_now", at=1300)  # no decision counters


class StatusEnumTests(unittest.TestCase):
    def test_stale_variant_not_compressed_to_realtime(self):
        r = parse_status_enum("collision-stale", ["collision", "ok"])
        self.assertEqual(r["status"], "collision")
        self.assertTrue(r["stale"])
        self.assertFalse(r["realtime"])
        r = parse_status_enum("collision", ["collision", "ok"])
        self.assertFalse(r["stale"])
        self.assertTrue(r["realtime"])
        # Enum carrying the variant itself: kept verbatim, still stale.
        r = parse_status_enum("collision-stale",
                              ["collision", "collision-stale"])
        self.assertEqual(r["status"], "collision-stale")
        self.assertTrue(r["stale"])

    def test_unknown_enum_rejects_whole_packet(self):
        for bad in ("exploded", "exploded-stale", "", None, 42):
            with self.assertRaises(ValueError):
                parse_status_enum(bad, ["collision", "ok"])


class RuntimeObservationWiringTests(unittest.TestCase):
    def test_status_fetch_failures_counted_observation_only(self):
        from runtime import KeeperRunner

        class Failing:
            def get_all_states(self):
                return {"machine-a": "unknown", "machine-b": "running"}

            def get_state(self, mid):
                return "unknown"

        cfg = {"machines": [
                   {"id": "machine-a", "role": "service", "account": "A"},
                   {"id": "machine-b", "role": "service", "account": "B"}],
               "shift_minutes": 180, "run_cap_minutes": 120,
               "pad_skip": {"pad_minutes": 15},
               "rotation": {"anchor_epoch": 0},
               "keeper": {"fail_closed": True},
               "sentinel": {"enabled": False}, "entry": {}}
        with tempfile.TemporaryDirectory() as td:
            runner = KeeperRunner(cfg, Failing(), state_dir=td,
                                  execute=True, clock=lambda: 0.0)
            result = runner.tick(now=0)
        self.assertFalse(result["api_ok"])  # Fail-Closed unchanged
        self.assertEqual(result["executed"], [])
        self.assertEqual(
            result["observations"]["status_fetch_failed"], 1)
        self.assertEqual(result["observations"]["pad_probe_failed"], 0)


if __name__ == "__main__":
    unittest.main()
