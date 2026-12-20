"""Regression tests: kit sync of the ready-repo Gemini-round fixes.

Each class maps to one audited item; kit has no entry/handover/
provider components, so those ready-side fixes are not applicable
here and intentionally have no tests.
"""
import json
import os
import stat
import sys
import tempfile
import time
import unittest
import warnings
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import scheduler  # noqa: E402
from scheduler import (  # noqa: E402
    FencingArbiter,
    PENDING_QUEUE_MAX_CORRUPT_FILES,
    PENDING_QUEUE_MAX_ITEMS,
    PendingQueue,
    RefreshEpoch,
    coordinator_deploy_window,
    may_touch,
)
from keeper import Heartbeat, Keeper  # noqa: E402


class FakeClient:
    def __init__(self):
        self.calls = []

    def get_state(self, m):
        self.calls.append(("probe", m))
        return "running"

    def resume(self, m):
        self.calls.append(("resume", m))

    def suspend(self, m):
        self.calls.append(("suspend", m))

    def start(self, m):
        self.calls.append(("start", m))


class FencingJumpTests(unittest.TestCase):
    def test_forged_jump_rejected_not_lockout(self):
        arb = FencingArbiter()
        self.assertEqual(arb.issue("a"), 1)
        # One forged far-future token must not lock out the fleet.
        self.assertFalse(arb.observe("evil", 999_999_999))
        self.assertEqual(arb.last_observe_rejection,
                         ("evil", 999_999_999, "jump"))
        self.assertEqual(arb.current(), (1, "a"))
        self.assertEqual(arb.issue("a"), 2)  # still issuable

    def test_small_jump_adopted_and_clears_rejection(self):
        arb = FencingArbiter(max_observe_jump=10)
        arb.issue("a")
        self.assertFalse(arb.observe("b", 100))
        self.assertTrue(arb.observe("b", 11))  # exactly at the bound
        self.assertIsNone(arb.last_observe_rejection)
        self.assertFalse(arb.observe("b", 11))  # stale
        self.assertEqual(arb.last_observe_rejection[2], "stale")

    def test_resync_is_explicit_forward_only_cas(self):
        arb = FencingArbiter()
        arb.issue("a")
        self.assertFalse(arb.observe("peer", 5000))  # jump
        # Wrong CAS expectation: no landing elsewhere.
        self.assertFalse(arb.resync("peer", 5000, expected_current=99))
        self.assertEqual(arb.current(), (1, "a"))
        self.assertTrue(arb.resync("peer", 5000, expected_current=1))
        self.assertEqual(arb.current(), (5000, "peer"))
        self.assertIsNone(arb.last_observe_rejection)
        self.assertFalse(arb.resync("peer", 4000))  # never backwards
        self.assertFalse(arb.resync("peer", 10**12))  # over max_fence
        self.assertFalse(arb.resync("", 6000))  # bad holder

    def test_resync_persists(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "fence.json"
            arb = FencingArbiter(state_path=path)
            arb.issue("a")
            self.assertTrue(arb.resync("peer", 5000))
            self.assertEqual(FencingArbiter(state_path=path).current(),
                             (5000, "peer"))

    def test_near_max_warns_and_headroom(self):
        arb = FencingArbiter(max_fence=1005)
        self.assertTrue(arb.observe("a", 1000))
        self.assertEqual(arb.headroom(), 5)
        self.assertTrue(arb.exhaustion_warning())
        self.assertTrue(arb.exhaustion_warning(threshold_tokens=5))
        self.assertFalse(arb.exhaustion_warning(threshold_tokens=4))
        with self.assertWarns(RuntimeWarning):
            self.assertEqual(arb.issue("a"), 1001)

    def test_holder_validation(self):
        arb = FencingArbiter()
        with self.assertRaises(ValueError):
            arb.issue("")
        with self.assertRaises(ValueError):
            FencingArbiter(max_observe_jump=0)


class PendingQueueCorruptTests(unittest.TestCase):
    def test_corruption_warns_counts_and_records(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            path.write_text("{corrupt")
            with self.assertWarns(RuntimeWarning):
                q = PendingQueue(path)
            self.assertEqual(q.corrupt_isolation_count, 1)
            self.assertIn("JSONDecodeError", q.last_corrupt_error)
            self.assertTrue(q.isolated_corrupt_path.exists())
            self.assertEqual(len(q), 0)

    def test_corrupt_files_capped_at_five_newest_kept(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            for i in range(7):
                stale = Path(td) / f"q.json.corrupt.old{i}"
                stale.write_text("x")
                os.utime(stale, (1000 + i, 1000 + i))
            path.write_text("{corrupt")
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                q = PendingQueue(path)
            corrupt = sorted(Path(td).glob("q.json.corrupt.*"))
            self.assertEqual(len(corrupt), PENDING_QUEUE_MAX_CORRUPT_FILES)
            self.assertIn(q.isolated_corrupt_path, corrupt)
            self.assertFalse((Path(td) / "q.json.corrupt.old0").exists())
            self.assertTrue((Path(td) / "q.json.corrupt.old6").exists())


class PendingQueueCapTests(unittest.TestCase):
    def _write_items(self, path, n):
        path.write_text(json.dumps([
            {"id": str(i), "target": f"t{i}", "payload": {},
             "status": "pending"} for i in range(n)]))

    def test_enqueue_refuses_at_cap_never_truncates(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            self._write_items(path, PENDING_QUEUE_MAX_ITEMS)
            q = PendingQueue(path)
            with self.assertRaises(ValueError):
                q.enqueue("brand-new", {})
            self.assertEqual(len(q), PENDING_QUEUE_MAX_ITEMS)
            # Superseding an existing target at the cap still works.
            q.enqueue("t0", {"v": 1})
            self.assertEqual(len(q), PENDING_QUEUE_MAX_ITEMS)

    def test_over_cap_file_isolated_as_corrupt(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            self._write_items(path, PENDING_QUEUE_MAX_ITEMS + 1)
            with self.assertWarns(RuntimeWarning):
                q = PendingQueue(path)
            self.assertEqual(q.corrupt_isolation_count, 1)
            self.assertEqual(len(q), 0)

    def test_keep_done_bounded(self):
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                PendingQueue(Path(td) / "q.json",
                             keep_done=PENDING_QUEUE_MAX_ITEMS + 1)


class ExecutedTicksTests(unittest.TestCase):
    def test_capacity_covers_seven_days_at_minute_tick(self):
        now = time.time()
        # 7 days at 60 s = 10,080 ticks; the old 1,000 cap evicted
        # after ~16.7 h (capacity inversion).
        ticks = {f"tick-{i}": now - i * 60 for i in range(10_080)}
        kept = Keeper._pruned_ticks(ticks, now=now)
        self.assertEqual(len(kept), 10_080)

    def test_capacity_and_byte_bounds_keep_newest(self):
        now = time.time()
        ticks = {f"tick-{i}": now - i for i in range(20_000)}
        kept = Keeper._pruned_ticks(ticks, now=now)
        self.assertEqual(len(kept), 16_384)
        self.assertIn("tick-0", kept)
        self.assertNotIn("tick-19999", kept)
        long_ids = {("x" * 250) + str(i): now - i for i in range(5_000)}
        kept = Keeper._pruned_ticks(long_ids, now=now)
        self.assertLessEqual(sum(len(k) + 32 for k in kept), 768 * 1024)
        self.assertLess(len(kept), 5_000)

    def test_future_and_ancient_dropped_in_prune(self):
        now = time.time()
        ticks = {"future": now + 10_000, "ancient": now - 8 * 86400,
                 "fresh": now}
        self.assertEqual(set(Keeper._pruned_ticks(ticks, now=now)),
                         {"fresh"})


class KeeperNormalizeTests(unittest.TestCase):
    def _keeper_with_state(self, td, state):
        path = Path(td) / "keeper.json"
        path.write_text(json.dumps(state))
        return Keeper(FakeClient(), state_path=str(path))

    def test_future_executed_timestamp_rejected_not_clamped(self):
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                self._keeper_with_state(td, {
                    "executed_ticks": {"t1": time.time() + 100_000}})

    def test_over_cap_counters_rejected_not_clamped(self):
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                self._keeper_with_state(td, {"tick_seq": 10**12})
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                self._keeper_with_state(td, {
                    "retired_boots": {"a": [f"b{i}" for i in range(65)]}})

    def test_future_heartbeat_and_pending_rejected(self):
        now = time.time()
        hb = {"machine_id": "a", "boot_id": "b", "seq": 1,
              "monotonic_ts": 1.0, "wall_ts": now + 100_000,
              "fence_token": 0, "state": "running"}
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                self._keeper_with_state(td, {"heartbeats": {"a": hb}})
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                self._keeper_with_state(td, {"pending_intent": {
                    "tick_id": "t", "seq": 1, "actions": [],
                    "at": now + 100_000}})

    def test_bad_types_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                self._keeper_with_state(td, {
                    "executed_ticks": {"t1": "not-a-number"}})
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                self._keeper_with_state(td, {
                    "executed_ticks": {"x" * 300: time.time()}})

    def test_legacy_list_and_unknown_pending_keys(self):
        with tempfile.TemporaryDirectory() as td:
            k = self._keeper_with_state(td, {
                "executed_ticks": ["old-tick"],
                "pending_intent": {"tick_id": "t", "seq": 1,
                                   "actions": [], "at": time.time(),
                                   "junk": {"nested": [1, 2, 3]}}})
            self.assertIn("old-tick", k._executed_ticks)
            self.assertNotIn("junk", k._pending_intent)

    def test_overlong_tick_id_refused_at_execute(self):
        k = Keeper(FakeClient())
        with self.assertRaises(ValueError):
            k.execute([], api_ok=True, tick_id="x" * 300)

    def test_observe_heartbeat_seq_cap(self):
        k = Keeper(FakeClient())
        hb = Heartbeat.new("a")
        hb.seq = 10**12
        self.assertFalse(k.observe_heartbeat(hb))


class StateAgeTtlTests(unittest.TestCase):
    def test_may_touch_ttl(self):
        base = dict(api_ok=True, is_duty=True, minutes_into_shift=10,
                    eff_duty=180)
        self.assertTrue(may_touch("running", **base))  # legacy: no age
        self.assertTrue(may_touch("running", state_age_seconds=60, **base))
        self.assertTrue(may_touch("running", state_age_seconds=300, **base))
        self.assertFalse(may_touch("running", state_age_seconds=301, **base))
        self.assertFalse(may_touch("running", state_age_seconds=-1, **base))
        self.assertFalse(may_touch("running", state_age_seconds=float("nan"),
                                   **base))
        self.assertFalse(may_touch(
            "running", state_age_seconds=10, max_state_age_seconds=5, **base))

    def test_may_touch_strict_types_no_crash(self):
        self.assertFalse(may_touch(
            "running", api_ok=1, is_duty=True, minutes_into_shift=10,
            eff_duty=180))
        self.assertFalse(may_touch(
            "running", api_ok=True, is_duty=True,
            minutes_into_shift=10**400, eff_duty=180))

    def test_coordinator_window_ttl(self):
        self.assertTrue(coordinator_deploy_window(
            50, 105, coordinator_state="running", state_age_seconds=10))
        self.assertFalse(coordinator_deploy_window(
            50, 105, coordinator_state="running", state_age_seconds=9999))

    def test_keeper_plan_stale_snapshot_no_probe(self):
        k = Keeper(FakeClient())
        fresh = k.plan(api_ok=True, states={"a": "running", "b": "suspended"},
                       duty_id="a", next_duty_id="b", minutes_into_shift=10,
                       eff_duty=180, minutes_until_handover=170,
                       states_age_seconds=10)
        self.assertIn("probe", [d.action for d in fresh])
        stale = k.plan(api_ok=True, states={"a": "running", "b": "suspended"},
                       duty_id="a", next_duty_id="b", minutes_into_shift=10,
                       eff_duty=180, minutes_until_handover=170,
                       states_age_seconds=10_000)
        self.assertNotIn("probe", [d.action for d in stale])


class RefreshEpochStateTests(unittest.TestCase):
    def test_empty_nested_dir_created_and_persisted(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "a" / "b" / "epoch.json"
            epoch = RefreshEpoch(state_path=str(path))
            self.assertTrue(path.exists())  # established at construction
            self.assertEqual(epoch.begin_shift("m1"), 1)
            self.assertEqual(
                RefreshEpoch(state_path=str(path)).current_epoch, 1)

    def test_ancestor_dirs_fsynced_on_first_write(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "a" / "b" / "epoch.json"
            seen = []
            real = scheduler._fsync_dir_best_effort
            with mock.patch.object(
                    scheduler, "_fsync_dir_best_effort",
                    side_effect=lambda d: (seen.append(Path(d)), real(d))):
                RefreshEpoch(state_path=str(path))
            # Each created ancestor's parent fsynced, plus the leaf dir.
            self.assertIn(Path(td), seen)
            self.assertIn(Path(td) / "a", seen)
            self.assertIn(Path(td) / "a" / "b", seen)

    def test_disappearing_state_file_raises_not_reset(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "epoch.json"
            epoch = RefreshEpoch(state_path=str(path))
            epoch.begin_shift("m1")
            path.unlink()
            with self.assertRaises(RuntimeError):
                epoch.begin_shift("m1")

    def test_regressed_state_file_raises(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "epoch.json"
            epoch = RefreshEpoch(state_path=str(path))
            epoch.begin_shift("m1")
            epoch.begin_shift("m1")
            path.write_text(json.dumps(
                {"current_epoch": 1, "owner": "m1", "ran": []}))
            with self.assertRaises(RuntimeError):
                epoch.should_run("m1", 2, "job")


class SymlinkAliasTests(unittest.TestCase):
    def test_queue_alias_shares_one_file(self):
        with tempfile.TemporaryDirectory() as td:
            real = Path(td) / "real"
            real.mkdir()
            link = Path(td) / "link"
            link.symlink_to(real, target_is_directory=True)
            q1 = PendingQueue(link / "q.json")
            q1.enqueue("a", {"v": 1})
            q2 = PendingQueue(real / "q.json")
            self.assertEqual(len(q2.pending()), 1)
            # File-level symlink alias too.
            file_link = Path(td) / "alias.json"
            file_link.symlink_to(real / "q.json")
            q3 = PendingQueue(file_link)
            q3.enqueue("b", {})
            self.assertEqual(len(PendingQueue(real / "q.json").pending()), 2)
            self.assertTrue(file_link.is_symlink())  # link not replaced

    def test_dangling_symlink_refused(self):
        with tempfile.TemporaryDirectory() as td:
            dangling = Path(td) / "state.json"
            dangling.symlink_to(Path(td) / "gone.json")
            for make in (lambda: PendingQueue(dangling),
                         lambda: RefreshEpoch(state_path=str(dangling)),
                         lambda: FencingArbiter(state_path=dangling),
                         lambda: Keeper(FakeClient(),
                                        state_path=str(dangling))):
                with self.assertRaises(RuntimeError):
                    make()

    def test_planted_lockfile_symlink_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            victim = Path(td) / "victim"
            victim.write_text("keep")
            path = Path(td) / "q.json"
            (Path(td) / "q.json.lock").symlink_to(victim)
            with self.assertRaises(OSError):
                PendingQueue(path)
            self.assertEqual(victim.read_text(), "keep")

    def test_lockfile_and_state_permissions_tightened(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            lock = Path(td) / "q.json.lock"
            lock.write_text("")
            lock.chmod(0o644)
            q = PendingQueue(path)
            q.enqueue("a", {})
            self.assertEqual(stat.S_IMODE(lock.stat().st_mode), 0o600)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)


class ExportsTests(unittest.TestCase):
    def test_all_includes_coordinator_window_and_caps(self):
        self.assertIn("coordinator_deploy_window", scheduler.__all__)
        self.assertIn("PENDING_QUEUE_MAX_ITEMS", scheduler.__all__)
        self.assertIn("PENDING_QUEUE_MAX_CORRUPT_FILES", scheduler.__all__)
        for name in scheduler.__all__:
            self.assertTrue(hasattr(scheduler, name), name)


if __name__ == "__main__":
    unittest.main()
