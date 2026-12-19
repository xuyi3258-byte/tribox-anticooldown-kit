import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from scheduler import (  # noqa: E402
    FencingArbiter,
    coordinator_deploy_window,
    PendingQueue,
    RefreshEpoch,
    eff_duty_minutes,
    generate_pool_rotation,
    generate_rotation,
    may_touch,
    phase_offsets,
    refresh_plan,
    safe_window_minutes,
    should_pad_handover,
    load_config,
    rotation_feasibility,
)
from keeper import Heartbeat, Keeper, heartbeat_is_fresh  # noqa: E402


class RotationTests(unittest.TestCase):
    def test_phase_offset_is_one_shift_each(self):
        # Duty-start offsets match generate_rotation start times/gantt.
        self.assertEqual(
            phase_offsets(["a", "b", "c"], 105), {"a": 0.0, "b": 105.0, "c": 210.0}
        )
        table = generate_rotation(["a", "b", "c"], 105)
        self.assertEqual([e["phase_offset_minutes"] for e in table],
                         [e["start_minutes"] for e in table])

    def test_rotation_round_robin_and_resting(self):
        table = generate_rotation(["a", "b", "c"], 180, rounds=2)
        self.assertEqual([e["duty"] for e in table], ["a", "b", "c", "a", "b", "c"])
        self.assertEqual(table[0]["standby"], "b")
        self.assertEqual(table[0]["resting"], ["c"])
        self.assertEqual(table[1]["start_minutes"], 180)

    def test_rotation_requires_two(self):
        with self.assertRaises(ValueError):
            generate_rotation(["only"], 180)

    def test_pool_rotation_four_plus(self):
        table = generate_pool_rotation(["a", "b", "c", "d"], 180)
        self.assertEqual(table[0]["duty"], "a")
        self.assertEqual(table[0]["standby"], ["b"])
        self.assertEqual(sorted(table[0]["resting"]), ["c", "d"])
        with self.assertRaises(ValueError):
            generate_pool_rotation(["a", "b", "c"], 180)


class EffDutyTests(unittest.TestCase):
    def test_eff_duty_capped_by_pad(self):
        self.assertEqual(eff_duty_minutes(180, 120, pad_minutes=15), 105)
        self.assertEqual(eff_duty_minutes(180, 480, pad_minutes=15), 180)
        self.assertEqual(eff_duty_minutes(180, 240, pad_minutes=15), 180)

    def test_safe_window_two_machine_tight(self):
        self.assertEqual(safe_window_minutes(180, pad_minutes=45), 90)

    def test_pad_handover(self):
        self.assertTrue(should_pad_handover(105, 120, pad_minutes=15))
        self.assertFalse(should_pad_handover(104, 120, pad_minutes=15))
        # Misconfigured pad >= cap must not be trivially true below 0.
        self.assertFalse(should_pad_handover(-1, 10, pad_minutes=15))
        self.assertTrue(should_pad_handover(0, 10, pad_minutes=15))
        with self.assertRaises(ValueError):
            should_pad_handover(0, 120, pad_minutes=-5)


class MayTouchTests(unittest.TestCase):
    def test_duty_inside_eff_window(self):
        self.assertTrue(
            may_touch("running", api_ok=True, is_duty=True,
                      minutes_into_shift=10, eff_duty=105)
        )
        self.assertFalse(
            may_touch("running", api_ok=True, is_duty=True,
                      minutes_into_shift=106, eff_duty=105)
        )

    def test_fail_closed_on_unknown_api(self):
        self.assertFalse(
            may_touch("running", api_ok=False, is_duty=True,
                      minutes_into_shift=10, eff_duty=105)
        )

    def test_never_touch_non_running(self):
        for state in ("suspended", "cooldown", "down", None, "unknown"):
            self.assertFalse(
                may_touch(state, api_ok=True, is_duty=True,
                          minutes_into_shift=10, eff_duty=105)
            )

    def test_resting_only_in_prewarm_window(self):
        self.assertFalse(
            may_touch("running", api_ok=True, is_duty=False,
                      minutes_until_own_shift=60, prewarm_minutes=5)
        )
        self.assertTrue(
            may_touch("running", api_ok=True, is_duty=False,
                      minutes_until_own_shift=3, prewarm_minutes=5)
        )
        self.assertFalse(
            may_touch("running", api_ok=True, is_duty=False,
                      minutes_until_own_shift=None, prewarm_minutes=5)
        )


class FencingTests(unittest.TestCase):
    def test_monotonic_and_holder(self):
        arb = FencingArbiter()
        t1 = arb.issue("machine-a")
        self.assertTrue(arb.accept("machine-a", t1))
        t2 = arb.issue("machine-b")
        self.assertGreater(t2, t1)
        self.assertFalse(arb.accept("machine-a", t1))  # stale holder/token
        self.assertTrue(arb.accept("machine-b", t2))

    def test_observe_rejects_stale_and_over_max(self):
        arb = FencingArbiter(max_fence=100)
        arb.issue("machine-a")
        self.assertFalse(arb.observe("machine-b", 1))  # not newer
        self.assertFalse(arb.observe("machine-b", 10_000))  # over fence cap
        self.assertTrue(arb.observe("machine-b", 50))
        self.assertFalse(arb.accept("machine-a", 1))
        self.assertTrue(arb.accept("machine-b", 50))


class PendingQueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "pending.json"

    def tearDown(self):
        self.tmp.cleanup()

    def test_supersede_only_same_target(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        q.enqueue("machine-b", {"v": 1})
        q.enqueue("machine-a", {"v": 2})
        pending = q.pending()
        self.assertEqual(len(pending), 2)
        by_target = {p["target"]: p["payload"]["v"] for p in pending}
        self.assertEqual(by_target, {"machine-a": 2, "machine-b": 1})

    def test_pending_never_truncated(self):
        q = PendingQueue(self.path)
        for i in range(200):
            q.enqueue(f"machine-{i}", {"v": i})
        self.assertEqual(len(q.pending()), 200)
        reloaded = PendingQueue(self.path)
        self.assertEqual(len(reloaded.pending()), 200)

    def test_atomic_write_no_tmp_leftovers(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        leftovers = [p.name for p in Path(self.tmp.name).iterdir() if p.name not in ("pending.json", "pending.json.lock")]  # lockfile is intentional
        self.assertEqual(leftovers, [])
        self.assertEqual(json.loads(self.path.read_text())[0]["target"], "machine-a")

    def test_corrupt_file_isolated_not_crash(self):
        self.path.write_text("{not json", encoding="utf-8")
        q = PendingQueue(self.path)
        self.assertEqual(q.pending(), [])
        self.assertIsNotNone(q.isolated_corrupt_path)
        self.assertTrue(q.isolated_corrupt_path.exists())
        q.enqueue("machine-a", {"v": 1})  # queue usable after isolation
        self.assertEqual(len(q.pending()), 1)

    def test_mark_done(self):
        q = PendingQueue(self.path)
        item = q.enqueue("machine-a", {"v": 1})
        self.assertTrue(q.mark_done(item["id"]))
        self.assertEqual(q.pending(), [])
        # A done item is not superseded away by a later enqueue.
        q.enqueue("machine-a", {"v": 2})
        self.assertEqual(len(q), 2)


class RefreshTests(unittest.TestCase):
    def test_two_machine_delegates_to_duty(self):
        plan = refresh_plan(2)
        self.assertEqual(plan["mode"], "duty_local")
        self.assertTrue(plan["epoch_guard"])
        self.assertEqual(refresh_plan(3)["mode"], "coordinator")

    def test_epoch_prevents_double_run(self):
        epoch = RefreshEpoch()
        e1 = epoch.begin_shift("machine-a")
        self.assertTrue(epoch.mark_ran("machine-a", e1, "hourly"))
        self.assertFalse(epoch.mark_ran("machine-a", e1, "hourly"))
        e2 = epoch.begin_shift("machine-b")
        # Late timer on the old duty with the old epoch is rejected.
        self.assertFalse(epoch.should_run("machine-a", e1, "hourly"))
        self.assertTrue(epoch.should_run("machine-b", e2, "hourly"))


class FakeClient:
    def __init__(self):
        self.calls = []

    def get_state(self, machine_id):
        self.calls.append(("get_state", machine_id))
        return "running"

    def resume(self, machine_id):
        self.calls.append(("resume", machine_id))

    def suspend(self, machine_id):
        self.calls.append(("suspend", machine_id))

    def start(self, machine_id):
        self.calls.append(("start", machine_id))


class CoordinatorWindowTests(unittest.TestCase):
    def test_only_middle_of_shift(self):
        # eff duty 105, guard 45 -> window is minutes 45..60 only.
        self.assertFalse(coordinator_deploy_window(10, 105, coordinator_state="suspended"))
        self.assertTrue(coordinator_deploy_window(50, 105, coordinator_state="suspended"))
        self.assertTrue(coordinator_deploy_window(50, 105, coordinator_state="running"))
        self.assertFalse(coordinator_deploy_window(90, 105, coordinator_state="running"))

    def test_fail_closed_states(self):
        self.assertFalse(coordinator_deploy_window(50, 105, coordinator_state=None))
        self.assertFalse(coordinator_deploy_window(50, 105, coordinator_state="cooldown"))
        self.assertFalse(coordinator_deploy_window(50, 105, coordinator_state="down"))
        self.assertFalse(
            coordinator_deploy_window(50, 105, coordinator_state="running", api_ok=False)
        )

    def test_no_window_when_guard_eats_shift(self):
        self.assertFalse(coordinator_deploy_window(45, 90, coordinator_state="running"))


class KeeperTests(unittest.TestCase):
    def test_fail_closed_no_actions_when_api_unknown(self):
        client = FakeClient()
        keeper = Keeper(client)
        decisions = keeper.plan(
            api_ok=False,
            states={"machine-a": None, "machine-b": None},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=10,
            eff_duty=105,
            minutes_until_handover=3,
        )
        self.assertEqual([(d.action, d.machine_id) for d in decisions], [("none", None)])
        self.assertEqual(keeper.execute(decisions, api_ok=False), [])
        self.assertEqual(client.calls, [])

    def test_prewarm_resume_only_when_known_suspended(self):
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "suspended"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=100,
            eff_duty=105,
            minutes_until_handover=3,
        )
        actions = {(d.action, d.machine_id) for d in decisions}
        self.assertIn(("resume", "machine-b"), actions)
        self.assertIn(("probe", "machine-a"), actions)

    def test_resting_machine_never_touched(self):
        client = FakeClient()
        keeper = Keeper(client)
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "suspended", "machine-c": "running"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=10,
            eff_duty=105,
            minutes_until_handover=95,
        )
        self.assertTrue(all(d.machine_id != "machine-c" for d in decisions))

    def test_cold_start_resumes_suspended_duty(self):
        # Fresh deployment / cooldown just ended: duty suspended, nobody
        # running.  Without this the system stays dead forever.
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "suspended", "machine-b": "suspended"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=0,
            eff_duty=105,
            minutes_until_handover=105,
        )
        self.assertIn(("resume", "machine-a"), {(d.action, d.machine_id) for d in decisions})
        # But if next is already running, do not resume duty (handover instead).
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "suspended", "machine-b": "running"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=0,
            eff_duty=105,
            minutes_until_handover=105,
        )
        self.assertNotIn(("resume", "machine-a"), {(d.action, d.machine_id) for d in decisions})

    def test_late_prewarm_after_missed_window(self):
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "suspended"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=120,
            eff_duty=105,
            minutes_until_handover=-15,
        )
        self.assertIn(("resume", "machine-b"), {(d.action, d.machine_id) for d in decisions})

    def test_post_handover_suspend_only_prev_duty(self):
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "running", "machine-c": "suspended"},
            duty_id="machine-b",
            next_duty_id="machine-c",
            minutes_into_shift=10,
            eff_duty=105,
            minutes_until_handover=95,
            prev_duty_id="machine-a",
            minutes_since_handover=6,
        )
        self.assertIn(("suspend", "machine-a"), {(d.action, d.machine_id) for d in decisions})
        # Too early: no suspend yet.
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "running", "machine-c": "suspended"},
            duty_id="machine-b",
            next_duty_id="machine-c",
            minutes_into_shift=3,
            eff_duty=105,
            minutes_until_handover=102,
            prev_duty_id="machine-a",
            minutes_since_handover=3,
        )
        self.assertNotIn("suspend", {d.action for d in decisions})

    def test_heartbeat_freshness(self):
        hb1 = Heartbeat.new("machine-a")
        hb2 = hb1.advance()
        self.assertTrue(heartbeat_is_fresh(hb1, hb2))
        # Replay of the same heartbeat is not fresh.
        self.assertFalse(heartbeat_is_fresh(hb2, hb2))
        # Stale wall clock is not fresh.
        self.assertFalse(
            heartbeat_is_fresh(None, hb2, now_wall=hb2.wall_ts + 10_000)
        )


class ReviewFixTests(unittest.TestCase):
    def test_cold_start_fail_closed_on_unknown_or_running_other(self):
        k = Keeper(FakeClient())
        base = dict(api_ok=True, duty_id="a", next_duty_id="b",
                    minutes_into_shift=0, eff_duty=105, minutes_until_handover=105)
        for states in ({"a": "suspended", "b": None},
                       {"a": "suspended", "b": "suspended", "c": "running"},
                       {"a": "suspended", "b": "suspended", "c": None}):
            d = k.plan(states=states, **base)
            self.assertNotIn(("resume", "a"), {(x.action, x.machine_id) for x in d}, states)
        # duty down + next suspended: cover resumes NEXT only --
        # starting duty too would wake two machines in one tick.
        d = k.plan(states={"a": "down", "b": "suspended"}, **base)
        self.assertEqual({(x.action, x.machine_id) for x in d
                          if x.action in ("resume", "start")}, {("resume", "b")})
        d = k.plan(states={"a": "down", "b": "cooldown"}, **base)
        self.assertIn(("start", "a"), {(x.action, x.machine_id) for x in d})

    def test_post_handover_suspend_requires_duty_running(self):
        k = Keeper(FakeClient())
        d = k.plan(api_ok=True, states={"a": "running", "b": "suspended", "c": "suspended"},
                   duty_id="b", next_duty_id="c", minutes_into_shift=10, eff_duty=105,
                   minutes_until_handover=95, prev_duty_id="a", minutes_since_handover=6)
        self.assertNotIn("suspend", {x.action for x in d})
        self.assertTrue(any("skipped_duty_not_running" in x.reason for x in d))

    def test_strict_numeric_validation(self):
        with self.assertRaises(ValueError): FencingArbiter(max_fence=1.5)
        with self.assertRaises(ValueError): rotation_feasibility(2.5, 180, 120)
        with self.assertRaises(ValueError): rotation_feasibility(2, 180, 120, margin_minutes=float("nan"))
        e = RefreshEpoch(); ep = e.begin_shift("a")
        self.assertFalse(e.should_run("a", True, "j"))
        self.assertFalse(e.should_run("a", -1, "j"))
        self.assertFalse(e.mark_ran("a", float(ep), "j"))

    def test_queue_missing_file_clears_ghosts_and_oserror_propagates(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "p.json"
            q = PendingQueue(path); q.enqueue("a", {})
            path.unlink()
            self.assertEqual(len(q), 0)
            self.assertEqual(q.pending(), [])

    def test_load_config_single_source(self):
        cfg = load_config(Path(__file__).parent.parent / "config.example.json",
                          allow_placeholders=True)
        self.assertEqual(cfg["run_cap_tiers"], [120.0, 240.0, 480.0])
        self.assertEqual(cfg["cooldown_minutes"], 135.0)  # worst tier
        self.assertEqual(cfg["machine_to_account"]["machine-a"], "A")
        self.assertEqual(cfg["sentinel_machines"][0]["baseUrl"],
                         "https://machine-a.example.com")

    def test_heartbeat_skew_and_retired_boot(self):
        hb1 = Heartbeat.new("a"); hb2 = hb1.advance()
        self.assertTrue(heartbeat_is_fresh(hb1, hb2, now_wall=hb2.wall_ts - 3))
        self.assertFalse(heartbeat_is_fresh(hb1, hb2, now_wall=hb2.wall_ts - 60))
        k = Keeper(FakeClient())
        self.assertTrue(k.observe_heartbeat(hb1))
        hb_new_boot = Heartbeat.new("a")
        self.assertTrue(k.observe_heartbeat(hb_new_boot))
        # Replay from the retired boot is rejected even if "fresh".
        self.assertFalse(k.observe_heartbeat(hb2))
        # Fence below arbiter current token rejected on first sight.
        arb = FencingArbiter(); arb.issue("h"); arb.issue("h")
        k2 = Keeper(FakeClient(), arbiter=arb)
        self.assertFalse(k2.observe_heartbeat(Heartbeat.new("b", fence_token=1)))



class Round6SchedulerTests(unittest.TestCase):
    def test_epoch_should_run_cross_process(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"e.json")
            e1=RefreshEpoch(state_path=path); e2=RefreshEpoch(state_path=path)
            ep=e1.begin_shift("a")
            self.assertTrue(e2.should_run("a",ep,"job"))
            self.assertTrue(e1.mark_ran("a",ep,"job"))
            self.assertFalse(e2.should_run("a",ep,"job"))
            ep2=e1.begin_shift("b")
            self.assertFalse(e2.should_run("a",ep,"job"))
            self.assertTrue(e2.should_run("b",ep2,"job"))
    def test_write_failure_does_not_tear_memory(self):
        import scheduler as _s
        arb=FencingArbiter(); arb.issue("h1")
        orig=_s._atomic_write_json
        arb2_path=None
        with tempfile.TemporaryDirectory() as td:
            arb2=FencingArbiter(state_path=Path(td)/"f.json"); arb2.issue("h1")
            _s._atomic_write_json=lambda *a,**k: (_ for _ in ()).throw(OSError("disk full"))
            try:
                with self.assertRaises(OSError): arb2.issue("h2")
            finally:
                _s._atomic_write_json=orig
            self.assertEqual(arb2.current(),(1,"h1"))
    def test_queue_isolation_failure_fail_closed_and_oserror(self):
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"p.json"; path.write_text("{corrupt")
            import scheduler as _s
            orig=_s.os.replace
            _s.os.replace=lambda *a,**k: (_ for _ in ()).throw(OSError("nope"))
            try:
                with self.assertRaises(RuntimeError): PendingQueue(path)
            finally:
                _s.os.replace=orig
            self.assertEqual(path.read_text(),"{corrupt")  # evidence intact
        # OSError on read propagates (not isolated as corruption)
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"p.json"; q=PendingQueue(path); q.enqueue("a",{})
            path.chmod(0)
            try:
                import os as _os
                if _os.geteuid()==0:
                    self.skipTest("root ignores chmod")
                with self.assertRaises(OSError): q.pending()
            finally:
                path.chmod(0o600)
    def test_load_config_strict(self):
        import json as _json
        base={"machines":[{"id":"a","role":"service","account":"A",
                           "base_url":"https://a.example.org"},
                          {"id":"b","role":"service","account":"B"}]}
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"c.json"
            for mutate in (
                lambda d: d.update(keeper="nope"),
                lambda d: d.update(pad_skip=[1]),
                lambda d: d.update(shift_minutes=0),
                lambda d: d.update(run_cap_minutes=-1),
                lambda d: d.update(cooldown_minutes=-5),
                lambda d: d["machines"][0].update(base_url="https://x.example.net."),
            ):
                import copy; d=copy.deepcopy(base); mutate(d)
                p.write_text(_json.dumps(d))
                with self.assertRaises(ValueError): load_config(p)
    def test_feasibility_prewarm_jitter(self):
        r=rotation_feasibility(3,180,120,pad_minutes=35,
                               scheduler_max_delay_minutes=20)
        self.assertFalse(r["feasible"])
        self.assertTrue(any("prewarm" in p for p in r["problems"]))
        ok=rotation_feasibility(3,180,120,pad_minutes=35,prewarm_minutes=25,
                                scheduler_max_delay_minutes=20)
        self.assertTrue(ok["feasible"],ok)

if __name__ == "__main__":
    unittest.main()
