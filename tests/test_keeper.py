import sys, tempfile, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from keeper import Heartbeat, Keeper, KeeperDecision, heartbeat_is_fresh
from scheduler import FencingArbiter, PendingQueue, RefreshEpoch

class FakeClient:
    def __init__(self): self.calls=[]
    def get_state(self,m): self.calls.append(("probe",m)); return "running"
    def resume(self,m): self.calls.append(("resume",m))
    def suspend(self,m): self.calls.append(("suspend",m))
    def start(self,m): self.calls.append(("start",m))

class KeeperTests(unittest.TestCase):
    def test_plan_dedupes_resume(self):
        k=Keeper(FakeClient())
        d=k.plan(api_ok=True,states={"a":"cooldown","b":"suspended"},duty_id="a",
                 next_duty_id="b",minutes_into_shift=170,eff_duty=180,
                 minutes_until_handover=3)
        self.assertEqual([x.action for x in d].count("resume"),1)
    def test_stale_fence_executes_nothing(self):
        arb=FencingArbiter(); t1=arb.issue("old"); arb.issue("new")
        c=FakeClient(); k=Keeper(c,holder_id="old",arbiter=arb,fence_token=t1)
        self.assertEqual(k.execute([KeeperDecision("resume","b","x")],api_ok=True),[])
        self.assertEqual(c.calls,[])
    def test_tick_idempotent_and_persistent(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"keeper.json"); c=FakeClient()
            k=Keeper(c,state_path=path)
            dec=[KeeperDecision("resume","b","x"),KeeperDecision("resume","b","y")]
            k.execute(dec,api_ok=True,tick_id="t1")
            k.execute(dec,api_ok=True,tick_id="t1")
            self.assertEqual(c.calls,[("resume","b")])
            c2=FakeClient(); k2=Keeper(c2,state_path=path)  # restart
            k2.execute(dec,api_ok=True,tick_id="t1")
            self.assertEqual(c2.calls,[])
    def test_heartbeat_replay_after_restart(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"keeper.json")
            hb=Heartbeat.new("a",fence_token=2)
            self.assertTrue(Keeper(FakeClient(),state_path=path).observe_heartbeat(hb))
            # same heartbeat replayed to restarted keeper: not fresh
            self.assertFalse(Keeper(FakeClient(),state_path=path).observe_heartbeat(hb))

class PersistenceTests(unittest.TestCase):
    def test_fence_survives_restart(self):
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"fence.json"
            a=FencingArbiter(state_path=path); t=a.issue("h1")
            b=FencingArbiter(state_path=path)
            self.assertTrue(b.accept("h1",t))
            self.assertEqual(b.issue("h2"),t+1)
            self.assertFalse(a.accept("h1",t))  # reload sees newer token
            self.assertFalse(b.accept("h2",True))
    def test_epoch_survives_restart_and_prunes(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"epoch.json")
            e=RefreshEpoch(state_path=path); ep=e.begin_shift("a")
            self.assertTrue(e.mark_ran("a",ep,"job"))
            e2=RefreshEpoch(state_path=path)
            self.assertFalse(e2.mark_ran("a",ep,"job"))
            ep2=e2.begin_shift("b"); self.assertTrue(e2.mark_ran("b",ep2,"job"))
    def test_queue_two_instances_no_lost_update(self):
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"pending.json"
            q1=PendingQueue(path); q2=PendingQueue(path)
            q1.enqueue("a",{"v":1}); q2.enqueue("b",{"v":2})
            self.assertEqual({i["target"] for i in q1.pending()},{"a","b"})
    def test_queue_done_pruned_pending_never(self):
        with tempfile.TemporaryDirectory() as td:
            q=PendingQueue(Path(td)/"p.json",keep_done=2)
            for i in range(5):
                item=q.enqueue(f"m{i}",{}); q.mark_done(item["id"])
            q.enqueue("keep",{})
            self.assertEqual(len(q.pending()),1)
            self.assertLessEqual(len(q),3)

    def test_execute_one_failure_does_not_abort_tick(self):
        class Flaky(FakeClient):
            def resume(self,m):
                if m=="bad": raise RuntimeError("provider down")
                super().resume(m)
        c=Flaky(); k=Keeper(c)
        out=k.execute([KeeperDecision("resume","bad","x"),
                       KeeperDecision("resume","good","y")],api_ok=True,tick_id="t9")
        self.assertIn("error:resume:bad:x",out)
        self.assertIn("resume:good:y",out)
        self.assertEqual(c.calls,[("resume","good")])
        # tick ledger recorded despite the failure: no re-apply on retry
        self.assertEqual(k.execute([KeeperDecision("resume","good","y")],
                                   api_ok=True,tick_id="t9"),[])
    def test_heartbeat_forged_fence_rejected(self):
        k=Keeper(FakeClient())
        hb=Heartbeat.new("a",fence_token=10**12)
        self.assertFalse(k.observe_heartbeat(hb))
        self.assertTrue(k.observe_heartbeat(Heartbeat.new("a",fence_token=5)))

class ExecuteRecoveryTests(unittest.TestCase):
    def test_probe_result_reported_and_start_supported(self):
        c=FakeClient(); k=Keeper(c)
        out=k.execute([KeeperDecision("probe","a","x"),KeeperDecision("start","b","y")],api_ok=True)
        self.assertIn("probe:a:running:x",out); self.assertIn(("start","b"),c.calls)
    def test_crash_intent_recovery_rechecks_state(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"k.json")
            class Stateful(FakeClient):
                def __init__(self): super().__init__(); self.state="running"
                def get_state(self,m): return self.state
            c=Stateful(); k=Keeper(c,state_path=path)
            # Simulate crash after provider applied resume, before ledger:
            k._pending_intent={"tick_id":"t-crash","seq":1,"actions":[["resume","b","x"]],"at":0}
            k._persist()
            k2=Keeper(c,state_path=path)
            out=k2.execute([KeeperDecision("resume","b","x")],api_ok=True,tick_id="t-crash")
            self.assertEqual(out,["already:resume:b:x"])
            self.assertNotIn(("resume","b"),c.calls)


class Round6KeeperTests(unittest.TestCase):
    def _plan(self, states, duty, nxt, until):
        return Keeper(FakeClient()).plan(
            api_ok=True, states=states, duty_id=duty, next_duty_id=nxt,
            minutes_into_shift=10, eff_duty=105, minutes_until_handover=until)
    def test_plan_never_wakes_two_machines(self):
        # duty down + next suspended: cover only, no duty cold-start
        d=self._plan({"a":"down","b":"suspended","c":"suspended"},"a","b",90)
        wakes=[x for x in d if x.action in ("resume","start")]
        self.assertEqual([(x.action,x.machine_id) for x in wakes],[("resume","b")])
        # duty suspended inside prewarm: prewarm only
        d=self._plan({"a":"suspended","b":"suspended"},"a","b",3)
        wakes=[x for x in d if x.action in ("resume","start")]
        self.assertEqual([(x.action,x.machine_id) for x in wakes],[("resume","b")])
        # duty == next config guard: single cold start
        d=self._plan({"a":"suspended","b":"suspended"},"a","a",90)
        wakes=[x for x in d if x.action in ("resume","start")]
        self.assertEqual([(x.action,x.machine_id) for x in wakes],[("resume","a")])
    def test_cross_process_reload_no_reexecute(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"k.json"); c=FakeClient()
            k1=Keeper(c,state_path=path); k2=Keeper(c,state_path=path)
            dec=[KeeperDecision("resume","b","x")]
            k1.execute(dec,api_ok=True,tick_id="t1")
            # k2 was constructed before t1 ran; reload must see ledger
            self.assertEqual(k2.execute(dec,api_ok=True,tick_id="t1"),[])
            self.assertEqual(c.calls,[("resume","b")])
            hb=Heartbeat.new("a")
            self.assertTrue(k1.observe_heartbeat(hb))
            self.assertFalse(k2.observe_heartbeat(hb))  # replay via stale instance
    def test_future_fence_heartbeat_rejected_not_poisoning(self):
        arb=FencingArbiter(); tok=arb.issue("h")
        k=Keeper(FakeClient(),arbiter=arb)
        self.assertFalse(k.observe_heartbeat(
            Heartbeat.new("a", arb.max_fence - 1)))
        self.assertTrue(k.observe_heartbeat(Heartbeat.new("a", tok)))
    def test_empty_tick_and_unresolved_intent_and_recovery_failclosed(self):
        k=Keeper(FakeClient())
        with self.assertRaises(ValueError):
            k.execute([],api_ok=True,tick_id="")
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"k.json")
            class Cooling(FakeClient):
                def get_state(self,m): return "cooldown"
            c=Cooling(); k=Keeper(c,state_path=path)
            k._pending_intent={"tick_id":"t-old","seq":1,
                               "actions":[["resume","b","x"]],"at":0}; k._persist()
            out=k.execute([KeeperDecision("resume","c","y")],api_ok=True,tick_id="t-new")
            self.assertEqual(out,["pending_intent_unresolved:t-old"])
            out=k.execute([KeeperDecision("resume","b","x")],api_ok=True,tick_id="t-old")
            self.assertEqual(out,["skip_recover:resume:b:cooldown:x"])
            self.assertNotIn(("resume","b"),c.calls)
    def test_heartbeat_cross_boot_wall_order_and_bool_seq(self):
        import time as _t
        old=Heartbeat("a","boot-old",0,1.0,_t.time()-100)
        new=Heartbeat("a","boot-new",0,1.0,_t.time())
        self.assertTrue(heartbeat_is_fresh(old,new))
        self.assertFalse(heartbeat_is_fresh(new,old.__class__(
            "a","boot-old",5,2.0,_t.time()-50)))
        bad=Heartbeat("a","boot-new",True,2.0,_t.time())
        self.assertFalse(heartbeat_is_fresh(new,bad))

if __name__=="__main__": unittest.main()
