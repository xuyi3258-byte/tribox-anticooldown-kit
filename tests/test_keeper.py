import sys, tempfile, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from keeper import Heartbeat, Keeper, KeeperDecision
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

if __name__=="__main__": unittest.main()
