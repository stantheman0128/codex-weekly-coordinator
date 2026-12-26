import sqlite3
import subprocess
import unittest
from contextlib import closing
from unittest.mock import Mock, patch
from uuid import uuid4

from attribution import fill_reset_gaps, schema, segments, summarize
from test_resets import ResetFixture
from supervisor import watch


class SelfUsageTest(ResetFixture):
    def fixture(self, count=12):
        self.ok("/usage")
        root, child, grand, other = [str(uuid4()) for _ in range(4)]
        samples = [(10*i, i, 2000) for i in range(count)] + [(10*count, count-1, 2000)]
        records = [(10*i+1, sid, ("m","high","priority"), (10,20,5,2))
                   for i in range(count) for sid in (root, grand, other)]
        data = summarize(segments(samples, {}), records,
                         {root: ("r", None), child: ("c", root), grand: ("g", child), other: ("o", None)})
        obj = self.monitor.attribution
        obj.generation = self.monitor.account_generation
        obj.data = dict(data, reset_cursor=0, warnings=[], pending_rollouts=0, recovered_samples=0)
        return ["/usage/self?session="+s for s in (root, child, grand)]

    def test_subtree_including_idle_intermediate(self):
        root, child, grand = map(self.ok, self.fixture())
        self.assertEqual(root["descendants"], 2)
        self.assertEqual(root["own"]["tokens"], 420)
        self.assertEqual(root["family"]["tokens"], 840)
        self.assertEqual(root["family"]["pending_tokens"], 70)
        self.assertEqual(child["family"], grand["own"])
        for key in ("estimated_pp", "provisional_pp"):
            self.assertGreater(root["own"][key], 0)
            self.assertAlmostEqual(root["family"][key], 2*root["own"][key], places=5)

    def test_unknown_and_stale(self):
        route = self.fixture(2)[0]
        self.assertIsNone(self.ok(route)["family"]["estimated_pp"])
        self.assertEqual(self.request(route+"&period=previous")[0], 404)
        self.assertEqual(self.request(route+"&period=invalid")[0], 400)
        self.assertEqual(self.request("/usage/self?session=bad")[0], 400)
        index = self.monitor.attribution
        with patch.dict(index.data, reset_cursor=1):
            self.assertEqual(self.request(route), (202, {"status": "refreshing"}))
        with patch.dict(index.data, sampled_at="2000-01-01T00:00:00Z"):
            self.assertEqual(self.request(route), (202, {"status": "refreshing"}))
        self.assertEqual(self.request(route)[0], 200)
        index.generation = None
        self.assertEqual(self.request(route), (202, {"status": "indexing"}))


class SelfUsageUnitTest(unittest.TestCase):
    def test_gap_only_at_confirmed_reset(self):
        with closing(sqlite3.connect(":memory:")) as db:
            schema(db)
            db.executemany("INSERT INTO local_samples(account,at,used,marker) VALUES ('a',?,?,?)",
                           [(120,0,900),(150,0,2000),(170,1,2000)])
            samples = [(100,90,900),(500,3,2000)]
            self.assertEqual(fill_reset_gaps(db,"a",samples,{}), samples)
            events = {500000:"early_reset"}
            windows = segments(fill_reset_gaps(db,"a",samples,events),events)
            self.assertEqual(windows[-1]["start"], 150)
            self.assertEqual(windows[-1]["observed_pp"], 3)

    def test_watch_only_recycles_consecutive_misses(self):
        child = Mock(pid=123)
        child.poll.return_value = None
        child.wait.side_effect = [subprocess.TimeoutExpired("test",1)]*4+[1]
        with patch("supervisor.healthy", side_effect=[False,True,False,False]):
            self.assertEqual(watch(child, 1, failures=2), 1)
        child.terminate.assert_called_once()
