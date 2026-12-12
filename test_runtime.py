import http.client
import json
import sqlite3
import time
from contextlib import closing

from test_resets import ResetFixture


class RuntimeTest(ResetFixture):
    def run_sql(self, db, sql, args=()):
        with closing(sqlite3.connect(self.path.parent / (db + ".sqlite"))) as c, c:
            c.execute(sql, args)

    def setUp(self):
        super().setUp()
        self.monitor.runtime.home = self.path.parent
        self.now = int(time.time())
        self.run_sql("state_5", "create table threads(id,source,name,model,reasoning_effort,created_at,"
                     "updated_at,archived,tokens_used,rollout_path,creator_account_id)")
        self.run_sql("state_5", "create table thread_spawn_edges(child_thread_id,parent_thread_id)")
        self.run_sql("thread_history_1", "create table thread_turns(thread_id,turn_id,started_at,"
                     "completed_at,status,rollout_byte_offset,rollout_ordinal)")
        self.run_sql("logs_2", "create table logs(id integer primary key,thread_id,ts,ts_nanos,target,feedback_log_body)")
        self.ok("/usage")

    def add(self, sid, owner="account-a", source="vscode", updated=None, path=None):
        self.run_sql("state_5", "insert into threads values(?,?,?,?,?,?,?,?,?,?,?)",
                     (sid, source, sid, "saved", "ultra", self.now-100000, updated or self.now, 0, 24, path, owner))
        self.run_sql("thread_history_1", "insert into thread_turns values(?,?,?,null,'inProgress',0,1)",
                     (sid, "turn-"+sid, self.now-500))

    def tag(self, sid, tier="priority", turn=None, target="feedback_tags"):
        text = ('turn_id='+(turn or "turn-"+sid)+' model=astra codex.turn.reasoning_effort=high '
                'codex.request.reasoning_effort=medium {"feature.fast_mode":"true","service_tier":"'+tier+'"}')
        self.run_sql("logs_2", "insert into logs values(null,?,?,0,?,?)", (sid,self.now,target,text))

    def test_current_request_overrides_saved_values_and_no_extra_quota_calls(self):
        self.add("main")
        self.tag("main", "default")
        self.tag("main", target="codex_core::stream_events_utils")
        self.add("child", source='{"subagent":{"thread_spawn":{"parent_thread_id":"main","agent_path":"/root/a"}}}')
        self.tag("child")
        self.add("foreign", "other")
        calls = self.source.calls
        result = self.ok("/runtime")
        items = {v["session"]:v for v in result["sessions"]}
        self.assertEqual(set(items), {"main","child"})
        self.assertEqual(items["child"]["parent"], "main")
        self.assertEqual(items["child"]["speed"], "fast")
        r = items["main"]
        self.assertEqual((r["model"],r["reasoning_effort"],r["speed"]), ("astra","medium","standard"))
        self.assertEqual(r["saved_effort"], "ultra")
        self.assertFalse(r["backend_tier_confirmed"])
        self.assertNotEqual(r["started_at"], r["created_at"])
        self.assertEqual(self.ok("/runtime"), result)
        self.assertEqual(calls, self.source.calls)

    def test_turn_change_does_not_inherit_speed(self):
        self.add("a")
        self.tag("a")
        self.assertEqual(self.ok("/runtime")["sessions"][0]["speed"], "fast")
        self.run_sql("thread_history_1","insert into thread_turns values('a','new',?,null,'inProgress',0,2)",(self.now,))
        self.tag("a",turn="new-extra")
        self.monitor.runtime.until=0
        row = self.ok("/runtime")["sessions"][0]
        self.assertEqual((row["model"], row["speed"], row["turn_id"]), (None,"unknown","new"))

    def test_same_turn_fallback_and_quiet_activity(self):
        folder=self.path.parent/"sessions"
        folder.mkdir()
        log=folder/"demo.jsonl"
        log.write_text(json.dumps({"type":"turn_context","timestamp":"2026-01-01T12:00:00Z",
                       "payload":{"turn_id":"turn-a","model":"alternative","effort":"low","text":"secret"}}))
        self.add("a",updated=self.now-400,path=str(log))
        self.tag("a",turn="old-turn")
        row=self.ok("/runtime")["sessions"][0]
        self.assertEqual((row["activity"],row["model"],row["speed"]), ("quiet","alternative","unknown"))
        self.assertNotIn("secret",json.dumps(row))

    def test_account_switch_and_missing_logs(self):
        self.add("first")
        self.add("second","account-b")
        self.run_sql("state_5","insert into thread_spawn_edges values('second','first')")
        self.assertEqual(self.ok("/runtime")["sessions"][0]["session"],"first")
        self.source.account="account-b"
        self.publish(12,self.first_reset)
        self.run_sql("logs_2","drop table logs")
        reply=self.ok("/runtime")
        self.assertEqual(reply["warnings"],["logs_unavailable"])
        self.assertEqual([r["session"] for r in reply["sessions"]],["second"])
        self.assertIsNone(reply["sessions"][0]["parent"])
        self.monitor.failures=1
        self.assertEqual(self.request("/runtime")[0],503)

    def test_board_served_only_on_local_host(self):
        for path,host,status in (("/live",None,200),("/",None,200),("/runtime","example.invalid",403)):
            with closing(http.client.HTTPConnection("127.0.0.1",self.server.server_port)) as conn:
                conn.request("GET",path,headers={"Host":host} if host else {})
                response=conn.getresponse()
                self.assertEqual(response.status,status)
                if status==200:
                    self.assertIn("no-store",response.getheader("Cache-Control"))
                    self.assertIn(b"/runtime",response.read())
