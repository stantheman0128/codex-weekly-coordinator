import json
import os
import unittest
import sqlite3
import tempfile
import threading
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from attribution import index_file, schema, segments, summarize, report
from test_resets import ResetFixture
from session_runtime import transcript


class AttributionUnitTest(unittest.TestCase):
    def temporary_home(self):
        return Path(self.enterContext(tempfile.TemporaryDirectory()))

    @unittest.skipUnless(os.name == 'nt', 'Windows extended paths')
    def test_extended_windows_paths_stay_inside_sessions(self):
        home = self.temporary_home().resolve()
        root = home/'sessions'
        root.mkdir()
        extended = '\\\\?\\' + str(root/'example.jsonl')
        self.assertEqual(transcript(home, extended), root/'example.jsonl')
        self.assertIsNone(transcript(home, '\\\\?\\' + str(home/'other.jsonl')))

    def test_budgeted_scan_resumes_without_duplicates(self):
        path = self.temporary_home()/'rollout.jsonl'
        path.write_text(''.join(json.dumps(dict(timestamp='2026-12-15T06:30:00Z',type='token_usage_record',
            payload=dict(thread_id='me',turn_id='t',response_id=str(j),usage=dict(input_tokens=3,output_tokens=9))))
            +'\n' for j in range(3)))
        with closing(sqlite3.connect(':memory:')) as db:
            schema(db)
            for expected in (True, True, False, False):
                self.assertEqual(index_file(db,'A','me',path,0,threading.Event(),budget=1),expected)
            self.assertEqual(db.execute("select count(*) from responses").fetchone()[0],3)

    def test_combined_estimates_and_unobserved_drops(self):
        samples = [(i*10, i, 2000) for i in range(12)] + [(120, 13, 2000), (500, 19, 2000)]
        windows = segments(samples, {})
        rows = []
        for j in range(1, 11):
            for k, multiplier in [('root', 1), ('child', 2), ('other', 3)]:
                rows.append((10*j, k, ('model', 'high', 'priority'), (100*multiplier, 5, 2, 1)))
        entries = {'root': ('A', None), 'child': ('B', 'root'), 'other': ('C', None)}
        result = summarize(windows, rows, entries)
        self.assertTrue(result['calibrated'])
        w, = result['windows']
        own = {r['session']:r['own'] for r in w['sessions']}
        group = next(r['family'] for r in w['sessions'] if r['session']=='root')
        self.assertGreater(own['other']['estimated_pp'], own['root']['estimated_pp'])
        self.assertEqual(group['tokens'], 3140)
        self.assertAlmostEqual(group['estimated_pp'], own['root']['estimated_pp']+own['child']['estimated_pp'], 5)
        self.assertAlmostEqual(sum(r['estimated_pp'] for r in own.values())+w['unassigned_pp'], 19, 5)
        self.assertGreaterEqual(w['unassigned_pp'], 9)

    def test_reset_and_refill_do_not_create_consumption(self):
        samples = [(1, 80, 1000), (2, 81, 1000), (3, 2, 1000), (4, 3, 1000),
                   (5.0009, 0, 3000), (6, 1, 3000)]
        w = segments(samples, {3000: 'quota_refill', 5000: 'early_reset'})
        result = summarize(w, [(4, 'x', (None,None,None), (1, 2, 3, 1)),
                               (5.001, 'x', (None,None,None), (4, 5, 6, 2))], {'x': ('X', None)})
        self.assertFalse(result['calibrated'])
        self.assertEqual([v['observed_pp'] for v in w], [2, 1])
        self.assertEqual([v['unassigned_pp'] for v in w], [2, 1])
        self.assertEqual([v['sessions'][0]['own']['tokens'] for v in w], [6, 15])

    def test_resume_partial_line_and_account_scoping(self):
        path = self.temporary_home()/'rollout.jsonl'
        def record(sid, rid):
            return json.dumps(dict(timestamp='2026-12-15T06:30:00Z', type='token_usage_record',
                                   payload=dict(thread_id=sid, response_id=rid, turn_id='turn', model='test',
                                                usage=dict(input_tokens=100,cached_input_tokens=50,
                                                           output_tokens=20,reasoning_output_tokens=15))))
        path.write_text(record('parent','1')+'\n'+record('me','2')+'\n'+record('me','3'))
        with closing(sqlite3.connect(':memory:')) as db:
            schema(db)
            def scan():
                index_file(db,'A','me',path,0,threading.Event())
                return db.execute("SELECT count(*) FROM responses").fetchone()[0]
            self.assertEqual(scan(),1)
            with path.open('a') as stream:
                stream.write('\n'+record('me','3')+'\n')
            self.assertEqual(scan(),2)
            self.assertEqual(scan(),2)
            self.assertEqual(db.execute('select sum(fresh+cached+output) from responses').fetchone()[0],240)


class AttributionTest(ResetFixture):
    def test_http_account_change_invalidates_report(self):
        self.ok('/usage')
        obj = self.monitor.attribution
        self.assertEqual(self.request('/attribution')[0], 202)
        obj.data = {'windows': [], 'calibrated': False}
        obj.generation = self.monitor.account_generation
        before = self.source.calls
        self.assertEqual(self.ok('/attribution'),obj.data)
        self.assertEqual(self.source.calls,before)
        self.source.account = 'other'
        self.publish(55,self.first_reset)
        self.assertEqual(self.request('/attribution'),(202,{'status':'indexing'}))

    def test_local_index_only_reads_owned_rollouts(self):
        self.ok('/usage')
        home = self.path.parent
        (home/'sessions').mkdir()
        with closing(sqlite3.connect(home/'state_5.sqlite')) as state, state:
            state.execute('CREATE TABLE threads(id,source,name,rollout_path,tokens_used,creator_account_id,updated_at)')
            state.execute('CREATE TABLE thread_spawn_edges(child_thread_id,parent_thread_id)')
            for k,owner in [('mine','account-a'),('foreign','other')]:
                path = home/'sessions'/(k+'.jsonl')
                state.execute('INSERT INTO threads VALUES (?,?,?,?,?,?,?)',
                              (k,'vscode',k,str(path),15,owner,datetime.now().timestamp()))
                path.write_text(json.dumps(dict(timestamp=datetime.now(timezone.utc).isoformat(),
                    type='token_usage_record',payload=dict(thread_id=k,response_id=k,turn_id='turn',
                    usage=dict(input_tokens=10,output_tokens=5))))+'\n')
        self.publish(86,self.first_reset)
        data = report(self.path,home,'account-a',threading.Event())
        self.assertEqual([x['session'] for x in data['windows'][0]['sessions']],['mine'])
        self.assertIn('tier_logs_unavailable',data['warnings'])
