import sys,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'python'))
from launcher_support import *
import dashboard_launcher as dl

class Controls(unittest.TestCase):
    def test_windows_path(self):
        self.assertEqual(wsl_path(r'C:\Users\dell\My Project'),'/mnt/c/Users/dell/My Project')
        with self.assertRaises(ValueError):wsl_path(r'\\server\share\project')
    def test_pause_resume(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d);write_json(f/'pause.json',{})
            def resume(_):
                self.assertEqual(read_json(f/'paused.json')['acknowledged'],23)
                (f/'pause.json').unlink()
            self.assertTrue(publication_gate(f,23,sleep=resume));self.assertFalse((f/'paused.json').exists())
            r=json.loads((f/'pause_receipts.jsonl').read_text());self.assertEqual((r['acknowledged'],r['end_acknowledged'],r['reason']),(23,23,'RESUME'))
    def test_stop_while_paused(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d);write_json(f/'pause.json',{})
            def stop(_):write_json(f/'stop.json',{})
            self.assertFalse(publication_gate(f,40,sleep=stop));self.assertFalse((f/'paused.json').exists())
            r=json.loads((f/'pause_receipts.jsonl').read_text());self.assertEqual((r['acknowledged'],r['end_acknowledged'],r['reason']),(40,40,'STOP'))
    def test_failure_and_stop(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d);self.assertTrue(publication_gate(f,1));write_json(f/'failed.json',{})
            with self.assertRaises(RuntimeError):publication_gate(f,1)
    def test_restart_scope(self):
        s=dict(state='IDLE',launcher_id='a',run_id='b');r=dict(action='restart',launcher_id='a',run_id='b')
        self.assertTrue(restart_matches(r,s));self.assertFalse(request_matches(r,s,'exit'));self.assertTrue(request_matches(dict(r,action='exit'),s,'exit'))
        for altered in (dict(s,state='RUNNING'),dict(s,run_id='new'),dict(s,launcher_id='new')):self.assertFalse(restart_matches(r,altered))
    def test_heartbeat(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d);write_json(f/'status.json',dict(state='IDLE',heartbeat=100))
            self.assertIsNotNone(launcher_status(f,lambda:105));self.assertIsNone(launcher_status(f,lambda:116))
            write_json(f/'status.json',dict(state='ERROR',heartbeat=100));self.assertIsNone(launcher_status(f,lambda:101))
    def test_preparation_and_preserve_previous(self):
        # Mock only process boundary. Exercise real supervisor preparation, restart and evidence paths.
        with tempfile.TemporaryDirectory() as d:
            f=Path(d);base=f/'runs';control=f/'launcher';base.mkdir();control.mkdir()
            prior=base/('a'*32);prior.mkdir();write_json(prior/'complete.json',{'overall_status':'PASS'});write_json(base/'current.json',{'run_id':prior.name});before=(prior/'complete.json').read_bytes()
            with patch.object(dl,'BASE',base),patch.object(dl,'CONTROL',control),patch.object(dl,'ROOT',Path(r'C:\Project')),patch.object(dl,'wsl_path',return_value='/mnt/c/Project'):
                s=dl.Supervisor();s.prior_check()
                def command(name,args,timeout):
                    new=base/('b'*32);new.mkdir();write_json(base/'current.json',{'run_id':new.name})
                def spawn(name,args):write_json(s.folder/('ready.json' if name=='spark' else 'armed.json'),{})
                with patch.object(s,'command',side_effect=command),patch.object(s,'spawn',side_effect=spawn),patch.object(s,'wait',side_effect=lambda cond,*a: self.assertTrue(cond())):
                    s.prepare(auto_start=True)
                self.assertEqual(s.run_id,'b'*32);self.assertTrue((s.folder/'start.json').exists());self.assertEqual((prior/'complete.json').read_bytes(),before)
                with self.assertRaises(RuntimeError):s.prior_check()
    def test_wsl_arguments(self):
        s=object.__new__(dl.Supervisor);s.project='/mnt/c/My Project'
        cmd=s.wsl('spark','a'*32)
        self.assertEqual(cmd[-3:],['/mnt/c/My Project','spark','a'*32]);self.assertIn('/mnt/c/My Project/scripts/launcher_wsl.sh',cmd)
if __name__=='__main__':unittest.main(verbosity=2)
