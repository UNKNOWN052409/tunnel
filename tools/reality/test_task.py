"""Snapshot launchers disable VCS stamping without masking command failures."""
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

spec=importlib.util.spec_from_file_location('reality_task',Path(__file__).with_name('task.py'))
task=importlib.util.module_from_spec(spec)
spec.loader.exec_module(task)

class SnapshotLauncherTests(unittest.TestCase):
    def test_preserves_flags_without_mutating_base_environment(self):
        original={'GOFLAGS':'-mod=readonly','SENTINEL':'keep'}
        with patch.object(task,'go_env',return_value=('go',original.copy())):
            go,env=task.snapshot_go_env()
        self.assertEqual(go,'go')
        self.assertEqual(env['GOFLAGS'].split(),['-mod=readonly','-buildvcs=false'])
        self.assertEqual(env['SENTINEL'],'keep')
        self.assertEqual(original['GOFLAGS'],'-mod=readonly')

    def test_partition_propagates_real_test_failure(self):
        calls=[]
        def execute(argv,env,timeout=420):
            calls.append((argv,env.copy()))
            if argv[1]=='list':
                return {'code':0,'stdout':'example/p1\nexample/p0\n','stderr':''}
            return {'code':1,'stdout':'FAIL example/p0\n','stderr':'assertion witness'}
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            with patch.object(task,'ROOT',root),patch.object(task,'go_env',return_value=('go',{})),patch.object(task,'execute',side_effect=execute),patch.object(sys,'argv',['task.py','partition','0','2']),patch.dict(os.environ,{'GOMAXPROCS':'1'}):
                self.assertEqual(task.main(),1)
            report=json.loads((root/'artifacts/reality/task-partition.json').read_text())
        self.assertEqual(len(calls),2)
        self.assertTrue(all('-buildvcs=false' in env['GOFLAGS'].split() for _,env in calls))
        self.assertEqual(calls[1][0][-1],'example/p0')
        self.assertIn('-race',calls[1][0])
        self.assertEqual(report['results'][1]['stderr'],'assertion witness')
        self.assertEqual(report['exit_code'],1)


    def test_current_build_receipt_binds_go_mod_and_actual_pki_bytes(self):
        import hashlib
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            (root/'go.mod').write_bytes(b'module unit-test\n')
            (root/'source.go').write_bytes(b'package unit_test\n')
            def execute(argv,env,timeout=420):
                destination=root/argv[argv.index('-o')+1]
                destination.parent.mkdir(parents=True,exist_ok=True)
                destination.write_bytes(b'actual-unit-test-output:'+argv[-1].encode())
                return dict(command=argv,code=0,stdout='',stderr='')
            with patch.object(task,'ROOT',root),patch.object(task,'go_env',return_value=('go',{})),patch.object(task,'execute',side_effect=execute),patch.object(sys,'argv',['task.py','build-lab']):
                self.assertEqual(task.main(),0)
            report=json.loads((root/'artifacts/reality/task-build-lab.json').read_text())
            self.assertEqual(report['source_receipt']['go.mod'],hashlib.sha256((root/'go.mod').read_bytes()).hexdigest())
            helper=root/report['pki_helper']['path']
            self.assertEqual(report['pki_helper']['sha256'],hashlib.sha256(helper.read_bytes()).hexdigest())
            self.assertEqual(report['pki_helper']['bytes'],helper.stat().st_size)

    def test_failed_helper_build_cannot_claim_stale_pki_output(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            def execute(argv,env,timeout=420):
                destination=root/argv[argv.index('-o')+1]
                destination.parent.mkdir(parents=True,exist_ok=True)
                destination.write_bytes(b'stale-or-successful-unit-test-output')
                return dict(command=argv,code=1 if argv[-1]=='./tools/reality/pki.go' else 0,stdout='',stderr='failure witness')
            with patch.object(task,'ROOT',root),patch.object(task,'go_env',return_value=('go',{})),patch.object(task,'execute',side_effect=execute),patch.object(sys,'argv',['task.py','build-lab']):
                self.assertEqual(task.main(),1)
            report=json.loads((root/'artifacts/reality/task-build-lab.json').read_text())
            self.assertNotIn('pki_helper',report)

if __name__=='__main__':
    unittest.main()
