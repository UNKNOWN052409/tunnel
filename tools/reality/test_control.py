import unittest
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent))
import control

class BuildInputs(unittest.TestCase):
    def test_helper_is_required_when_build_lab_is_dispatched(self):
        self.assertEqual(control.required_inputs([{'argv':['python3','tools/reality/task.py','build-lab']}]),['tools/reality/pki.go'])
    def test_contracts_require_checked_in_policy_inputs(self):
        self.assertEqual(control.required_inputs([{'argv':['python3','tools/reality/task.py','contracts']}]),['AGENTS.md','audit/api-evolution.json','audit/format-debt.json','audit/public-api.json'])
    def test_other_work_does_not_implicitly_require_helper(self):
        self.assertEqual(control.required_inputs([{'argv':['python3','tools/reality/task.py','transport']}]),[])

if __name__=='__main__':unittest.main()
