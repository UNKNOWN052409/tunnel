import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import ablation


class EvaluationIntegrity(unittest.TestCase):
    def test_missing_credentials_cannot_produce_a_score_or_retention_claim(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "audit").mkdir()
            (root / "audit/preregistered.json").write_text("{}")
            (root / "audit/conditions.json").write_text("{}")
            captured = {}
            with patch.object(ablation, "ROOT", root), patch.dict(os.environ, {}, clear=True), patch.object(ablation, "save", side_effect=lambda name, value: captured.update(value)), patch.object(ablation, "emit_bundle"), patch.object(ablation, "completion", side_effect=AssertionError("must not call model")), contextlib.redirect_stdout(io.StringIO()):
                ablation.main()
            self.assertEqual(captured["status"], "blocked")
            self.assertEqual(captured["retention_decision"], "inconclusive")
            self.assertIsNone(captured["never_opened"])
            self.assertEqual(len(captured["runs"]), 9)
            self.assertTrue(all(r["status"] == "not_run" and r["score"] is None for r in captured["runs"]))

    def test_code_contamination_changes_hash_but_text_ablation_does_not(self):
        original = {"go.mod": b"module example\n", "pkg/x.go": b"package x\n", "AGENTS.md": b"full text"}
        pruned = dict(original, **{"AGENTS.md": b"minimal"})
        self.assertEqual(ablation.nontext_hash(original), ablation.nontext_hash(pruned))
        pruned["pkg/x.go"] += b"// accidental extra code\n"
        self.assertNotEqual(ablation.nontext_hash(original), ablation.nontext_hash(pruned))

    def test_probe_requires_a_named_pass_event_not_just_exit_zero(self):
        name = "TestAblationVerifyOwnership"
        for stdout in ["", "PASS", json.dumps({"Action": "skip", "Test": name}), json.dumps({"Action": "output", "Test": name, "Output": "passed"}), "0"]:
            self.assertFalse(ablation.probe_passed({"code": 0, "stdout": stdout}, name))

    def test_probe_accepts_only_a_successful_named_test(self):
        event = json.dumps({"Action": "pass", "Test": "TestAblationVerifyOwnership"})
        self.assertTrue(ablation.probe_passed({"code": 0, "stdout": event}, "TestAblationVerifyOwnership"))
        self.assertFalse(ablation.probe_passed({"code": 1, "stdout": event}, "TestAblationVerifyOwnership"))
        self.assertFalse(ablation.probe_passed({"code": 0, "stdout": event}, "TestAblationListOwnership"))


if __name__ == "__main__":
    unittest.main()
