"""Protocol-model checks; execute natively, without Go/network execution."""
import tempfile
import unittest
from pathlib import Path

try:
    from . import forward_completion_model as model
except ImportError:
    import forward_completion_model as model


class ForwardCompletionModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.reports = {(variant, fault): model.explore(variant, fault)
                       for variant in model.VARIANTS for fault in (None, 0, 1)}

    def test_fixed_all_reachable_states_safe_and_no_protocol_deadlock(self):
        for fault in (None, 0, 1):
            with self.subTest(fault=fault):
                report = self.reports["fixed", fault]
                self.assertGreater(report["states"], 1)
                self.assertGreater(report["edges"], report["states"] - 1)
                self.assertEqual(report["unsafe_states"], 0)
                self.assertEqual(report["deadlocks"], 0)
                self.assertGreater(report["terminal_states"], 0)
                expected = "both_success" if fault is None else "both_error"
                self.assertEqual(report[expected], report["terminal_states"])

    def test_late_error_observed_with_opposite_upload_still_idle(self):
        for fault in (0, 1):
            report = self.reports["fixed", fault]
            witness = report["witnesses"]["late_error_received_while_upload_idle"]
            state = model.replay(witness["steps"], "fixed", fault)
            peer = 1 - fault
            self.assertTrue(state.eof[fault])
            self.assertFalse(state.eof[peer])
            self.assertEqual(state.copies[2 * peer], model.PENDING)
            self.assertEqual(state.seen[peer], model.ERROR)
            self.assertEqual(state.result[peer], model.PENDING)
            final = model.replay(witness["steps"] + [f"p{peer}:return_error", f"p{fault}:return_error"], "fixed", fault)
            self.assertEqual(final.result, (model.ERROR, model.ERROR))

    def test_skip_peer_outcome_has_replayable_safety_counterexamples(self):
        variant = "skip-peer-outcome"
        for fault in (None, 0, 1):
            report = self.reports[variant, fault]
            self.assertGreater(report["unsafe_states"], 0)
            kind = "success_without_peer_terminal_complete" if fault is None else "success_despite_peer_copy_error"
            witness = report["witnesses"][kind]
            self.assertIn(kind, model.violations(model.replay(witness["steps"], variant, fault)))

    def test_serialized_send_before_receive_deadlocks_with_all_copies_ok(self):
        variant = "serialized-send-before-receive"
        report = self.reports[variant, None]
        self.assertGreater(report["deadlocks"], 0)
        witness = report["witnesses"]["nonterminal_deadlock"]
        state = model.replay(witness["steps"], variant)
        self.assertEqual(state.copies, (model.OK,) * 4)
        self.assertEqual(state.result, (model.PENDING, model.PENDING))
        self.assertEqual(state.sent, (False, False))
        self.assertEqual(state.seen, (model.PENDING, model.PENDING))
        self.assertEqual(list(model.successors(state, variant)), [])

    def test_source_pin_check_distinguishes_match_changed_and_missing(self):
        expected = {"fixture.go": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}
        self.assertEqual(model.current_source_check(None)["status"], "not_checked")
        with tempfile.TemporaryDirectory() as root:
            missing = model.current_source_check(root, expected)
            self.assertEqual(missing["status"], "unavailable")
            self.assertEqual(missing["actual_source_sha256"], {})
            path = Path(root) / "fixture.go"
            path.write_bytes(b"abc")
            matched = model.current_source_check(root, expected)
            self.assertEqual(matched["status"], "match")
            self.assertEqual(matched["actual_source_sha256"], expected)
            path.write_bytes(b"abd")
            changed = model.current_source_check(root, expected)
            self.assertEqual(changed["status"], "mismatch")
            self.assertNotEqual(changed["actual_source_sha256"], expected)

    def test_terminal_send_cannot_buffer_without_active_receiver(self):
        actions = ["p0:directional_eof", "p1:directional_eof",
                   "p0:outgoing_ok", "p0:incoming_ok"]
        state = model.replay(actions)
        self.assertFalse(any(":send_" in action for action, _ in model.successors(state)))
        ready = model.replay(actions + ["p1:incoming_ok", "p1:await_terminal"])
        delivered = dict(model.successors(ready))["p0:send_complete_to_p1"]
        self.assertTrue(delivered.sent[0])
        self.assertEqual(delivered.seen[1], model.OK)
        self.assertFalse(delivered.listening[1])
        self.assertEqual(ready.seen[1], model.PENDING)
        with self.assertRaises(ValueError):
            model.replay(["p0:send_complete_to_p1"])


if __name__ == "__main__":
    unittest.main()
