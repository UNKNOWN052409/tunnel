"""Falsification and receipt-integrity tests; no shell, Go or live network calls."""

import copy
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import invariants


def coefficient_of_capacity_assignments(window, capacity):
    """Independent counting oracle: coefficient of x**window in slot polynomials.

    Two unrestricted byte stores, four one-byte pipeline stages, two frame queues.
    This counts assignments algebraically without traversing model transitions.
    """
    polynomial = [1]
    bounds = [window, window, 1, 1, 1, 1, capacity, capacity]
    for bound in bounds:
        product = [0] * (window + 1)
        for degree, count in enumerate(polynomial):
            for added in range(bound + 1):
                if degree + added <= window:
                    product[degree + added] += count
        polynomial = product
    return polynomial[window]


def witness_states(result):
    return [entry["state"] for entry in result["counterexample"]["trace"]]


class CreditExplorationTests(unittest.TestCase):
    def test_complete_graph_matches_independent_capacity_count_windows_one_to_eight(self):
        for window in range(1, 9):
            for capacity in (1, 2):
                with self.subTest(window=window, capacity=capacity):
                    result = invariants.explore(invariants.CreditModel(window, capacity))
                    self.assertTrue(result["exhaustive"], result)
                    self.assertIsNone(result["counterexample"])
                    self.assertEqual(result["states_discovered"], coefficient_of_capacity_assignments(window, capacity))
                    self.assertEqual(result["states_expanded"], result["states_discovered"])
                    self.assertEqual(result["shortest_discovery_paths"], result["states_discovered"])
                    self.assertGreater(result["edges_to_seen_states"], 0)
                    self.assertGreaterEqual(result["transitions_examined"], result["states_discovered"])
                    self.assertEqual(result["observed_maxima"]["receiver_buffer"], window)
                    self.assertEqual(result["observed_maxima"]["sender_credit"], window)
                    self.assertGreater(result["transition_counts"]["deliver_CRD"], 0)

    def test_unit_window_is_an_eight_stage_cycle_not_a_depth_limited_sample(self):
        result = invariants.explore(invariants.CreditModel(1, 1))
        self.assertEqual(result["states_discovered"], 8)
        self.assertEqual(result["transitions_examined"], 8)
        self.assertEqual(result["edges_to_seen_states"], 1)
        self.assertEqual(set(result["transition_counts"].values()), {1})

    def test_arrival_credit_mutation_is_falsified_before_any_consumption(self):
        for window in range(1, 9):
            with self.subTest(window=window):
                model = invariants.CreditModel(window, 1, "credit_on_arrival")
                result = invariants.explore(model)
                self.assertEqual(result["status"], "counterexample")
                example = result["counterexample"]
                self.assertIn("credit_conservation", example["violations"])
                self.assertIn("credits_without_consumption", example["violations"])
                self.assertEqual(example["violations"], invariants.replay_witness(model, example["trace"]))
                self.assertFalse(any(step["action"] == "consume" for step in example["trace"]))
                final = witness_states(result)[-1]
                # Independent token-sum oracle, without calling model.check().
                tokens = sum(final[name] for name in ("sender_credit", "reserved", "data_queue", "wire_data",
                    "receiver_buffer", "credit_reserved", "credit_queue", "wire_credit"))
                self.assertGreater(tokens, window)
                self.assertEqual(example["trace"][-1]["action"], "deliver_DATA")

    def test_reservations_are_reachable_when_queues_are_full(self):
        model = invariants.CreditModel(8, 1)
        pending = [model.initial]
        visited = {model.initial}
        writer_blocked = reader_blocked = False
        while pending:
            state = pending.pop()
            writer_blocked |= state.reserved == 1 and state.data_queue == 1
            reader_blocked |= state.credit_reserved == 1 and state.credit_queue == 1
            for step in model.transitions(state):
                if step.state not in visited:
                    visited.add(step.state)
                    pending.append(step.state)
        self.assertTrue(writer_blocked)
        self.assertTrue(reader_blocked)


class GenerationFalsificationTests(unittest.TestCase):
    def test_all_stale_frame_kinds_are_exercised_for_each_window(self):
        for window in range(1, 9):
            with self.subTest(window=window):
                result = invariants.explore(invariants.GenerationModel(window))
                self.assertTrue(result["exhaustive"], result)
                self.assertIsNone(result["counterexample"])
                for kind in invariants.KINDS:
                    self.assertGreater(result["transition_counts"]["inject_stale_" + kind], 0)
                self.assertEqual(result["observed_maxima"]["generation"], 2)
                self.assertEqual(result["observed_maxima"]["delayed_frames"], 4)

    def test_matching_generation_frames_really_apply_instead_of_dropping_everything(self):
        model = invariants.GenerationModel(2)
        state = invariants.GenerationState(phase=2, generation=2, sender_credit=1)
        credit = model.dispatch_frame(state, "CRD", 2)
        self.assertEqual(credit.sender_credit, 2)
        data = model.dispatch_frame(state, "DATA", 2)
        self.assertEqual(data.receiver_buffer, 1)
        self.assertTrue(model.dispatch_frame(state, "FIN", 2).remote_fin)
        self.assertEqual(model.dispatch_frame(state, "RST", 2).phase, 3)
        for kind in invariants.KINDS:
            self.assertEqual(model.dispatch_frame(state, kind, 1), state)
            self.assertEqual(model.dispatch_frame(state, kind, 3), state)

    def test_missing_tag_is_falsified_separately_for_credit_data_fin_and_reset(self):
        for window in range(1, 9):
            for kind in invariants.KINDS:
                with self.subTest(window=window, frame=kind):
                    model = invariants.GenerationModel(window, "untagged_" + kind)
                    result = invariants.explore(model)
                    self.assertEqual(result["status"], "counterexample")
                    example = result["counterexample"]
                    self.assertEqual(example["violations"], invariants.replay_witness(model, example["trace"]))
                    self.assertIn("stale_generation_changed_current_channel", example["violations"])
                    before, after = (dict(state) for state in witness_states(result)[-2:])
                    self.assertEqual(before["generation"], 2)
                    self.assertEqual(before["phase"], 2)
                    self.assertEqual(example["trace"][-1]["action"], "inject_stale_" + kind)
                    # Delayed-frame bookkeeping may change; a new channel must not.
                    before.pop("delayed")
                    after.pop("delayed")
                    self.assertNotEqual(before, after)


class QueueAndWakeFalsificationTests(unittest.TestCase):
    def test_queue_saturation_and_close_have_exhaustive_graphs(self):
        for capacity in (1, 2, 3):
            with self.subTest(capacity=capacity):
                result = invariants.explore(invariants.QueueModel(capacity))
                self.assertTrue(result["exhaustive"], result)
                self.assertIsNone(result["counterexample"])
                self.assertEqual(result["observed_maxima"]["data_queue"], capacity)
                self.assertEqual(result["observed_maxima"]["control_queue"], capacity)
                self.assertEqual(result["observed_maxima"]["mux_shutdown"], 1)
                self.assertEqual(result["observed_maxima"]["blocked_operations"], 2)
                for _, waiter in invariants.WAITERS:
                    self.assertGreater(result["transition_counts"]["block_" + waiter], 0)
                    self.assertGreater(result["transition_counts"]["complete_" + waiter], 0)
                self.assertGreater(result["transition_counts"]["Close"], 0)
                self.assertGreater(result["transition_counts"]["cancel"], 0)

    def test_cancel_without_wake_is_falsified_for_each_actual_wait_class(self):
        for capacity in (1, 2):
            for bit, waiter in invariants.WAITERS:
                with self.subTest(capacity=capacity, waiter=waiter):
                    model = invariants.QueueModel(capacity, "cancel_no_wake_" + waiter)
                    result = invariants.explore(model)
                    self.assertEqual(result["status"], "counterexample")
                    example = result["counterexample"]
                    self.assertIn("closed_waiter_has_no_enabled_completion", example["violations"])
                    self.assertEqual(example["violations"], invariants.replay_witness(model, example["trace"]))
                    final = witness_states(result)[-1]
                    self.assertTrue(final["closed"])
                    self.assertTrue(final["waiting"] & bit)
                    self.assertFalse(final["notified"] & bit)
                    self.assertEqual(example["trace"][-1]["action"], "cancel")

    def test_missing_capacity_guard_produces_a_concrete_overflow(self):
        for capacity in (1, 2, 3):
            model = invariants.QueueModel(capacity, "unbounded_queue")
            result = invariants.explore(model)
            self.assertEqual(result["status"], "counterexample")
            self.assertIn("queue_capacity_exceeded", result["counterexample"]["violations"])
            self.assertGreater(witness_states(result)[-1]["data_queue"], capacity)
            self.assertTrue(invariants.replay_witness(model, result["counterexample"]["trace"]))

    def test_closed_waiters_have_a_bounded_completion_schedule(self):
        # A separate graph walker checks enabled completions rather than notification bits.
        model = invariants.QueueModel(1)
        frontier, visited = [model.initial], {model.initial}
        checked = 0
        while frontier:
            state = frontier.pop()
            choices = list(model.transitions(state))
            if state.closed:
                ready = {step.action for step in choices if step.action.startswith("complete_")}
                expected = {"complete_" + name for bit, name in invariants.WAITERS if state.waiting & bit}
                self.assertEqual(ready, expected)
                current, steps = state, 0
                while current.waiting:
                    completions = [step for step in model.transitions(current) if step.action.startswith("complete_")]
                    self.assertTrue(completions)
                    current = completions[0].state
                    steps += 1
                self.assertLessEqual(steps, 2)
                checked += 1
            for step in choices:
                if step.state not in visited:
                    visited.add(step.state)
                    frontier.append(step.state)
        self.assertGreater(checked, 0)


class GuardProbeTests(unittest.TestCase):
    def test_invalid_current_generation_frames_do_not_leave_active_bad_counters(self):
        for window in range(1, 9):
            normal = invariants.guard_probe(window)
            self.assertIsNone(normal["counterexample"])
            self.assertTrue(normal["exhaustive"])
            expected_amounts = window + 5  # 0..window+1 and three large uint32 boundaries.
            self.assertEqual(normal["counts"]["cases"], 2 * (window + 1) * expected_amounts)
            self.assertEqual(normal["counts"]["cases"], normal["counts"]["active"] + normal["counts"]["rejected"])
            for mutation, kind in (("missing_credit_guard", "CRD"), ("missing_data_guard", "DATA")):
                broken = invariants.guard_probe(window, mutation)
                overflow = broken["counterexamples_by_violation"]["active_credit_bounds"]
                self.assertEqual(overflow["kind"], kind)
                self.assertTrue(overflow["connection_active"])
                self.assertFalse(0 <= overflow["after"] <= window)

    def test_forged_in_range_credit_is_a_counterexample_to_unconditional_conservation(self):
        for window in range(1, 9):
            probe = invariants.guard_probe(window)
            witness = probe["unconditional_conservation_counterexample"]
            self.assertIsNotNone(witness)
            self.assertTrue(witness["guard_accepts"])
            self.assertEqual(sum(witness["before"].values()), window)
            self.assertGreater(sum(witness["after"].values()), window)
            self.assertLessEqual(witness["after"]["sender_credit"], window)


class EvidenceIntegrityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name)
        for name in (invariants.CHANNEL, invariants.GO_PROPERTIES,
                     "tools/reality/invariants.py", "tools/reality/test_invariants.py"):
            target = self.repo / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes((invariants.ROOT / name).read_bytes())

    def test_receipt_json_is_raw_source_bound_and_does_not_claim_go_execution(self):
        source_hash = hashlib.sha256((self.repo / invariants.CHANNEL).read_bytes()).hexdigest()
        output = io.StringIO()
        code = invariants.main(["--repo", str(self.repo), "--max-window", "1", "--queue-capacity", "1",
                                "--expect-channel-sha256", source_hash], output)
        self.assertEqual(code, 0)
        receipt = json.loads(output.getvalue())
        self.assertEqual(receipt["status"], "bounded_MODEL_pass")
        self.assertEqual(receipt["source_binding"]["before"][invariants.CHANNEL]["sha256"], source_hash)
        self.assertTrue(receipt["source_binding"]["unchanged_at_capture_points"])
        self.assertTrue(receipt["source_binding"]["executing_model_matches_snapshot"])
        self.assertFalse(receipt["go_validation"]["executed"])
        self.assertFalse(receipt["history"]["fix_commit_verified"])
        self.assertTrue(all(link["present"] and link["line"] for link in receipt["regression_links"]))
        summary = receipt["results"]["summary"]
        self.assertGreater(summary["states_discovered"], 0)
        self.assertGreater(summary["transitions_examined"], 0)
        self.assertEqual(summary["negative_controls"], summary["negative_controls_falsified"])
        self.assertIn("no Go-program equivalence", receipt["scope"]["claim"])

    def test_hash_pin_mismatch_cannot_emit_success(self):
        receipt, code = invariants.build_receipt(self.repo, (1,), (1,), expected_channel_sha256="0" * 64)
        self.assertEqual(code, 2)
        self.assertFalse(receipt["source_binding"]["expected_matches"])
        self.assertNotEqual(receipt["status"], "bounded_MODEL_pass")

    def test_snapshot_cannot_substitute_a_different_model_file(self):
        source = self.repo / "tools/reality/invariants.py"
        source.write_bytes(source.read_bytes() + b"\n# Different snapshot model.\n")
        receipt, code = invariants.build_receipt(self.repo, (1,), (1,))
        self.assertEqual(code, 2)
        self.assertTrue(receipt["source_binding"]["unchanged_at_capture_points"])
        self.assertFalse(receipt["source_binding"]["executing_model_matches_snapshot"])
        self.assertNotEqual(receipt["status"], "bounded_MODEL_pass")

    def test_source_changed_between_captures_invalidates_receipt(self):
        run = invariants.run_models
        def change_source(*args):
            result = run(*args)
            source = self.repo / invariants.CHANNEL
            source.write_bytes(source.read_bytes() + b"\n")
            return result
        with mock.patch.object(invariants, "run_models", side_effect=change_source):
            receipt, code = invariants.build_receipt(self.repo, (1,), (1,))
        self.assertEqual(code, 2)
        self.assertFalse(receipt["source_binding"]["unchanged_at_capture_points"])

    def test_missing_sources_are_reported_as_incomplete_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            receipt, code = invariants.build_receipt(Path(directory), (1,), (1,))
        self.assertEqual(code, 2)
        self.assertEqual(receipt["status"], "source_evidence_incomplete")
        self.assertFalse(receipt["source_binding"]["unchanged_at_capture_points"])
        self.assertFalse(any(link["present"] for link in receipt["regression_links"]))

    def test_state_budget_exhaustion_cannot_be_called_model_proof(self):
        model = invariants.CreditModel(2, 1)
        result = invariants.explore(model, max_states=1)
        self.assertEqual(result["status"], "incomplete")
        self.assertFalse(result["exhaustive"])
        self.assertIsNone(result["counterexample"])
        receipt, code = invariants.build_receipt(self.repo, (1,), (1,), max_states=1)
        self.assertEqual(code, 1)
        self.assertFalse(receipt["results"]["summary"]["bounded_MODEL_pass"])

    def test_witness_replay_rejects_fabricated_states_and_actions(self):
        model = invariants.CreditModel(1, 1, "credit_on_arrival")
        result = invariants.explore(model)
        example = result["counterexample"]["trace"]
        self.assertTrue(invariants.replay_witness(model, example))
        tampered = copy.deepcopy(example)
        tampered[-1]["state"]["sender_credit"] += 123
        with self.assertRaises(ValueError):
            invariants.replay_witness(model, tampered)
        tampered = copy.deepcopy(example)
        tampered[-1]["action"] = "invented_completion"
        with self.assertRaises(ValueError):
            invariants.replay_witness(model, tampered)

    def test_graph_digest_and_counterexamples_are_deterministic(self):
        model = invariants.GenerationModel(2, "untagged_DATA")
        self.assertEqual(invariants.explore(model), invariants.explore(model))

    def test_bad_cli_bounds_emit_json_and_nonzero_status(self):
        for args in (["--max-window", "9"], ["--min-window", "3", "--max-window", "2"],
                     ["--queue-capacity", "0"], ["--max-states", "0"],
                     ["--expect-channel-sha256", "invalid"], ["--unknown-flag"]):
            with self.subTest(args=args):
                output = io.StringIO()
                code = invariants.main(args, output)
                self.assertEqual(code, 2)
                receipt = json.loads(output.getvalue())
                self.assertEqual(receipt["status"], "configuration_or_io_error")
                self.assertFalse(receipt["go_executed"])

    def test_unexpected_model_error_is_json_failure_instead_of_fake_receipt_success(self):
        output = io.StringIO()
        with mock.patch.object(invariants, "run_models", side_effect=RuntimeError("injected computation failure")):
            code = invariants.main(["--repo", str(self.repo), "--max-window", "1"], output)
        self.assertEqual(code, 1)
        receipt = json.loads(output.getvalue())
        self.assertEqual(receipt["status"], "model_execution_error")
        self.assertEqual(receipt["error_type"], "RuntimeError")
        self.assertFalse(receipt["go_executed"])

    def test_empty_direct_bounds_cannot_vacuously_pass(self):
        for windows, capacities in (((), (1,)), ((1,), ()), ((0,), (1,)), ((1,), (9,))):
            with self.assertRaises(ValueError):
                invariants.run_models(windows, capacities, 100)


if __name__ == "__main__":
    unittest.main()
