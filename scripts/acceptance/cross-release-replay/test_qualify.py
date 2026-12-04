from contextlib import nullcontext
from copy import deepcopy
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import qualify
import run


class ReleaseReplayTest(unittest.TestCase):
    def test_fixture_plan_uses_retained_runtime_and_disallows_downgrade(self):
        predecessor = qualify.artifact("5.6.0", "a" * 64)
        retained = {"artifact": predecessor, "runtime": qualify.native_runtime(1)}
        self.assertEqual(qualify.fixture_plan(retained, predecessor, 1), (1,))
        self.assertEqual(qualify.fixture_plan(retained, predecessor, 2), (1, 2))
        retained["fixture_version"] = 2
        with self.assertRaisesRegex(RuntimeError, "Native pin"):
            qualify.fixture_plan(retained, predecessor, 2)
        retained["runtime"] = qualify.native_runtime(2)
        self.assertEqual(qualify.fixture_plan(retained, predecessor, 2), (2,))
        with self.assertRaisesRegex(RuntimeError, "cannot move backward"):
            qualify.fixture_plan(retained, predecessor, 1)

    def test_update_wait_removes_drive_only_for_fixture_two(self):
        ident = {"workflow_id": "workflow", "run_id": "run"}
        wake = {"history_events": [
            {"type": "UpdateCompleted"},
            {"type": "ConditionWaitSatisfied"},
        ]}
        for version in ("1", "2"):
            with (
                self.subTest(version=version),
                patch.object(run, "invoke", return_value=ident) as invoke,
                patch.object(run, "wait_export", side_effect=[{}, wake]),
            ):
                run.prepare("fixture", {run.FIXTURE_VERSION: version}, "update-wait")
                commands = [call.args[2] for call in invoke.call_args_list]
                self.assertEqual(commands, ["start", "update", "signal"] if version == "1" else ["start", "update"])
        wake["history_events"].insert(1, {"type": "SignalReceived"})
        with (
            patch.object(run, "invoke", return_value=ident),
            patch.object(run, "wait_export", side_effect=[{}, wake]),
            self.assertRaisesRegex(RuntimeError, "before any signal"),
        ):
            run.prepare("fixture", {run.FIXTURE_VERSION: "2"}, "update-wait")

    def test_registry_selects_closest_lower_non_yanked_stable(self):
        rows = [
            {"name": qualify.PACKAGE, "vers": version, "yanked": yanked, "cksum": digit * 64}
            for version, yanked, digit in (
                ("5.4.0", False, "a"), ("5.10.0", False, "b"), ("5.10.1", True, "c"),
                ("5.11.0-rc.1", False, "d"), ("5.11.0", False, "e"), ("5.12.0", False, "f"),
            )
        ]
        self.assertEqual(
            qualify.registry_predecessor((5, 11, 0), rows),
            qualify.artifact("5.10.0", "b" * 64),
        )
        with self.assertRaisesRegex(RuntimeError, "no eligible published predecessor"):
            qualify.registry_predecessor((5, 4, 0), rows)

    def test_retained_history_must_match_its_manifest(self):
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            history = directory / "single-activity.json"
            history.write_text("{}")
            self.assertEqual(run.checked_history(directory, history.name, qualify.digest(history)), history)
            with self.assertRaisesRegex(RuntimeError, "checksum differs"):
                run.checked_history(directory, history.name, "0" * 64)

    def test_offline_activity_arguments_are_part_of_the_comparison(self):
        payload = {"codec": "avro", "blob": "YQ=="}
        activity = {"activity_type": "after-checkpoint", "arguments": payload}
        expected = {
            "checkpoint_history_sequence": 2, "terminal": {"result": payload},
            "decisions": [{
                "history_sequence": 3,
                "commands": [
                    {"command_type": "schedule_activity", "authored": activity},
                    {"command_type": "complete_workflow", "authored": {"result": payload}},
                ],
            }],
        }
        report = {
            "completed": True, "after_checkpoint_activity": activity.copy(),
            "commands": [{"type": "complete_workflow", "result": payload}],
        }
        with patch.object(run, "invoke", return_value=report):
            run.assert_replay("fixture", Path("history.json"), expected, {})
            report["after_checkpoint_activity"]["arguments"] = {"codec": "avro", "blob": "Yg=="}
            with self.assertRaisesRegex(RuntimeError, "changed post-checkpoint decisions"):
                run.assert_replay("fixture", Path("history.json"), expected, {})

    def test_reorder_report_maps_the_sdk_sequence_to_the_recorded_event(self):
        history = {"history_events": [
            {"type": "ActivityScheduled", "sequence": 6, "payload": {"sequence": 2}},
        ]}
        failure = {"reason": "recorded_command_mismatch", "sequence": 2, "expected": "activity", "actual": "timer"}
        self.assertEqual(run.reorder_mismatch(history, failure), {
            "type": "workflow_history_shape_mismatch", "history_sequence": 6,
            "recorded": "schedule_activity", "replayed": "start_timer",
        })
        with self.assertRaisesRegex(RuntimeError, "did not refuse the recorded activity"):
            run.reorder_mismatch(history, {**failure, "sequence": 3})

    def test_candidate_cannot_change_an_activity_argument_before_the_checkpoint(self):
        family = "single-activity"
        baseline = {
            "checkpoint_history_sequence": 6,
            "decisions": [
                {"history_sequence": 2, "commands": [{"authored": {"arguments": ["original"]}}]},
                {"history_sequence": 8, "commands": [{"authored": {"arguments": ["after"]}}]},
            ],
            "terminal": {"status": "completed", "result": "unchanged"},
        }
        changed = deepcopy(baseline)
        changed["decisions"][0]["commands"][0]["authored"]["arguments"] = ["changed"]
        history = {"history_events": [
            {"type": kind, "payload": {"task": {"lease_owner": "replacement"}}}
            for kind in ("ActivityScheduled", "WorkflowCompleted")
        ]}
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            contract = root / "manifest.json"
            run.write_json(contract, {"families": [family]})
            retained = root / "retained"
            retained.mkdir()
            run.write_json(retained / "manifest.json", {
                "cases": {family: baseline}, "controls": {run.REORDER: {"expected": {}}},
            })
            argv = [
                "run", "--image", "fixture", "--contract", str(contract), "--out", str(root / "output"),
                "--first", str(root / "predecessor"), "--second", str(root / "candidate"),
                "--retained", str(retained),
            ]
            with (
                patch.object(sys, "argv", argv),
                patch.object(run, "native", return_value=nullcontext({})),
                patch.object(run, "worker", side_effect=[
                    nullcontext(("producer", None)), nullcontext(("replacement", None)),
                    nullcontext(("candidate", None)), nullcontext(("replacement", None)),
                ]),
                patch.object(run, "prepare", return_value=({"run_id": "original"}, {"history_events": []})),
                patch.object(run, "finish", return_value=history),
                patch.object(run, "decision_record", side_effect=[baseline, baseline, changed, changed]),
                patch.object(run, "assert_retained_replay"),
                patch.object(run, "assert_replay"),
                patch.object(run, "run_reorder", return_value={}),
            ):
                with self.assertRaisesRegex(RuntimeError, "second single-activity differs from the retained"):
                    run.main()


if __name__ == "__main__":
    unittest.main()
