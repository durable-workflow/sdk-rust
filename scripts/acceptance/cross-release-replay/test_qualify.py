import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import qualify
import run


class ReleaseReplayTest(unittest.TestCase):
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
            run.assert_replay("fixture", Path("history.json"), expected)
            report["after_checkpoint_activity"]["arguments"] = {"codec": "avro", "blob": "Yg=="}
            with self.assertRaisesRegex(RuntimeError, "changed post-checkpoint decisions"):
                run.assert_replay("fixture", Path("history.json"), expected)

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
    def test_a_changed_argument_counts_but_a_changed_option_does_not(self):
        def record(blob, timeout):
            return {"decisions": [{"commands": [{"sequence": 1, "command_type": "schedule_activity", "authored": {
                "activity_type": "echo", "arguments": {"blob": blob}, "options": {"start_to_close_timeout": timeout}}}]}]}

        self.assertEqual(run.authored(record("a", 1)), run.authored(record("a", 2)))
        self.assertNotEqual(run.authored(record("a", 1)), run.authored(record("b", 1)))


if __name__ == "__main__":
    unittest.main()
