#!/usr/bin/env python3
"""Regression tests for replay and codec change classification."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest import mock


def _load_validator() -> ModuleType:
    path = Path(__file__).with_name("validate-regression-corpus.py")
    spec = importlib.util.spec_from_file_location("validate_regression_corpus", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"could not load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


VALIDATOR = _load_validator()
REPOSITORY_POLICY = json.loads(
    (Path(__file__).resolve().parents[2] / "regression-corpus-policy.json").read_text(
        encoding="utf-8"
    )
)
CODEC_GUARD = REPOSITORY_POLICY["categories"]["codec"]["guards"][0]
REPLAY_GUARD = REPOSITORY_POLICY["categories"]["replay"]["guards"][0]
POLICY = {
    "$schema": "https://example.invalid/regression-corpus-policy.json",
    "schema": "durable-workflow.regression-corpus-policy/v1",
    "repository": "sdk-rust",
    "binding": "rust",
    "categories": {
        "codec": {
            "fixtures": [
                {
                    "glob": "schema/avro-value-v1-golden.json",
                    "format": "avro-value-golden-v1",
                },
                {
                    "glob": "tests/fixtures/codec-regressions/*.json",
                    "format": "codec-regression-v1",
                },
            ],
            "guards": [CODEC_GUARD],
        }
    },
}
CODEC_FIXTURE = {
    "$schema": "https://example.invalid/regression-corpus-evidence.json",
    "fixture_schema": "durable-workflow.codec-regression/v1",
    "id": "avro-value-v1-long-zero",
    "protocol": {
        "codec": "avro",
        "schema": "durable_workflow.protocol.Value",
        "version": "1",
        "fingerprint": "e2a33dff55802237",
    },
    "bindings": ["php", "python", "rust"],
    "value": {"type": "long", "value": "0"},
    "framing": {
        "encoding": "avro-single-object",
        "wire_base64": "wwHioz3/VYAiNwQA",
    },
    "failure_policy": {"operation": "round_trip", "error": None},
}
GOLDEN_FIXTURE = {
    "schema": "durable_workflow.protocol.Value",
    "fingerprint": "e2a33dff55802237",
    "cases": [
        {
            "name": "null",
            "kind": "null",
            "wire_base64": "wwHioz3/VYAiNwA=",
        },
        {
            "name": "long_7",
            "kind": "long",
            "value": "7",
            "wire_base64": "wwHioz3/VYAiNwQO",
        },
    ],
    "alternate_map_orders": [
        {
            "name": "alternate",
            "wire_base64": [
                "wwHioz3/VYAiNw4ECm91dGVyDAIOBAhsZWZ0BAIKcmlnaHQIAngAAAh0YWlsCghkb25lAA==",
                "wwHioz3/VYAiNw4ECHRhaWwKCGRvbmUKb3V0ZXIMAg4ECnJpZ2h0CAJ4CGxlZnQEAgAAAA==",
            ],
        }
    ],
    "malformed_frames": [
        {
            "name": "decoded_non_magic_bytes",
            "error": "invalid_payload_framing",
            "wire_base64": "JSUl",
        },
        {
            "name": "empty_blob",
            "error": "invalid_payload_framing",
            "wire_base64": "",
        },
    ],
}
REPLAY_POLICY = {
    "$schema": "https://example.invalid/regression-corpus-policy.json",
    "schema": "durable-workflow.regression-corpus-policy/v1",
    "repository": "sdk-rust",
    "binding": "rust",
    "categories": {
        "replay": {
            "fixtures": [
                {
                    "glob": "tests/fixtures/replay-regressions/*.json",
                    "format": "replay-regression-v1",
                }
            ],
            "guards": [REPLAY_GUARD],
        }
    },
}
REPLAY_FIXTURE = json.loads(
    (
        Path(__file__).resolve().parents[2]
        / "tests/fixtures/replay-regressions/side-effect-version-cold-replay-avro.json"
    ).read_text(encoding="utf-8")
)
CAPTURED_ONCE_AVRO = "wwHioz3/VYAiNwoaY2FwdHVyZWQtb25jZQ=="
CAPTURED_TWICE_AVRO = "wwHioz3/VYAiNwocY2FwdHVyZWQtdHdpY2U="


class ConsumerIsolationTest(unittest.TestCase):
    def test_base_and_candidate_cargo_outputs_are_isolated(self) -> None:
        completed = mock.Mock(returncode=0, stdout="", stderr="")
        with mock.patch.object(
            VALIDATOR.subprocess,
            "run",
            return_value=completed,
        ) as run:
            VALIDATOR._consumer_result(Path("/tmp/corpus/base"), "codec")
            VALIDATOR._consumer_result(Path("/tmp/corpus/candidate"), "codec")

        targets = [call.kwargs["env"]["CARGO_TARGET_DIR"] for call in run.call_args_list]
        self.assertEqual(
            targets,
            ["/tmp/corpus/target-base", "/tmp/corpus/target-candidate"],
        )
        self.assertEqual(len(targets), len(set(targets)))


class GitSnapshotTest(unittest.TestCase):
    def test_ref_files_preserve_binary_content(self) -> None:
        with tempfile.TemporaryDirectory(prefix="regression-corpus-ref-") as directory:
            root = Path(directory)
            binary = b"\x89PNG\r\n\x1a\n\x00\xff"
            (root / "asset.png").write_bytes(binary)
            subprocess.run(["git", "init", "--quiet"], cwd=root, check=True)
            subprocess.run(["git", "add", "asset.png"], cwd=root, check=True)
            subprocess.run(
                [
                    "git",
                    "-c",
                    "user.name=Corpus Snapshot Test",
                    "-c",
                    "user.email=corpus-snapshot@example.invalid",
                    "commit",
                    "--quiet",
                    "-m",
                    "binary fixture",
                ],
                cwd=root,
                check=True,
            )

            self.assertEqual(binary, VALIDATOR._ref_files(root, "HEAD")["asset.png"])


class ReplayValueIdentityConsumerTest(unittest.TestCase):
    @staticmethod
    def _responding_consumer(
        *,
        request_id: str | None = None,
        value: object | None = None,
    ):
        def run(*_arguments, **kwargs):
            request = json.loads(
                Path(
                    kwargs["env"][
                        "DURABLE_WORKFLOW_REPLAY_VALUE_IDENTITY_REQUEST"
                    ]
                ).read_text(encoding="utf-8")
            )
            response = {
                "schema": VALIDATOR.REPLAY_VALUE_IDENTITY_SCHEMA,
                "request_id": request["request_id"] if request_id is None else request_id,
                "value": (
                    {"type": "string", "value": "captured-once"}
                    if value is None
                    else value
                ),
            }
            Path(
                kwargs["env"]["DURABLE_WORKFLOW_REPLAY_VALUE_IDENTITY_RESPONSE"]
            ).write_text(json.dumps(response), encoding="utf-8")
            return mock.Mock(returncode=0, stdout="", stderr="")

        return run

    def test_replay_identity_is_obtained_from_the_rust_consumer(self) -> None:
        with mock.patch.object(
            VALIDATOR.subprocess,
            "run",
            side_effect=self._responding_consumer(),
        ) as run:
            identity = VALIDATOR._official_replay_value_identity(
                {"codec": "avro", "blob": CAPTURED_ONCE_AVRO},
                "avro",
                "fixture.result",
            )

        self.assertEqual(
            identity,
            {"type": "string", "value": "captured-once"},
        )
        command = run.call_args.args[0]
        self.assertEqual(
            command[1:6],
            [
                "test",
                "--quiet",
                "--test",
                "replay_value_identity_consumer",
                "canonical_replay_value_uses_only_the_official_avro_consumer",
            ],
        )

    def test_missing_rust_consumer_fails_closed(self) -> None:
        with mock.patch.object(
            VALIDATOR.subprocess,
            "run",
            side_effect=FileNotFoundError("cargo is unavailable"),
        ):
            with self.assertRaisesRegex(
                VALIDATOR.CorpusError,
                "official Rust replay value consumer is unavailable",
            ):
                VALIDATOR._official_replay_value_identity(
                    {"codec": "avro", "blob": CAPTURED_ONCE_AVRO},
                    "avro",
                    "fixture.result",
                )

    def test_rust_consumer_disagreement_fails_closed(self) -> None:
        with mock.patch.object(
            VALIDATOR.subprocess,
            "run",
            side_effect=self._responding_consumer(request_id="another-request"),
        ):
            with self.assertRaisesRegex(
                VALIDATOR.CorpusError,
                "official Rust replay value consumer disagreed with the request",
            ):
                VALIDATOR._official_replay_value_identity(
                    {"codec": "avro", "blob": CAPTURED_ONCE_AVRO},
                    "avro",
                    "fixture.result",
                )

    def test_non_envelope_side_effect_value_fails_closed(self) -> None:
        with mock.patch.object(
            VALIDATOR.subprocess,
            "run",
            side_effect=self._responding_consumer(),
        ) as run:
            with self.assertRaisesRegex(
                VALIDATOR.CorpusError,
                "published payload envelope",
            ):
                VALIDATOR._consumer_replay_value(
                    {"captured": "once"},
                    "avro",
                    "fixture.result",
                )
        run.assert_not_called()

    def test_json_tagged_replay_value_fails_closed(self) -> None:
        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "declares unsupported payload codec 'json'; expected 'avro'",
        ):
            VALIDATOR._consumer_replay_value(
                {"codec": "json", "blob": '"captured-once"'},
                "avro",
                "fixture.result",
            )


class CodecValueIdentityConsumerTest(unittest.TestCase):
    @staticmethod
    def _responding_consumer(
        *,
        request_id: str | None = None,
        value: object | None = None,
    ):
        def run(*_arguments, **kwargs):
            request = json.loads(
                Path(
                    kwargs["env"]["DURABLE_WORKFLOW_CODEC_VALUE_IDENTITY_REQUEST"]
                ).read_text(encoding="utf-8")
            )
            response = {
                "schema": VALIDATOR.CODEC_VALUE_IDENTITY_SCHEMA,
                "request_id": request["request_id"] if request_id is None else request_id,
                "value": (
                    {"type": "long", "value": 0}
                    if value is None
                    else value
                ),
            }
            Path(
                kwargs["env"]["DURABLE_WORKFLOW_CODEC_VALUE_IDENTITY_RESPONSE"]
            ).write_text(json.dumps(response), encoding="utf-8")
            return mock.Mock(returncode=0, stdout="", stderr="")

        return run

    def test_codec_identity_is_obtained_from_the_rust_consumer(self) -> None:
        with mock.patch.object(
            VALIDATOR.subprocess,
            "run",
            side_effect=self._responding_consumer(),
        ) as run:
            identity = VALIDATOR._official_codec_value_identity(
                {"type": "long", "value": "0", "consumer_ignored": True},
                "fixture.value",
            )

        self.assertEqual(identity, {"type": "long", "value": 0})
        command = run.call_args.args[0]
        self.assertEqual(
            command[1:6],
            [
                "test",
                "--quiet",
                "--test",
                "codec_regression_corpus",
                "checked_in_codec_regression_corpus_uses_apache_avro",
            ],
        )

    def test_missing_rust_codec_consumer_fails_closed(self) -> None:
        with mock.patch.object(
            VALIDATOR.subprocess,
            "run",
            side_effect=FileNotFoundError("cargo is unavailable"),
        ):
            with self.assertRaisesRegex(
                VALIDATOR.CorpusError,
                "official Rust codec value consumer is unavailable",
            ):
                VALIDATOR._official_codec_value_identity(
                    {"type": "long", "value": "0"},
                    "fixture.value",
                )

    def test_rust_codec_consumer_disagreement_fails_closed(self) -> None:
        with mock.patch.object(
            VALIDATOR.subprocess,
            "run",
            side_effect=self._responding_consumer(request_id="another-request"),
        ):
            with self.assertRaisesRegex(
                VALIDATOR.CorpusError,
                "official Rust codec value consumer disagreed with the request",
            ):
                VALIDATOR._official_codec_value_identity(
                    {"type": "long", "value": "0"},
                    "fixture.value",
                )


class GuardClassificationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="regression-corpus-guard-")
        self.root = Path(self.temporary.name)
        (self.root / "src").mkdir()
        (self.root / "src/lib.rs").write_text(
            """\
fn decode_avro_value_blob(bytes: &[u8]) -> bool {
    bytes.len() < 10
}

fn replay_commands(history: &[u8]) -> bool {
    history.len() < 10
}

struct WorkflowContext;

impl WorkflowContext {
    fn continue_as_new_command(&self, cursor: usize) -> bool {
        cursor == 1
    }
}

enum RecordedSnapshotValue<T> {
    Unknown,
    Known(T),
}

enum ParallelAvroResult {
    Completed,
    Failed,
}

fn recorded_selection_member_is_terminal(result: &ParallelAvroResult) -> bool {
    matches!(result, ParallelAvroResult::Completed)
}

impl<T: PartialEq> RecordedSnapshotValue<T> {
    fn matches_current(&self, current: &Self) -> bool {
        match self {
            Self::Unknown => true,
            Self::Known(recorded) => matches!(current, Self::Known(value) if value == recorded),
        }
    }
}

struct ActivityRetrySnapshot {
    max_attempts: u64,
}

impl ActivityRetrySnapshot {
    fn matches_current(&self, current: &Self) -> bool {
        self.max_attempts == current.max_attempts
    }
}

fn recorded_activity_retry_snapshot(max_attempts: u64) -> ActivityRetrySnapshot {
    ActivityRetrySnapshot { max_attempts }
}

struct CacheSnapshot {
    generation: u64,
}

impl CacheSnapshot {
    fn matches_current(&self, current: &Self) -> bool {
        self.generation == current.generation
    }
}

fn health_check(enabled: bool) -> bool {
    enabled
}
""",
            encoding="utf-8",
        )
        self._git("init", "--quiet")
        self._git("add", "src/lib.rs")
        self._git(
            "-c",
            "user.name=Corpus Guard Test",
            "-c",
            "user.email=corpus-guard@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "base",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _git(self, *arguments: str) -> None:
        subprocess.run(
            ["git", *arguments],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )

    def _guard_matches(self, guard: dict[str, object] = CODEC_GUARD) -> bool:
        return VALIDATOR._guard_matches(
            self.root,
            "HEAD",
            {"src/lib.rs"},
            guard,
        )

    def test_neutral_edit_inside_codec_function_is_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace("bytes.len() < 10", "bytes.len() < 9"),
            encoding="utf-8",
        )

        self.assertTrue(self._guard_matches())

    def test_new_history_read_api_exports_are_not_replay_changes(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(source.read_text() + "\npub use pagination::{\n    WorkflowHistoryPage, WorkflowHistoryOptions,\n};\n")
        self.assertFalse(self._guard_matches(REPLAY_GUARD))

    def test_new_history_exports_do_not_hide_a_replay_change(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(source.read_text().replace("history.len() < 10", "history.len() < 9") + "\npub use pagination::WorkflowHistoryPage;\n")
        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_existing_history_binding_cannot_be_exempted_as_a_new_export(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(source.read_text() + "\npub use old_history::WorkflowHistoryPage;\n")
        self._git("add", "src/lib.rs")
        self._git("-c", "user.name=Corpus Guard Test", "-c", "user.email=corpus-guard@example.invalid", "commit", "--quiet", "-m", "existing history binding")
        source.write_text(source.read_text().replace("old_history::", "new_history::"))
        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_fresh_export_exemption_requires_verified_base_source(self) -> None:
        diff = "diff --git a/src/lib.rs b/src/lib.rs\n@@ -1 +1,2 @@\n+pub use pagination::WorkflowHistoryPage;\n"
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, "", VALIDATOR.CorpusError("cannot inspect base source")]):
            with self.assertRaisesRegex(VALIDATOR.CorpusError, "cannot inspect base source"):
                self._guard_matches(REPLAY_GUARD)

    def test_non_ascii_reexport_is_not_in_the_narrow_exemption(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(source.read_text() + "\npub use pagination::WorkflowHistoryPageé;\n")
        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_previous_codec_hunk_label_does_not_classify_client_changes(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -20,3 +20,4 @@ fn decode_avro_value_blob(bytes: &[u8]) -> bool {
 struct Client {
     timeout: u64,
+    retry: bool,
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertFalse(self._guard_matches())

    def test_codec_declaration_after_unrelated_hunk_is_still_classified(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,3 +1,3 @@
 struct Client {
-    timeout: u32,
+    timeout: u64,
 }
@@ -20,3 +20,3 @@
 fn decode_avro_value_blob(bytes: &[u8]) -> bool {
-    bytes.len() < 10
+    bytes.len() < 9
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches())

    def test_non_codec_test_before_avro_helper_is_not_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8")
            + """\

#[cfg(test)]
mod tests {
    fn typed_fidelity_probe() -> AvroValue {
        todo!()
    }
}
""",
            encoding="utf-8",
        )
        self._git("add", "src/lib.rs")
        self._git(
            "-c",
            "user.name=Corpus Guard Test",
            "-c",
            "user.email=corpus-guard@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "add-test-module",
        )
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "mod tests {\n    fn typed_fidelity_probe() -> AvroValue",
                """\
mod tests {
    #[test]
    fn client_builder_accepts_runtime_prefix() {
        assert!(true);
    }

    fn typed_fidelity_probe() -> AvroValue""",
            ),
            encoding="utf-8",
        )

        self.assertFalse(self._guard_matches())

    def test_selection_only_avro_result_change_is_not_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "matches!(result, ParallelAvroResult::Completed)",
                "matches!(result, ParallelAvroResult::Completed | ParallelAvroResult::Failed)",
            ),
            encoding="utf-8",
        )

        self.assertFalse(self._guard_matches())

    def test_neutral_edit_inside_replay_function_is_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace("history.len() < 10", "history.len() < 9"),
            encoding="utf-8",
        )

        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_business_clock_module_requires_replay_evidence(self) -> None:
        source = "src/replay_clock.rs"
        (self.root / source).write_text(
            "fn child_boundary(history: &[usize]) -> Option<usize> { history.last().copied() }\n",
            encoding="utf-8",
        )
        guards = REPOSITORY_POLICY["categories"]["replay"]["guards"]

        def matches(guard: dict[str, object]) -> bool:
            return VALIDATOR._guard_matches(self.root, "HEAD", {source}, guard)

        # Reproduce the original module-coverage gap with the predecessor set.
        self.assertFalse(any(matches(guard) for guard in guards if guard["glob"] != source))
        self.assertTrue(any(matches(guard) for guard in guards))
        self.assertFalse(any(
            VALIDATOR._guard_matches(self.root, "HEAD", {"src/replay_clock/tests/child.rs"}, guard)
            for guard in guards
        ))

    def test_condition_clock_module_requires_replay_evidence(self) -> None:
        source = "src/replay_clock/condition.rs"
        path = self.root / source
        path.parent.mkdir(parents=True)
        path.write_text("fn boundary() -> Option<usize> { Some(0) }\n", encoding="utf-8")
        guards = REPOSITORY_POLICY["categories"]["replay"]["guards"]

        def matches(guard: dict[str, object]) -> bool:
            return VALIDATOR._guard_matches(self.root, "HEAD", {source}, guard)

        self.assertFalse(any(matches(guard) for guard in guards if guard["glob"] != source))
        self.assertTrue(any(matches(guard) for guard in guards))
        self.assertFalse(any(
            VALIDATOR._guard_matches(self.root, "HEAD", {"src/replay_clock/tests/condition.rs"}, guard)
            for guard in guards
        ))

    def test_condition_timeout_clock_module_requires_replay_evidence(self) -> None:
        source = "src/replay_clock/condition_timeout.rs"
        path = self.root / source
        path.parent.mkdir(parents=True)
        path.write_text("fn boundary() -> Option<usize> { Some(0) }\n", encoding="utf-8")
        guards = REPOSITORY_POLICY["categories"]["replay"]["guards"]

        def matches(guard: dict[str, object]) -> bool:
            return VALIDATOR._guard_matches(self.root, "HEAD", {source}, guard)

        self.assertFalse(any(matches(guard) for guard in guards if guard["glob"] != source))
        self.assertTrue(any(matches(guard) for guard in guards))
        self.assertFalse(any(
            VALIDATOR._guard_matches(self.root, "HEAD", {"src/replay_clock/tests/condition_timeout.rs"}, guard)
            for guard in guards
        ))

    def test_parallel_activity_clock_module_requires_replay_evidence(self) -> None:
        source = "src/replay_clock/parallel_activity.rs"
        path = self.root / source
        path.parent.mkdir(parents=True)
        path.write_text("fn boundary() -> Option<usize> { Some(0) }\n", encoding="utf-8")
        guards = REPOSITORY_POLICY["categories"]["replay"]["guards"]

        def matches(guard: dict[str, object]) -> bool:
            return VALIDATOR._guard_matches(self.root, "HEAD", {source}, guard)

        self.assertFalse(any(matches(guard) for guard in guards if guard["glob"] != source))
        self.assertTrue(any(matches(guard) for guard in guards))
        self.assertFalse(any(
            VALIDATOR._guard_matches(self.root, "HEAD", {"src/replay_clock/tests/parallel_activity.rs"}, guard)
            for guard in guards
        ))

    def test_parallel_timer_clock_module_requires_replay_evidence(self) -> None:
        source = "src/replay_clock/parallel_timer.rs"
        path = self.root / source
        path.parent.mkdir(parents=True)
        path.write_text("fn boundary() -> Option<usize> { Some(0) }\n", encoding="utf-8")
        guards = REPOSITORY_POLICY["categories"]["replay"]["guards"]

        def matches(guard: dict[str, object]) -> bool:
            return VALIDATOR._guard_matches(self.root, "HEAD", {source}, guard)

        self.assertFalse(any(matches(guard) for guard in guards if guard["glob"] != source))
        self.assertTrue(any(matches(guard) for guard in guards))
        self.assertFalse(any(
            VALIDATOR._guard_matches(self.root, "HEAD", {"src/replay_clock/tests/parallel_timer.rs"}, guard)
            for guard in guards
        ))

    def test_parallel_child_clock_module_requires_replay_evidence(self) -> None:
        source = "src/replay_clock/parallel_child.rs"
        path = self.root / source
        path.parent.mkdir(parents=True)
        path.write_text("fn boundary() -> Option<usize> { Some(0) }\n", encoding="utf-8")
        guards = REPOSITORY_POLICY["categories"]["replay"]["guards"]

        def matches(guard: dict[str, object]) -> bool:
            return VALIDATOR._guard_matches(self.root, "HEAD", {source}, guard)

        self.assertFalse(any(matches(guard) for guard in guards if guard["glob"] != source))
        self.assertTrue(any(matches(guard) for guard in guards))
        self.assertFalse(any(
            VALIDATOR._guard_matches(self.root, "HEAD", {"src/replay_clock/tests/parallel_child.rs"}, guard)
            for guard in guards
        ))

    def test_parallel_common_clock_module_requires_replay_evidence(self) -> None:
        source = "src/replay_clock/parallel.rs"
        path = self.root / source
        path.parent.mkdir(parents=True)
        path.write_text("fn boundary() -> Option<usize> { Some(0) }\n", encoding="utf-8")
        guards = REPOSITORY_POLICY["categories"]["replay"]["guards"]

        def matches(guard: dict[str, object]) -> bool:
            return VALIDATOR._guard_matches(self.root, "HEAD", {source}, guard)

        self.assertFalse(any(matches(guard) for guard in guards if guard["glob"] != source))
        self.assertTrue(any(matches(guard) for guard in guards))
        self.assertFalse(any(
            VALIDATOR._guard_matches(self.root, "HEAD", {"src/replay_clock/tests/parallel.rs"}, guard)
            for guard in guards
        ))

    def test_history_fixture_in_unchanged_test_module_is_not_production_replay(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,5 +1,6 @@
 #[cfg(test)]
 mod tests {
     fn query_fixture() {
+        let task = json!({"history_events": []});
     }
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertFalse(self._guard_matches(REPLAY_GUARD))

        diff += """\
@@ -10,3 +11,3 @@
 fn consume_history(history: &[Event]) {
-    consume(history, 1);
+    consume(history, 2);
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_comment_only_edit_inside_replay_function_is_not_replay(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,6 +1,6 @@
 /// Replays the history.
-/// Server #1338 (in the next Server release) attests the entry.
+/// Server 3.30.0 (server#1338) and later attest the entry.
 fn consume_history(history: &[Event]) {
-    // Server #1338 (in the next Server release) sends the key.
+    // Server 3.30.0 and later send the key.
     consume(history, 1);
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertFalse(self._guard_matches(REPLAY_GUARD))

    def test_boxing_only_edit_inside_replay_function_is_not_replay(self) -> None:
        # The variant is boxed; rustfmt rewraps one call, whose Box closes on
        # an unchanged line.
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,13 +1,10 @@
 enum Error {
-    HistoryLimitExceeded(HistoryLimit),
+    HistoryLimitExceeded(Box<HistoryLimit>),
 }
 fn consume_history(history: &[Event]) -> Result<(), Error> {
     if let Some(limit) = history_limit(history) {
-        return Err(Error::HistoryLimitExceeded(limit));
+        return Err(Error::HistoryLimitExceeded(Box::new(limit)));
     }
-    Err(Error::Rejected(rejection(
-        history,
-        1,
+    Err(Error::Rejected(Box::new(
+        rejection(history, 1),
     )))
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertFalse(self._guard_matches(REPLAY_GUARD))

    def test_boxing_with_any_other_edit_stays_guarded(self) -> None:
        for changed in (
            "+        return Err(Error::HistoryLimitExceeded(Box::new(other)));",
            "+        return Err(Error::HistoryLimitExceeded(Box::new(limit), 1));",
            "+        return Err(Error::HistoryLimitExceeded(Box::new(limit));",
        ):
            diff = f"""\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,5 +1,5 @@
 fn consume_history(history: &[Event]) -> Result<(), Error> {{
     if let Some(limit) = history_limit(history) {{
-        return Err(Error::HistoryLimitExceeded(limit));
{changed}
     }}
 }}
"""
            with self.subTest(changed=changed), mock.patch.object(
                VALIDATOR, "_run", side_effect=[diff, ""]
            ):
                self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_boxing_does_not_hide_another_hunks_replay_change(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,3 +1,3 @@
 enum Error {
-    HistoryLimitExceeded(HistoryLimit),
+    HistoryLimitExceeded(Box<HistoryLimit>),
 }
@@ -10,3 +10,3 @@
 fn consume_history(history: &[Event]) {
-    consume(history, 1);
+    consume(history, 2);
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_non_exhaustive_attribute_on_replay_types_is_not_replay(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,6 +1,8 @@
 #[derive(Debug)]
+#[non_exhaustive]
 pub struct HistoryEvent {
     pub event_type: String,
 }
+#[non_exhaustive]
 pub enum ReplayKind {
     History,
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertFalse(self._guard_matches(REPLAY_GUARD))

    def test_non_exhaustive_attribute_does_not_hide_a_field_change(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,4 +1,5 @@
+#[non_exhaustive]
 pub struct HistoryEvent {
-    pub event_type: String,
+    pub event_type: Option<String>,
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_other_attributes_stay_guarded(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,4 +1,5 @@
 pub struct HistoryEvent {
+    #[serde(rename = "type")]
     pub event_type: String,
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_unbalanced_or_function_boxes_stay_guarded(self) -> None:
        self.assertIsNone(VALIDATOR._without_boxing("Box::new(limit"))
        self.assertIsNone(VALIDATOR._without_boxing("Box<dyn Fn() -> History>"))
        self.assertIsNone(VALIDATOR._without_boxing("Box::new(Box::new(limit))"))
        self.assertIsNone(VALIDATOR._without_boxing('let kind = "History'))
        self.assertEqual(VALIDATOR._without_boxing("MyBox::new(limit)"), "MyBox :: new ( limit )")
        self.assertEqual(VALIDATOR._without_boxing("other::Box<Limit>"), "other :: Box < Limit >")
        self.assertEqual(VALIDATOR._without_boxing("receipt: Box<Value>,}"), "receipt : Value }")
        self.assertEqual(VALIDATOR._without_boxing("f(Box::new(x),)"), "f ( x )")
        self.assertEqual(VALIDATOR._without_boxing("return (x,)"), "return ( x , )")

    def test_boxing_does_not_hide_a_lexical_change_in_the_same_hunk(self) -> None:
        # Each pair is otherwise equal once whitespace and trailing commas
        # are ignored; the hunk also boxes a value, so only the token-level
        # comparison keeps it guarded.
        for removed, added in (
            (
                ['    let kind = "WorkflowExecution Started";'],
                ['    let kind = "WorkflowExecutionStarted";'],
            ),
            (
                ["    let value = serde_json::to_value((history_len(history)))?;"],
                ["    let value = serde_json::to_value((history_len(history),))?;"],
            ),
            (
                ["    record(history); // then", "    apply(history);"],
                ["    record(history); // then apply(history);"],
            ),
            (
                ["    let ready = ready(history) && apply(history);"],
                ["    let ready = ready(history) & &apply(history);"],
            ),
        ):
            hunk = "\n".join(
                ["-" + line for line in removed]
                + ["+" + line for line in added]
            )
            diff = f"""\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,6 +1,6 @@
 fn consume_history(history: &[Event]) -> Result<(), Error> {{
-    let failure = Error::Protocol(failure);
+    let failure = Error::Protocol(Box::new(failure));
{hunk}
     Err(failure)
 }}
"""
            with self.subTest(added=added), mock.patch.object(
                VALIDATOR, "_run", side_effect=[diff, ""]
            ):
                self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_a_comma_only_change_is_not_boxing(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,3 +1,3 @@
 fn consume_history(history: &[Event]) -> Box<Result<(), Error>> {
-    consume(history, 1)
+    consume(history, 1,)
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_commenting_out_replay_code_stays_guarded(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,3 +1,3 @@
 fn consume_history(history: &[Event]) {
-    consume(history, 1);
+    // consume(history, 1);
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_uncommenting_replay_code_with_a_trailing_comment_stays_guarded(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -10,3 +10,3 @@
 fn consume_history_again(history: &[Event]) {
-    // replay note
+    consume(history, 2); // replay note
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_comment_only_edit_inside_codec_function_is_not_codec(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,4 +1,4 @@
 fn encode_avro_value(value: &AvroValue) -> Vec<u8> {
-    // Avro framing note
+    // Avro framing note, reworded
     encode(value)
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertFalse(self._guard_matches())
        diff = diff.replace("+    // Avro framing note, reworded", "+    encode(value); // Avro framing note")
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches())

    def _pattern_free_guard_matches(self, diff: str, untracked: str = "") -> bool:
        guard = {"glob": "src/replay_clock.rs"}
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, untracked]):
            return VALIDATOR._guard_matches(self.root, "HEAD", {"src/replay_clock.rs"}, guard)

    def test_pattern_free_guard_ignores_comment_only_edits(self) -> None:
        diff = """\
diff --git a/src/replay_clock.rs b/src/replay_clock.rs
@@ -1,3 +1,3 @@
-/// Server #1338 (in the next Server release) sends the key.
+/// Server 3.30.0 and later send the key.
 pub(super) enum Attestation {
"""
        self.assertFalse(self._pattern_free_guard_matches(diff))

    def test_pattern_free_guard_ignores_non_exhaustive_attributes(self) -> None:
        diff = """\
diff --git a/src/replay_clock.rs b/src/replay_clock.rs
@@ -1,3 +1,4 @@
 #[derive(Debug)]
+#[non_exhaustive]
 pub enum Attestation {
"""
        self.assertFalse(self._pattern_free_guard_matches(diff))
        attribute_and_code = diff + "-const ENTRY: u8 = 1;\n+const ENTRY: u8 = 2;\n"
        self.assertTrue(self._pattern_free_guard_matches(attribute_and_code))

    def test_pattern_free_guard_still_guards_code_new_files_and_hunkless_diffs(self) -> None:
        code = """\
diff --git a/src/replay_clock.rs b/src/replay_clock.rs
@@ -1,3 +1,3 @@
-/// Old note.
+/// New note.
-const ENTRY: u8 = 1;
+const ENTRY: u8 = 2;
"""
        self.assertTrue(self._pattern_free_guard_matches(code))
        rename = "diff --git a/src/replay_clock.rs b/src/replay_clock.rs\nsimilarity index 100%\n"
        self.assertTrue(self._pattern_free_guard_matches(rename))
        (self.root / "src/replay_clock.rs").write_text("// only a comment\n", encoding="utf-8")
        self.assertTrue(self._pattern_free_guard_matches("", untracked="src/replay_clock.rs\n"))

    def test_removing_test_configuration_keeps_history_changes_guarded(self) -> None:
        diff = """\
diff --git a/src/lib.rs b/src/lib.rs
@@ -1,5 +1,4 @@
-#[cfg(test)]
 mod tests {
     fn query_fixture() {
-        let task = json!({"history_events": []});
+        let task = json!({"history_events": [event]});
     }
 }
"""
        with mock.patch.object(VALIDATOR, "_run", side_effect=[diff, ""]):
            self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_history_transport_protocol_only_change_is_not_replay(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8")
            + "\nfn fetch_history() {\n    send(\n        RequestProtocol::Worker(WORKER_PROTOCOL_VERSION),\n    );\n}\n",
            encoding="utf-8",
        )
        self._git("add", "src/lib.rs")
        self._git(
            "-c", "user.name=Corpus Guard Test", "-c", "user.email=corpus-guard@example.invalid",
            "commit", "--quiet", "-m", "history transport baseline",
        )
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "RequestProtocol::Worker(WORKER_PROTOCOL_VERSION)", "RequestProtocol::DefaultWorker",
            ),
            encoding="utf-8",
        )
        self.assertFalse(self._guard_matches(REPLAY_GUARD))

        # A real replay change in the same diff must still require evidence.
        source.write_text(
            source.read_text(encoding="utf-8").replace("history.len() < 10", "history.len() < 9"),
            encoding="utf-8",
        )
        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_continue_as_new_consumption_without_keyword_is_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace("cursor == 1", "cursor > 1"),
            encoding="utf-8",
        )

        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_activity_snapshot_comparison_without_keyword_is_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "self.max_attempts == current.max_attempts",
                "self.max_attempts <= current.max_attempts",
            ),
            encoding="utf-8",
        )

        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_recorded_snapshot_comparison_without_keyword_is_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "Self::Unknown => true",
                "Self::Unknown => false",
            ),
            encoding="utf-8",
        )

        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_recorded_snapshot_decoding_without_keyword_is_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "ActivityRetrySnapshot { max_attempts }",
                "ActivityRetrySnapshot { max_attempts: max_attempts.max(1) }",
            ),
            encoding="utf-8",
        )

        self.assertTrue(self._guard_matches(REPLAY_GUARD))

    def test_same_named_unrelated_comparison_is_not_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "self.generation == current.generation",
                "self.generation <= current.generation",
            ),
            encoding="utf-8",
        )

        self.assertFalse(self._guard_matches(REPLAY_GUARD))

    def test_edit_inside_unrelated_function_is_not_related(self) -> None:
        source = self.root / "src/lib.rs"
        source.write_text(
            source.read_text(encoding="utf-8").replace(
                "fn health_check(enabled: bool) -> bool {\n    enabled",
                "fn health_check(enabled: bool) -> bool {\n    !enabled",
            ),
            encoding="utf-8",
        )

        self.assertFalse(self._guard_matches())


class EntryRefusalEvidenceTest(unittest.TestCase):
    def fixture(self) -> dict:
        root = Path(__file__).resolve().parents[2]
        return json.loads((root / "tests/fixtures/replay-regressions/typed-entry-input-refusal.json").read_text())

    def test_command_free_entry_refusal_is_executable_evidence(self) -> None:
        evidence = VALIDATOR._replay_fixture(self.fixture(), "entry.json", "rust")
        self.assertEqual(1, len(evidence))

    def test_cold_entry_refusal_preserves_its_history_identity(self) -> None:
        fixture = self.fixture()
        empty = VALIDATOR._replay_fixture(fixture, "empty.json", "rust")[0]
        fixture["history"] = [{"event_type": "ActivityScheduled", "payload": {"sequence": 1, "activity_type": "echo"}}]
        cold = VALIDATOR._replay_fixture(fixture, "cold.json", "rust")[0]
        self.assertNotEqual(empty.semantic_digest, cold.semantic_digest)

    def test_empty_history_cannot_replace_a_real_entry_refusal(self) -> None:
        for field, value in [("handler_invocations", 1), ("handler_invocations", False),
                             ("side_effect_callback_calls", 1), ("task_failure", {})]:
            with self.subTest(field=field, value=value):
                fixture = self.fixture()
                fixture["expected"][field] = value
                with self.assertRaises(VALIDATOR.CorpusError):
                    VALIDATOR._replay_fixture(fixture, "invalid.json", "rust")

    def test_existing_waiting_acknowledgement_keeps_its_semantics(self) -> None:
        root = Path(__file__).resolve().parents[2]
        fixture = json.loads((root / "tests/fixtures/replay-regressions/legacy-patch-before-pending-activity.json").read_text())
        evidence = VALIDATOR._replay_fixture(fixture, "waiting.json", "rust")
        self.assertEqual(1, len(evidence))
        fixture["history"] = []
        with self.assertRaises(VALIDATOR.CorpusError):
            VALIDATOR._replay_fixture(fixture, "invalid-waiting.json", "rust")

    def test_entry_refusal_cannot_hide_commands_or_change_the_failure(self) -> None:
        for mutation in ("commands", "type", "reason", "owner", "attempt"):
            with self.subTest(mutation=mutation):
                fixture = self.fixture()
                failure = fixture["expected"]["task_failure"]
                if mutation == "commands":
                    fixture["command_sequence"] = [{"type": "complete_workflow", "result": 1}]
                elif mutation in ("type", "reason"):
                    failure["failure"][mutation] = "RuntimeError"
                elif mutation == "owner":
                    failure["lease_owner"] = ""
                else:
                    failure["workflow_task_attempt"] = 0
                with self.assertRaises(VALIDATOR.CorpusError):
                    VALIDATOR._replay_fixture(fixture, "invalid.json", "rust")


class ResultBindingRefusalEvidenceTest(unittest.TestCase):
    def fixture(self) -> dict:
        root = Path(__file__).resolve().parents[2]
        return json.loads(
            (root / "tests/fixtures/replay-regressions/activity-result-type-mismatch-caught.json").read_text()
        )

    def test_command_free_binding_refusal_is_executable_evidence(self) -> None:
        evidence = VALIDATOR._replay_fixture(self.fixture(), "binding.json", "rust")
        self.assertEqual(1, len(evidence))

    def test_binding_refusal_may_pin_its_exact_failure_message(self) -> None:
        fixture = self.fixture()
        unpinned = VALIDATOR._replay_fixture(fixture, "binding.json", "rust")[0]
        fixture["expected"]["task_failure"]["failure"]["message"] = "fixed SDK text"
        pinned = VALIDATOR._replay_fixture(fixture, "pinned.json", "rust")[0]
        self.assertNotEqual(unpinned.semantic_digest, pinned.semantic_digest)
        for message in ("", 5, None):
            with self.subTest(message=message):
                fixture["expected"]["task_failure"]["failure"]["message"] = message
                with self.assertRaises(VALIDATOR.CorpusError):
                    VALIDATOR._replay_fixture(fixture, "invalid.json", "rust")
        fixture["expected"]["task_failure"]["failure"]["message"] = "fixed SDK text"
        fixture["expected"]["task_failure"]["failure"]["stack_trace"] = "details"
        with self.assertRaises(VALIDATOR.CorpusError):
            VALIDATOR._replay_fixture(fixture, "invalid.json", "rust")

    def test_binding_refusal_keeps_the_failure_sequence_in_its_identity(self) -> None:
        original = VALIDATOR._replay_fixture(self.fixture(), "binding.json", "rust")[0]
        fixture = self.fixture()
        fixture["expected"]["task_failure"]["failure"]["sequence"] = 4
        moved = VALIDATOR._replay_fixture(fixture, "moved.json", "rust")[0]
        self.assertNotEqual(original.semantic_digest, moved.semantic_digest)

    def test_binding_refusal_cannot_hide_commands_or_lose_its_evidence(self) -> None:
        for mutation in ("commands", "history", "sequence-string", "sequence-zero", "no-sequence",
                         "extra-field", "owner", "attempt"):
            with self.subTest(mutation=mutation):
                fixture = self.fixture()
                failure = fixture["expected"]["task_failure"]
                if mutation == "commands":
                    fixture["command_sequence"] = [{"type": "complete_workflow", "result": "caught"}]
                elif mutation == "history":
                    fixture["history"] = []
                elif mutation == "sequence-string":
                    failure["failure"]["sequence"] = "5"
                elif mutation == "sequence-zero":
                    failure["failure"]["sequence"] = 0
                elif mutation == "no-sequence":
                    del failure["failure"]["sequence"]
                elif mutation == "extra-field":
                    fixture["expected"]["handler_invocations"] = 0
                elif mutation == "owner":
                    failure["lease_owner"] = ""
                else:
                    failure["workflow_task_attempt"] = 0
                with self.assertRaises(VALIDATOR.CorpusError):
                    VALIDATOR._replay_fixture(fixture, "invalid.json", "rust")


class ReplaySemanticIdentityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="regression-corpus-replay-")
        self.root = Path(self.temporary.name)
        self.fixture = (
            self.root
            / "tests/fixtures/replay-regressions/side-effect-version-cold-replay.json"
        )
        self.fixture.parent.mkdir(parents=True)
        self.fixture.write_text(json.dumps(REPLAY_FIXTURE), encoding="utf-8")
        self.consumer = self.root / "tests/replay_regression_corpus.rs"
        self.consumer.write_text(
            "// trusted base replay consumer\n",
            encoding="utf-8",
        )
        (self.root / "src").mkdir()
        self.source = self.root / "src/lib.rs"
        self.source.write_text(
            "fn replay_commands(history: &[u8]) -> bool { !history.is_empty() }\n",
            encoding="utf-8",
        )
        (self.root / "regression-corpus-policy.json").write_text(
            json.dumps(REPLAY_POLICY),
            encoding="utf-8",
        )
        self._git("init", "--quiet")
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Replay Corpus Test",
            "-c",
            "user.email=replay-corpus@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "base",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _git(self, *arguments: str) -> None:
        subprocess.run(
            ["git", *arguments],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )

    def test_binding_metadata_cannot_satisfy_guarded_replay_growth(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-with-php-metadata"
        duplicate["bindings"].append("php")
        (self.fixture.parent / "binding-metadata-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!history.is_empty()", "history.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_protocol_version_cannot_satisfy_guarded_replay_growth(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-new-protocol"
        duplicate["protocol_version"] = "1.3"
        (self.fixture.parent / "protocol-version-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!history.is_empty()", "history.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_replay_code_that_retires_a_case_still_needs_a_new_one(self) -> None:
        kept = self._replacement(None)
        kept["id"] = "a-case-that-stays"
        del kept["supersedes"]
        self._write_replacement(kept)
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Replay Corpus Test",
            "-c",
            "user.email=replay-corpus@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "two cases",
        )

        self.fixture.unlink()
        self.assertEqual(1, self._validate_head()["counts"]["replay"]["current"])

        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!history.is_empty()", "history.len() > 1"
            ),
            encoding="utf-8",
        )
        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "replay implementation changed but its corpus did not grow",
        ):
            self._validate_head()

        added = json.loads(json.dumps(kept))
        added["id"] = "a-new-case"
        added["history"][1]["payload"]["change_id"] = "another-change"
        new_case = self.fixture.parent / "new-case.json"
        new_case.write_text(json.dumps(added), encoding="utf-8")

        def consumer(checkout: Path, category: str) -> VALIDATOR.ConsumerResult:
            source = (checkout / "src/lib.rs").read_text(encoding="utf-8")
            new = (checkout / new_case.relative_to(self.root)).exists()
            return VALIDATOR.ConsumerResult(
                1 if new and "history.len() > 1" not in source else 0, category
            )

        result = VALIDATOR.validate(
            self.root,
            Path("regression-corpus-policy.json"),
            "HEAD",
            consumer_runner=consumer,
        )
        self.assertEqual({"replay": 1}, result["negative_controls"])

    def _replacement(self, revision: object | None, protocol: str = "1.2") -> dict:
        replacement = json.loads(json.dumps(REPLAY_FIXTURE))
        replacement["id"] = "rust-side-effect-version-cold-replay-revised"
        replacement["protocol_version"] = protocol
        replacement["history"][1]["payload"]["change_id"] = "cold-restart-revised"
        replacement["supersedes"] = [REPLAY_FIXTURE["id"]]
        if revision is not None:
            replacement["fixture_revision"] = revision
        return replacement

    def _write_replacement(self, document: dict) -> None:
        (self.fixture.parent / "side-effect-version-revised.json").write_text(
            json.dumps(document),
            encoding="utf-8",
        )

    def _validate_head(self) -> dict:
        return VALIDATOR.validate(
            self.root,
            Path("regression-corpus-policy.json"),
            "HEAD",
        )

    def test_same_protocol_supersession_requires_a_higher_fixture_revision(self) -> None:
        self._write_replacement(self._replacement(None))
        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "at a lower fixture_revision of the same protocol version",
        ):
            self._validate_head()
        for invalid in (0, True, "2"):
            self._write_replacement(self._replacement(invalid))
            with self.assertRaisesRegex(
                VALIDATOR.CorpusError,
                "fixture_revision must be a positive integer",
            ):
                self._validate_head()

        self._write_replacement(self._replacement(2))
        result = self._validate_head()
        self.assertEqual(2, result["counts"]["replay"]["current"])
        self.assertTrue(self.fixture.exists())

    def test_a_mislabelled_protocol_version_is_corrected_with_a_revision_bump(self) -> None:
        mislabelled = self._replacement(None, protocol="1.3")
        self._write_replacement(mislabelled)
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Replay Corpus Test",
            "-c",
            "user.email=replay-corpus@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "superseded with a raised protocol label",
        )

        corrected = dict(mislabelled, protocol_version="1.2", fixture_revision=2)
        self._write_replacement(corrected)
        result = self._validate_head()
        self.assertEqual(2, result["counts"]["replay"]["current"])

        changed_history = json.loads(json.dumps(corrected))
        changed_history["history"][1]["payload"]["change_id"] = "another-change"
        for invalid in (
            changed_history,
            dict(mislabelled, protocol_version="1.2"),
            dict(mislabelled, fixture_revision=2),
        ):
            self._write_replacement(invalid)
            with self.assertRaises(VALIDATOR.CorpusError):
                self._validate_head()

    def test_workflow_input_default_cannot_satisfy_guarded_replay_growth(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-default-input"
        duplicate["workflow"].pop("input")
        (self.fixture.parent / "default-input-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!history.is_empty()", "history.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_ignored_workflow_key_cannot_satisfy_guarded_replay_growth(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-ignored-workflow-key"
        duplicate["workflow"]["consumer_ignored"] = "new evidence"
        (self.fixture.parent / "ignored-workflow-key-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!history.is_empty()", "history.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_history_event_type_aliases_are_duplicate_evidence(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-type-alias"
        for event in duplicate["history"]:
            event["type"] = event.pop("event_type")
        (self.fixture.parent / "event-type-alias-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_history_sequence_aliases_are_duplicate_evidence(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-sequence-aliases"
        first, second = duplicate["history"]
        first["payload"]["workflow_sequence"] = "01"
        first["payload"].pop("sequence")
        second["workflow_sequence"] = "+2"
        second["payload"].pop("sequence")
        (self.fixture.parent / "sequence-alias-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_changed_replay_result_remains_distinct_evidence(self) -> None:
        changed = json.loads(json.dumps(REPLAY_FIXTURE))
        changed["id"] = "rust-side-effect-version-cold-replay-version-three"
        changed["history"][1]["payload"]["version"] = 3
        changed["history"][1]["payload"]["max_supported"] = 3
        changed["command_sequence"][0]["result"]["version"] = 3
        changed["expected"]["result"]["version"] = 3

        original_evidence = VALIDATOR._replay_fixture(
            REPLAY_FIXTURE,
            "original.json",
            "rust",
        )[0]
        changed_evidence = VALIDATOR._replay_fixture(
            changed,
            "changed.json",
            "rust",
        )[0]

        self.assertNotEqual(
            original_evidence.semantic_digest,
            changed_evidence.semantic_digest,
        )

    def test_explicit_avro_side_effect_rewrap_is_duplicate_evidence(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-avro-rewrap"
        duplicate["history"][0]["payload"]["result"] = {
            "codec": "avro",
            "blob": CAPTURED_ONCE_AVRO,
        }
        (self.fixture.parent / "avro-side-effect-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_non_envelope_side_effect_value_is_rejected(self) -> None:
        malformed = json.loads(json.dumps(REPLAY_FIXTURE))
        malformed["history"][0]["payload"]["result"] = {"captured": "once"}

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "published payload envelope",
        ):
            VALIDATOR._replay_fixture(
                malformed,
                "malformed.json",
                "rust",
            )

    def test_changed_avro_side_effect_value_remains_distinct_evidence(self) -> None:
        changed = json.loads(json.dumps(REPLAY_FIXTURE))
        changed["id"] = "rust-side-effect-version-cold-replay-avro-changed"
        changed["history"][0]["payload"]["result"] = {
            "codec": "avro",
            "blob": CAPTURED_TWICE_AVRO,
        }
        changed["command_sequence"][0]["result"]["captured"] = "captured-twice"
        changed["expected"]["result"]["captured"] = "captured-twice"

        original_evidence = VALIDATOR._replay_fixture(
            REPLAY_FIXTURE,
            "original.json",
            "rust",
        )[0]
        changed_evidence = VALIDATOR._replay_fixture(
            changed,
            "changed.json",
            "rust",
        )[0]

        self.assertNotEqual(
            original_evidence.semantic_digest,
            changed_evidence.semantic_digest,
        )

    def test_ignored_history_metadata_is_duplicate_evidence(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-history-metadata"
        for event in duplicate["history"]:
            event["recorded_at"] = "2030-01-01T00:00:00Z"
            event["payload"]["corpus_note"] = "representation-only"
        (self.fixture.parent / "history-metadata-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_skipped_history_event_is_duplicate_evidence(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-task-metadata"
        duplicate["history"].insert(
            1,
            {
                "event_type": "WorkflowTaskStarted",
                "payload": {
                    "sequence": 99,
                    "worker_id": "representation-only",
                },
                "recorded_at": "2030-01-01T00:00:00Z",
            },
        )
        (self.fixture.parent / "skipped-history-event-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_explicit_fallback_payload_codec_is_duplicate_evidence(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-explicit-codec"
        duplicate["history"][0]["payload"]["payload_codec"] = "avro"
        (self.fixture.parent / "explicit-payload-codec-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_side_effect_avro_blob_is_duplicate_evidence(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-legacy-result"
        result = duplicate["history"][0]["payload"]["result"]
        duplicate["history"][0]["payload"]["result"] = result["blob"]
        (self.fixture.parent / "legacy-side-effect-result-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_redundant_replay_command_assertions_are_duplicate_evidence(self) -> None:
        duplicate = json.loads(json.dumps(REPLAY_FIXTURE))
        duplicate["id"] = "rust-side-effect-version-cold-replay-nested-commands"
        duplicate.pop("command_sequence")
        (self.fixture.parent / "nested-command-rewrap.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
            )

    def test_guarded_growth_accepts_new_replay_scenario(self) -> None:
        fixture = json.loads(json.dumps(REPLAY_FIXTURE))
        fixture["id"] = "rust-continue-as-new-replay"
        fixture["workflow"]["type"] = "corpus.continue-as-new"
        fixture["command_sequence"] = [{"type": "continue_as_new"}]
        fixture["expected"] = {"type": "continue_as_new"}
        new_fixture = self.fixture.parent / "continue-as-new.json"
        new_fixture.write_text(json.dumps(fixture), encoding="utf-8")
        self.source.write_text(
            "fn replay_commands(history: &[u8]) -> bool { history.len() > 1 }\n",
            encoding="utf-8",
        )
        self.consumer.write_text(
            "// candidate consumer registers corpus.continue-as-new\n",
            encoding="utf-8",
        )
        support = self.root / "tests/replay_regression_corpus/continue_as_new.rs"
        support.parent.mkdir()
        support.write_text(
            "// candidate continue-as-new workflow harness\n",
            encoding="utf-8",
        )
        observed_consumers: list[tuple[str, str]] = []

        def run_consumer(
            checkout: Path,
            category: str,
        ) -> VALIDATOR.ConsumerResult:
            self.assertEqual(category, "replay")
            consumer = (checkout / "tests/replay_regression_corpus.rs").read_text(
                encoding="utf-8"
            )
            observed_consumers.append((checkout.name, consumer))
            if not (
                checkout
                / "tests/fixtures/replay-regressions/continue-as-new.json"
            ).is_file():
                return VALIDATOR.ConsumerResult(0, "baseline corpus passes")
            if "registers corpus.continue-as-new" not in consumer:
                return VALIDATOR.ConsumerResult(1, "workflow is not registered")
            if not (
                checkout
                / "tests/replay_regression_corpus/continue_as_new.rs"
            ).is_file():
                return VALIDATOR.ConsumerResult(1, "workflow harness is missing")
            fixed = "history.len() > 1" in (checkout / "src/lib.rs").read_text(
                encoding="utf-8"
            )
            return VALIDATOR.ConsumerResult(
                0 if fixed else 1,
                "simulated continue-as-new replay",
            )

        result = VALIDATOR.validate(
            self.root,
            Path("regression-corpus-policy.json"),
            "HEAD",
            consumer_runner=run_consumer,
        )

        self.assertTrue(result["counts"]["replay"]["related_change"])
        self.assertEqual(result["counts"]["replay"]["current"], 2)
        self.assertEqual(result["counts"]["replay"]["new_fixture_evidence"], 1)
        self.assertEqual(result["negative_controls"]["replay"], 1)
        self.assertEqual(
            observed_consumers,
            [
                ("base", "// trusted base replay consumer\n"),
                (
                    "candidate",
                    "// candidate consumer registers corpus.continue-as-new\n",
                ),
                (
                    "candidate",
                    "// candidate consumer registers corpus.continue-as-new\n",
                ),
                (
                    "base",
                    "// candidate consumer registers corpus.continue-as-new\n",
                ),
                (
                    "candidate",
                    "// candidate consumer registers corpus.continue-as-new\n",
                ),
            ],
        )

    def test_candidate_consumer_cannot_hide_already_passing_replay_fixture(self) -> None:
        fixture = json.loads(json.dumps(REPLAY_FIXTURE))
        fixture["id"] = "already-passing-replay-evidence"
        fixture["expected"]["side_effect_callback_calls"] = 42
        new_fixture = self.fixture.parent / "already-passing.json"
        new_fixture.write_text(
            json.dumps(fixture),
            encoding="utf-8",
        )
        self.source.write_text(
            "fn replay_commands(history: &[u8]) -> bool { "
            "history.iter().next().is_some() }\n",
            encoding="utf-8",
        )
        self.consumer.write_text(
            "// candidate consumer claims base production fails\n",
            encoding="utf-8",
        )
        observed_consumers: list[str] = []

        def already_passes(
            checkout: Path,
            category: str,
        ) -> VALIDATOR.ConsumerResult:
            self.assertEqual(category, "replay")
            consumer = (checkout / "tests/replay_regression_corpus.rs").read_text(
                encoding="utf-8"
            )
            observed_consumers.append(consumer)
            expected_consumer = (
                "// candidate consumer claims base production fails\n"
                if checkout.name == "candidate"
                or (checkout / new_fixture.relative_to(self.root)).is_file()
                else "// trusted base replay consumer\n"
            )
            self.assertEqual(consumer, expected_consumer)
            return VALIDATOR.ConsumerResult(0, "fixture passes")

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "already passes against the base production implementation",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
                consumer_runner=already_passes,
            )
        self.assertEqual(
            observed_consumers,
            [
                "// trusted base replay consumer\n",
                "// candidate consumer claims base production fails\n",
                "// candidate consumer claims base production fails\n",
                "// candidate consumer claims base production fails\n",
            ],
        )

    def test_candidate_consumer_failure_cannot_bypass_candidate_pass(self) -> None:
        fixture = json.loads(json.dumps(REPLAY_FIXTURE))
        fixture["id"] = "consumer-forced-replay-failure"
        fixture["expected"]["side_effect_callback_calls"] = 43
        new_fixture = self.fixture.parent / "consumer-forced-failure.json"
        new_fixture.write_text(json.dumps(fixture), encoding="utf-8")
        self.source.write_text(
            "fn replay_commands(history: &[u8]) -> bool { history.len() > 1 }\n",
            encoding="utf-8",
        )
        self.consumer.write_text(
            "// candidate consumer forces every new scenario to fail\n",
            encoding="utf-8",
        )
        observed_consumers: list[str] = []

        def forced_failure(
            checkout: Path,
            category: str,
        ) -> VALIDATOR.ConsumerResult:
            self.assertEqual(category, "replay")
            consumer = (checkout / "tests/replay_regression_corpus.rs").read_text(
                encoding="utf-8"
            )
            observed_consumers.append(consumer)
            if not (checkout / new_fixture.relative_to(self.root)).is_file():
                return VALIDATOR.ConsumerResult(0, "baseline corpus passes")
            if "forces every new scenario to fail" in consumer:
                return VALIDATOR.ConsumerResult(1, "consumer-forced failure")
            return VALIDATOR.ConsumerResult(0, "fixture passes")

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "did not pass against candidate production",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
                consumer_runner=forced_failure,
            )
        self.assertEqual(
            observed_consumers,
            [
                "// trusted base replay consumer\n",
                "// candidate consumer forces every new scenario to fail\n",
                "// candidate consumer forces every new scenario to fail\n",
            ],
        )


class PolicyImmutabilityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="regression-corpus-policy-")
        self.root = Path(self.temporary.name)
        self.policy = json.loads(json.dumps(POLICY))
        self.fixture = (
            self.root / "tests/fixtures/codec-regressions/avro-value-v1-long-zero.json"
        )
        self.fixture.parent.mkdir(parents=True)
        self.fixture.write_text(json.dumps(CODEC_FIXTURE), encoding="utf-8")
        self.manifest = self.fixture.parent / "manifest.txt"
        self.manifest.write_text(f"{self.fixture.name}\n", encoding="utf-8")
        self.consumer = self.root / "tests/codec_regression_corpus.rs"
        self.consumer.write_text(
            "// trusted base codec consumer\n",
            encoding="utf-8",
        )
        self.golden_fixture = self.root / "schema/avro-value-v1-golden.json"
        self.golden_fixture.parent.mkdir()
        self.golden_fixture.write_text(json.dumps(GOLDEN_FIXTURE), encoding="utf-8")
        preexisting_fixture = json.loads(json.dumps(CODEC_FIXTURE))
        preexisting_fixture["id"] = "preexisting-unselected-codec-evidence"
        preexisting_fixture["framing"]["wire_base64"] = "AQ=="
        self.preexisting_fixture = (
            self.root / "tests/fixtures/preexisting-codec-regressions/evidence.json"
        )
        self.preexisting_fixture.parent.mkdir(parents=True)
        self.preexisting_fixture.write_text(
            json.dumps(preexisting_fixture),
            encoding="utf-8",
        )
        (self.root / "src").mkdir()
        self.source = self.root / "src/lib.rs"
        self.source.write_text(
            "fn decode_avro_value_blob(bytes: &[u8]) -> bool { !bytes.is_empty() }\n",
            encoding="utf-8",
        )
        self._write_policy()
        self._git("init", "--quiet")
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Corpus Policy Test",
            "-c",
            "user.email=corpus-policy@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "base",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _git(self, *arguments: str) -> None:
        subprocess.run(
            ["git", *arguments],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )

    def _write_policy(self) -> None:
        (self.root / "regression-corpus-policy.json").write_text(
            json.dumps(self.policy),
            encoding="utf-8",
        )

    def _validate(self) -> dict[str, object]:
        return VALIDATOR.validate(
            self.root,
            Path("regression-corpus-policy.json"),
            "HEAD",
            consumer_runner=self._consumer_runner,
        )

    def _set_malformed_wire_base(self, wire: str) -> None:
        fixture = json.loads(json.dumps(GOLDEN_FIXTURE))
        fixture["malformed_frames"][0]["wire_base64"] = wire
        self.golden_fixture.write_text(json.dumps(fixture), encoding="utf-8")
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Corpus Policy Test",
            "-c",
            "user.email=corpus-policy@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "legacy-malformed-wire",
        )

    def _write_malformed_wire(self, wire: str) -> None:
        fixture = json.loads(json.dumps(GOLDEN_FIXTURE))
        fixture["malformed_frames"][0]["wire_base64"] = wire
        self.golden_fixture.write_text(json.dumps(fixture), encoding="utf-8")

    def _set_malformed_name_base(self, name: str) -> None:
        fixture = json.loads(json.dumps(GOLDEN_FIXTURE))
        fixture["malformed_frames"][0]["name"] = name
        self.golden_fixture.write_text(json.dumps(fixture), encoding="utf-8")
        self._git("add", ".")
        self._git(
            "-c",
            "user.name=Corpus Policy Test",
            "-c",
            "user.email=corpus-policy@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "legacy-malformed-name",
        )

    def _write_malformed_name(self, name: str) -> None:
        fixture = json.loads(json.dumps(GOLDEN_FIXTURE))
        fixture["malformed_frames"][0]["name"] = name
        self.golden_fixture.write_text(json.dumps(fixture), encoding="utf-8")

    @staticmethod
    def _consumer_runner(
        checkout: Path,
        category: str,
    ) -> VALIDATOR.ConsumerResult:
        if category != "codec":
            return VALIDATOR.ConsumerResult(1, f"unexpected category {category}")
        fixtures = list(
            (checkout / "tests/fixtures/codec-regressions").glob("*.json")
        )
        fixed = "bytes.len() > 1" in (checkout / "src/lib.rs").read_text(
            encoding="utf-8"
        )
        return VALIDATOR.ConsumerResult(
            1 if len(fixtures) > 1 and not fixed else 0,
            "simulated official Apache Avro consumer",
        )

    def test_non_codec_change_in_monolithic_source_does_not_require_growth(self) -> None:
        self.source.write_text(
            self.source.read_text(encoding="utf-8")
            + """\

fn value_as_u64(value: u64) -> u64 {
    value
}

#[cfg(test)]
mod tests {
    fn typed_fidelity_probe() -> AvroValue {
        todo!()
    }
}
""",
            encoding="utf-8",
        )
        self._git("add", "src/lib.rs")
        self._git(
            "-c",
            "user.name=Corpus Policy Test",
            "-c",
            "user.email=corpus-policy@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "monolithic-source-base",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "mod tests {\n    fn typed_fidelity_probe() -> AvroValue",
                """\
mod tests {
    #[test]
    fn client_builder_accepts_runtime_prefix() {
        assert!(true);
    }

    fn typed_fidelity_probe() -> AvroValue""",
            ),
            encoding="utf-8",
        )

        result = self._validate()

        self.assertFalse(result["counts"]["codec"]["related_change"])
        self.assertEqual(
            result["counts"]["codec"]["base"],
            result["counts"]["codec"]["current"],
        )

    def test_codec_implementation_hunk_still_requires_growth(self) -> None:
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 0"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "codec implementation changed but its corpus did not grow",
        ):
            self._validate()

    def test_policy_cannot_hide_deleted_fixture(self) -> None:
        self.policy["categories"]["codec"]["fixtures"].pop()
        self._write_policy()
        self.fixture.unlink()
        self.manifest.write_text("", encoding="utf-8")

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError, "cannot remove or weaken base selectors"
        ):
            self._validate()

    def test_policy_cannot_weaken_guard_patterns(self) -> None:
        self.policy["categories"]["codec"]["guards"][0]["content_patterns"].remove(
            "framing"
        )
        self._write_policy()

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError, "cannot remove or weaken base guard"
        ):
            self._validate()

    def test_policy_cannot_weaken_codec_implementation_boundary(self) -> None:
        self.policy["categories"]["codec"]["guards"][0][
            "implementation_patterns"
        ].pop()
        self._write_policy()

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError, "cannot remove or weaken base guard"
        ):
            self._validate()

    def test_policy_cannot_remove_codec_implementation_boundary(self) -> None:
        self.policy["categories"]["codec"]["guards"][0].pop(
            "implementation_patterns"
        )
        self._write_policy()

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError, "cannot remove or weaken base guard"
        ):
            self._validate()

    def test_policy_can_extend_guard_patterns(self) -> None:
        self.policy["categories"]["codec"]["guards"][0]["content_patterns"].append(
            "wire"
        )
        self._write_policy()

        result = self._validate()

        self.assertEqual(result["status"], "pass")

    def test_unconsumed_codec_fixture_cannot_satisfy_guarded_growth(self) -> None:
        self.policy["categories"]["codec"]["fixtures"].append(
            {
                "glob": "tests/fixtures/additional-codec-regressions/*.json",
                "format": "codec-regression-v1",
            }
        )
        new_fixture = json.loads(json.dumps(CODEC_FIXTURE))
        new_fixture["id"] = "unconsumed-codec-evidence"
        new_fixture["framing"]["wire_base64"] = "Ag=="
        path = self.root / "tests/fixtures/additional-codec-regressions/evidence.json"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(new_fixture), encoding="utf-8")
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 1"
            ),
            encoding="utf-8",
        )
        self._write_policy()

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "not discovered by an official Rust codec corpus consumer",
        ):
            self._validate()

    def test_selector_expansion_cannot_manufacture_guarded_growth(self) -> None:
        self.policy["categories"]["codec"]["fixtures"].append(
            {
                "glob": "tests/fixtures/preexisting-codec-regressions/*.json",
                "format": "codec-regression-v1",
            }
        )
        self._write_policy()
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "not discovered by an official Rust codec corpus consumer",
        ):
            self._validate()

    def test_cross_format_rewrap_cannot_satisfy_guarded_growth(self) -> None:
        duplicate = json.loads(json.dumps(CODEC_FIXTURE))
        duplicate["id"] = "rewrapped-golden-long"
        duplicate["value"] = {"type": "long", "value": "7"}
        duplicate["framing"]["wire_base64"] = "wwHioz3/VYAiNwQO"
        (self.fixture.parent / "rewrapped-golden-long.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_empty_golden_wire_rewrap_cannot_satisfy_guarded_growth(self) -> None:
        duplicate = json.loads(json.dumps(CODEC_FIXTURE))
        duplicate["id"] = "rewrapped-golden-empty-blob"
        duplicate["value"] = {"type": "bytes", "base64": ""}
        duplicate["framing"]["wire_base64"] = ""
        duplicate["failure_policy"] = {
            "operation": "decode_reject",
            "error": "invalid_payload_framing",
        }
        (self.fixture.parent / "rewrapped-golden-empty-blob.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_decode_operations_accept_only_canonical_string_wires(self) -> None:
        for operation in ("round_trip", "decode_reject"):
            with self.subTest(operation=operation, wire="empty"):
                fixture = json.loads(json.dumps(CODEC_FIXTURE))
                fixture["framing"]["wire_base64"] = ""
                fixture["failure_policy"] = {
                    "operation": operation,
                    "error": None if operation == "round_trip" else "stable error",
                }

                evidence = VALIDATOR._codec_fixture(
                    fixture,
                    f"{operation}-empty.json",
                    "rust",
                )[0]

                self.assertIsInstance(evidence.semantic_digest, str)

            invalid_wires = {
                "null": None,
                "non-string": 0,
                "invalid-base64": "%%%",
                "noncanonical-base64": "AR==",
            }
            for label, wire in invalid_wires.items():
                with self.subTest(operation=operation, wire=label):
                    fixture = json.loads(json.dumps(CODEC_FIXTURE))
                    fixture["framing"]["wire_base64"] = wire
                    fixture["failure_policy"] = {
                        "operation": operation,
                        "error": None if operation == "round_trip" else "stable error",
                    }

                    with self.assertRaises(VALIDATOR.CorpusError):
                        VALIDATOR._codec_fixture(
                            fixture,
                            f"{operation}-{label}.json",
                            "rust",
                        )

            with self.subTest(operation=operation, wire="omitted"):
                fixture = json.loads(json.dumps(CODEC_FIXTURE))
                fixture["framing"].pop("wire_base64")
                fixture["failure_policy"] = {
                    "operation": operation,
                    "error": None if operation == "round_trip" else "stable error",
                }

                with self.assertRaisesRegex(
                    VALIDATOR.CorpusError,
                    "must include wire_base64",
                ):
                    VALIDATOR._codec_fixture(
                        fixture,
                        f"{operation}-omitted.json",
                        "rust",
                    )

    def test_empty_wire_remains_distinct_from_non_empty_wire(self) -> None:
        empty = json.loads(json.dumps(CODEC_FIXTURE))
        empty["framing"]["wire_base64"] = ""
        empty["failure_policy"] = {
            "operation": "decode_reject",
            "error": "stable error",
        }
        non_empty = json.loads(json.dumps(empty))
        non_empty["framing"]["wire_base64"] = "AQ=="

        empty_evidence = VALIDATOR._codec_fixture(empty, "empty.json", "rust")[0]
        non_empty_evidence = VALIDATOR._codec_fixture(
            non_empty,
            "non-empty.json",
            "rust",
        )[0]

        self.assertNotEqual(
            empty_evidence.semantic_digest,
            non_empty_evidence.semantic_digest,
        )

    def test_consumer_ignored_metadata_cannot_satisfy_guarded_growth(self) -> None:
        duplicate = json.loads(json.dumps(CODEC_FIXTURE))
        duplicate["id"] = "metadata-only-relabel"
        duplicate["protocol"]["codec"] = "renamed-codec"
        duplicate["protocol"]["schema"] = "renamed-schema"
        duplicate["protocol"]["version"] = "999"
        duplicate["framing"]["encoding"] = "renamed-encoding"
        (self.fixture.parent / "metadata-only-relabel.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_each_alternate_map_wire_cannot_be_rewrapped_as_new_evidence(self) -> None:
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 1"
            ),
            encoding="utf-8",
        )
        duplicate = json.loads(json.dumps(CODEC_FIXTURE))
        duplicate["value"] = {
            "type": "map",
            "entries": [
                {
                    "key": "outer",
                    "value": {
                        "type": "array",
                        "items": [
                            {
                                "type": "map",
                                "entries": [
                                    {
                                        "key": "left",
                                        "value": {"type": "long", "value": "1"},
                                    },
                                    {
                                        "key": "right",
                                        "value": {"type": "bytes", "base64": "eA=="},
                                    },
                                ],
                            }
                        ],
                    },
                },
                {
                    "key": "tail",
                    "value": {"type": "string", "value": "done"},
                },
            ],
        }
        path = self.fixture.parent / "rewrapped-alternate-map-wire.json"
        for index, wire in enumerate(
            GOLDEN_FIXTURE["alternate_map_orders"][0]["wire_base64"]
        ):
            with self.subTest(index=index):
                duplicate["id"] = f"rewrapped-alternate-map-wire-{index}"
                duplicate["framing"]["wire_base64"] = wire
                path.write_text(json.dumps(duplicate), encoding="utf-8")
                try:
                    with self.assertRaisesRegex(
                        VALIDATOR.CorpusError,
                        "duplicate semantic fixtures",
                    ):
                        self._validate()
                finally:
                    path.unlink()

    def test_encode_rejection_values_remain_part_of_semantic_identity(self) -> None:
        first = json.loads(json.dumps(CODEC_FIXTURE))
        first["failure_policy"] = {
            "operation": "encode_reject",
            "error": "first stable error",
        }
        first["framing"]["wire_base64"] = None
        second = json.loads(json.dumps(first))
        second["value"]["value"] = "1"
        changed_type = json.loads(json.dumps(first))
        changed_type["value"] = {"type": "boolean", "value": False}

        first_evidence = VALIDATOR._codec_fixture(first, "first.json", "rust")[0]
        second_evidence = VALIDATOR._codec_fixture(second, "second.json", "rust")[0]
        changed_type_evidence = VALIDATOR._codec_fixture(
            changed_type,
            "changed-type.json",
            "rust",
        )[0]

        self.assertNotEqual(
            first_evidence.semantic_digest,
            second_evidence.semantic_digest,
        )
        self.assertNotEqual(
            first_evidence.semantic_digest,
            changed_type_evidence.semantic_digest,
        )

    def test_malformed_encode_rejection_value_fails_closed(self) -> None:
        fixture = json.loads(json.dumps(CODEC_FIXTURE))
        fixture["failure_policy"] = {
            "operation": "encode_reject",
            "error": "stable encode error",
        }
        fixture["framing"]["wire_base64"] = None
        fixture["value"] = {
            "type": "array",
            "items": [{"type": "long"}],
        }

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "official Rust codec value consumer rejected the value",
        ):
            VALIDATOR._codec_fixture(fixture, "malformed.json", "rust")

    def test_encode_rejection_ignores_unconsumed_wire_metadata(self) -> None:
        first = json.loads(json.dumps(CODEC_FIXTURE))
        first["failure_policy"] = {
            "operation": "encode_reject",
            "error": "stable encode error",
        }
        first["framing"]["wire_base64"] = None
        second = json.loads(json.dumps(first))
        second["framing"]["wire_base64"] = "AQ=="

        first_evidence = VALIDATOR._codec_fixture(first, "first.json", "rust")[0]
        second_evidence = VALIDATOR._codec_fixture(second, "second.json", "rust")[0]

        self.assertEqual(
            first_evidence.semantic_digest,
            second_evidence.semantic_digest,
        )

    def test_ignored_encode_rejection_value_member_is_duplicate_evidence(self) -> None:
        first = json.loads(json.dumps(CODEC_FIXTURE))
        first["id"] = "non-finite-double"
        first["failure_policy"] = {
            "operation": "encode_reject",
            "error": "non_finite_float",
        }
        first["framing"]["wire_base64"] = None
        first["value"] = {"type": "double", "value": "NaN"}
        decorated = json.loads(json.dumps(first))
        decorated["id"] = "decorated-non-finite-double"
        decorated["value"]["consumer_ignored"] = {"note": "metadata only"}
        (self.fixture.parent / "non-finite-double.json").write_text(
            json.dumps(first),
            encoding="utf-8",
        )
        (self.fixture.parent / "decorated-non-finite-double.json").write_text(
            json.dumps(decorated),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "duplicate semantic fixtures",
        ):
            self._validate()

    def test_stable_rejection_policy_remains_part_of_semantic_identity(self) -> None:
        first = json.loads(json.dumps(CODEC_FIXTURE))
        first["failure_policy"] = {
            "operation": "decode_reject",
            "error": "first stable error",
        }
        second = json.loads(json.dumps(first))
        second["failure_policy"]["error"] = "second stable error"

        first_evidence = VALIDATOR._codec_fixture(first, "first.json", "rust")[0]
        second_evidence = VALIDATOR._codec_fixture(second, "second.json", "rust")[0]

        self.assertNotEqual(
            first_evidence.semantic_digest,
            second_evidence.semantic_digest,
        )

    def test_equivalent_base64_bytes_cannot_satisfy_guarded_growth(self) -> None:
        duplicate = json.loads(json.dumps(CODEC_FIXTURE))
        duplicate["id"] = "rewrapped-golden-null"
        duplicate["value"] = {"type": "null"}
        duplicate["framing"]["wire_base64"] = "wwHioz3/VYAiNwB="
        (self.fixture.parent / "rewrapped-golden-null.json").write_text(
            json.dumps(duplicate),
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 1"
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "is not canonical base64",
        ):
            self._validate()

    def test_malformed_golden_wire_must_be_canonical_base64(self) -> None:
        fixture = json.loads(json.dumps(GOLDEN_FIXTURE))
        fixture["malformed_frames"][0]["wire_base64"] = "%%%"

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "base64"):
            VALIDATOR._avro_golden_fixture(fixture, "golden.json")

    def test_malformed_wire_migration_rejects_different_decoded_bytes(self) -> None:
        self._set_malformed_wire_base("AR==")
        self._write_malformed_wire("Ag==")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "immutable fixture file"):
            self._validate()

    def test_malformed_wire_migration_accepts_same_decoded_bytes(self) -> None:
        self._set_malformed_wire_base("AR==")
        self._write_malformed_wire("AQ==")

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["base"], result["counts"]["codec"]["current"])

    def test_malformed_wire_migration_rejects_invalid_base64_repair(self) -> None:
        self._set_malformed_wire_base("%%%")
        self._write_malformed_wire("JSUl")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "immutable fixture file"):
            self._validate()

    def test_malformed_name_migration_accepts_decoded_behavior_reclassification(self) -> None:
        self._set_malformed_name_base("invalid_base64")
        self._write_malformed_name("decoded_non_magic_bytes")

        result = self._validate()

        self.assertEqual(result["counts"]["codec"]["base"], result["counts"]["codec"]["current"])

    def test_malformed_name_migration_rejects_unrelated_reclassification(self) -> None:
        self._set_malformed_name_base("invalid_base64")
        self._write_malformed_name("unrelated_name")

        with self.assertRaisesRegex(VALIDATOR.CorpusError, "immutable fixture file"):
            self._validate()

    def test_guarded_growth_accepts_new_fixture(self) -> None:
        new_fixture = json.loads(json.dumps(CODEC_FIXTURE))
        new_fixture["id"] = "new-codec-evidence"
        new_fixture["framing"]["wire_base64"] = "Ag=="
        (self.fixture.parent / "new-codec-evidence.json").write_text(
            json.dumps(new_fixture),
            encoding="utf-8",
        )
        self.manifest.write_text(
            f"{self.fixture.name}\nnew-codec-evidence.json\n",
            encoding="utf-8",
        )
        self.source.write_text(
            self.source.read_text(encoding="utf-8").replace(
                "!bytes.is_empty()", "bytes.len() > 1"
            ),
            encoding="utf-8",
        )
        self.consumer.write_text(
            "// candidate official codec consumer\n",
            encoding="utf-8",
        )
        observed_consumers: list[str] = []

        def observe_consumer(
            checkout: Path,
            category: str,
        ) -> VALIDATOR.ConsumerResult:
            observed_consumers.append(
                (checkout / "tests/codec_regression_corpus.rs").read_text(
                    encoding="utf-8"
                )
            )
            return self._consumer_runner(checkout, category)

        result = VALIDATOR.validate(
            self.root,
            Path("regression-corpus-policy.json"),
            "HEAD",
            consumer_runner=observe_consumer,
        )

        self.assertTrue(result["counts"]["codec"]["related_change"])
        self.assertEqual(result["counts"]["codec"]["current"], 8)
        self.assertEqual(result["counts"]["codec"]["new_fixture_evidence"], 1)
        self.assertEqual(result["negative_controls"]["codec"], 1)
        self.assertEqual(
            observed_consumers,
            ["// trusted base codec consumer\n"]
            + ["// candidate official codec consumer\n"] * 4,
        )

    def test_already_passing_codec_fixture_rejects_candidate_consumer_trick(self) -> None:
        fixture = json.loads(json.dumps(CODEC_FIXTURE))
        fixture["id"] = "already-passing-codec-evidence"
        fixture["value"] = {"type": "long", "value": "1"}
        fixture["framing"]["wire_base64"] = "Aw=="
        (self.fixture.parent / "already-passing.json").write_text(
            json.dumps(fixture),
            encoding="utf-8",
        )
        self.source.write_text(
            "fn decode_avro_value_blob(bytes: &[u8]) -> bool { "
            "bytes.first().is_some() }\n",
            encoding="utf-8",
        )
        self.consumer.write_text(
            "// candidate-only consumer manufactures a failure\n",
            encoding="utf-8",
        )

        def already_passes(
            checkout: Path,
            category: str,
        ) -> VALIDATOR.ConsumerResult:
            self.assertEqual(category, "codec")
            consumer = (checkout / "tests/codec_regression_corpus.rs").read_text(
                encoding="utf-8"
            )
            expected_consumer = (
                "// candidate-only consumer manufactures a failure\n"
                if checkout.name == "candidate"
                or (checkout / "tests/fixtures/codec-regressions/already-passing.json").is_file()
                else "// trusted base codec consumer\n"
            )
            self.assertEqual(
                consumer,
                expected_consumer,
            )
            return VALIDATOR.ConsumerResult(0, "fixture passes")

        with self.assertRaisesRegex(
            VALIDATOR.CorpusError,
            "already passes against the base production implementation",
        ):
            VALIDATOR.validate(
                self.root,
                Path("regression-corpus-policy.json"),
                "HEAD",
                consumer_runner=already_passes,
            )


if __name__ == "__main__":
    unittest.main()
