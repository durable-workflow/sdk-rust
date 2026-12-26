# Rust payload decode recovery on Native

Runs the five cases of the shared
[payload decode-recovery corpus](https://github.com/durable-workflow/.github/blob/main/conformance/payloads/payload-decode-recovery-v1.json)
(the copy in `tests/fixtures`, SHA-256
`14870e1ce672fe54ff26c3bb57ec6401152bdb019c1385ebc07350cc5d451852`) with an
exact crates.io `durable-workflow` release, or a source tree, and a published
Native image, using SQLite:

```sh
DR_SDK_VERSION=6.17.0 scripts/acceptance/decode-recovery/run.sh \
  ghcr.io/durable-workflow/server:3.80.0 /tmp/decode-recovery
```

`DR_SDK_SOURCE` with the path of a source tree tests that tree instead, as pull
requests do. `sdk.txt` in the results says which one ran.
`DR_CASES` limits the run to named cases. The script needs only Docker: it
builds the consumer in `rust:1.99` (`DR_RUST_IMAGE`) and records the server
digest, the toolchain and the resolved `Cargo.lock` (with the crate checksum)
beside one JSON report per case. Its containers, network and volumes are named
after `DR_PREFIX` and removed on exit.

| Case | Undecodable event | Incompatible binding | Repair |
| --- | --- | --- | --- |
| `activity_result` | `ActivityCompleted` | `i64` for a map result | compatible worker |
| `signal_input` | `SignalReceived` | `(i64,)` for a map argument | compatible worker |
| `update_input` | `UpdateAccepted` of an update already accepted and completed | `({"Value": map},)` for a long | compatible worker |
| `child_result` | `ChildRunCompleted` | `i64` for a map result | compatible worker |
| `external_payload` | `ActivityCompleted` whose external object was altered | none | restore the object |

The incompatible workflow code catches the binding error and returns a
fallback, so each case also proves the task faults instead of completing.
Workers talk to Native through an in-process recording relay, so the report
carries the exact fenced failure requests and their receipts. A case passes
when:

- two workflow-task failures on distinct task fences carry reason
  `payload_type_mismatch`, `failure.sequence` equal to the global history
  position of the undecodable event, and codec error `value_kind_mismatch`
  (the external case keeps Native's `external_payload_integrity_mismatch` as
  `source_codec_error`);
- the run description shows `workflow_task_retry.consecutive_fault_count` 1
  then 2, and the second failure is sent at least 1 s after the first receipt;
- the run stays open, no completion is sent for a faulted task, and the
  committed history is unchanged during the faults and after repair, apart from
  the two events that Native records when a worker first claims the signal's
  task: the signal's own `SignalApplied`, and the `MessageCursorAdvanced` of the
  run's own stream to that signal. A missing, a different or a third event
  fails the case;
- resubmitting the first failure after the second claim returns 409
  `task_not_leased` with `recorded: false` and leaves history unchanged;
- a compatible worker (or the restored object) completes the same run with
  the corpus result, scheduling or applying the settled activity, child or
  update exactly once; and
- the completed export replays offline with the compatible registrations.

The external case enables namespace storage with the local driver and a
16-byte threshold, so it runs last. When the stored object equals the corpus
`after_repair` bytes, the harness writes the corpus `before_repair` bytes (same
length, different SHA-256) and later restores the original.

The live history has no earlier rejected update, so `update_input` faults at
its `UpdateAccepted` (sequence 4) rather than the synthetic history's sequence 7.
