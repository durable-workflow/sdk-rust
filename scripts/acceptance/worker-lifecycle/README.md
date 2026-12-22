# Rust worker shutdown on Native

The drain cells exercise a real SIGTERM while an activity is running and while
an application failure is ready to report. Additional cells cover recovery of a
held poll reply, lease expiry, a worker's fenced release, a late report refusal,
and canonical cancellation. The runner uses the shared receipt
validator at durable-workflow/.github commit
`6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e` and starts a disposable published
Native 3.57.0 container by its image index. It reads the release from
`/api/cluster/info`, and records original attempt identity, callback count,
durable outcomes and elapsed time.

The terminal report uses the shared `wrapped_non_retryable_failure` case.
It compares the portable envelope at selection before SIGTERM, Server
acknowledgement, committed activity history, and the workflow's catch after a
fresh worker loads that history. The receipt includes all four observations and
requires one accepted activity report with no scheduled retry.

The credential-free Worker lifecycle workflow calls `check-drain.sh`. It
builds the exact registry counterfactual, the source candidate and the newest
published crate (6.10.1), checks both registry crates against their lockfiles,
then retains the results with the run. The candidate and the published crate
both run with `--provisional-matrix`: `drain.py` refuses unless the worker
negotiates provisional delivery, and `check-drain.sh` checks each receipt again
with the shared validator's `check_receipts.py --provisional-matrix`.

The published crate moves to each new release after it is published, in the
same pull request as the replay corpus pin in `release.yml`: update
`release_version` and `release_checksum` (the `crate_sha256` of
`release/approved-packages/<version>.json`) in `check-drain.sh` and the
retained receipt name in `.github/workflows/worker-lifecycle.yml`.
`test_release_pin.py`, which CI runs on every pull request, fails a release
prep that would leave it behind the newest earlier release.

Build the fixture consumer with Rust 1.89. The fixture manifest pins 5.5.0
for the published counterfactual. To test the candidate, copy `fixture/`
to a scratch directory and replace the registry dependency with a path to
the SDK checkout. Use separate target directories for the two executables.

```sh
cargo +1.89.0 build --manifest-path fixture/Cargo.toml --jobs 2
python3 drain.py --binary fixture/target/debug/worker-lifecycle-fixture \
  --corpus "$CORPUS_CHECKOUT" --sdk-artifact "$SDK_ARCHIVE" \
  --sdk-version 5.5.0 --case sigterm_drain --receipt worker-lifecycle.json
```

On 5.5.0 the held activity is retried after SIGTERM and the command fails.
5.5.0 predates the worker protocol current Native requires, so `check-drain.sh`
runs it on the Native 3.35.0 index it was recorded on (`--native-image`).
For the source candidate, pass the candidate executable as `--sdk-artifact`
and append `-source` to its version. The default runs the two drain cells.
Use `--full-matrix` to run all seven against a disposable Native configured
with an eight-second activity lease. Before the cells, the runner registers an
activity worker and reads whether it negotiated `activity_delivery_release_v1`.
Such a worker never starts an attempt for a held delivery, so the matrix
replaces `shutdown_deregistration` and `shutdown_expiry` with
`shutdown_provisional_delivery` and `shutdown_provisional_expiry`, as the
shared contract does. The expiry cell kills the worker holding an unadmitted
delivery and lets its reservation return to the queue: the replacement must
run attempt one, with one `ActivityStarted` and no retry. A `--case` that does
not match the negotiation is refused. Deregistration is observed through
`DELETE /api/worker/registrations/{id}` and
`POST /api/worker/registrations/{id}/deregister`. The cooperative cancellation budget
uses the one-second observation interval in `settle_cooperative_activity`
and the five-second status request timeout in `CONTROL_BUDGET`. The fixture
adds a declared 100 ms allowance for observing its callback's immediate drop
marker. [SDK implementation](../../../src/cooperative_cancellation.rs)

For a released crate, pin the new registry version and compare its
archive SHA-256 with Cargo.lock before running the same command.

`--native-image` selects another published Native image index. The
provisional cells use an activity with one allowed application attempt. The
receipt checks that the draining worker releases the held delivery, and that
a replacement completes the same run on attempt one.

The Laravel for Rust console command uses `Worker::run_until` for SIGTERM
and resolves its managed worker from this crate. The fix is picked up when
the application updates its resolved `durable-workflow` crate.
