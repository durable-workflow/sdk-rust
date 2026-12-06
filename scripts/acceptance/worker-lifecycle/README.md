# Rust worker shutdown on Native

The drain cells exercise a real SIGTERM while an activity is running and while
an application failure is ready to report. Additional cells cover recovery of a
held poll reply, lease expiry, a worker's fenced release, a late report refusal,
and canonical cancellation. The runner uses the shared receipt
validator at durable-workflow/.github commit
`89e5f56ab52eacb396cae6e29d3cd4a5acb321d6` and starts a disposable Native 3.35.0
container. It records original attempt identity, callback count, durable
outcomes and elapsed time.

The terminal report uses the shared `wrapped_non_retryable_failure` case.
It compares the portable envelope at selection before SIGTERM, Server
acknowledgement, committed activity history, and the workflow's catch after a
fresh worker loads that history. The receipt includes all four observations and
requires one accepted activity report with no scheduled retry.

The credential-free Worker lifecycle workflow calls `check-drain.sh`
to build the exact registry counterfactual and source candidate, then
retains their results with the run.

Build the fixture consumer with Rust 1.86. The fixture manifest pins 5.5.0
for the published counterfactual. To test the candidate, copy `fixture/`
to a scratch directory and replace the registry dependency with a path to
the SDK checkout. Use separate target directories for the two executables.

```sh
cargo +1.86.0 build --manifest-path fixture/Cargo.toml --jobs 2
python3 drain.py --binary fixture/target/debug/worker-lifecycle-fixture \
  --corpus "$CORPUS_CHECKOUT" --sdk-artifact "$SDK_ARCHIVE" \
  --sdk-version 5.5.0 --case sigterm_drain --receipt worker-lifecycle.json
```

On 5.5.0 the held activity is retried after SIGTERM and the command fails.
For the source candidate, pass the candidate executable as `--sdk-artifact`
and append `-source` to its version. The default runs the two drain cells.
Use `--full-matrix` to run all seven against a disposable Native configured
with an eight-second activity lease. The cooperative cancellation budget
uses the one-second observation interval in `settle_cooperative_activity`
and the five-second status request timeout in `CONTROL_BUDGET`. The fixture
adds a declared 100 ms allowance for observing its callback's immediate drop
marker. [SDK implementation](../../../src/cooperative_cancellation.rs)

For a released crate, pin the new registry version and compare its
archive SHA-256 with Cargo.lock before running the same command.

With a published Native release that supports provisional delivery, run a
separate `--case shutdown_provisional_delivery` using `--native-image` with
that release's immutable image index. The runner reads its reported version.
The activity has one allowed application attempt. The receipt checks that the
draining worker releases the held delivery and that a replacement completes
the same run on attempt one.

The Laravel for Rust console command uses `Worker::run_until` for SIGTERM
and resolves its managed worker from this crate. The fix is picked up when
the application updates its resolved `durable-workflow` crate.
