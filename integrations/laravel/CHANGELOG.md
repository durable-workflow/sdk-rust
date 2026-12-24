# Changelog

## 0.10.0

**This release needs the Durable Workflow Rust SDK 6.17.0 and Durable Workflow Server 3.77.1.** Stop
the workers, update the Server, then start the workers with this release. The
[SDK's changelog](https://github.com/durable-workflow/sdk-rust/blob/main/CHANGELOG.md) says what
changes for your workflows.

**0.9.0 doesn't compile with SDK 6.17.0.** Cargo reports `mismatched types` in its `src/client.rs`.
Update to 0.10.0. To stay on 0.9.0 for now, keep Server 3.76.0 and add this to `Cargo.toml`:

```toml
durable-workflow = "=6.16.0"
```

### Changed

- Requires Laravel for Rust 0.5.0. Update the application's `laravel-rust`
  requirement to `=0.5.0`, keep its framework features, and apply the changes
  in Laravel for Rust's bundled `docs/upgrade.md`. For example, awaiting
  `laravel::queue::dispatch` now returns `Option<JobId>`. (#696)
- `cancel` gives the workflow time to clean up. Before, it ended the run at once.
- A refused `cancel` is now `Error::WorkflowCommandRejected` of the SDK, with `status` and `reason`,
  not `Error::Http`. `Error::sdk()` returns it as before.

### Removed

- `DurableWorkflow::signal_urls_supported()`. Every Server that this release works with delivers
  signal URLs, so remove the call.

## 0.9.0

### Changed

- Requires Laravel for Rust 0.4.0. Update the application's `laravel-rust`
  requirement to `=0.4.0`, keep its framework features, and apply the changes
  in Laravel for Rust's bundled `docs/upgrade.md`. 0.4.0 makes
  `laravel::str::Ulid` lowercase and changes some validation attributes, for
  example. (#569)
- An activity registered with `register_laravel_activity` or
  `register_typed_laravel_activity` now runs the `laravel::context::on_finish`
  and `on_finish_for` callbacks it registers after the handler returns and
  before the attempt reports its result, so their time counts toward the
  attempt. Laravel reports a callback's error or panic without changing the
  activity's result. An attempt that is cancelled before the handler returns
  drops its pending callbacks.

## 0.8.0

### Added

- `DurableWorkflowConfig::avro_json`, read from `DURABLE_WORKFLOW_AVRO_JSON`
  and off by default, opts both clients and the worker in to Avro JSON payloads
  where the Server advertises them, as the PHP package's
  `durable-workflow.avro_json` setting does.

### Changed

- Requires Durable Workflow Rust SDK 6.0.0 or later in the 6.x series, which
  the crate re-exports as `durable_workflow_laravel::durable_workflow`. See the
  SDK's `docs/migrate-5-to-6.md` for the changes to application code.
- `DurableWorkflowConfig` is `#[non_exhaustive]`, so a later release can add a
  setting without breaking applications. Start from
  `DurableWorkflowConfig::default()` or `DurableWorkflowConfig::from_env` and
  assign fields; a struct literal no longer compiles outside the crate.
- `Error::Runtime::sdk_error` is a `Box<durable_workflow::Error>`, which keeps
  `Error` small enough for `clippy::result_large_err`. `Error::sdk()` still
  returns `Option<&durable_workflow::Error>`; a pattern that binds `sdk_error`
  reads through the box as before, and code that moves the error out writes
  `*sdk_error`.

## 0.7.0

### Changed

- Configuration follows the environment variable names that every Durable
  Workflow SDK reads (durable-workflow/.github#621). `DURABLE_WORKFLOW_SERVER_URL`
  is the canonical runtime URL and now wins over its alias
  `DURABLE_WORKFLOW_RUNTIME_URL`; the previous order preferred
  `DURABLE_WORKFLOW_RUNTIME_URL`, which matters only when both are set to
  different values. The shared `token` reads `DURABLE_WORKFLOW_AUTH_TOKEN`, then
  its alias `DURABLE_WORKFLOW_TOKEN`; `DURABLE_WORKFLOW_CLIENT_TOKEN` and
  `DURABLE_WORKFLOW_WORKER_TOKEN` still override it for their roles. Every
  existing name still works, an empty variable still counts as unset, and a
  config callback still overrides the environment. Runtime diagnostics now name
  `DURABLE_WORKFLOW_SERVER_URL` and `DURABLE_WORKFLOW_AUTH_TOKEN`.

## 0.6.0

### Changed

- Requires Laravel for Rust 0.3.0. Update the application's `laravel-rust`
  requirement to `=0.3.0`, keep its framework features, and apply the changes
  in Laravel for Rust's bundled `docs/upgrade.md`. 0.3.0 replaces `sqlx` with
  direct database drivers. (#493)

## 0.5.0

### Changed

- Requires Laravel for Rust 0.2.0. Update the application's `laravel-rust`
  requirement to `=0.2.0` and keep the framework features it already uses.

## 0.4.1

### Changed

- Updated the exact Laravel for Rust dependency to 0.1.5. (#423)
- Requires Durable Workflow Rust SDK 5.6.0 or later in the 5.x series for the
  worker registration receipt.

### Fixed

- The worker prints the same `Registered and polling` line as Laravel for PHP
  and Go after the runtime confirms registration. It includes the host, namespace,
  queue, sorted workflow and activity names, and credential role. (#390)

## 0.4.0

### Added

- Re-exported the core Rust SDK and added a prelude for workflow, activity and
  Laravel handler code. Applications can add just `durable-workflow-laravel`
  for Durable Workflow. The integration forwards `payload-protection`,
  `telemetry` and `metrics-prometheus`. A new major version of the re-exported
  SDK is a breaking change for the integration. (#405)
- `LaravelWorkerExt` registers activities that can resolve Laravel services on
  each attempt. Framework errors become retryable activity failures with a
  fixed message. Explicit `ActivityError` values retain their metadata, and
  abandoned claims keep the SDK's settlement behavior. (#408)
- Laravel applications in their local environment can connect to the loopback
  development Server with its default credential. Connection and authentication
  errors name the affected runtime and the configuration to check. (#406)
- `DurableWorkflow::start_once` returns the active run for a duplicate ID of
  the same workflow type and reports whether it created a run. An ID reserved
  for a different type returns `WorkflowIdReservedForType`. The test fake
  mirrors these rules. (#407)
- The worker startup line shows its namespace, task queue, and sorted workflow
  and activity type names. (#390)

### Changed

- Requires Durable Workflow Rust SDK 5.2.0 or later in the 5.x series. With
  payload protection enabled, Laravel workers no longer send decoder
  diagnostics, which can quote decrypted values, in failure reports to the
  Server. An activity result that cannot bind to the declared Rust type now
  fails the workflow task instead of reaching workflow code that could complete
  the run. See the core 5.2.0 release notes.
- The integration uses `default` as its task queue when no queue is configured.
  Set `DURABLE_WORKFLOW_TASK_QUEUE=rust-workers` to keep the previous default.
  (#396)
- Laravel starts leave run and execution timeouts to Server policy by default.
  To retain the previous cutoffs, pass
  `StartOptions::new().run_timeout_seconds(600).execution_timeout_seconds(3600)`
  to `DurableWorkflow::start_with`. (#404)

## 0.3.2

### Fixed

- Corrected the worker command and added the Serde dependencies required by the
  Laravel for Rust examples. Explained command discovery in the `app` library
  crate. (#388)
- Included the support module needed to build the packaged Laravel example.

## 0.3.1

### Fixed

- Requires Durable Workflow Rust SDK 5.1.0 or later in the 5.x series. JSON
  numbers supplied through Laravel for Rust keep their numeric wire types when
  `serde_json` has `arbitrary_precision` enabled.

## 0.3.0

### Changed

- Uses Durable Workflow Rust SDK 5. Applications that use the core SDK
  directly must use the same major version when sharing worker and error
  types with this integration.

## 0.2.0

### Added

- `DurableWorkflow::signal_url` builds a link, signed with Laravel's URL signing, that sends
  one signal with fixed arguments to one workflow run until it expires.
  `signal_url::routes` serves it: `GET` shows a confirmation page and sends nothing, and
  `POST` sends the signal with a fixed request ID, so repeated posts record one signal. `POST`
  is refused with `501 Not Implemented` unless the Server advertises
  `capabilities.command_request_keys`. `DurableWorkflow::signal_urls_supported` reports it.

## 0.1.1

### Changed

- Built for `laravel-rust` 0.1.4, pinned exactly. The integration's API and
  behavior are unchanged; applications on `laravel-rust` 0.1.4 can now use it.
  The daily Laravel for Rust canary tests each newer release.

## 0.1.0

### Added

- First release of the Laravel for Rust integration for the Durable Workflow
  Rust SDK, built for `laravel-rust` 0.1.2.
- `DurableWorkflowServiceProvider` reads the `DurableWorkflowConfig` section
  from `DURABLE_WORKFLOW_*` variables and registers the SDK client, the
  `DurableWorkflow` entry point and the worker in the container.
- `cargo run -- durable-workflow:work` runs a worker until Ctrl+C or SIGTERM.
- `DurableWorkflow`, injected as `Inject<DurableWorkflow>` or resolved with
  `workflows()`, starts, signals, queries, updates and cancels workflows and
  waits for typed results, including for workflows addressed by ID.
- `DurableWorkflow::fake(&app)` records what the application does, answers
  with canned values and provides `assert_workflow_started`,
  `assert_signal_sent` and the other assertions.
