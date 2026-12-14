# Migrate from Rust SDK 5 to 6

Rust SDK 6.0.0 changes the shape of some public types so that later 6.x
releases can grow them without another major version. It does not change how
workflows replay, which payloads it writes, or what it sends to the Server.
A 6.0.0 worker replays histories that 5.x wrote, and 5.x replays 6.0.0's, so
both can run in the same fleet during a rolling upgrade.

Update `durable-workflow` to major version 6, then make the changes below
that your code needs. The compiler points at each one.

## Rust 1.89 or newer

The minimum supported Rust version is 1.89. The `msrv-1-86` feature is
removed. If your manifest lists `features = ["msrv-1-86"]`, delete it. The
SDK no longer forces exact versions of `uuid`, `icu_*`, `yoke-derive` or
`bon` on your application.

## Boxed `Error` payloads

`durable_workflow::Error` is now 120 bytes instead of 440, so a function that
returns the SDK's `Result` no longer trips Clippy's `result_large_err` lint.
These variants hold a `Box` of the same payload type as before:

- `ActivityFailed`, `ActivityTaskRejected`, `CancellationScopeRequested`,
  `ChildWorkflowFailed` and `CooperativeCancellationRequested`;
- `PayloadTypeMismatch`, `Protocol`, `QueryFailed` and `UpdateStillPending`;
- `WorkflowCancelled`, `WorkflowCommandRejected`, `WorkflowFailed`,
  `WorkflowTerminated` and `WorkflowTimedOut`;
- `WorkflowTaskCompletionTooLarge` and `WorkflowTaskHistoryLimitExceeded`.

`UnrecognizedUpdateOutcome::receipt` is a `Box<serde_json::Value>`.

Code that matches a variant and reads through the binding compiles unchanged:

```rust
match error {
    Error::ActivityFailed(failure) => eprintln!("{}", failure.reason),
    _ => {}
}
```

| Version 5 | Version 6 |
| --- | --- |
| `Error::WorkflowFailed(outcome)` to build the error | `Error::WorkflowFailed(Box::new(outcome))` |
| `let failure: ActivityFailure = failure;` to move the payload out | `let failure: ActivityFailure = *failure;` |
| `Error::ActivityFailed(ActivityFailure { kind, .. })` | `Error::ActivityFailed(failure)`, then `failure.kind` |

If you allowed `clippy::result_large_err` only because of this SDK, you can
turn the lint back on.

## `Error::Transport` carries `TransportError`

`Error::Transport` holds `durable_workflow::TransportError` instead of
`reqwest::Error`, so the HTTP client is no longer part of the SDK's API.
`TransportError` keeps `is_timeout()`, `is_connect()`, `is_request()`,
`is_body()` and `is_decode()`. It adds `status()`, an `Option<u16>`, and
`url()`, an `Option<&str>`. It displays the HTTP client's message, and its
`source()` is that error's own cause, such as the connection failure, so an
error-chain printer shows each message once. Code that downcast
`error.source()` to `reqwest::Error` should call the methods above instead.

`From<reqwest::Error> for durable_workflow::Error` is removed. If your own
code turned a `reqwest::Error` into the SDK's error with `?`, convert it into
your application's error type instead.

## Non-exhaustive types

Types that grow when the Server adds a field or a kind are now
`#[non_exhaustive]`.

- **Enums.** A `match` outside the SDK needs a wildcard arm. This covers the
  kinds, outcomes and modes the Server extends, such as
  `ActivityFailureKind`, `ChildWorkflowFailureKind`, `WorkflowTerminalKind`,
  `ParentClosePolicy`, `WorkerPollOutcome`, `SearchAttributeValue`,
  `WorkflowCommandKind`, `NexusOperationMode` and `NexusWaitFor`.
- **Tasks, results and failures the SDK returns.** Read their fields as
  before. Add `..` to struct patterns. Examples are `WorkflowTask`,
  `ActivityTask`, `QueryTask`, `WorkflowDescription`, `HistoryEvent`,
  `ActivityFailure`, `WorkflowTerminalOutcome` and the `Poll*Response` types.
  To stub one in your own tests, use `WorkflowTask::new`,
  `ActivityTask::new`, `QueryTask::new`, `ActivityFailure::new` or
  `CancellationRequest::new`, then assign the other fields.
- **Options.** Build them with `new()` or `Default::default()` and their
  builder methods, or assign their fields, instead of writing a struct
  literal. This applies to `ActivityOptions`, `ActivityRetryPolicy`,
  `ChildWorkflowOptions`, `ChildWorkflowRetryPolicy`, `ContinueAsNewOptions`,
  `CooperativeCancellationOptions`, `LocalActivityOptions`,
  `NexusServiceOptions`, `WorkerRetryPolicy`, `WorkflowCommandOptions`,
  `WorkflowResultOptions` and `WorkflowStartOptions`.

```rust
// Version 5
let wait = WorkflowResultOptions {
    poll_interval: Duration::from_millis(100),
    timeout: Duration::from_secs(10),
};

// Version 6
let wait = WorkflowResultOptions::new()
    .poll_interval(Duration::from_millis(100))
    .timeout(Duration::from_secs(10));
```

`AvroValue`, `ConditionWaitResult`, `SelectionKey`, `ParallelSettledResult`
and the input types you build yourself, such as `PayloadEnvelope` and
`ActivityError`, stay exhaustive.

## Laravel integration 0.8.0

`durable-workflow-laravel` 0.8.0 requires `durable-workflow` 6.

- `DurableWorkflowConfig::avro_json`, read from `DURABLE_WORKFLOW_AVRO_JSON`
  and off by default, opts both clients and the worker in to Avro JSON
  payloads where the Server advertises them.
- `DurableWorkflowConfig` is `#[non_exhaustive]`. Start from
  `DurableWorkflowConfig::default()` or `DurableWorkflowConfig::from_env` and
  assign fields.
- `Error::Runtime::sdk_error` is a `Box<durable_workflow::Error>`.
  `Error::sdk()` still returns `Option<&durable_workflow::Error>`.
