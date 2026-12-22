# Durable Workflow Rust SDK

[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=durable-workflow_sdk-rust&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=durable-workflow_sdk-rust)
[![CI](https://github.com/durable-workflow/sdk-rust/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/durable-workflow/sdk-rust/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/durable-workflow.svg)](https://crates.io/crates/durable-workflow)
[![API docs](https://img.shields.io/badge/docs-rust.durable--workflow.com-0f766e.svg)](https://rust.durable-workflow.com/)
[![Rust 1.89+](https://img.shields.io/badge/rust-1.89%2B-orange.svg)](https://github.com/durable-workflow/sdk-rust/blob/main/Cargo.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/durable-workflow/sdk-rust/blob/main/LICENSE)

`durable-workflow` is the first-party Rust client and worker SDK for
[Durable Workflow](https://durable-workflow.com/). Rust applications can start
and inspect workflows, run workflow and activity handlers, and exchange typed
Avro values with Go, PHP, Python, Rust, and TypeScript workers through one
durable runtime.

Use the SDK with a self-hosted Durable Workflow Server. Rust workers scale
independently from Server.

## Run your first workflow

You need Docker, and Rust 1.89 or later.

Start a Server on your machine. Clients and workers identify themselves with its
token, here `dev-token`.

```sh
docker run -d --name durable-workflow-server -p 127.0.0.1:8080:8080 \
  -e DW_AUTH_TOKEN=dev-token -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false durableworkflow/server:3
until curl -sf http://localhost:8080/api/ready > /dev/null; do sleep 1; done
```

Create a project with the SDK.

```sh
cargo new hello-workflow && cd hello-workflow
cargo add durable-workflow tracing-subscriber
cargo add tokio --features macros,rt-multi-thread
```

Save this program as `src/main.rs`. It is a worker, which runs your workflow and
its activity, and a client, which starts a run and waits for the result.

```rust,no_run
use durable_workflow::{Client, Uuid, Worker, WorkflowResultOptions};

#[tokio::main]
async fn main() {
    // Show the worker's messages on the console.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> durable_workflow::Result<()> {
    let client = Client::builder("http://localhost:8080")
        .token(Some("dev-token".to_string()))
        .build()?;
    let mut worker = Worker::new(client.clone(), "hello");

    // An activity does the work that can fail: it calls APIs, databases and so on.
    worker.register_typed_activity("hello.greet", |_ctx, name: String| async move {
        Ok(format!("Hello, {name}!"))
    });

    // A workflow awaits activities. The Server records every result, so a restarted
    // worker goes on where the workflow was.
    worker.register_typed_workflow("hello.workflow", |ctx, name: String| async move {
        let greeting: String = ctx.activity_typed("hello.greet", name).await?;
        Ok(greeting)
    });

    let workflow_id = format!("hello-{}", Uuid::new_v4());
    let run = client
        .start_workflow("hello.workflow", "hello", &workflow_id, "Durable Workflow")
        .await?;

    // Run the worker until the result is here.
    let mut result = None;
    worker
        .run_until(async {
            result = Some(
                run.result_typed::<String>(WorkflowResultOptions::new())
                    .await,
            );
        })
        .await?;
    if let Some(result) = result {
        println!("{}", result?);
    }
    Ok(())
}
```

Run it. The first build takes a minute or two.

```sh
cargo run
```

The worker logs that it started, and the last line is the result:

```text
Hello, Durable Workflow!
```

Each start is a new run, so you can run the program as often as you like. Open
<http://localhost:8080/waterline> to see your runs and their history.
`docker rm -f durable-workflow-server` removes the Server and its data.

**Next:** [retry a failing activity and wait for a signal in your second
workflow](https://durable-workflow.com/docs/second-workflow). For production, use a
[Server with its own database and tokens](https://durable-workflow.com/docs/polyglot/server/).

## A worker that runs for good

A worker in a process of its own runs until it is asked to stop:

```rust,no_run
# async fn run(worker: durable_workflow::Worker) -> durable_workflow::Result<()> {
worker.run_until(durable_workflow::stop_signal()).await
# }
```

On SIGTERM, which `docker stop`, systemd and Kubernetes send, and on Ctrl+C, it
takes no new tasks, finishes the running ones for up to 25 seconds, and returns.
With `worker.run().await` the process would end at once, and a running activity
would be lost.

## Connect to your Server

[`examples/hello_world.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/hello_world.rs) is a complete typed
workflow and activity example. It starts a workflow, runs two activities,
demonstrates retry and failure handling, waits for completion, and prints the
result.

Run it from a clone of this repository:

```sh
git clone https://github.com/durable-workflow/sdk-rust.git && cd sdk-rust
DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:8080 \
DURABLE_WORKFLOW_AUTH_TOKEN=dev-token \
cargo run --example hello_world
```

Pass the Server origin without a trailing `/api`. `DURABLE_WORKFLOW_TASK_QUEUE`
changes the default `rust-workers` queue, and `GREETING_NAME` changes the
example input.

The example reads the environment variable names that every Durable Workflow
SDK uses. The first name is canonical; the others are accepted aliases, read
in order, and an empty variable counts as unset.

| Setting | Variable, then accepted aliases | Default |
| --- | --- | --- |
| Server URL | `DURABLE_WORKFLOW_SERVER_URL`, then `DURABLE_WORKFLOW_RUNTIME_URL` | `http://127.0.0.1:8080` |
| Worker token | `DURABLE_WORKFLOW_WORKER_TOKEN`, then `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Client token | `DURABLE_WORKFLOW_CLIENT_TOKEN`, then `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Namespace | `DURABLE_WORKFLOW_NAMESPACE`, then `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` |
| Task queue | `DURABLE_WORKFLOW_TASK_QUEUE`, then `TASK_QUEUE` | `rust-workers` |

`DURABLE_WORKFLOW_AUTH_TOKEN` serves both roles, and the role-specific tokens
override it. The core SDK doesn't read the environment itself: pass these
values to `Client::builder`. The
[Laravel for Rust integration](https://github.com/durable-workflow/sdk-rust/blob/main/integrations/laravel/README.md#configure) reads
the same names.

## Upgrade the Rust SDK

See [Migrate from Rust SDK 5 to 6](docs/migrate-5-to-6.md) for Rust 1.89,
boxed `Error` payloads, `TransportError`, `#[non_exhaustive]` types and the
new option builders. See [Migrate from Rust SDK 4 to 5](docs/migrate-4-to-5.md)
for the changes to replay clock, heartbeat, and cancellation timestamp types.

### Migrate from Rust SDK 3 to 4

Nexus calls add `Error::NexusOperationFailed` and
`CancellationCallKind::ServiceOperation`. Both enums are now `non_exhaustive`.
Include a fallback arm when matching either enum outside this crate so future
error or cancellation kinds can be handled without another exhaustive-match
migration. Handle a Nexus failure at its original durable call; a committed
admission is separate from a synchronous completion.

`WorkflowTask`, `ActivityTask` and `QueryTask` retain optional, untrusted
observability metadata. `ActivityTask` also exposes optional workflow, run and
activity execution identities supplied by the runtime. When constructing task
structs directly, initialize the new optional fields to `None`. Receiving these
fields does not enable tracing, authorize work or invent missing correlation.
Task structs remain directly constructible. Future additions to their public
fields require another major release; extensible metadata inside the existing
optional JSON fields does not require new task literal fields.

Existing workflow histories are unchanged. Preserve the workflow's recorded
command sequence and verify representative histories before deployment. Nexus
authoring requires explicit worker opt-in and an installed Server capability;
ordinary worker registration does not enable it.

## Core API

- `Client` starts, signals, queries, updates, cancels, terminates, repairs,
  redrives, describes, and awaits workflow executions.
- `Worker` registers workflow, activity, query and update handlers and update
  validators, declares workflow signals, and long-polls task queues.
- `WorkflowContext` provides durable activities, timers, conditions, child
  workflows, side effects, version markers, parallel operations, selection,
  sagas, message streams, memo, search attributes, and continue-as-new.
- Typed registration and result helpers preserve Serde request and result
  types over the fixed Avro Value protocol.
- Activity options cover retries, start-to-close, schedule-to-start,
  schedule-to-close, heartbeat timeouts, cancellation, and heartbeats.

### Start options

`WorkflowStartOptions` sets the Server-enforced execution and run timeouts,
the memo and the search attributes of the run a start creates. Pass it to
`start_workflow_with_options`, `start_workflow_with_duplicate_policy` or,
through `SignalWithStartOptions::start`, to `signal_with_start`. Each field is
sent only when set. Because the Server records the memo and search attributes
with the start, a describe or a visibility query sees them before the run's
first workflow task.

```rust,no_run
# async fn start(client: &durable_workflow::Client) -> Result<(), Box<dyn std::error::Error>> {
use durable_workflow::{json, SearchAttributeUpdate, WorkflowStartOptions};

let options = WorkflowStartOptions::new()
    .execution_timeout_seconds(3600)
    .memo("customer", json!({"name": "Grace", "tier": "gold"}))
    .search_attributes(
        SearchAttributeUpdate::new()
            .keyword("Region", "eu-west")?
            .int("Priority", 2)?,
    );
let handle = client
    .start_workflow_with_options("orders.checkout", "orders", "order-42", options, json!([]))
    .await?;
# let _ = handle;
# Ok(())
# }
```

A memo is returned by describe and list calls but is not indexed. Search
attributes are indexed: the Server checks each value against the attribute's
registered type and refuses a mismatch with HTTP 422. A start sends only the
values, so `SearchAttributeUpdate::delete` is refused with
`SearchAttributeUpdateError::DeleteAtStart` before anything is sent. A start
that returns an open run under `OpenRunPolicy::UseExisting` leaves that run's
memo and search attributes as they were. Workflow code changes both later with
`WorkflowContext::upsert_memo` and `upsert_search_attributes`.

### Reserve cleanup time before a timeout

`WorkflowStartOptions::timeout_cleanup_seconds` reserves the last part of the
execution or run timeout for cleanup written in the workflow. It is 1 to
86,400 seconds, needs a timeout, and must be shorter than each timeout that is
set; the SDK checks this before sending and returns
`Error::InvalidTimeoutCleanup`. At the work deadline the run receives
`Error::CooperativeCancellationRequested` with cause `Timeout` at its next
durable wait. Compensate under `WorkflowContext::cancellation_shield`, then
let the error escape. The run still closes timed out, and describe reports
the cleanup outcome `completed`.

```rust,no_run
# async fn start(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::{json, WorkflowStartOptions};

let options = WorkflowStartOptions::new()
    .execution_timeout_seconds(3_600)
    .timeout_cleanup_seconds(300);
client
    .start_workflow_with_options("orders.checkout", "orders", "order-42", options, json!([]))
    .await?;
# Ok(())
# }
```

The Server admits the start only while a live worker on the task queue
advertises timeout cleanup, which a `Worker` does with
`cooperative_cancellation(true)`. Otherwise nothing starts and the call
returns `Error::TimeoutCleanupNotSupported`, which names the task queue.
`SignalWithStartOptions::start` carries the same allowance, and
`ChildWorkflowOptions::timeout_cleanup_seconds` gives a child its own, checked
against the child's own timeouts.

### Protected client and worker payloads

Enable the Rust `payload-protection` feature and set an application-held
`PayloadProtection` keyring on `Client::builder(...).payload_protection(...)`.
Give the worker a client configured with the same namespace and a keyring
with a writer key. Workflow and remote activity arguments and results,
signal arguments, update and query arguments and results, and recorded
side effects bind the encrypted Avro value to the authoritative namespace
and payload boundary.

A compatible Native Server routes protected query and update tasks and
holds protected updates for worker validation before acceptance. The worker
authenticates recorded values before replay and seals new completions before
sending them. Protected signal-with-start, local activities, streams, service
operations, and application heartbeat details are explicitly refused. The
protected worker configuration currently requires ordinary tasks and rejects
cooperative cancellation and worker sessions at registration.

For retryable signals and updates, call `prepare_signal` or `prepare_update`,
persist the serialized command, and then call `send_prepared_command`. Restore
that record after a restart or lost response. Choosing the same request ID
with newly protected arguments generates different ciphertext. When the
namespace uses external payload storage, the record keeps the verified
reference. A reader with the retained key can resend it without an active
writer key.

Distribute a new read key to each participant before selecting it as the
active writer. Retain the old keys needed to replay history or read results.
Use `allow_plaintext_reads` during a migration to read existing plain Avro
values from their verified envelopes.
Keep sensitive values out of visible metadata such as IDs, handler names,
memo, search attributes, and application-supplied error text.

### Avro JSON payloads

Binary Avro is the default payload format. A Native Server can also accept
and send payloads as Avro JSON, `{"codec":"avro-json","value":…}`, the same
fixed Value schema written as JSON (durable-workflow/server#1598). Opt in on
the client:

```rust,no_run
use durable_workflow::{Client, Worker};
# fn setup() -> Result<(), Box<dyn std::error::Error>> {
let client = Client::builder("https://workflow.internal")
    .avro_json(true)
    .build()?;
let worker = Worker::new(client, "orders"); // uses the client's setting
# Ok(())
# }
```

An opted-in client still writes binary first, then converts an inline
`{"codec":"avro","blob":…}` envelope to Avro JSON only where the Server
advertises the route's switch in `GET /api/cluster/info`. Discovery is
re-read at most once a minute. The covered payloads are:

- signal input, on the current run and on a selected run, when the signal
  has a `request_id` (the SDK always sends one);
- signal-with-start's `signal_input`;
- update input, with its `request_id`;
- message-stream appends, with their `message_id`;
- activity results, failure details and heartbeat details;
- workflow-task commands (`complete_workflow`, `schedule_activity`,
  `start_child_workflow`, `continue_as_new`, `complete_update`,
  `record_side_effect`, `record_local_activity`, `start_service_operation`,
  `upsert_memo`, `signal_external_workflow`), cancellation-scope checkpoints,
  continuation results and commands, and query-task `result_envelope`.

Start input, signal-with-start's start input, query arguments and schedules
stay binary, as do external payload references and payloads over the
Server's `max_payload_bytes`. The SDK writes heartbeat details as plain JSON,
so they are sent unchanged. Raw requests (`RawRequest`) are sent and read
exactly as given.

If a Server instance has the switch off after all, it answers `422` with
reason `unsupported_payload_codec`, or `validation_failed` with an
`unsupported_payload_codec` message, and writes nothing. The client resends
the same request once in binary, with the same `request_id`, `message_id` or
task lease, and keeps that route binary until its next discovery read. Any
other refusal is returned as before.

A worker on an opted-in client also asks for Avro JSON answers:

- with workflow types, it lists `avro_json_workflow_task_responses_v2` at
  registration when the Server advertises that descriptor with version 2
  (Native 3.57.0 and later), or else `avro_json_workflow_task_responses_v1`
  when the Server advertises that one, and sends the registration token on
  workflow, query and update-validation polls, history pages and task
  completions;
- with activity types, it lists `avro_json_activity_arguments_v2`, or else
  `avro_json_activity_arguments_v1`, on the same terms, only when the Server
  also advertises provisional activity delivery
  (`activity_delivery_release_v1`), and sends the token on activity polls.

The token is kept only when the registration reply confirms the flag. Every
Avro JSON payload in a Server answer is turned back into the binary envelope
before any other SDK code reads it, with each map's entries in the order the
Server sent them, which is their stored order. Workflow code, replay and the
sticky cache therefore see exactly the bytes a binary worker would, even for
a map another SDK stored unsorted. Longs stay exact 64-bit integers, `-0.0`
is kept, and bytes are the code points U+0000 to U+00FF. Rust maps are
`BTreeMap`s, so the SDK writes map keys in UTF-8 byte order in either
encoding.

Payload protection turns Avro JSON off: a client with a `PayloadProtection`
keyring never sends or asks for it. Strict JSON-only workers
(`avro_json_strict_v1`) are not exposed: an SDK worker always keeps its
binary codec and the binary fallback.

### Avro decode limits

Every binary Avro payload the SDK decodes, whether workflow input, a history
value during replay, a task argument or an external payload, is checked
within two limits that every Durable Workflow SDK shares:

| Limit | Default | Refusal |
| --- | --- | --- |
| Values in one payload | 1,048,576 | `avro_value_limit_exceeded` |
| Array and map nesting | 1,024, the most | `invalid_payload_framing` |

The top-level value, every array item and every map value count once, and so
does every map key, so a top-level array can hold 1,048,575 items. An array or
map block that declares more items than there are bytes left in the payload is
refused at once with `avro_block_count_exceeds_input`, before anything is
allocated for it. The refusals are `Error::Codec`, like every other decode
error.

Set different limits for the whole process, before any client or worker runs.
The value limit can be raised or lowered. The depth limit can only be lowered,
for example to the Server's Avro JSON limit of 64; lower it only if no
recorded history holds deeper values, or that history stops replaying.

```rust
use durable_workflow::{set_avro_decode_limits, AvroDecodeLimits};

set_avro_decode_limits(
    AvroDecodeLimits::new()
        .with_max_values(4_000_000)
        .with_max_depth(64),
);
# set_avro_decode_limits(AvroDecodeLimits::default());
```

`decode_avro_value_with_limits` and `decode_payload_with_limits` take limits
for one call.

Encoding keeps to the same nesting: the SDK encodes values nested up to 1,024
levels, on a 2 MiB Tokio worker thread too, and refuses a deeper one with
`invalid_payload_framing` rather than write a payload no SDK decodes.

### Signal and update request IDs

Every signal and update sends a `request_id` body field: the key you pass to a
`*_with_request_id` method or `update_workflow`, or one generated per call. The
receipt carries it. The SDK never resends a signal or update by itself, so keep
the key (`Client::generate_signal_request_id()` gives you one up front) to retry
after a lost response.

On a Server that advertises `capabilities.command_request_keys` in
`Client::cluster_info()` (native 3.9.0 and later), the key is a durable command
key on the workflow instance. A retry with the same name, arguments and run
target returns the original receipt. The same key with a different name,
arguments or run target is refused with HTTP 409 `request_id_conflict`, and
nothing is written. Detect it with `Error::request_id_conflict()`, which names
the differing parts (`name`, `arguments` or `target_or_arguments`), the
`retained_command_id` and the key you sent. Don't retry it unchanged: send the
original input to recover the receipt, or use a new key.

```rust,no_run
# async fn approve(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
match client
    .signal_workflow_with_request_id("order-1", "approve", ["Grace"], "approve-order-1")
    .await
{
    Err(error) if error.is_request_id_conflict() => {
        let conflict = error.request_id_conflict().expect("conflict details");
        eprintln!("{} is already {:?}", conflict.request_id, conflict.retained_command_id);
    }
    other => {
        other?;
    }
}
# Ok(())
# }
```

Keys are case-sensitive and 1 to 255 Unicode characters; a longer or empty key
is refused before anything is sent.

A key retained before the Server compared intent (for example a row written by
an older Server and kept through an upgrade) reads back as the original receipt
with `retained: true` and `intent_verified: false`. That is not a verified
match: the Server could not check that the retry's name and arguments equal the
original's. Signal receipts carry the flags; for an update, call
`update_workflow_receipt` (or `WorkflowHandle::update_receipt`) to get the full
receipt rather than only the result. If such a key matches more than one
retained command, the Server selects no receipt, writes nothing and answers 409
`request_id_ambiguous`: `Error::is_request_id_ambiguous()` and
`Error::request_id_ambiguous()` report it with the key you sent. Inspect the
workflow history, and use a new key for any new command.

Older Servers (PHP Server 2.x and native up to 3.8) don't compare input under
a key: a repeated signal key records a second signal, and an update retried
with changed arguments returns the original receipt.

### Pending updates and reading an outcome later

`update_workflow` waits for the update to complete. If the Server's wait ends
first, it answers HTTP 202 with no result, and the SDK returns
`Error::UpdateStillPending` with the `update_id`, `request_id`, current
`run_id` and full receipt. A handler that returned null is still `Ok(Null)`.

On a Server that advertises `capabilities.update_outcome_reads` in
`Client::cluster_info()` (native 3.6.0 and later),
`Client::update_outcome(workflow_id, update_id, wait_timeout_seconds)` reads
the same update by its id without submitting it again. It waits for the
outcome and returns the decoded result, or `Error::UpdateStillPending` again
while the update is still running. A failed update is `Error::Http` with status
422, and an unknown or pruned update id is 404 `update_not_found`
(`Error::is_update_not_found()`), which does not prove the update was never
admitted. `update_outcome_receipt` returns the raw receipt and can answer at
once with `UpdateWaitStage::Accepted`. Workflow and update ids must each be one
path segment (not empty, `.` or `..`), and an answer that is not a receipt for
the requested update is `Error::UnrecognizedUpdateOutcome`, never a result.

On any other Server, `update_outcome` returns
`Error::UpdateOutcomeReadsUnavailable` before reading anything; the SDK never
resubmits an update in place of reading it. There, call `update_workflow` again
with the same `request_id` to keep waiting.

```rust,no_run
# async fn rename(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::Error;

let result = match client
    .update_workflow("order-1", "rename", ["Grace"], Some("rename-order-1"))
    .await
{
    Err(Error::UpdateStillPending(pending)) => {
        let update_id = pending.update_id.expect("Server receipt names the update");
        client.update_outcome("order-1", &update_id, Some(30)).await?
    }
    other => other?,
};
# let _ = result;
# Ok(())
# }
```

### Update execution and replay

A claimed update with unreadable arguments fails that update with fixed text
and the type `update_argument_decode_failed`. The workflow can continue. A
handler registered with `register_update_avro_value` can return
`Error::UpdateArgumentDecode` when the arguments cannot bind to its input type.
Callers can read the accepted update's failure receipt with
`Error::update_execution_failure()`.

Workflow replay reads committed arguments from history through
`WorkflowContext::updates` or `updates_avro_value`. Update handlers run only
for newly claimed updates. If a worker cannot decode committed arguments or
results, it faults the workflow task with `payload_type_mismatch` and the
history event sequence. A compatible worker can continue the same run.

### Update validators

Register a validator next to an update handler to reject a bad request before
the update is accepted. The Server runs the validator first; nothing is
accepted until it approves. Returning an `UpdateRejection` rejects the update
with reason `update_validator_rejected`: the handler never runs, workflow code
never sees the update and no acceptance is recorded. The Server records only
the rejected update. `Ok(())` approves it, and the update is then accepted and
handled as usual.

```rust,no_run
# use std::sync::Arc;
# use durable_workflow::{json, UpdateRejection, Value, Worker};
# #[derive(Clone, Default)]
# struct Order { limit: u64 }
# fn configure(worker: &mut Worker) {
worker.register_update("orders", "approve", |_ctx, args| async move { Ok(args) });

// Reads only the arguments and the committed history in the QueryContext.
worker.register_update_validator("orders", "approve", |_ctx, args: Value| {
    if args[0].as_u64().unwrap_or_default() == 0 {
        return Err(UpdateRejection::new("amount must be positive")
            .with_validation_error("amount", "must be positive"));
    }
    Ok(())
});

// Or read the replayed state of a workflow registered with
// `register_replayed_workflow::<Order, _, _, _>`.
worker.register_replayed_update_validator(
    "orders",
    "increase",
    |_ctx, order: Arc<Order>, args: Value| {
        if args[0].as_u64().unwrap_or_default() > order.limit {
            return Err(UpdateRejection::new("amount exceeds the order limit"));
        }
        Ok(())
    },
);
# }
```

Validators are read-only and replay-stable. They receive the update's
arguments and a `QueryContext` over the run's committed history; the replayed
variant also gets a detached snapshot of the workflow's state, reconstructed as
for a replayed query. A validator has no way to schedule durable work, and if
one adds a workflow command through a context kept in state, the update is
rejected with failure type `UpdateValidatorCommandRefused` and nothing is
scheduled. State changes are discarded. Replay for a replayed query or
validator reads only committed history: it stops at the first `side_effect`
that has no recorded result, without running the callback, and the query or
validator reads the state at that point, as the Go and Python SDKs do. The
stopped call returns `Error::ObservationFrontier`; propagate it with `?`. Validators are not part of workflow
history, so they never run during replay. A validator that panics, or that the
worker cannot run (for example because replay fails), reports
`update_validation_worker_failed`, which is distinct from a rejection.

Each validator needs a registered update handler for the same workflow type
and update name, and a replayed validator needs the workflow registered with
`register_replayed_workflow` and the same state type; registration checks both. A worker with validators advertises them in its workflow
command contract (`update_validators`) and the `update_validation_tasks`
capability. `Worker::register` refuses a Server that does not advertise
synchronous update validation with multiplexed polling
(`Error::UpdateValidationUnavailable`); native Server already serves update
validation tasks. The worker's workflow long poll then also leases validation
tasks, under the same `max_concurrent_workflow_tasks` capacity, and answers each
one with an approval or a rejection, also while the worker is stopping. A
completion the Server fences because the lease moved on is logged, not retried.
Worker task metrics use `task_kind` `update_validation` with outcome `approved`,
`rejected`, `failed` or `expired`. Inside the worker a validator's refusal is
`Error::UpdateRejection`; callers never see that variant.

Worker interceptors wrap each validation task through
`execute_update_validation_task` (see [Worker interceptors](#worker-interceptors)).
They observe the validator's decision but cannot change it; a broken
interceptor chain reports `update_validation_worker_failed`, so nothing is
accepted.

Callers tell a rejection from a failed update without parsing messages.
`Error::update_validator_rejection()` returns the message, validation errors and
ids of an update the validator rejected; `Error::is_update_validation_failed()`
is true when no validator answered in time or the worker could not run it.
Updates to a validated workflow need a `request_id`, which `update_workflow`
always sends.

```rust,no_run
# async fn approve(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
match client
    .update_workflow("order-1", "approve", [0], Some("approve-order-1"))
    .await
{
    Err(error) if error.is_update_validator_rejected() => {
        let rejection = error.update_validator_rejection().expect("rejection");
        eprintln!("rejected: {} {:?}", rejection.message, rejection.validation_errors);
    }
    other => {
        other?;
    }
}
# Ok(())
# }
```

### Read signals in arrival order

`ctx.next_signal(name)` returns the earliest signal with that name that no
earlier `next_signal` call in the run has returned. Signals delivered before
the call count, including ones that arrived while an activity or timer ran. If
none is waiting, the call opens a durable condition wait keyed
`next_signal:<name>` and resumes when one arrives. Each awaited call returns
one signal's argument list, so a loop reads every signal of that name once, in
the order the run received them:

```rust,no_run
# use std::time::Duration;
# use durable_workflow::{json, Worker};
# fn configure(worker: &mut Worker) -> durable_workflow::Result<()> {
worker.register_workflow("expenses.approve", |ctx, _input| async move {
    let mut approvals = 0;
    while approvals < 2 {
        match ctx
            .next_signal("vote")
            .timeout(Duration::from_secs(5 * 86_400))
            .await?
        {
            Some(vote) if vote.first() == Some(&json!(true)) => approvals += 1,
            Some(_) => return Ok(json!("rejected")),
            None => return Ok(json!("expired")),
        }
    }
    Ok(json!("approved"))
});
worker.declare_workflow_signals("expenses.approve", &["vote"])?;
# Ok(())
# }
```

Which signal a call returns depends only on the run's history and the order of
its `next_signal` calls, so replay returns the same values. A call whose
`timeout` passes returns `None` and consumes nothing. `ctx.wait_signal` keeps
its behavior: it waits for a signal delivered after the wait opens. Read each
signal name with either `next_signal` or `wait_signal`, and await one
`next_signal` call per name at a time.

### Condition predicate identities

`wait_condition!` derives the recorded predicate identity from the call site's
module path and the predicate's Rust tokens. Moving or renaming the workflow
module changes the identity even when the predicate behaves the same. Rust also
allows [`stringify!` output to change between compiler versions](https://doc.rust-lang.org/std/macro.stringify.html).
The SDK's minimum-supported and stable Rust CI jobs pin representative macro
fingerprints to detect that change before a toolchain upgrade is accepted.

Keep the module path and predicate identity stable while affected waits are
open, or drain those runs before moving the workflow. For workflows that need
identities independent of module moves, use
`ConditionWaitOptions::new("approval", "approval-rule-v1")` from the start.
An explicit identity must still change when predicate behavior changes.
Switching an existing macro fingerprint to a new label does not migrate its
recorded history; preserve the original fingerprint for those runs or drain
them first.

### Private certificate authorities

The SDK trusts bundled Mozilla public roots by default. It does not load the
operating system trust store or `SSL_CERT_FILE`. For a self-hosted Server or a
proxy using a private certificate authority, add its PEM root certificates:

```rust,no_run
use durable_workflow::Client;
# fn client() -> Result<Client, Box<dyn std::error::Error>> {
let client = Client::builder("https://workflow.internal")
    .additional_root_certificates_pem(std::fs::read("company-ca.pem")?)?
    .build()?;
# Ok(client)
# }
```

The bundle can contain multiple certificates, and repeated calls add more
roots. Bundled public roots remain enabled. The same configured HTTP client
handles control requests, worker polling and external payload transfers.
Certificate-chain and hostname verification remain enabled. A private CA does
not make a certificate for the wrong hostname valid. Client certificates
(mTLS) are not configured by this option.

If a certificate cannot be verified at all, `.danger_accept_invalid_certs(true)`
turns off certificate and hostname verification for every request the client
makes. It defaults to `false`. With it on, anyone on the network path can read
and change traffic, including bearer tokens, so prefer a private CA root.

### Raw Server requests

Typed `Client` methods are the API for applications. Tools that must reach
every Server route and report the Server's response unchanged, such as the
`dw` CLI, can send raw requests over the same configured transport:

```rust,no_run
use durable_workflow::{Client, RawRequest};
# async fn list(client: &Client) -> Result<(), durable_workflow::Error> {
let response = client
    .control_plane_request(
        RawRequest::get(["workflows", "order/42", "runs"]).query("page_size", "50"),
    )
    .await?;
if let Some(refusal) = response.refusal() {
    eprintln!("refused: {:?}", refusal.reason);
}
let body = response.error_for_status()?.json()?;
# let _ = body;
# Ok(())
# }
```

The SDK percent-encodes each path segment, keeps any path prefix in the base
URL, and sends the namespace, the plane's token and both version headers.
Every HTTP status comes back as a `RawResponse` with its exact body bytes and
headers. A raw request makes one attempt and never rewrites its body.
`worker_plane_request` also requires 2xx responses to echo a same-major,
equal-or-newer-minor worker protocol version.

### Worker concurrency

`Worker::max_concurrent_workflow_tasks(...)` and
`Worker::max_concurrent_activity_tasks(...)` each default to 10. `run` and
`run_until` keep up to those limits active independently for workflows and
activities. Each family has one long poll. After a claim is validated and
hydrated, the poller can fill another free slot while earlier tasks execute or
report completion. Use a value of 1 for serial execution within a task family.
Clones share their configured capacity, including concurrent `run_once` calls.

Heartbeats report unused slots from actual claimed tasks, including input and
history loading, callback execution and settlement. An empty long poll keeps
its capacity available. Success, failure, refusal and cancellation release the
local slot. Inline local activities occupy their workflow-task slot and bypass
the remote activity pool. Queries retain their separate polling lane.

Handlers run as async futures on Tokio and must yield. Use
`tokio::task::spawn_blocking` or a separate process for blocking work, with its own
cancellation boundary. A concurrency setting does not provide CPU isolation or
make blocking code cancellable.

### Worker response size

Every request sends `Accept-Encoding: gzip` and decodes compressed answers.
Worker-plane requests also send `X-Durable-Workflow-Server-Capabilities-Digest`
with the digest of the Server capabilities this Client already holds, or `none`.
A Server that supports it (native Server 3.17 or later) then replaces each repeated
`server_capabilities` object with that digest, or sends a full copy tagged with
a `digest` member when the capabilities changed. The Client captures the
digest and object when it sends each request and restores that request's
answer before anything reads it, so readers always see the full object, even
when requests overlap a rolling deploy. Clones share what they learned. An
answer naming a digest that request did not send, and that the answer itself
does not carry, makes the Client forget its digest. A task poll is resent once
asking for full capabilities. Any other request is never resent, since it may
already have committed: its answer is kept as received and the capabilities
are read from `GET /api/cluster/info`. If that read fails, the answer is still
used without the field and later requests learn the capabilities again. A
poll whose resend names an unknown digest again is `Error::Protocol` with
reason `server_capabilities_digest_unknown`. Older Servers ignore both headers and
answer in full.

A decoded response body is capped at 128 MiB by default. Set
`ClientBuilder::max_response_bytes` to change it; a larger body fails with
`Error::ResponseBodyTooLarge` without being read to the end.

### Query execution authority

On a runtime advertising `query_task_authority` with worker protocol 1.20,
`Worker` captures the original query claim before loading external inputs. It
checks ownership without renewing the lease during loading and execution, before
calling the handler, and before submitting its outcome. The original caller
deadline and lease bound the entire operation. Expiry, shutdown or an unavailable
observation drops the work without sending a completion or failure for it.

Use `Worker::require_query_task_authority(true)` to refuse registration unless
worker-authenticated discovery advertises this support. Without this requirement,
older runtimes and explicit protocol 1.19 keep compatibility: disclosed original
timing supplies a local bound, while deliveries without timing retain legacy
behavior. This path cannot observe live revocation and never calls the 1.20
query-status endpoint.

Async handlers must yield to Tokio to be cancelled promptly. Synchronous or
CPU-bound callbacks cannot be interrupted while they block, but their late result
is fenced before submission. Query handlers should avoid side effects. Direct
`Client` completion and failure methods remain available for inspecting an
original committed receipt.

### Handler registration

Register each workflow and activity wire name once per Worker. Named query and
update handlers are also scoped to their workflow type. Dynamic, typed, Avro and
replayed adapters share these namespaces. Repeating a registration, including
the same callback, is an error. Different Workers or handler kinds may reuse a
name, and queries or updates on different workflow types may reuse a name.

Registration methods keep their existing signatures. A duplicate preserves the
first handler and invalidates that Worker. Call `worker.validate_registration()?`
after configuring it for a local check. `register`, `run`, `run_until` and
`run_once` also reject it before contacting Server with `Error::WorkerLoop`
and a `duplicate_registration` diagnostic. Local validation returns the typed
`DuplicateRegistrationError`, exposing the handler kind, wire name, optional
workflow scope, and both source locations and authoring adapters. It converts
into the existing worker-error variant when used with `?`, preserving exhaustive
matches on the SDK's existing `Error` enum.
Construct a new Worker to correct an invalid configuration. Choose the desired
handler before registration instead of relying on replacement order.

After registering a workflow, declare every signal name it reads through
`wait_signal`, `next_signal` or `signals` before starting the worker:

```rust,no_run
# fn declare_signals(worker: &mut durable_workflow::Worker) -> durable_workflow::Result<()> {
worker.declare_workflow_signals("orders", &["finish", "changed"])?;
# Ok(())
# }
```

Server records those names and positional argument contracts when starting a
run. Changing worker declarations does not change existing runs.

The SDK writes Avro payloads only. The fixed recursive Value schema preserves
nulls, booleans, signed 64-bit integers, finite doubles, bytes, UTF-8 strings,
lists, and string-keyed maps across official SDKs without customer-managed
schemas or a registry.

On typed reads, an Avro empty list can fill a Rust map such as
`HashMap<String, T>` or `BTreeMap<String, T>`. This also applies to fields and
nested maps. PHP callers can pass `[]` to represent an empty map for those
inputs. Non-empty lists need a list target. Rust writes an empty map as an Avro
map, and untyped reads retain the wire type.

Large payloads are uploaded automatically when the namespace advertises runtime
storage. The SDK follows its inline threshold and upload limit, including batches
that exceed the ordinary request limit. Uploads and downloads use the same
runtime URL, namespace, and credential role, with size and SHA-256 verification.
`Client::builder(...).max_external_payload_bytes(...)` limits unique downloaded
bytes per response (64 MiB by default). Provider credentials are not needed;
payload fetches never follow redirects.

Workers confirm and renew the exact workflow task claim while loading external
inputs and paged history, then confirm it again before replay. Loading stops on
lost authority or Worker shutdown without executing workflow code. Pending
cooperative cancellation retains its original identity and cleanup deadline.

External activity inputs retain their original lease and execution deadline
bounds while loading. Without the optional lease-renewal capability, protocol 1.20 observes the exact activity attempt before,
during and after the transfer, and immediately before callback entry. Unconfirmed
authority stops loading without invoking the callback. These observations do not
renew the lease or record application heartbeats. Explicit protocol 1.19 uses
the original local lease/deadline bounds and completion fencing; it cannot
observe live revocation or ownership. Live authority supervision requires 1.20.
Shutdown and dropping a poll stop its loading and observation together.

The optional `Client::renew_activity_task_lease` request is available only when
actual runtime discovery advertises `activity_lease_renewal=true`. Pass the
original task ID, attempt ID, lease owner and a positive request window of at
most five seconds. Discovery and renewal share that window and use worker
credentials. This request records no application progress. Validate the full
original identity, granted lease and business deadlines before using its reply
to extend local authority. Direct Client users manage their own renewal lifecycle.

When registration, cluster discovery or the actual poll advertises that boolean
capability, `Worker` confirms and automatically maintains the original activity
claim throughout input loading, the yielding callback and terminal publication.
Missing or changed task, attempt, holder or run identity prevents callback entry.
Lost authority, exhausted original timeouts or managed shutdown drop the callback
future and fence retained callback Clients against late completion, failure,
heartbeat or result upload. Retryable renewal errors grant no additional time.
Older runtimes keep their existing path.

A delivered claim's deadlines are measured from when the poll's reply arrived,
because a long poll can wait for most of a minute before the Server has a task.
The first renewal then corrects them. If it fails, the lease ends as if it had
been granted when the poll was sent, so a slow reply can't overstate it, unless
that time has already passed. A timeout, transport error, 429 or 5xx
on a renewal, including the first one before the callback, keeps the claim under
its last acknowledged grant. The renewal is retried after a wait drawn uniformly
from `[0, min(4 s, 0.25 s * 2^n)]` after the n-th consecutive failure (n from 0,
full jitter), the same schedule in every Durable Workflow SDK. A single attempt
spends at most half of the remaining grant, capped at five seconds.

The Worker keeps a reserve at the end of the lease: at most 10 s and at most a
fifth of the grant. If renewal still has not succeeded when only the reserve is
left, the Worker drops the callback future and, once it has confirmed the
callback stopped, releases the claim with a retryable failure whose
`failure.type` is `worker_lost` (`failure.class` `ActivityWorkerLost`). The
Server's retry policy then acts at once, and `worker_lost` can be listed in
`non_retryable_error_types`. Callbacks run inline in the poll task, so dropping
the future stops them; a callback that blocks its thread stops only when it
yields. If the callback is not confirmed stopped while more than a small margin
of the lease is left (at most 1 s), nothing is sent and the Server records
`lease_expired`, so one attempt never runs twice. A Server refusal such as
`lease_expired` ends the claim without a release. In workflow code,
`ActivityFailure::lease_loss_reason()` reports `WorkerLost`, `LeaseExpired` or
`WorkerDeregistered`. The last two come from the `failure_reason` that the Server
records with the failure. Code that an activity runs can't set it.

Runtime lease pings do not record application progress or satisfy a configured
heartbeat timeout. Continue calling `ctx.heartbeat(...)` for real progress; only
acknowledged same-attempt progress advances that recorded interval. Session-bound
activities also require an acknowledged same-holder session grant and retain
their original absolute TTL. The maintainer starts before callback entry, so
a spare executor thread can keep it running if a callback temporarily blocks.
Callbacks must still yield to Tokio: maintenance cannot progress if every
executor thread is blocked. Use `tokio::task::spawn_blocking` for blocking I/O
and CPU work, and give that work its own cancellation or process boundary.
Dropping an async callback cannot stop detached threads or reverse external
side effects.

Completion still uses the runtime's attempt fence. Server 2.6.1 refuses
superseded attempts but can accept an expired, unreclaimed attempt; see
[Workflow #769](https://github.com/durable-workflow/workflow/issues/769).

The Client's default 60-second HTTP timeout includes connection and the complete
response body. `Client::builder(...).timeout(Duration::from_secs(120))` selects a
larger total budget before starting a Worker. Claimed input and history loading
share that budget across all pages. Lease renewals do not restart it. Low-level
cooperative polls retain their long-poll timeout plus five seconds, and explicit
canonical cancellation refreshes retain their five-second budget.

### Workflow time and the replay clock

`WorkflowContext::replay_now()` returns a replay-safe UTC
`durable_workflow::jiff::Timestamp` that advances with consumed history.
Workflow code can use it for replay-safe deadlines and elapsed time.

- **At workflow entry**, before any durable step, it returns the run's start
  from the workflow task's `replay_clock` carrier (`WorkerReplayClock` v1, sent
  by Server 3.6.0 and later). A redrive successor whose history proves the
  original start uses that start.
- **After a supported durable step** (a remote activity, a plain timer, a child
  workflow, a condition wait timeout, or a validated all-group of activities,
  timers or children) it returns that step's recorded time. A condition
  timeout's time is its timeout timer's `TimerFired`.
- **After a satisfied condition wait or a delivered `wait_signal()`** it returns
  the same value as just before the wait, or stays unavailable if it was
  unavailable. The Server records `ConditionWaitSatisfied` and `SignalApplied`
  only when the task that resumed the workflow completes, after the code
  following the wait has already run, so the SDK never reads those times. An
  ordered-input condition timeout also keeps the previous value.
- **After a satisfied condition wait that carries a resolution clock**, it
  returns that clock's instant. The worker registers
  `condition_wait_resolution_clock`, and on a lease that allows it, every new
  root condition wait outside a cancellation scope opts in. The Server fixes the
  instant when it creates the resuming task. The first task that runs past a
  satisfied opted-in wait confirms that wait on its completion and reads the
  instant bound to it.
  Replay reads the same instant from `ConditionWaitSatisfied`, so the first
  execution and every replay agree. A satisfaction recorded without the clock
  keeps the previous value, as above. A recorded clock that is invalid makes the
  clock unavailable. See [replay clock sources](docs/replay-clock-source.md).
- **After `select()` or `select_keyed()`** returns the validated winner, it
  returns the recorded `SelectionResolved` decision time. A losing member that
  completes later does not change that read.
- **Repeated reads** between two durable steps return the same value.

A deadline loop around a durable timer therefore terminates, and the difference
between two reads taken after two durable steps is their recorded elapsed time:

```rust,no_run
use std::time::Duration;
use durable_workflow::{jiff::SignedDuration, json, Worker};
# fn configure(worker: &mut Worker) {
worker.register_workflow("orders.wait-ready", |ctx, args| async move {
    let deadline = ctx.replay_now()? + SignedDuration::from_hours(1);
    while ctx.replay_now()? < deadline {
        if ctx.activity("orders.poll", args.clone()).await? == json!(true) {
            return Ok(json!("ready"));
        }
        ctx.sleep(Duration::from_secs(60)).await?;
    }
    Ok(json!("timed out"))
});
# }
```

Where the SDK cannot prove a time, `replay_now()` returns
`Error::ReplayClockUnavailable` instead of using wall time or any other value.
An unhandled `Error::ReplayClockUnavailable` fails the workflow like any other
error. The clock is unavailable:

- at entry when the task carries no valid `replay_clock` (Servers older than
  3.6.0, a run whose start the Server cannot prove, or a `WorkflowTask` executed
  directly without a poll);
- after inline and local operations: side effects, version markers, local
  activities and memo or search-attribute upserts. These stay unavailable until
  the platform defines a persisted time for those steps;
- after group modes other than the validated all-groups and durable
  selections, and inside condition predicates;
- in cancellation callbacks.

Query handlers read the time of the rebuilt workflow prefix only when its final
boundary is proved, and update handlers read their committed `UpdateAccepted`
time; otherwise they are unavailable too. A query or replayed update validator
that rebuilds the workflow body uses its own task's `replay_clock`. Server
3.30.0 and later (server#1338) send that key on query and update-validation
tasks, with `null` meaning the run has no provable start. When the key is
absent, as on older Servers, a rebuild in which the workflow reads
the clock at entry fails instead of answering, even if the workflow handles the
error: a query reports `query_workflow_state_unavailable`, and a replayed
update validator reports `update_validation_worker_failed`. Neither answers
with state its workflow task did not compute.

Do not use timestamps to order emitted events. Order them by stream offset,
outbox sequence or a workflow-local counter.

**Upgrading:** earlier releases reported `replay_now()` as unavailable at
entry. A running workflow whose code branches on that, for example with
`replay_now().ok()` at entry, takes the other branch when it replays on the
new SDK, or when the Server is upgraded to 3.6.0 or later. Version such code or
drain those runs before you upgrade.

**Upgrading to 4.31.0:** earlier 4.x releases returned the
`ConditionWaitSatisfied` time after a satisfied condition wait when they
replayed it, and the previous value on the first execution. A running workflow
that reads `replay_now()` after a satisfied wait now replays the previous value
instead. Core timeouts whose `ConditionWaitTimedOut` time differs from the
timeout timer's fire, and ordered-input timeouts, now keep the previous value;
a timeout without that timer evidence is unavailable. Version workflow code that
makes decisions from these reads, or drain those runs before you upgrade.

**Upgrading to 4.32.0:** earlier 4.x releases returned the `SignalApplied` time
after `wait_signal()` when they replayed a recorded delivery, and an unavailable
clock when the delivery arrived with the current task. A running workflow that
reads `replay_now()` after a signal wait now gets the previous value on both
paths. Version workflow code that makes decisions from these reads, or drain
those runs before you upgrade.

See [the replay-clock source notes](https://github.com/durable-workflow/sdk-rust/blob/main/docs/replay-clock-source.md)
for the exact boundary rules.

## Testing without a Server

`testing::WorkflowEnvironment` runs registered workflows and activities in the
current process. Use `from_worker(worker)` to reuse your application's complete
registration set, or register test callbacks directly. `worker_mut()` exposes
the existing typed and replayed-state registration APIs.

```rust
use durable_workflow::{json, testing::WorkflowEnvironment};
# async fn test() -> durable_workflow::Result<()> {
let mut env = WorkflowEnvironment::new()?;
env.register_activity("greet", |_, args| async move {
    Ok(json!(format!("Hello, {}!", args[0].as_str().unwrap())))
});
env.register_workflow("hello", |ctx, args| async move {
    ctx.activity("greet", args).await
});
assert_eq!(env.run_activity("greet", "Ada").await?, json!("Hello, Ada!"));
env.mock_activity("greet", |_, _| async { Ok(json!("mock greeting")) });
assert_eq!(env.run_workflow("hello", "Ada").await?, json!("mock greeting"));
# Ok(())
# }
```

Workflow execution uses the worker's cold-replay engine, codec and activity
adapters. Real or mocked remote/local activity failures become the same typed
`Error::ActivityFailed` inside workflow code, including exception type, attempt
number and non-retryable marker. Retry policies apply before workflow code
receives a terminal failure. Timer and retry delays are skipped; activity
callbacks still execute normally and must yield. An uncaught workflow error is
returned with its original Rust error variant. Direct `run_activity` executes
one attempt. Heartbeats are captured locally and closed when the attempt ends.
The `*_avro_value` methods preserve fixed-Avro bytes, integers and other values
that have no lossless JSON representation.

The executor handles activities, local activities, timers, side effects,
version markers, memo/search-attribute upserts and ordered parallel commands.
Parallel callbacks run in command order. Activity timeout simulation, new select
races, signals, child workflows, services, sessions, continue-as-new and cancellation require
integration tests; unsupported commands return `Error::Testing` explicitly.
`signal_external_workflow` is one of those integration-only commands, while
`replay` resolves a recorded external signal from its history.
This environment does not simulate queues, leases or deployment behavior.
`max_steps(n)` bounds durable turns, commands and attempts (default 10,000);
use `tokio::time::timeout` to bound asynchronous callbacks as well.

### Replay before deploying changed workflow code

Load a self-contained JSON bundle from `dw workflow:history-export` or
`Client::export_workflow_history(workflow_id, run_id).await?`, register the
candidate workflow code, then replay without a Server:

```rust,no_run
use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
# fn replay(env: WorkflowEnvironment) -> std::result::Result<(), Box<dyn std::error::Error>> {
let export = serde_json::from_slice(&std::fs::read("workflow-history.json")?)?;
let history = WorkflowHistory::from_export(export)?;
let report = env.replay(&history)?;
assert!(report.completed); // A running snapshot can remain durably pending.
# Ok(())
# }
```

A workflow that reads `replay_now()` at entry also needs the original workflow
task's `replay_clock` object: pass it with
`WorkflowHistory::from_export(export)?.replay_clock(carrier)?`. The builder
refuses an invalid carrier or one for another run. `WorkflowHistory::export()`
does not include it, and `WorkflowEnvironment::run_workflow` supplies none, so
entry stays unavailable there.

For the raw history API, combine **all** pages and call
`WorkflowHistory::from_history("hello", original_input, response)?`.
Set `.task_queue("original-queue")` if that context is absent. Exports must
include original input and required recorded results. Redacted/pruned payloads,
unresolved external references and remaining page tokens are refused. The SDK
export helper resolves payload references while downloading; replay itself
never contacts a Server. `env.last_history()` captures a new in-process run and
can be exported for regression tests, including after an execution error.

Replay uses the worker's decoding, side-effect, version-marker and persisted
select-resolution paths. Activity callbacks do not run. Reordered or changed
commands return `Error::NonDeterministicReplay(ReplayFailure)` with `sequence`,
`expected` and `actual`. New commands beyond the snapshot also fail; use a
fresh in-process run to test new logic. A report contains the reconstructed
terminal commands or an empty decision for a recorded pending operation.

Replay also compares the arguments of each activity, local activity and signal to
another workflow with the recorded ones. After you rename a field of the
workflow's input, an open run reads the field as empty and would give its next
activity an empty value:

```text
The arguments of activity "charge" (step 1) differ from the recorded ones (recorded -> now):
  [0].amount: 4200 -> 0
```

If you changed the arguments on purpose, accept it by naming the activity or the
signal: `env.accept_changed_arguments(["charge"])`. The order of map keys doesn't
matter, a null field equals a missing one, and `2` equals `2.0`.
`ReplayReport::arguments_not_compared` names the steps whose recorded arguments
can't be read.

A running worker can compare them as well:
`worker.changed_arguments(ChangedArguments::Warn)` logs the step once and goes on
with the recorded result. `ChangedArguments::Block` fails the workflow task with
`activity_identity_mismatch`. The Server then holds the run until you deploy code
that passes the recorded arguments and repair the run. The messages name the
places that differ, never the values. The default is `ChangedArguments::Off`.

When a direct `ctx.activity(...)`, `ctx.local_activity(...)`, or `ctx.sleep(...)`
call disagrees with history, read `ReplayFailure.message` for the source filename
and line where the SDK future was built. The SDK can capture that call's source
coordinates from Rust's caller metadata. It has no function name or location for
typed and Avro async wrappers, grouped operations, or errors raised while
validating history before a call runs.

Keep workflow command order deterministic:

| Pattern | Durable replacement |
| --- | --- |
| Iterating a `HashMap` while scheduling | Sort keys first or use a `BTreeMap` |
| Reading the system clock for a deadline or elapsed time | `ctx.replay_now()?` |
| Reading randomness, a UUID or another wall-clock snapshot | `ctx.side_effect(...)` for a recorded snapshot, or an activity |
| `tokio::time::sleep`, `std::thread::sleep` | `ctx.sleep(...)` / `ctx.start_timer(...)` |
| `tokio::select!`, racing ordinary futures | `ctx.select(...)` / `ctx.select_keyed(...)` |
| Untracked concurrent durable calls | SDK `ctx.parallel(...)` with stable input ordering |
| Network, filesystem or other external I/O | A registered activity |
| Changing existing command order on deployment | A stable `ctx.get_version(...)` branch, checked against recorded history |

See the runnable [`workflow_testing`](examples/workflow_testing.rs) example and
[`workflow_testing` tests](tests/workflow_testing.rs).

`ctx.select(...)` and `ctx.select_keyed(...)` race two durable members, and the
Server decides which pairs it admits. It lists them in
`server_capabilities.selection_member_pairs` and refuses any other pair with
`development_selection_shape_unqualified`. Native 3.67.0 adds a timer racing a
child workflow, a group of children (`ParallelOperation::group`) or a condition
wait to the earlier activity/timer, child/signal, child/condition,
group/signal, group/condition and signal/signal pairs. The losing member keeps
running: `cancel()` on its handle cancels a losing timer, and a losing child or
condition wait stays open. A timer that fires while a receipt-ordered condition
wait is open only makes the timer a candidate. The condition then decides
first, over the input received before the fire.

### Choose how a parallel group handles failure

`ctx.parallel(...)` and its `ctx.join(...)` alias return a typed
`Error::ParallelFailed` when a member fails. If replay sees several failures
together, the default selects the first by declaration order. Remaining
members keep running unless cancelled.

Opt a worker into the explicit policies its workflows use:

```rust,no_run
use durable_workflow::{Client, ParallelFailurePolicy, Worker};
# fn configure(client: Client) {

let worker = Worker::new(client, "payments").parallel_group_policies([
    ParallelFailurePolicy::CancelRemaining,
    ParallelFailurePolicy::Settle,
]);
# }
```

- `ctx.parallel_cancel_remaining(operations).await` raises the first recorded
  failure after the Server cancels eligible open siblings. Members configured
  to abandon cancellation keep running. Members configured to wait for
  cancellation completion cannot join this group.
- `ctx.parallel_settled(operations).await` waits for every member. Each outcome
  is a `ParallelSettledResult::Succeeded` or `ParallelSettledResult::Failed`
  in declaration order, including nested groups. Call `.avro_value().await`
  when you need lossless fixed Avro results.
- `ctx.parallel_propagate(operations).await` raises the first failure in
  recorded event order. Siblings keep running. Enable
  `ParallelFailurePolicy::Propagate` on the worker to use it.

The Server must advertise and acknowledge the chosen version 1 policy in the
worker registration. Use one policy across a nested group. Explicit groups
support queued activities, timers, and conditions that suspend on their first
evaluation. Child workflows form a single-level child-only group. Keep the chosen policy stable
for running histories.

### Choose the successor build when continuing as new

`ctx.continue_as_new(args)` keeps the current run's build pin. To use the
promoted build eligible for the successor's queue and workflow type, return
`ctx.continue_as_new_with_target(ContinueAsNewOptions::new(),
ContinueAsNewTarget::Promoted, args)` from the workflow handler. The successor
starts with fresh history. Pass arguments that the promoted code can decode
and accept.

The worker requires an acknowledgement of explicit build targeting in its
current registration. Both explicit targets return
`Error::ContinueAsNewTargetUnsupported` locally without that acknowledgement.
If no promoted build qualifies when the server admits the command, the worker
reports `promoted_build_unavailable` on the same task attempt and the server
applies its ordinary task retry policy. A committed continuation replays its
recorded choice without looking up the current promotion.

## Workflow logging

Use `ctx.logger()` for observations written from workflow code. It sends events
to the application's existing `tracing` subscriber with the target
`durable_workflow::workflow` and SDK-bound `namespace`, `workflow_instance_id`
and `workflow_run_id` fields. No global subscriber is installed.

```rust,no_run
# use durable_workflow::{Client, Worker, json};
# fn configure(client: Client) {
let mut worker = Worker::new(client, "orders");
worker.register_workflow("order", |ctx, _input| async move {
    ctx.logger().info("processing order");
    let result = ctx.activity("charge", json!([])).await?;
    ctx.logger().info("charge completed");
    Ok(result)
});
# }
```

Ordinary `tracing` calls execute again when a worker reconstructs a workflow.
The workflow logger suppresses the committed prefix, query/offline replay and
completed histories, including after a cold worker replacement. It emits when
execution reaches new code beyond that prefix. `ctx.replay_state()` exposes
that live boundary as `WorkflowReplayState`; a retained context outside its
invocation is `Unavailable`. Use the logger for observations and keep durable
command order independent of the observation state.

This is process logging. A log from an uncommitted task attempt can repeat if
that attempt crashes or retries. It is not an exactly-once outbox. Keep host
handlers bounded and nonblocking, for example with an application-owned logging
queue, so they do not stall the worker. Unwinding subscriber panics are isolated
from the workflow result; aborting processes and blocking handlers remain the
application's responsibility.

## Worker interceptors

Interceptors add cross-cutting behaviour, such as audit logging, metric tags
or tenant context, once for every task a worker runs. Implement
`WorkerInterceptor` and register it with `Worker::interceptor` (or several with
`Worker::interceptors`). Every hook defaults to passing the call on, so
implement only the hooks you need; `PassthroughWorkerInterceptor` is a no-op
interceptor.

| Hook | Runs around | Context | `next` |
| --- | --- | --- | --- |
| `execute_workflow_task` | one workflow task, including replay | `WorkflowTaskInterceptorContext` | `next.run()` returns a read-only `WorkflowTaskOutcome` |
| `execute_activity` | one activity or local activity attempt | `ActivityInterceptorContext` | `next.run(context)` returns the activity result |
| `execute_query_task` | one query task | `QueryTaskInterceptorContext` | `next.run()` returns the query result or `QueryTaskFailure` |
| `execute_update_validation_task` | one update-validation task | `UpdateValidationInterceptorContext` | `next.run()` returns a read-only `UpdateValidationOutcome` |

Contexts are read-only. They carry the worker id, task queue, namespace and the
task's identity: task id, workflow id, run id, workflow or activity type,
attempt and, for workflow tasks, history length, the task's trace carrier and
replay state. An activity context also exposes the decoded arguments, whether
the attempt is a local activity, and the `ActivityContext` the handler receives.

An audit log that records every workflow task outcome and activity attempt:

```rust,no_run
use durable_workflow::interceptors::{
    ActivityInterceptorContext, ActivityNext, InterceptorFuture,
    WorkflowTaskInterceptorContext, WorkflowTaskNext, WorkflowTaskOutcome,
};
use durable_workflow::{AvroValue, Client, Result, Worker, WorkerInterceptor};

struct AuditLog;

impl WorkerInterceptor for AuditLog {
    fn execute_workflow_task<'a>(
        &'a self,
        context: &'a WorkflowTaskInterceptorContext,
        next: WorkflowTaskNext<'a>,
    ) -> InterceptorFuture<'a, Result<WorkflowTaskOutcome>> {
        Box::pin(async move {
            let outcome = next.run().await;
            match &outcome {
                // The commands are new for this task even when it replayed
                // history first. A retry of a failed task has attempt > 1.
                Ok(outcome) => tracing::info!(
                    workflow_id = context.workflow_id(),
                    task_id = context.task_id(),
                    attempt = context.attempt(),
                    commands = outcome.commands().len(),
                    "workflow task completed"
                ),
                Err(error) => tracing::warn!(%error, "workflow task failed"),
            }
            outcome
        })
    }

    fn execute_activity(
        &self,
        context: ActivityInterceptorContext,
        next: ActivityNext,
    ) -> InterceptorFuture<'_, Result<AvroValue>> {
        Box::pin(async move {
            let activity_type = context.activity_type().to_owned();
            let attempt = context.attempt();
            let result = next.run(context).await;
            tracing::info!(%activity_type, attempt, ok = result.is_ok(), "activity attempt");
            result
        })
    }
}

# fn configure(client: Client) {
let worker = Worker::new(client, "orders").interceptor(AuditLog);
# let _ = worker;
# }
```

Interceptors run in registration order. The first one registered is the
outermost: it runs first before the task and last after it. Each hook must call
`next` to continue the chain; the innermost `next` runs the SDK's own handling.
Errors from the task pass back out through every interceptor unchanged unless
an activity or query interceptor deliberately handles them. Activity
interceptors can change arguments with `context.with_args(..)` and transform
results, and activity and query interceptors may answer without calling `next`.
Built-in `ExecutionTelemetry` spans stay outermost around the whole chain.

Workflow-task interceptors cannot change what a workflow records:

- `next.run()` takes no input, so the task always runs as received.
- The worker submits exactly the commands the workflow produced. The outcome is
  a read-only view of them.
- If the task fails, the worker reports that failure even when an interceptor
  returns `Ok`. Interceptors see it as `Error::WorkflowTaskFailed`, a read-only
  description with `.kind()`, `.message()` and `.debug()`; the worker keeps
  the original error.
- An interceptor error after the task succeeded, returning or failing without
  running `next`, or dropping the task partway fails the workflow task with
  `Error::WorkflowTaskInterceptor`. Nothing is recorded and the Server retries
  the task. The workflow does not fail. With cooperative cancellation enabled,
  a replay dropped partway (possibly during a cancellation delivery) is not
  reported: the poll returns the error and the task's lease expires.
- Interceptors run on every workflow task. `context.replay_state()` is
  `Replaying` when the task re-ran commands committed by earlier tasks before
  new execution, and `Executing` for a task with no committed history. The
  worker never resubmits replayed commands, so an outcome's commands are always
  new for that task: audit every successful outcome, whatever the replay
  state. If a task fails after an interceptor observed it, its retry can
  repeat the same outcome; `context.attempt()` above 1 identifies a retry.

Update-validation interceptors cannot change whether an update is accepted:

- `next.run()` takes no input, so the validator always runs on the task as
  received, and the worker sends the validator's own approval or rejection.
  The outcome is a read-only view: `is_approved()`, `is_rejected()`,
  `is_worker_failure()`, `reason()` and `rejection()`.
- An interceptor error, returning or failing without running `next`, or
  dropping the validation partway makes the worker report
  `update_validation_worker_failed` instead. The update is not accepted, and
  the caller's retry with the same request id asks the validator again.
- The context carries the worker, task queue, namespace, validation task id
  and attempt, workflow id, run id, workflow type, update name and trace
  carrier.

The offline `WorkflowEnvironment` runs activity interceptors registered on the
worker it wraps. It has no workflow or query tasks, so those hooks do not run
there.

## Schedules

`Client::create_schedule` creates a schedule that starts a workflow from cron
expressions or intervals, and returns a `ScheduleHandle`. The handle
describes, updates, pauses, resumes, triggers, backfills, reads the history of
and deletes it. `Client::schedule_handle` addresses an existing schedule and
`Client::list_schedules` pages through them. The Go, PHP, Python and
TypeScript SDKs have the same client.

```rust,no_run
use durable_workflow::{
    Client, ScheduleAction, ScheduleOptions, ScheduleOverlapPolicy, ScheduleSpec,
    SearchAttributeUpdate,
};
# async fn create(client: &Client) -> durable_workflow::Result<()> {
let schedule = client
    .create_schedule(
        ScheduleOptions::new(
            ScheduleSpec::new().cron("0 2 * * *").timezone("Europe/Berlin"),
            ScheduleAction::new("reports.nightly", serde_json::json!({"region": "eu"}))?
                .task_queue("reports"),
        )
        .schedule_id("nightly-eu")
        .overlap_policy(ScheduleOverlapPolicy::Skip)
        .search_attributes(SearchAttributeUpdate::new().keyword("Region", "eu")?)?,
    )
    .await?;
schedule.pause(Some("maintenance window")).await?;
schedule.resume(None).await?;
# Ok(())
# }
```

The action's input is encoded like a start's input. Search attributes need
Native Server 3.71.0 or later and must be registered first; list them with
`ScheduleListOptions::query`, for example `Region = 'eu'`. A schedule ID that
already exists returns an error for which `is_schedule_already_exists()` is
true, and a missing one an error for which `is_schedule_not_found()` is true.

## Namespaces

`Client::create_namespace` creates a namespace, and `describe_namespace`,
`list_namespaces`, `update_namespace`, `set_namespace_external_storage` and
`delete_namespace` administer it. Each takes the namespace by name, whichever
namespace the client itself uses. Listing and describing work with any client
credential, and the others need an admin one. The Go, PHP and Python SDKs have
the same methods.

```rust,no_run
use durable_workflow::{Client, CreateNamespaceOptions, NamespaceUpdate};
# async fn administer(client: &Client) -> durable_workflow::Result<()> {
let billing = client
    .create_namespace(
        "billing",
        CreateNamespaceOptions::new()
            .description("Billing workflows")
            .retention_days(90)
            .max_workflow_run_timeout_seconds(86_400),
    )
    .await?;
println!("{} keeps history {:?} days", billing.name, billing.retention_days);

client
    .update_namespace(
        "billing",
        NamespaceUpdate::new()
            .retention_days(30)
            .clear_max_workflow_run_timeout(),
    )
    .await?;
# Ok(())
# }
```

`NamespaceUpdate` changes only the settings you set. A name in use returns an
error for which `is_namespace_already_exists()` is true, and an unknown one an
error for which `is_namespace_not_found()` is true.

`delete_namespace` deletes everything in the namespace, including open
workflows, and can't be undone. Its `NamespaceDeletion` counts the deleted
records, and the stored payloads the Server has yet to delete.

## Schedule origin

A run started by a schedule can read the fire that started it with
`ctx.schedule_origin()`. It returns a `ScheduleOrigin` with the `schedule_id`,
the `occurrence_time` the scheduler evaluated (RFC 3339, as recorded) and the
`trigger_number`, or `None` for a run that no schedule started. The value comes
from the run's `ScheduleTriggered` history event, so it is available on the
first workflow task and identical on replay.

Use `occurrence_time` to pick the window a scheduled workflow processes. For a
tick it is the jittered fire time. For a backfill it is the enumerated past
occurrence. It is not the run's start time, so it does not drift with scheduler
delay:

```rust,no_run
# use durable_workflow::{Client, Error, Worker, json};
# fn configure(client: Client) {
let mut worker = Worker::new(client, "reports");
worker.register_workflow("reports.daily", |ctx, _input| async move {
    let window_end = ctx
        .schedule_origin()?
        .and_then(|origin| origin.occurrence_time)
        .ok_or_else(|| Error::Codec("start this workflow from a schedule".into()))?;
    ctx.activity("reports.build", json!([window_end])).await
});
# }
```

`occurrence_time` is `None` for a manual trigger, which records no occurrence.
A continue-as-new successor keeps its predecessor's origin when the Server
copies `ScheduleTriggered` into it (native Server 3.5.0 and later).

## Name a child workflow

By default the Server assigns a child workflow's ID. Give the child a
business-derived ID with `ChildWorkflowOptions::workflow_id`, so other code
can signal, query or describe it without reading the ID from the parent:

```rust,no_run
# use durable_workflow::{json, ChildWorkflowOptions, Worker};
# fn configure(worker: &mut Worker) {
worker.register_workflow("orders.parent", |ctx, input| async move {
    let order = input[0].as_str().unwrap_or_default().to_string();
    let shipment = ctx
        .start_child_workflow(
            "orders.ship",
            ChildWorkflowOptions::new("shipping").workflow_id(format!("{order}-shipment")),
            json!([order]),
        )
        .await?;
    Ok(json!({"shipment": shipment.child.workflow_id, "result": shipment.result}))
});
# }
```

The ID follows the client start rule: 1 to 128 ASCII letters, digits or
`._:-`, and not `.` or `..`. Any other ID is refused with
`Error::InvalidChildWorkflowOptions` before anything is sent. The child runs in
the parent's namespace and keeps the ID across retries and continue-as-new;
the Server still generates each run ID. Parallel group members take the same
option.

The Server must advertise `child_workflow_explicit_id`, as Native does.
Otherwise the call returns `Error::ChildWorkflowExplicitIdUnavailable`,
nothing is sent, and the worker fails the workflow task rather than the run.
An ID that already names a workflow in the namespace, open or closed, is
refused with HTTP 409 `child_workflow_id_unavailable`: the Server rolls back
the whole workflow task completion, so nothing is recorded. The worker fails
that workflow task with reason `child_workflow_id_unavailable` and keeps
running, and the run stays open while its retried task meets the same
conflict. Use IDs that are unique to the call.

The Server records the requested ID as `requested_child_id` on
`ChildWorkflowScheduled`. Replay compares it with the code's ID, so adding,
removing or changing the ID of a child that history already records fails
with `child_workflow_id_changed`. Guard such a change with a patch.

## Signal another workflow

`ctx.signal_external_workflow(workflow_id, signal_name, args)` signals another
workflow in the same namespace as a durable workflow command. The Server
records `ExternalSignalRequested` in the sender's history, delivers the signal
in the same transaction and records the outcome beside it. Awaiting the call
returns an `ExternalSignalResult`. Replay reads the recorded outcome and never
sends the signal again. Add `.run_id(run_id)` to signal only one run of the
target; without it the signal goes to the instance's current run.

```rust,no_run
# use durable_workflow::{Client, ExternalSignalOutcome, Worker, json};
# fn configure(client: Client) {
let mut worker = Worker::new(client, "orders");
worker.register_workflow("orders.approve", |ctx, _input| async move {
    let sent = ctx
        .signal_external_workflow("order-42", "approve", json!(["manager"]))
        .await?;
    match sent.outcome {
        ExternalSignalOutcome::Delivered => Ok(json!("approved")),
        // target_not_found, target_closed or rejected, with a stable reason
        // such as instance_not_found, run_not_active or unknown_signal.
        _ => Ok(json!({"not_delivered": sent.outcome.as_str(), "reason": sent.reason})),
    }
});
# }
```

A failed delivery is a returned value, not an error: `outcome` is
`TargetNotFound`, `TargetClosed` or `Rejected` and `reason` names why, so
workflow code decides what to do. A delivered result carries the target run,
the command and signal it recorded, and `retained: true` when the same command
key had already been delivered. Arguments are encoded like child-workflow
arguments.

The call returns an error only for an invalid target or signal name
(`Error::InvalidExternalSignal`, checked in workflow code before any command is
emitted: a signal name must not be blank or contain a control character, and is
at most 191 characters and 255 bytes, as the Server requires), for replay that no longer matches history (a
different target, run, signal name or arguments at the recorded sequence is
`Error::NonDeterministicReplay`), and for a Server that does not advertise the
`signal_external_workflow` command. The Worker reads that advertisement from
each workflow poll's `server_capabilities`. Without it the call returns
`Error::SignalExternalWorkflowUnavailable` before anything is submitted. If the
workflow returns that error, the Worker fails the workflow task, not the run.
Native Server 3.15.0 and later advertise the command (Server #1134); published
PHP Server 2.x does not.

## Repair a stuck run

`Client::repair_workflow` asks the Server to recover the current run of a
workflow whose next workflow task is missing, overdue or blocked, for example
after a worker leased a task and disappeared. The Server creates or
redispatches that task and records `RepairRequested` in the run's history; it
never changes recorded history or reruns completed work.

```rust,no_run
# async fn recover(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
let receipt = client.repair_workflow("order-42").await?;
match receipt.outcome.as_deref() {
    Some("repair_dispatched") => println!("a task was dispatched again"),
    Some("repair_not_needed") => println!("the run could already make progress"),
    other => println!("repair answered {other:?}"),
}
# Ok(())
# }
```

`repair_workflow_run(workflow_id, run_id)` repairs only that run, and refuses
with `historical_run_command_rejected` once it is no longer current, for
example after continue-as-new. `WorkflowHandle::repair` and
`repair_selected_run` do the same from a handle. A closed run is refused with
`run_not_active` and an unknown workflow with `instance_not_found`. Refusals
are `Error::WorkflowCommandRejected` with `WorkflowCommandKind::Repair`, the
HTTP status, the reason and the Server's body.

## Inspect a run's activities

Use `Client::get_run_activities(workflow_id, run_id)` next to the selected run's
description to inspect its activities, attempts and last heartbeat:

```rust,no_run
# async fn inspect(client: durable_workflow::Client) -> durable_workflow::Result<()> {
let description = client.describe_workflow_run("workflow-id", "run-id").await?;
let view = client.get_run_activities("workflow-id", "run-id").await?;
println!("run status: {}", description.status.as_deref().unwrap_or("unavailable"));
for activity in view.activities {
    println!(
        "activity {:?}: status {:?}, attempts {:?}, last heartbeat {:?}",
        activity.activity_type,
        activity.status,
        activity.attempt_count,
        activity.last_heartbeat_at,
    );
}
# Ok(())
# }
```

The result belongs to that exact run in the client's namespace. Optional
metadata stays `None` when unavailable; zero attempts and `false` flags remain
explicit values. An omitted attempt list is distinct from an empty list.
Unsupported, diagnostic and future status strings are preserved, and unknown
response fields remain in each model's `raw` map. Heartbeat progress retains its
structured JSON types. Attempt flags describe the received snapshot and do not
grant worker authority. This read does not fetch or decode workflow payloads.
A handle with a selected run also offers `WorkflowHandle::get_activities()`;
it refuses a missing run ID instead of following the instance's current run.

## Workflow lists and complete run history

`Client::list_workflows(WorkflowListOptions)` and
`Client::get_workflow_history(workflow_id, run_id, WorkflowHistoryOptions)`
each return **one page**. Inspect `next_page_token` to resume manually, or use
the lazy iterators for complete reads. These methods wrap the published Server
APIs and preserve their filters, validation and namespace scope; they add no
Server query fields or grammar.

For example, find an open run by a registered keyword search attribute:

```rust,no_run
use durable_workflow::WorkflowListOptions;
# async fn find(client: durable_workflow::Client) -> durable_workflow::Result<()> {
let mut matches = client.iter_workflows(
    WorkflowListOptions::new()
        .workflow_type("payments")
        .status("running")
        .query("OrderRef = 'order-42'")
        .page_size(2),
);
match (matches.next().await?, matches.next().await?) {
    (Some(run), None) => println!("open run: {} / {}", run.workflow_id, run.run_id),
    (None, _) => println!("no open run"),
    _ => println!("multiple open runs; refine the query"),
}
# Ok(())
# }
```

The Server's `status=running` filter selects the active **status bucket**,
including runs whose raw status is `pending` or `waiting`. `WorkflowSummary`
preserves `status`, `status_bucket`, `is_terminal`, search attributes and unknown
metadata in `raw`. Search attributes do not impose a uniqueness constraint.
Create the client with the intended namespace before constructing the iterator;
the same namespace and filters are retained across every opaque token.

Read an entire selected run without loading every page at once:

```rust,no_run
use durable_workflow::WorkflowHistoryOptions;
# async fn audit(client: durable_workflow::Client) -> durable_workflow::Result<()> {
let mut events = client.iter_workflow_history(
    "payment-42", "selected-run-id", WorkflowHistoryOptions::new().page_size(100),
);
while let Some(event) = events.next().await? {
    println!("{}", event.event_type);
}
# Ok(())
# }
```

Similarly, `iter_workflows(options)` yields each `WorkflowSummary` through
`next().await`. Both iterators also provide `into_stream()` for standard
`futures_util::TryStreamExt` consumers; pin the returned stream before polling.
Constructing an iterator performs no I/O. It fetches only when
the current page is exhausted, holds one page, and ends on a null or empty
continuation token. Empty pages with a continuation are followed. Repeated or
cyclic tokens produce `Error::Pagination` using bounded token state. A page
failure is returned with its original typed error; that iterator then ends.
Handle the error rather than treating a partial read as a complete result.

Iterating history keeps the original workflow/run identity and does not follow
continue-as-new into another run. It enumerates available history rather than
subscribing indefinitely. History payloads retain their wire envelopes and
lossless event metadata. For offline replay, use the existing
`Client::export_workflow_history` and `testing::WorkflowHistory::from_export`
instead of passing a partial page to the replay API.

Published Server 2.11 defaults to 50 list rows (maximum 200) and 100 history
events (maximum 1,000) per page. Page sizes are sent unchanged for Server
validation. Stop the iterator when you have enough results, choose an appropriate
page size, and bound work with your application's timeout. List pagination
inherits the Server's ordering/consistency contract; it does not add snapshot
isolation while runs change concurrently. See the read-only
[`workflow_pagination` example](examples/workflow_pagination.rs).

## Examples

### Typed positional activity arguments

Activities receive a positional argument list. In Rust, pass a tuple to
`activity_typed` or `activity_typed_with_options` to set those positions. A PHP
activity with parameters `$orderId` and `$cents` receives the same values as
this call.

```rust,no_run
# async fn charge(ctx: &durable_workflow::WorkflowContext) -> durable_workflow::Result<()> {
let receipt: String = ctx
    .activity_typed("orders.charge", ("order-42", 500_u64))
    .await?;
# let _ = receipt;
# Ok(())
# }
```

If the recorded result cannot bind to the declared type (`String` here), the
call returns `Error::ResultDecoding`. The worker then fails the workflow task
with `payload_type_mismatch`, and an integer `sequence` when history records
one, even if the workflow handles that error. The run
stays open until a worker whose declared type accepts the result processes the
task again. To accept optional or variant results, declare a type that accepts
them, such as an `Option`, an enum or `AvroValue`.

Register the Rust activity with `register_typed_activity_args` to decode the
entire argument list. This is the corresponding call from a PHP service
workflow.

```php
$receipt = $context->activity('orders.charge', ['order-42', 500]);
```

The Rust activity reads the same positions.

```rust,no_run
# fn register(worker: &mut durable_workflow::Worker) {
worker.register_typed_activity_args(
    "orders.charge",
    |_ctx, (order_id, cents): (String, u64)| async move {
        Ok(format!("charged {cents} cents for {order_id}"))
    },
);
# }
```

For one argument whose value is a list, use `(vec![12_u64, 34],)` in Rust or
`[[12, 34]]` in PHP. A Rust activity registered with `register_typed_activity`
can receive this as `Vec<u64>`. With `register_typed_activity_args`, receive it
as `(Vec<u64>,)`. Rust workflow starts, child workflows and continue-as-new
also accept a one-element tuple for one list argument.

### Activity retry policies

`ActivityRetryPolicy::new(max_attempts).backoff_intervals(...)` preserves the
complete explicit list, including entries that the attempt budget will not use.
One attempt uses no retry delay. The server repeats the last entry when further
retries are allowed, while the attempt budget still limits execution. Replay
compares the complete stored list and the other known policy fields exactly;
changing an unused entry is also a policy change. The default remains one
attempt with an empty backoff list.

For generated backoff, `exponential_backoff(initial, coefficient, None)` selects
no maximum interval. Nine total attempts with an initial one-second delay and
coefficient two encode `1, 2, 4, 8, 16, 32, 64, 128` seconds. Pass `Some(maximum)`
to cap the intervals explicitly. The attempt budget and original schedule-to-close
deadline still bound retries; omission does not select a 60-second cap. Arithmetic
or protocol overflow returns `ActivityOptionsErrorKind::BackoffOverflow` during
validation. Replay preserves the recorded delay list. A cap that changes that
list also changes the policy compared during replay.

Activity handlers can use `ctx.activity_execution_id()` as the logical Server
activity key, stable across retries, and read its `workflow_id()` and `run_id()`.
These immutable optional accessors preserve the original claim. An older Server
can omit an ID; use an application business key in that case. Task IDs and attempt
IDs identify individual attempts and are not substitutes for a logical key.

```rust
# use durable_workflow::{json, Client, Worker};
# let mut worker = Worker::new(Client::builder("http://localhost:8080").build()?, "orders");
worker.register_activity("charge", |ctx, _| async move {
    let key = ctx.activity_execution_id();
    // Pass the available key (or an explicit business key) to your payment API.
    Ok(json!({"activity_key": key, "workflow": ctx.workflow_id(), "run": ctx.run_id()}))
});
# Ok::<(), durable_workflow::Error>(())
```

Worker-session activities expose the same received IDs. Inline local activities
expose their parent workflow/run IDs when present, but have no Server activity
execution ID before their command is recorded. Server-free activity/workflow
tests report no Server IDs. Use application business keys for those paths rather
than inferring a key from a task or attempt ID.

In a service activity, `ctx.retry_info()` exposes the original attempt number
and immutable Server retry snapshot. Use the configured budget for a final-attempt
fallback:

```rust
# use durable_workflow::{json, Client, Worker};
# let mut worker = Worker::new(Client::builder("http://localhost:8080").build()?, "orders");
worker.register_activity("charge", |ctx, _| async move {
    if ctx.retry_info().is_last_configured_attempt() == Some(true) {
        // Select a final-attempt fallback or record an application alert.
    }
    Ok(json!({"attempt": ctx.retry_info().attempt_number()}))
});
# Ok::<(), durable_workflow::Error>(())
```

`ActivityAttemptLimit::Bounded(n)` includes the first attempt. `Unlimited` requires
an explicit `max_attempts: null` in the received policy object. Omitted policies,
root null and missing or invalid limits are `Unknown`; `policy()` retains their
original JSON, including unknown fields. `is_last_configured_attempt()` returns
`None` for unknown metadata, `Some(false)` for unlimited, and checks whether the
original attempt has reached the bounded limit. A remaining budget does not
promise a retry: non-retryable failures, cancellation, workflow closure and elapsed
deadlines can end execution earlier. Local activities and direct `run_activity`
tests have no received Server snapshot and report unknown policy; fresh
`run_workflow` tests expose the modeled snapshot recorded in their history.

### Acknowledged activity checkpoints

A service activity claim can carry a read-only checkpoint from an earlier attempt
of the same logical execution. The Worker advertises `activity_heartbeat_resume`
and accepts its version-1 Server contract. `ctx.last_heartbeat_checkpoint()` returns
`Ok(Some(checkpoint))` for received details, `Ok(None)` when the supported claim
explicitly has no checkpoint, and `Err(ActivityHeartbeatResumeUnavailable)` when
support or the participating claim fields are unavailable. Older Servers, unknown
contract versions, inline local activities and Server-free tests are unavailable;
they do not invent an empty checkpoint.

`last_heartbeat_details()` and `last_heartbeat_at()` expose the same snapshot.
`checkpoint.details_as::<T>()` deserializes application JSON, while
`checkpoint.acknowledged_at()` retains a typed `jiff::Timestamp` and its fractional
precision. `heartbeat_resume_version()` and `checkpoint.contract_version()` refer
to the negotiated protocol; v1 supplies no checkpoint write-sequence number.

```rust
# use durable_workflow::{json, ActivityError, Client, Worker};
# use serde::Deserialize;
# #[derive(Deserialize)]
# struct Progress { next_item: u64 }
# let mut worker = Worker::new(Client::new("http://localhost:8080")?, "batch");
worker.register_activity("batch", |ctx, _| async move {
    let next_item = match ctx.last_heartbeat_checkpoint() {
        Ok(Some(checkpoint)) => checkpoint.details_as::<Progress>()?.next_item,
        Ok(None) => 0,
        Err(_) => return Err(ActivityError::new(
            "CheckpointUnavailable", "this activity requires acknowledged resume support"
        ).non_retryable(true).into()),
    };
    Ok(json!({"next_item": next_item}))
});
# Ok::<(), durable_workflow::Error>(())
```

The received snapshot stays immutable throughout the invocation. Calling
`heartbeat(...)` does not advance it, whether the write is acknowledged, rejected,
stale, or its response is uncertain. A later attempt receives whatever checkpoint
the Server retained; a lost response may follow a durable commit. Server v1
resumes only recorded non-null details. Receipt of a checkpoint does not atomically
commit an external business effect. Continue using stable application idempotency
keys, provider reconciliation and external fencing when effects can repeat.
Original retry policies and timeout budgets remain unchanged.

The [bounded batch example](examples/CHECKPOINTED_BATCH.md) uses these accessors
and a synthetic provider receipt store to explain failures around external commit
and checkpoint acknowledgement. Its source tests are separate from published
worker-loss qualification.

Activity handlers can return an application-defined failure type with
`ActivityError`. The same type, message and retry marker are reported for remote
and local activities, including cooperative workers:

```rust
use durable_workflow::{ActivityError, Worker};
# fn register(worker: &mut Worker) {
worker.register_activity("charge", |_, _| async {
    Err(ActivityError::new("PaymentDeclined", "card declined")
        .non_retryable(true)
        .into())
});
# }
```

`ActivityError::new(...)` is retryable by default. An activity's
`ActivityRetryPolicy::non_retryable_error_types(["PaymentDeclined"])` also stops
retries when the returned type matches exactly. Setting `.non_retryable(true)`
stops retries regardless of that list. Workflow code receives the terminal
`Error::ActivityFailed` with its `exception_type`, `non_retryable` and attempt
number. Application types must contain 1 to 255 bytes and cannot be blank;
invalid types produce a non-retryable `ActivityFailureMetadataError`.

Other errors retain the generic `RustActivityFailure` type for remote execution
and `RustActivityError` for local execution. Use `ActivityError` when a retry
policy must match the same application failure in both modes.

### Failure report limits

Outgoing failure reports use a 64 KiB message budget, reserving 2 KiB for
published Server timeline prefixes, so message content including its marker is
at most 62 KiB. They bound stacks to 128 KiB and
combined serialized details, diagnostics and optional metadata to 64 KiB. The
complete encoded request is at most 1 MiB, including JSON escaping, markers,
identity and every other field, or less when a lower transport limit is known.
Oversized messages include a visible truncation marker. Existing
`diagnostics.sdk_failure_truncation` records original byte sizes and omitted
fields. Workflow/query-task schemas without diagnostics and plain command
messages carry original sizes and omissions in the message marker instead.
Small reports keep their original content. Incoming history is never truncated.

`Client::fail_activity_task_with_failure` and
`Client::fail_workflow_task_with_failure` accept the published Server failure
schema for low-level task consumers. Keep `details` as valid Avro envelopes or
runtime references. Oversized details are omitted whole and marked, never cut as
base64. Original type and retry flags are preserved. Claim identity is exact;
`Error::FailureReporting` refuses a report whose required data cannot fit.
This reporting failure does not decide the application's retry outcome.

Local failures are bounded before returning to workflow code, with the published
Server's whitespace/NUL trimming applied to the observed outcome. The final request
check never rewrites already observed local messages or unrelated business
payloads; if those fixed inputs cannot fit, reporting refuses explicitly.

### Portable activity failure causes

An activity can describe why it failed with a chain of portable causes that
any SDK's workflow can read. Put `FailureCause` values in the Rust source
chain below the `ActivityError` the activity reports:

```rust,no_run
use durable_workflow::{ActivityError, Error, FailureCause};

fn ledger_failure() -> Error {
    ActivityError::new("ledger.limit_exceeded", "The ledger limit was exceeded")
        .with_source(
            FailureCause::new("ledger.storage_busy", "Storage busy")
                .with_source(FailureCause::new("ledger.connection_reset", "Connection reset")),
        )
        .into()
}
```

The worker sends `failure.causes` only when the Server advertises
`activity_failure_cause_chain` version 1 (Native with
`DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`). The list is immediate cause first
and excludes the reported layer. It stops at the first link that is not a
`FailureCause`, after the advertised maximum number of causes, at the first
cause whose type or message is empty, whitespace only, contains U+0000 or is
longer than its advertised UTF-8 byte limit, and before the first cause that
would make the compact JSON list larger than its advertised size. Strings are
never trimmed or truncated, and an empty list is not sent. Causes never change
the reported type, message, details or `non_retryable` flag, and retry
policies do not match them. If the Server answers
`activity_failure_causes_reader_unavailable` (a workflow worker on the queue
cannot read causes) or `invalid_activity_failure_causes`, the worker logs it and
reports the same failure again without the list.

Workflow workers register `activity_failure_cause_chain_reader`, and workflow
code reads the list with `ActivityFailure::causes()`. A worker that the Server
refuses a cause-bearing history page (`activity_failure_causes_reader_required`)
fails that workflow task instead of retrying the page.

A run with causes is exported with
`Client::export_portable_workflow_history`, which requests the
`durable-workflow.portable.history-export` revision-1 envelope and verifies its
four members and integrity. Replay it with
`WorkflowHistory::from_portable_export`. `Client::export_workflow_history`
gets HTTP 409 `history_export_portable_envelope_required` for such a run.

### Workflow task completion size

A workflow task's commands travel to the Server in one completion request.
The SDK reads the optional `limits.max_workflow_task_completion_bytes` from
Server discovery for the completion's encoded JSON request size. Each command's
arguments still obey the per-payload limit. An explicit positive aggregate cap
allows individually valid values to remain in one inline batch when namespace
payload storage is unconfigured, disabled or unsupported. Configured storage
retains its upload and lease checks.

Without that discovery field, the planner conservatively uses the ordinary
request cap. It can require external storage for an aggregate above that cap
even if the Server would accept the batch inline. The field's publication and
installed fan-out qualification are tracked in
[Server #1136](https://github.com/durable-workflow/server/issues/1136) and
[SDK #254](https://github.com/durable-workflow/sdk-rust/issues/254).

A completion above the Server's aggregate allowance is refused with HTTP 413,
`reason: "payload_too_large"` and `limit_kind: "workflow_task_completion_bytes"`.

Automatic structural failure requires the HTTP 413 to reach the worker. A
current native Server transport defect can close an over-limit request before
that response is read. In that case the SDK reports a transport error, and the
run is not yet guaranteed to fail structurally. Follow the
[aggregate transport correction](https://github.com/durable-workflow/server/issues/1136)
and [published fan-out acceptance](https://github.com/durable-workflow/.github/issues/228)
before relying on automatic recovery from an over-limit completion.

When the typed refusal reaches the SDK, it is a structural limit. It
never resends the oversized completion. `Client::complete_workflow_task` returns
`Error::WorkflowTaskCompletionTooLarge`, which carries the Server's `limit`, the
encoded request `size` the SDK sent, and the Server's message. A `Worker`
completes the same task once with a non-retryable `fail_workflow` command whose
message starts with `Structural limit exceeded: workflow_task_completion_bytes:`
and names both sizes, so the run fails with failure category
`structural_limit` instead of retrying the task forever or parking the run. The
failure's exception properties record `structural_limit_kind`,
`structural_limit_value` (the request size) and `structural_limit_configured`
(the limit); the Server's message is not copied into workflow history.
Other 413 responses and 5xx responses are unchanged.

To stay under the limit, split the fan-out into smaller batches across workflow
tasks, move groups of work into child workflows, or continue as new; offload
large payloads with external payload storage.

The Server records a completion in one history transaction, bounded by its
`history_transaction_size` (events), `history_transaction_bytes` and
`history_transaction_rows` structural limits. `ActivityScheduled` events repeat
their arguments, so a fan-out within the completion size can still exceed a
lowered `DW_V2_LIMIT_HISTORY_TRANSACTION_BYTES`. Native Server 3.13.0 defaults
that budget to four times the completion size limit and refuses a completion
over it with HTTP 409 `history_transaction_limit_exceeded`, naming `limit_kind`,
the measured `current_value` and the `configured_limit`; nothing is recorded.
`Client::complete_workflow_task` returns `Error::WorkflowTaskHistoryLimitExceeded`
for that refusal (and for `completion_budget_exceeded`), and a `Worker` handles
it like the 413 above: one non-retryable `fail_workflow` whose message starts
with `Structural limit exceeded: <limit kind>:`, with the same
`structural_limit_*` exception properties in the limit's unit. Replaying the
recorded failure produces the refused commands again; it is not a replay block,
and `testing::WorkflowEnvironment::replay` reports such a history as completed
rather than as a divergence.
`tests/history_limit_server.rs` checks this against published native Server
3.13.0 with a lowered budget. Other 409 responses are unchanged.

### Local activities

Enable inline local execution with `Worker::new(client, queue).local_activities(true)`.
Register the callback with the ordinary activity registration methods, then call
`ctx.local_activity(...)`, `local_activity_typed(...)` or
`local_activity_avro_value(...)` from workflow code. `LocalActivityOptions` sets
bounded retries and start-to-close, schedule-to-close and heartbeat timeouts.

Local activities run in the workflow worker and bypass the activity queue.
Server records their attempts, heartbeat details and terminal result. Committed
results replay without running the callback. A worker lost before completion is
acknowledged can execute the callback again, so external effects must be idempotent.

Callbacks must yield to Tokio. Timeout or lost workflow lease drops the async
callback without requiring application heartbeats. Blocking work needs separate
process supervision. Inline local execution and cooperative prepared local
supervision use separate worker profiles. Registration rejects combining them.
Database-generated execution and failure IDs become available after Server
commits history. Use the failure kind, timeout kind and attempt number to branch
during fresh execution, rather than testing whether an ID has been assigned.

Available since SDK 3.1.0. Default workers keep local execution disabled.
Opted-in workers negotiate their local capability during registration.

### Worker sessions

Enable `Worker::worker_sessions(true)` and declare the resource requirements that
the worker actually satisfies with `capabilities(...)`. Route a remote call with
`ctx.activity(...).in_worker_session(options)` and use `.typed::<Output>()` or
`.avro_value()` for its result. A parallel group's `in_worker_session(...)` applies
the same routing to each activity leaf.

Server creates a session on the first admitted activity. After registration,
`worker.worker_session(options)` also provides an explicit shared handle for
`create()`, `renew()` and `close(reason)`. `ActivityContext::worker_session()` exposes
the current handle. Heartbeats renew the holder lease without extending the
absolute TTL. Graceful worker shutdown drains activities and closes held sessions
before deregistering.

`lease_seconds(...)` bounds holder authority and `ttl_seconds(...)` bounds the
session's total lifetime. Reacquisition retains the original TTL deadline. Renew
the handle explicitly while keeping an idle resource alive. Activity heartbeats
also renew the lease. An async callback is dropped when its locally observed lease
or TTL ends, even without application heartbeats. Callbacks must yield to Tokio.

Set `max_concurrent_worker_sessions(...)` to bound the worker's session registry
and `max_concurrent_activities(...)` on the options to bound each session's activity
concurrency. Uncreated or failed handles release their local slot when dropped.
An admitted session keeps its slot while its holder lease is active.

Session memory is process-local. A replacement holder must rebuild its resources,
and an interrupted activity can execute again. Use idempotency and attempt fencing
for external side effects. Committed results replay from history without rebuilding
resources or rerunning callbacks. Changing recorded session options fails replay.
Local activities cannot use session routing.

The runnable session example uses a real process-local cache and prints its resource
generation. Use Server 2.5.1 / Native 2.4.1 for session history and original TTL
preservation. Session support starts with SDK 3.2.0.

### Bounded sticky execution

Enable a durable-history cache explicitly on a Worker:

```rust,no_run
use durable_workflow::{Client, Result, StickyCacheOptions, Worker};
use std::time::Duration;

fn configure(client: Client) -> Result<Worker> {
    Worker::new(client, "rust-workers")
        .build_id("orders-v1")
        .sticky_cache(StickyCacheOptions::new(32)
            .max_history_bytes(8 * 1024 * 1024)
            .ttl(Duration::from_secs(60)))
}
```

Caching is disabled by default. A positive capacity opts in, and zero disables it.
The defaults are 16 MiB of retained encoded history and a 300-second TTL. Set
whole-second TTLs between 1 and 3600 seconds. Registration must confirm the worker,
queue, namespace, build and sticky capability before it can poll with caching.
Use Server 2.5.10 or newer. SDK support starts with 3.4.0.

The cache retains immutable wire histories, never live workflow instances or
session resources. Replays decode a fresh snapshot. Entry and encoded-byte bounds
use LRU eviction, and reads do not extend expiry. Decoding, replay, keys and cursor
metadata use additional memory. Size the cache within your worker's memory budget.

A warm replay validates the inline prefix and fetches the retained tail cursor
under the current task's lease and attempt. Missing, expired, changed or invalid
entries fall back to complete durable history. Worker replacement needs no cache
transfer. Committed side effects replay, and cancellation delivery remains governed
by canonical Server history. Terminal completion and worker shutdown clear entries.

`worker.sticky_cache_metrics()` reports hits, misses, evictions, forced cold
replays, retained entries and encoded history bytes. This reduces history fetching
for warm runs. Measure CPU, memory and completion rate with your own workloads.

An explicit `build_id(...)` pins new runs to that deployment build. A different
build cannot take an existing pinned run. Omit it to retain unversioned routing.
The runnable example below prints its result and cache counters.

### Deploying workflow patches

Use a stable change ID with `ctx.patched(...)` or `ctx.get_version(...)` to
preserve deployment decisions through replay. An old unmarked history selects
the legacy version `-1` if the next durable operation was already recorded.
New executions record one decision per change ID, even when code asks again.

Some older workers recorded a marker for every repeated call. Rust replays
consistent markers at their original positions, retaining the recorded history
and timestamps. Keep those call boundaries, or replace them with
`ctx.deprecate_patch(...)`, while such histories remain active. Replay consumes
one matching historical marker per call and never skips an intervening activity,
timer or side effect. Conflicting recorded versions and unsupported current
ranges remain replay errors.

For a staged rollout on Native Server, declare the patch when configuring the
worker and keep both branches in the workflow.

```rust,no_run
use durable_workflow::{Client, Worker};
# fn configure(client: Client) -> durable_workflow::Result<Worker> {
let worker = Worker::new(client, "orders")
    .supported_patch_ids(&["pricing-v2"])?;
# Ok(worker)
# }
```

1. Stage `pricing-v2` on the enrolled queue. Deploy workers that declare it
   and use `ctx.patched("pricing-v2")?` to select the new branch. When the
   queue is mixed, a fresh decision follows the legacy branch without
   writing a marker. When the queue is ready and inactive, it records
   the legacy decision.
2. Activate the change on that queue once all live workflow pollers support
   it. Subsequent ready claims can record the new branch. Existing histories
   replay their recorded decisions across worker restarts. The worker
   releases a claim with a staged marker it does not support so a compatible
   worker can resume it.
3. Use the version-usage view to check for open runs that still need the legacy
   branch. Keep `ctx.deprecate_patch("pricing-v2")?` at the original decision
   site when retiring the branch, and remove that marker call after the
   histories that need it have aged out of the replay window.

The worker negotiates protocol 1.24 and staged patches at registration. For a
server that does not acknowledge the capability, the worker uses its existing
protocol and keeps declared, unmarked changes on the legacy branch. See the
[staged patch control-plane and replay contract](https://github.com/durable-workflow/workflow/blob/main/docs/architecture/staged-workflow-patches.md).

#### Check open runs before removing a version branch

`Client::workflow_version_usage` reports which open runs of a workflow type
recorded a version of one change ID below a proposed minimum. Each run is
`Legacy` (it still needs an older branch), `Current`, or `Unknown`, with an
`unknown_reason` such as `MarkerAbsent`. Keep a branch while any run is
legacy or unknown. Each call reads one page; follow `next_page_token` with
the same filters.

```rust,no_run
# async fn check(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::VersionUsageOptions;

let page = client
    .workflow_version_usage(VersionUsageOptions::new("orders.checkout", "pricing-v2", 2))
    .await?;
println!(
    "{} legacy, {} unknown of {} open runs",
    page.counts.legacy, page.counts.unknown, page.counts.total
);
# Ok(())
# }
```

It needs a Server that advertises `workflow_version_usage`, such as Native
3.12.0 or later, and an operator or admin token; otherwise it returns
`Error::WorkflowVersionUsageUnavailable`. The read is live, not a
deployment fence: runs that start, close or record a decision between pages
change the counts.

#### SDK behavior flags

An SDK behavior flag lets a later SDK release change how the SDK itself replays
a run, such as the order it records commands in, without breaking runs that
started under the old behavior. A worker that records a flag adds a
`SdkBehaviorFlagsActivated` event when it completes a turn, and the flag
applies to every later turn of that run. Workflow code never reads flags.

A worker that declares supported patch IDs, even an empty list, offers to read
flags at registration whenever the Server advertises
`sdk_behavior_flags_reader`. Native Server 3.46.0 and later advertise it. If
the Server accepts the turn profile but doesn't acknowledge the reader,
registration fails with `sdk_behavior_flags_reader_registration_mismatch`.
Native only sends flagged runs to workers that acknowledged the reader.

This release knows no flags yet. When a claimed turn carries a flag the worker
doesn't know, the worker releases the claim before any workflow code runs, with
reason `unsupported_sdk_behavior_flag`, so a worker that knows the flag can take
it. The run stays open. A query or update validation on such a run is refused
with the same reason. A history whose flag activations don't match the claim's
`effective_sdk_behavior_flags` fails the task as invalid history.

Offline, `WorkflowHistory::from_tracked_export` returns
`Error::UnsupportedSdkBehaviorFlag` with the flag ID and the first turn it
affects, before any workflow code runs. A prefix that ends at the turn that
recorded the flag still replays. History without recorded turns can't carry
flags, so the untracked entry points refuse an activation.

### Recovering from Server outages

`run` and `run_until` outlive transient Server outages by default, such as a
database failover. A transient failure is a connection refused, reset or timed
out; a 500, 502, 503 or 504 without a typed reason (an upstream or framework
error page, or an untyped JSON error such as `{"message":"Server Error"}`) or
with the generic reason `server_error` (the Server's answer when its database
is unavailable to authenticate a request); a 503 whose reason is
`storage_unavailable` or `backend_unavailable` (for example while native Server
warms up its storage); or any 5xx or 429 that says `retryable: true`. Every
worker loop treats these the same way: workflow, activity and query polls, the
worker heartbeat, registration, and task completion and failure reports. Poll and worker-heartbeat
retries keep going past `WorkerRetryPolicy.max_retries` for these, and a
retried poll keeps its original request ID. Within the budget they use the
policy's delays; beyond it every worker draws from the shared full-jitter
schedule below, so a fleet does not retry in step when the Server comes back.
An outage that has lasted 60 s is logged as a `tracing` error, then again
every 5 minutes while it continues; a success resets it. A transient that still escapes a
poll lane, a task settlement or registration is logged as a `tracing` warning
and retried after a wait drawn uniformly from `[0, min(4 s, 0.25 s * 2^(n-1))]`
for the n-th consecutive failure, the schedule shared by every Durable Workflow
SDK. Shutdown interrupts every wait and settles any poll response already in
flight.

When a 429 or 5xx answer carries `Retry-After` (delta-seconds or an HTTP-date),
every retry the worker schedules after it waits at least that long, capped at
30 s, instead of its shorter backoff. The advice is shared by the worker's
loops and cleared by the next successful answer.

A workflow-task completion or failure that hits a transient failure is resent
unchanged (the same serialized report, so the same task, lease owner and
attempt) within `WorkerRetryPolicy.max_retries`, using the policy's delays and
honoring `Retry-After`. If the Server had already recorded the first copy,
native Server answers the resend with its duplicate receipt
(`"recorded": false, "reason": "already_completed"`), or with the not-recorded
`task_not_leased` receipt for this task and attempt, and the task is settled.
Any other definitive refusal of a resend (for example a lease that expired
meanwhile) is treated like the original transient failure: the worker keeps
running and the Server redelivers the task when its lease ends. Task-offer 409
refusals and lease fencing are unchanged.

An activity completion, failure or `worker_lost` release that hits a
transient failure is resent unchanged with the same backoff while the
activity's lease lasts (a maintained lease keeps being renewed meanwhile). If
the Server had already committed the first copy, native Server 3.17 answers the
resend with `409 {"reason":"stale_attempt","recorded":false}` naming this
task, attempt and owner with every status `completed` (or `attempt_status`
`failed` for a failure); the worker counts that as its own recorded outcome. A
`stale_attempt` in any other state means the attempt was closed by something
else. When the lease runs out first, the worker logs a `tracing` error and the
Server settles the attempt.

A running worker's cluster-info reads (startup discovery and the payload
policy read before a report) retry a connection failure, timeout, 5xx or 429
the same way. Once a payload policy is known, an outage does not hold reports
back: the last-known policy is used and discovery is tried again 10 s later.
If the Server refuses a report as too large because it lowered its inline
limit, the worker rediscovers the policy, encodes the report again and resends
it once. A result that is still too large, or cannot be externalized, fails the
attempt as a non-retryable `ActivityResultTooLarge`; the worker keeps running.

On a poll, a worker heartbeat or registration, an explicit `retryable: false`,
other 4xx and typed protocol refusals (including a 5xx with a specific
`reason` other than those above) stop the worker: it emits a `tracing` error
event and returns the error. An error in one task doesn't, as the [next
section](#one-failing-task-doesnt-stop-the-worker) describes.
`.recover_transient_outages(false)` restores bounded retries, `run_once` remains
bounded in either mode, and `WorkerRetryPolicy.max_retries = 0` disables
retries. Keep a process supervisor for crashes.

**A token that stays refused stops the worker.** When the Server refuses a
request with 401 or 403, a running worker logs an error and tries again, so it
survives a short fault in a proxy or a token that is being changed. When one kind
of request has been refused for 5 minutes, `run` returns
`Error::WorkerTokenRefused`.

- Each kind of request counts by itself: workflow polls, activity polls,
  completions, heartbeats and so on. A worker whose heartbeats are refused stops,
  even if its polls succeed.
- Only an answer that shows an accepted token starts the 5 minutes again for that
  kind. A 5xx answer or a lost connection changes nothing.
- The error names the request's route and the status. It never contains the token.
- The result of an activity that is refused meanwhile is sent again while its
  lease lasts. `ActivityContext::heartbeat` returns the refusal to the activity.
- `Worker::refused_token_timeout` changes the time. `Duration::ZERO` stops at the
  first refusal.

At startup, a 401 or 403 stops the worker at once. So does every refusal with
`.recover_transient_outages(false)`.

### One failing task doesn't stop the worker

From 6.9.2, once `run` or `run_until` has claimed a task, an error or a panic in
that task fails or skips only that task. The worker logs it and polls again. It
stops only when the Server refuses the worker itself: its token for 5 minutes, its
registration or its protocol version.

| What goes wrong | What the worker does | What happens next |
| --- | --- | --- |
| An activity returns an error or panics | Fails the attempt | The activity's retry policy decides |
| Workflow code panics | Fails the workflow task | The Server retries it with a growing delay. Fix the code and deploy it, and the run continues |
| A query panics | Refuses the query, from 6.9.4 | The caller gets the panic's message at once |
| The Server refuses a workflow's commands, for example a queue name that is too long | Fails the workflow task | The same |
| The workflow's code no longer matches its history | Fails the workflow task | The run waits. Deploy matching code, then repair the run with `Client::repair_workflow` |
| The Server refuses to let the worker start an activity, or answers with something the worker can't use | Skips the attempt | The Server hands the activity out again later |
| The Server refuses the report about a task | Leaves the task | The Server hands it out again when its lease ends. It gives up on a query by itself |

Except for the first row, the log has an error with the text `the worker keeps
running`. It names the task and the reason and, unless a report was refused, also
the workflow ID and the run ID. Alert on it: a run that keeps failing doesn't show
up as a stopped worker.

`run_once` has no loop to protect. It returns these errors to its caller, and
doesn't catch a panic.

### Runnable examples

| Example | Demonstrates |
| --- | --- |
| [`hello_world.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/hello_world.rs) | Typed worker, workflow, activities, retries, and completion |
| [`activity_options.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/activity_options.rs) | Activity retry and timeout policies |
| [`local_activities.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/local_activities.rs) | Explicit local execution, retries, durable timers and remote work |
| [`worker_sessions.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/worker_sessions.rs) | Typed activity routing, holder-local resources and graceful session close |
| [`sticky_execution.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/sticky_execution.rs) | Opt-in bounded history, signal replay and cache counters |
| [`condition_search_attributes.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/condition_search_attributes.rs) | Durable conditions and typed search attributes |
| [`continue_as_new.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/continue_as_new.rs) | Bounded histories and continue-as-new |
| [`parallel_saga.rs`](https://github.com/durable-workflow/sdk-rust/blob/main/examples/parallel_saga.rs) | Deterministic parallel work and saga compensation |

### Client and worker metrics

The SDK implements the [shared SDK recorder contract](https://github.com/durable-workflow/.github/blob/7a91906ece5cd599175a2e08ebcc9c8bc667a6f6/sdk-metrics/README.md).
The default is a no-op. Supply an `Arc<dyn metrics::MetricsRecorder>` with
`increment(name, count, tags)` and `record(name, seconds, tags)` methods; the
client, its clones and newly constructed workers inherit the recorder.
`Worker::metrics_recorder` overrides worker poll/task observations while client
request observations retain the client's recorder. Recorders must be fast and
handle exporter failures locally. Unwinding recorder panics are isolated from
SDK results; process aborts and blocking exporters cannot be repaired by a hook.

Every observed client request, worker poll and claimed-task dispatch increments
its counter by one and records one nonnegative monotonic duration in seconds.
The paired recorder names are:

| Counter | Duration histogram |
| --- | --- |
| `durable_workflow_client_requests` | `durable_workflow_client_request_duration_seconds` |
| `durable_workflow_worker_polls` | `durable_workflow_worker_poll_duration_seconds` |
| `durable_workflow_worker_tasks` | `durable_workflow_worker_task_duration_seconds` |

Revision 2 also records `durable_workflow_worker_task_schedule_to_start_seconds`
for workflow and activity claims when the Server advertises
`claimed_task_ready_age`. It converts the Server's integer `ready_age_ms` to
seconds and uses only `task_kind` and `task_queue`, without a paired counter or
outcome label. A real zero is retained; missing, malformed or out-of-range
producer values are omitted. This measures Server eligibility-to-claim time,
without estimating missing values from the worker's clock.

Client tags are exactly `method`, `route`, `plane`, `status_code`, `outcome`.
Worker tags are exactly `task_kind`, `task_queue`, `outcome`. Reviewed route
placeholders exclude IDs, query strings, payloads and credentials; unknown paths
use `unknown`. Queue names are application-controlled: use bounded names rather
than a queue per run. The SDK's tests verify the exact vendored revision-2 JSON
from the pinned shared contract above.

One client observation includes its internal transport/storage-admission retries
and response/payload handling. Separate application/worker-managed calls remain
separate client observations. A lazy iterator observes each requested page, not
one operation for the whole iteration. Worker poll observations include managed
retry/backoff and distinguish `task`, `empty`, `backpressure`, `error`. Task
observations describe processing of workflow, activity and query dispatches:
`completed`, `failed` and `expired` do not assert a workflow's terminal state.
These are process observations, not durable counts, billing units or
schedule-to-start latency. Abrupt process loss can prevent a final observation.

Client outcomes include `ok`, `http_error`, `bridge_rejected`, `TransportError`,
`TimeoutError`, `SdkError` and `pending` (a cancelled future). A decimal HTTP
status is retained when observed, otherwise `status_code=none`. Language-specific
exception outcomes need not match Python names. Renaming an adopted name, type,
unit or tag key requires a major release; additions and new tag values are
announced in the changelog.

#### Prometheus export

Enable the optional adapter in your application:

```toml
[dependencies]
durable-workflow = { version = "=4.7.0", features = ["metrics-prometheus"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`metrics::PrometheusMetrics::new()` owns a dedicated registry backed by the
[official Prometheus Rust client](https://github.com/tikv/rust-prometheus/tree/v0.14.0).
Pass an `Arc` of it to `ClientBuilder::metrics_recorder`, and serve its
`encode()` bytes from your application's metrics route with content type
`text/plain; version=0.0.4`. The adapter installs no listener or global registry;
applications choose scrape authentication/network exposure, exporter resources
and shutdown. Counter exports append `_total`; histograms expose standard
bucket/sum/count series without changing the recorder contract. `registry()`
allows application-owned collection and additional metrics.

The [runnable example](examples/metrics_prometheus.rs) previews actual exported
health-request observations:

```bash
DURABLE_WORKFLOW_SERVER_URL=http://localhost:8080 \
DURABLE_WORKFLOW_AUTH_TOKEN=your-token \
cargo run --features metrics-prometheus --example metrics_prometheus
```

For OpenTelemetry, implement `MetricsRecorder` with the application's existing
meter: create count-unit (`1`) counters for `increment` and second-unit (`s`)
histograms for `record`, using the exact names and tags above. Provider,
aggregation, resource labels and exporter lifecycle stay with the application.

### Optional execution telemetry

Enable the `telemetry` Cargo feature and configure your application's
OpenTelemetry provider, exporter, sampling and bounded export timeouts before
constructing the worker. Configure the application's global W3C propagator
before making admission calls or starting workers:

```rust,no_run
# #[cfg(feature = "telemetry")]
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use durable_workflow::{Client, Worker};
use durable_workflow::telemetry::ExecutionTelemetry;
opentelemetry::global::set_text_map_propagator(
    opentelemetry_sdk::propagation::TraceContextPropagator::new(),
);
let client = Client::builder("http://localhost:8080").build()?;
let worker = Worker::new(client, "orders").telemetry(ExecutionTelemetry::new());
# Ok(())
# }
# #[cfg(not(feature = "telemetry"))]
# fn main() {}
```

The default build has no OpenTelemetry dependency. The optional feature needs
the API and official W3C propagators supplied by the OpenTelemetry SDK crate;
the application owns provider/exporter configuration and shutdown.
If the application already uses a composite propagator, retain its other
propagators and include W3C trace context. A missing propagator leaves task
spans independent even when the Server supports carriers. The SDK does not
replace the application's global configuration.
Servers without the exact optional capability use independent task traces.
When available, a valid run origin parents task spans; task-bound dispatch and
validated command/outcome contexts become links. The original poll identity,
generation and existing hydration, query and cooperative fences precede their
use. Missing or insufficient authority omits propagation without changing
business execution. Actual remote/local activity attempts have separate child
spans. Use the configured Server/SDK tuple qualified in
[Workflow #773](https://github.com/durable-workflow/workflow/issues/773).
Replay emits workflow work spans without pretending completed activities ran
again. No span stays open during durable waiting.

Configure admission/command clients with `client.with_telemetry(telemetry)` and
use existing `client.cluster_info().await` discovery during setup. Worker startup
can perform one bounded optional discovery; its failure does not refuse business
registration or add business retries. Only the exact supported
`worker_protocol.server_capabilities.observability_context` object enables
carriers. No mandatory protocol floor or Server version inference is added.
Caller capture precedes HTTP transport. Worker child/continue commands capture
their actual workflow scope before settlement and preserve business arguments
and request keys.

Official W3C propagation validates the agreed byte limits. Baggage defaults empty;
`with_baggage_allowlist` retains explicit keys only on run parents. Links never
carry baggage. Envelopes are bounded to 4096 bytes and at most 32 links. Malformed
metadata is ignored with fixed `discarded`/`filtered` span diagnostics. Use
`with_enabled(false)` to disable spans and propagation explicitly.

Use `telemetry::current_log_context()` in a logging adapter, or wrap an existing
OpenTelemetry logger provider in `telemetry::ExecutionLoggerProvider` before
passing it to your application's logging bridge. It adds bounded namespace,
worker, queue, task and available workflow/attempt IDs; trace/span IDs follow
the current application child span. Request IDs and log messages remain owned
by the application. The SDK installs no global logging bridge or provider.
Tokio contexts attach during each poll and restore on yield, completion, panic
and cancellation. Spawned application tasks must explicitly propagate their
context when that is intended. Export failures do not change business results;
applications must bound exporter I/O and drain their providers during shutdown.
Abrupt process death may lose spans; telemetry is not exactly-once delivery.

## Documentation

- [Rust SDK landing page](https://rust.durable-workflow.com/)
- [Generated API reference](https://rust.durable-workflow.com/durable_workflow/)
- [Rust SDK guide](https://durable-workflow.com/docs/polyglot/rust/)
- [Self-hosted Server guide](https://durable-workflow.com/docs/polyglot/server/)
- [Laravel for Rust integration](https://github.com/durable-workflow/sdk-rust/tree/main/integrations/laravel)
  and [Coming from Laravel workflows](https://github.com/durable-workflow/sdk-rust/blob/main/docs/coming-from-laravel-workflows.md)

## Nexus service calls

Await a catalog operation from workflow code with Avro arguments:

```rust,ignore
let reply = ctx.call_nexus_service("billing", "invoices", "create", invoice).await?;
let receipt: Receipt = reply.result.deserialize()?;
```

The default synchronous call waits for its committed result. Cold replay resumes
the original call without admitting it again. `NexusServiceOptions` selects a
target namespace, idempotency key, async mode or acceptance-only waiting. Async
and acceptance-only calls return the original admission, even when a terminal
result appears later. Committed failures use `Error::NexusOperationFailed`.
Calls currently run in the root workflow scope.

A call needs a Server that lists `start_service_operation` in its worker
`supported_workflow_task_commands`. The Worker reads that list from each
workflow poll's `server_capabilities`; cluster-info `capabilities.nexus` doesn't
count. Native Server doesn't list it yet (through 3.56.0). Against such a
Server, a call with nothing recorded returns `Error::ServiceOperationsUnavailable`
and nothing is sent. Workflow code can handle it and take another path:

```rust,ignore
match ctx.call_nexus_service("billing", "invoices", "create", invoice).await {
    Err(Error::ServiceOperationsUnavailable) => fallback(&ctx).await,
    reply => reply?.result.deserialize(),
}
```

If the workflow returns the error, the run fails once, non-retryable, with
exception type `ServiceOperationsUnavailable` and the message
`service_operations_unavailable: the connected runtime did not advertise
start_service_operation support.` A recorded call replays as before. The
refusal isn't recorded in history, so a run that handles it and continues
replays differently once the Server runs the command. To replay such a history
offline, use `WorkflowEnvironment::service_operations_supported(false)`.

Enable `Worker::nexus_cooperative_cancellation(true)` for cooperative service
waits. It enables ordinary cooperation and requires the installed Server to
advertise protocol 1.20, both cancellation capabilities and a `workflow_run`
binding. Cancellation reaches the original synchronous completion wait after
owned target cleanup, preserving the original request and cleanup deadline.
Use a cancellation shield for durable cleanup. See
[`examples/nexus_cooperation.rs`](examples/nexus_cooperation.rs) for caller and
target workers. Ordinary cooperative workers keep their existing registration
behavior when Nexus cooperation is disabled.

### Cancellation scopes

A cancellation scope groups activities, timers, child workflows and, on Native
Server 3.63.0 and later, signal and condition waits so that workflow code can
cancel them together while the rest of the workflow keeps running. Scopes need a cooperative worker
(`Worker::cooperative_cancellation(true)`) and a Server that advertises
`server_capabilities.cancellation_scopes` version 1: Native Server after
3.57.0. The worker reads the capability when it registers.

```rust,no_run
use durable_workflow::{
    json, CancellationPolicy, ChildWorkflowOptions, Error, Value, Worker,
};
use std::time::Duration;
# fn configure(worker: &mut Worker) {

worker.register_workflow("order", |ctx, _input| async move {
    let scope = ctx.open_cancellation_scope(false).await?;
    let work = scope.context();
    // Start the scope's work without waiting for it.
    let payment = ctx.start(work.activity("charge-card", json!([42])));
    let hold = ctx.start(work.sleep(Duration::from_secs(3600)));
    let shipping = ctx.start(work.start_child_workflow(
        "ship",
        ChildWorkflowOptions::new("shipping")
            .cancellation_policy(CancellationPolicy::TryCancel),
        json!([42]),
    ));
    scope.cancel(Some("customer withdrew"))?;
    match shipping.await {
        Err(Error::CancellationScopeRequested(cancelled)) => {
            let _ = cancelled.context.scope_id();
        }
        other => {
            other?;
        }
    }
    let _ = (payment.await, hold.await);
    // The workflow keeps running after its scope was cancelled.
    Ok(Value::Null)
});
# }
```

- `ctx.open_cancellation_scope(shield_parent)` opens a scope under the
  current one and returns a `CancellationScope`. Work started from
  `scope.context()` joins the scope. `ctx.cancellation_scope(shield_parent,
  body)` runs a body inside a new scope, and
  `ctx.current_cancellation_scope()` returns its handle there. Scopes nest. A
  scope opened with `shield_parent: true` is not reached by its parent's
  cancellation, which suits cleanup.
- `ctx.start(call)` authors an activity, timer, child workflow or wait call
  without waiting for its result. Await the returned `StartedCall` later.
- `scope.cancel(reason)` and `scope.cancel_with_cleanup_timeout(reason,
  timeout)` author `request_scope_cancellation`. The request is recorded when
  the workflow task completes. The Server then fences the scope's activities
  and timers, and asks its child workflows to cancel under their
  `cancellation_policy` (`TryCancel`, `WaitCancellationCompleted` or
  `Abandon`). On a later workflow task the scope call that the workflow is
  awaiting returns `Error::CancellationScopeRequested`, and replay raises it
  at the same call. Nothing is raised when the request is made.
- A run cancellation still reaches every unshielded scope. A scope belongs to
  one run: a continued run starts with none.
- After a scope's cancellation arrived, no new step starts in the scope. Each one
  returns the same `Error::CancellationScopeRequested` at once. Run cleanup after
  the scope, or keep a guard from `ctx.cancellation_shield()` alive. A step that
  starts under such a shield belongs to the nearest scope that isn't cancelled, or
  to the run. Timers stay in the cancelled scope as its cleanup. A workflow that
  tries more than 1,000 steps in a cancelled scope without other progress fails
  its task.
- **A step that the worker can't run isn't an error in your workflow.** The
  workflow task fails, the worker logs the reason, and the Server retries the
  task. The run goes on when a worker that can run the step takes it, or when you
  deploy workflow code without it. No error path and no saga compensation runs
  meanwhile. The next points name these steps.
- Local activities and Nexus calls can't join a scope. The task fails with
  `Error::CancellationScopeMemberRefused`
  (`cancellation_scope_member_not_supported: …`).
- An activity with `CancellationPolicy::Abandon` joins a scope when the
  Server's `cancellation_scopes.activity_cancellation_policies` lists
  `abandon` (Native 3.67.0 and later). On an earlier Server it is refused as
  above. See [Abandon activities in a scope](#abandon-activities-in-a-scope).
- Signal and condition waits join a scope when the Server's
  `cancellation_scopes.member_kinds` lists `signal_wait` and `condition_wait`
  (Native 3.63.0 and later). On an earlier Server they are refused as above.
  See [Signal and condition waits in a scope](#signal-and-condition-waits-in-a-scope).
- Without the capability, or on a worker without cooperative cancellation,
  opening a scope fails the task with `Error::CancellationScopeExecutionUnavailable`
  (`cancellation_scope_execution_not_supported: …`). Native Server 3.57.0 and
  earlier don't advertise it.
- An update handler can cancel a scope; a query handler can't. See below.

#### Signal and condition waits in a scope

On Native Server 3.63.0 and later, `wait_signal`, `wait_condition` and
`next_signal` called from a scope's context join the scope. The opening
command carries `cancellation_scope_id`, and a condition wait's timeout timer
joins the scope too.

```rust,no_run
use durable_workflow::{json, ConditionWaitOptions, Error, Worker};
use std::time::Duration;
# fn configure(worker: &mut Worker) {

worker.register_workflow("approval", |ctx, _input| async move {
    let scope = ctx.open_cancellation_scope(false).await?;
    let approval = ctx.start(scope.context().wait_signal("approve"));
    let ready = ctx.start(scope.context().wait_condition(
        ConditionWaitOptions::new("ready", "sha256:ready").timeout(Duration::from_secs(3600)),
        || Ok(false),
    ));
    scope.cancel(Some("no longer needed"))?;
    match approval.await {
        Err(Error::CancellationScopeRequested(_)) => {}
        other => {
            other?;
        }
    }
    let _ = ready.await;
    Ok(json!("done"))
});
# }
```

- The scope's cancellation closes each open wait with `SignalWaitCancelled` or
  `ConditionWaitCancelled` and cancels its timeout timer in the same step. The
  wait the workflow awaits returns `Error::CancellationScopeRequested`, and
  awaiting another cancelled wait of the scope returns it too.
- A wait that already had its result keeps it: a received signal, a satisfied
  or timed-out condition.
- A signal received for the wait just before the cancellation stays that
  wait's outcome, and the Server applies it to that wait on a later workflow
  task. The wait still returns the scope's cancellation, and the signal is not
  handed to another wait. `ctx.signals(name)` and `next_signal` still see it.
- A signal that arrives after the cancellation is never applied to the
  cancelled wait. It stays buffered for the run, as a signal that arrives with
  no open wait does, so `next_signal` returns it. `wait_signal` keeps its rule:
  it waits only for a signal delivered after its wait opens.
- Waits can sit in a scoped `parallel` group or a scoped `select`. When a scoped
  selection has resolved and workflow code awaits another member's handle after
  the scope is cancelled, the cancellation is delivered at that handle
  (`selection_handle`) when the Server's `delivery_call_kinds` lists it. A
  scoped `select` that is still waiting when its scope is cancelled returns
  `Error::CancellationScopeRequested`.
- The worker checks each delivery's `wait_cancellations` receipts against
  history. Replay recomputes each preparation's `wait_members` and their
  descriptor hashes from history, and refuses a wait whose scope, timeout or
  cancellation changed.
- A scoped condition wait doesn't use the condition resolution clock.

#### Abandon activities in a scope

On Native Server 3.67.0 and later, an activity started from a scope's context
with `CancellationPolicy::Abandon` joins the scope. It needs a finite
`schedule_to_close_timeout`, as any abandoned activity does. The scope's
cancellation doesn't stop it: the activity keeps running until its own
schedule-to-close deadline, and its outcome is recorded as usual.

- Awaiting the activity returns its outcome when history records that outcome
  before the scope's delivery (`CancellationScopeDelivered`), and
  `Error::CancellationScopeRequested` otherwise.
- An outcome recorded after the delivery wakes the run but never changes what
  the await returned. Replay returns the same result.
- If the run closes while the activity still runs, Native settles it with the
  run's close.

#### Cancel a scope from an update

An update handler's `QueryContext` reads the run's committed history.
`cancellation_scope_id()` names the scope of the operation the run is waiting
on, or returns `None` when that operation runs outside every scope.
`request_scope_cancellation(scope_id, reason)` and
`request_scope_cancellation_with_cleanup_timeout(scope_id, reason, timeout)`
request the cancellation of a scope this run opened:

```rust,no_run
use durable_workflow::{json, Worker};
# fn configure(worker: &mut Worker) {

worker.register_update("orders.ship", "stop_shipping", |ctx, _| async move {
    let scope = ctx.cancellation_scope_id();
    if let Some(scope) = scope.as_deref() {
        ctx.request_scope_cancellation(scope, Some("the customer cancelled shipping"))?;
    }
    Ok(json!(scope))
});
# }
```

- The worker sends `request_scope_cancellation` ahead of the update's
  `complete_update`, in the same workflow task completion. A handler that
  returns an error sends only `fail_update`, so no request is committed.
- The Server delivers the cancellation on a later workflow task, as for
  `scope.cancel`: the scope call the workflow awaits returns
  `Error::CancellationScopeRequested`.
- Replay identifies the update's `ScopeCancellationRequested` by the workflow
  task it shares with the update's `UpdateApplied` and `UpdateCompleted`.
  Workflow code doesn't author it.
- A query handler that calls it gets `Error::InvalidCooperativeCancellation`,
  because queries stay read-only. Without the capability the workflow task fails
  with `Error::CancellationScopeExecutionUnavailable`, and the Server retries it.
  The update is handled when a worker that supports scopes takes the task.
- Query handlers and update validators can call `cancellation_scope_id()`
  too. If the worker can't read the run's scope history, the call returns
  `None` and the worker fails the task with `invalid_cancellation_scope_history`,
  whatever the handler returns. For an update handler, the workflow task fails
  and is retried, so the update isn't failed.

`WorkflowEnvironment` replays a cooperative worker's scope histories as on a
Server that advertises scopes. Use
`WorkflowEnvironment::cancellation_scopes_supported(false)` to replay as on a
Server that doesn't.

## Compatibility

The SDK supports cooperative requests and bounded,
replayable cleanup. Enable `Worker::cooperative_cancellation(true)` against a
Server that advertises protocol 1.20 and the required capabilities. This profile
supervises async Activity futures independently of application heartbeats.
Cancellation scopes need `server_capabilities.cancellation_scopes` version 1
(see [Cancellation scopes](#cancellation-scopes)). See the
[cancellation guide](https://github.com/durable-workflow/sdk-rust/blob/main/docs/cooperative-cancellation-design.md)
and [v3 migration guide](https://github.com/durable-workflow/sdk-rust/blob/main/docs/migrating-to-v3.md).

The crate publishes its supported Server and worker-protocol ranges in
`[package.metadata.durable-workflow]` in [`Cargo.toml`](https://github.com/durable-workflow/sdk-rust/blob/main/Cargo.toml). Runtime
capability manifests, not matching package version strings, determine protocol
compatibility. Stable releases follow semantic versioning.

`supported-server-release-baselines` maps supported Server majors to minimum
stable releases. A reader validates the whole map before selecting a major and
refuses an unlisted major, a malformed entry or a contradiction with the legacy
`supported-server-versions` 2.x baseline. Without the additive map, existing
same-major baseline behavior remains. The legacy scalar and the separate 2.x
qualification identity are preserved for older readers. Protocol and capability
negotiation remain required for individual features.

`Client::signal_with_start` and `WorkflowContext::signal_external_workflow`
need native Server 3.15.0 or later, the first release that advertises
`capabilities.signal_with_start` and the `signal_external_workflow` command.
Against an older Server they return `Error::SignalWithStartUnavailable` or
`Error::SignalExternalWorkflowUnavailable` before anything is sent.

## Development

The SDK requires Rust 1.89 or newer and pins no dependency to an exact version,
so an application resolves `uuid`, `icu_*` and the other shared crates freely.
`scripts/ci/check-native-composition.sh` checks that a host can also depend on
the native Server library and its newer official Avro crate.

```sh
cargo fmt --all --check
cargo test --locked --all-targets --all-features
cargo doc --locked --all-features --no-deps
cargo package --locked
```

The committed lockfile records the dependency graph used by CI and packaging.
Fresh-consumer checks resolve dependencies independently to verify the published
crate also builds for new consumers. Release verification runs tooling pinned to
the workflow commit against a separate immutable source tag. For older tags that
ignored the lockfile, it restores only the missing lock from the checksum-verified
published crate, then requires the complete regenerated archive to match.

Replay and codec defects require a minimal regression fixture. See
[`CONTRIBUTING.md`](https://github.com/durable-workflow/sdk-rust/blob/main/CONTRIBUTING.md) for the corpus rules.

## License

Durable Workflow Rust SDK is released under the [MIT License](https://github.com/durable-workflow/sdk-rust/blob/main/LICENSE).
