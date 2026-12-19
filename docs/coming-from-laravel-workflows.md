# Coming from Laravel workflows

Laravel for Rust (`laravel-rust`) includes durable workflows: a `#[workflow]` struct whose
`handle` method records each `run.step` in a store and resumes from the last recorded step.
That covers a lot of applications. This guide is for the point where you need more than a
sequence of steps, waits and sleeps on one queue: child workflows, signals and queries,
parallel steps, continue-as-new, activity heartbeats, versioning, workers in other languages,
or a runtime with its own history and UI.

Durable Workflow runs in the same application. The
[`durable-workflow-laravel`](../integrations/laravel/README.md) crate adds a service provider,
an injectable `DurableWorkflow` entry point, a `durable-workflow:work` command and a test fake.
Both kinds of workflow can live side by side while you move them over one at a time.

## Concepts side by side

| Laravel for Rust | Durable Workflow | Notes |
| --- | --- | --- |
| `#[workflow] impl Checkout { async fn handle(self, run: &Run) }` | `worker.register_typed_workflow("orders.checkout", \|ctx, input: Checkout\| ...)` | The workflow body is replayed from the Server's history, so it must be deterministic. |
| `run.step("charge card", work)` | `ctx.activity_typed("orders.charge", input)` | An activity runs on any worker polling its task queue, with its own retry policy and timeouts (`ActivityOptions`). |
| `Step::tries` / `Step::backoff` / `Step::timeout` | `ActivityOptions::retry_policy`, `start_to_close_timeout`, `schedule_to_close_timeout`, `heartbeat_timeout` | Activities can heartbeat progress and resume from a checkpoint. |
| `run.sleep(3.days())` | `ctx.sleep(Duration::from_secs(3 * 86_400))` | A durable timer kept by the Server. |
| `run.wait_for::<T>(token)` and `workflow::resume(token, value)` | A signal: `workflows.signal(id, "approve", value)` and, in the workflow, `ctx.next_signal("approve")` | Signals are addressed by workflow ID and name, not by a token. |
| `run.inbox_for::<T>(token)` and `Inbox::next` | `ctx.next_signal(name)` in a loop, or a message stream (`ctx.message_stream(name)`) | Each call returns the next signal in arrival order, including signals sent before the workflow reached it. |
| `Wait::resume_url` | `DurableWorkflow::signal_url(id, run_id, name, value, expires)` and `signal_url::routes` | A signed link for one signal to one run. `GET` asks for confirmation, and `POST` sends the signal once. |
| `webhook_url` | A route in your application that calls `DurableWorkflow::signal` or `update` | You choose the URL, its authentication and its validation. |
| `Wait::timeout(5.days())` | `ctx.next_signal("approve").timeout(Duration::from_secs(5 * 86_400))` | Returns `None` when the deadline passes, as Laravel does. |
| `workflow::cancel(run_id)` | `workflows.cancel(id, Some("reason"))` | Cooperative cancellation scopes are available too. |
| `workflow::find(run_id)` / `RunInfo` | `client.describe_workflow(id)`, run history and Waterline | |
| `OnboardUser { .. }.start().await` | `workflows.start("users.onboard", input).await` | Starts on the configured task queue with a generated ID, unless `StartOptions` say otherwise. |
| `workflow::fake()` and `assert_started` | `DurableWorkflow::fake(&app)` and `assert_workflow_started` | See [Testing](#testing). |
| `laravel queue:work` runs the queued jobs | `laravel durable-workflow:work` | Workers poll the Server. Your database needs no workflow tables. |

### Waiting for an approval

A Laravel workflow waits for a token and resumes from a URL:

```rust
let decision = run.wait::<Decision>();
let approve = decision.resume_url(Decision::Approved)?.to_string();
run.step("email the manager", email(approve)).await?;
let decision = decision.timeout(3.days()).await?;
```

In Durable Workflow the workflow waits for a signal, and an ordinary route sends it:

```rust
worker.register_typed_workflow("expenses.approve", |ctx, expense: Expense| async move {
    ctx.activity_typed::<_, ()>("expenses.email_manager", expense.clone()).await?;

    let decision = ctx
        .next_signal("decide")
        .timeout(Duration::from_secs(3 * 86_400))
        .await?;

    Ok(decision.is_none())
});
worker.declare_workflow_signals("expenses.approve", &["decide"])?;
```

```rust
async fn decide(
    workflows: Inject<DurableWorkflow>,
    Params(id): Params<String>,
    Json(decision): Json<Decision>,
) -> laravel::Result<StatusCode> {
    workflows.signal(&id, "decide", decision).await?;

    Ok(StatusCode::ACCEPTED)
}
```

`ctx.next_signal` also returns a signal that arrived before the workflow reached the call, as an
approval can while the email activity still runs. Like a Laravel inbox, each call returns the next
signal with that name in arrival order, and a timed-out call consumes nothing. A Laravel token
keeps values only once a run has claimed it. A Durable Workflow run keeps every signal sent to it
while it is open. `ctx.wait_signal` is different: it waits only for a signal delivered after the
wait opens.

### Sending the decision from an email link

`DurableWorkflow::signal_url` takes the place of `resume_url`. It builds a signed link that sends
one signal with fixed arguments to one run, until it expires:

```rust
let approve = workflows
    .signal_url(workflow.id(), run_id, "decide", Decision::Approved, 3.days())?
    .build()?;
```

Register `durable_workflow_laravel::signal_url::routes` to serve it. A `GET` of the link shows a
confirmation page and sends nothing, so mail scanners that open links don't approve anything. The
page's button posts the link, which sends the signal. Every post of one link carries the same
request ID, so the Server records the signal once. Signal URLs therefore need a Server that
deduplicates request IDs (native Server 3.9.0 and later), and refuse to send otherwise. See the
[crate README](../integrations/laravel/README.md#send-a-signal-from-a-link) for the details.

## What you gain

- **Child workflows** with their own history, retries, parent-close policies and cancellation.
- **Signals, queries and updates**: send data in, read live state out, and change state with a
  validated, acknowledged result.
- **Parallel steps** with `ctx.parallel`, `join` and `select`, with a failure policy per group,
  and sagas with compensation.
- **Continue-as-new** for long-running and looping workflows, with history-size budgets.
- **Heartbeats and acknowledged checkpoints** for long activities.
- **Versioning** with `ctx.patched` and replay tests (`durable_workflow::testing`) before you
  deploy changed workflow code.
- **Inbox and outbox patterns**: message streams for ordered inbound messages, and side effects
  recorded once.
- **Polyglot workers**: the same workflow can call activities written in Go, PHP, Python, Rust or
  TypeScript, because payloads use one Avro value schema.
- **A runtime of its own**: the self-hosted Server keeps history,
  timers and task queues, and **Waterline** shows every run, its history and its failures.

## Set up the integration

Run `cargo add durable-workflow-laravel` and import `durable_workflow_laravel::prelude::*`
for the provider and common SDK types. An application scaffolded with `laravel new --rust`
already has Laravel for Rust and Serde with `derive`. Cargo can select the framework
version required by the integration from the scaffold's `0.1` requirement. See the
[installation steps](../integrations/laravel/README.md#install) for a fresh app and
the [provider example](../integrations/laravel/README.md#register-the-provider)
for where to register it in the scaffold.

```rust
use durable_workflow_laravel::prelude::*;

fn main() -> std::process::ExitCode {
    laravel::Application::configure()
        .with_providers(|providers| {
            providers.add(DurableWorkflowServiceProvider::new().worker(|mut worker, app| {
                worker.register_typed_workflow("orders.checkout", checkout);
                worker.register_typed_laravel_activity("orders.charge", app, charge);
                Ok(worker)
            }));
        })
        .run()
}
```

Configure it with `DURABLE_WORKFLOW_SERVER_URL`, `DURABLE_WORKFLOW_NAMESPACE`,
`DURABLE_WORKFLOW_TASK_QUEUE` and the credential variables
`DURABLE_WORKFLOW_AUTH_TOKEN`, `DURABLE_WORKFLOW_CLIENT_TOKEN` and `DURABLE_WORKFLOW_WORKER_TOKEN`.
The [crate README](../integrations/laravel/README.md#configure) lists every setting and the
aliases it still accepts, such as `DURABLE_WORKFLOW_RUNTIME_URL` and `DURABLE_WORKFLOW_TOKEN`.

Run the worker with the `laravel` CLI during development.

```sh
laravel durable-workflow:work
laravel durable-workflow:work --queue orders --poll-timeout 10
```

Without the CLI, run `cargo run -- durable-workflow:work`. In production,
pass the command to your release binary, for example `./example-app durable-workflow:work`.
Ctrl+C or SIGTERM stops the worker after its current tasks.

The service provider registers `durable-workflow:work`. Laravel for Rust
discovers application `#[command]` functions in the library crate named `app`.
For a custom layout, set `name = "app"` under `[lib]` in `Cargo.toml` or
register command structs explicitly with `commands.add`.

An activity registered with `register_typed_laravel_activity` can use Laravel services via
`laravel::resolve`, database and config helpers. Use `laravel::Result<T>` for the handler's
return type. Framework errors become retryable `LaravelActivityError` failures with a fixed
message. Return an explicit `ActivityError` to choose the public type, message and retry marker.

## Testing

`DurableWorkflow::fake(&app)` swaps a fake into the container. It records starts, signals,
queries, updates, result waits and cancellations, answers queries, updates and results with
canned values, and asserts in Laravel's style:

```rust
#[laravel::test]
async fn checkout_starts_the_workflow(app: Application) {
    let workflows = DurableWorkflow::fake(&app);

    app.post("/api/orders").json(json!({ "id": 42 })).await.assert_ok();

    workflows
        .assert_workflow_started_with("orders.checkout", json!({ "id": 42 }))
        .assert_workflow_started_times("orders.checkout", 1);
}
```

Test workflow code itself with `durable_workflow::testing::WorkflowEnvironment`, which runs
workflows and activities without a Server, and replays recorded histories.

## Moving a workflow over

1. Register the Durable Workflow version under a new workflow type and route new starts to it.
2. Let the Laravel runs that are in progress finish; both kinds run side by side.
3. Replace `run.step` closures with activities, `run.sleep` with `ctx.sleep`, and tokens and
   resume URLs with signals and your own routes.
4. Move the tests from `workflow::fake()` to `DurableWorkflow::fake(&app)`.
