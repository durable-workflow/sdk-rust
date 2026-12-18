# Durable Workflow for Laravel for Rust

`durable-workflow-laravel` makes the [Durable Workflow Rust SDK](https://github.com/durable-workflow/sdk-rust) feel native in a
[Laravel for Rust](https://laravel.com/rust) application, as the PHP SDK's Laravel bridge does
for PHP Laravel:

| Laravel piece | This crate |
| --- | --- |
| Service provider | `DurableWorkflowServiceProvider` builds the client and the worker from config and registers them in the container |
| Config | The `DurableWorkflowConfig` section, read from `DURABLE_WORKFLOW_*` variables |
| Facade | `DurableWorkflow`, injected as `Inject<DurableWorkflow>` or resolved with `durable_workflow_laravel::workflows()` |
| Worker command | `laravel durable-workflow:work` |
| Test fake | `DurableWorkflow::fake(&app)`, with `assert_workflow_started`, `assert_signal_sent` and more |

Coming from Laravel's own workflows? Read
[Coming from Laravel workflows (Rust)](https://durable-workflow.com/docs/polyglot/rust-coming-from-laravel-workflows/).

## Create an app

Start with [Laravel's Rust installer](https://laravel.com/rust/docs) and the
[Durable Workflow CLI](https://durable-workflow.com/docs/installation/).
The Laravel scaffold uses Rust 1.99 or later and Node.js with npm.

```sh
laravel new orders --rust
cd orders
```

## Install

```sh
cargo add durable-workflow-laravel
```

Laravel integration 0.9.0 re-exports Durable Workflow Rust SDK 6.0.0 or later in the 6.x
series as `durable_workflow_laravel::durable_workflow`. A new major release of the core SDK
would be a breaking change for the integration. Import `durable_workflow_laravel::prelude::*`
for the common workflow, activity and handler types.

The optional `payload-protection`, `telemetry` and `metrics-prometheus` features enable the
corresponding core SDK features. For example, run
`cargo add durable-workflow-laravel --features payload-protection`.

Integration 0.9.0 requires Laravel for Rust 0.4.0. Update the application's
`laravel-rust` requirement to `=0.4.0` and keep its framework features, then apply
the application changes in the `docs/upgrade.md` guide bundled with Laravel for
Rust. 0.4.0 makes `laravel::str::Ulid` lowercase, for example.
The integration needs the same Laravel for Rust version as the application so both
can share provider and container types.

If the older scaffold calls the migrations macro inside the builder, move the
declaration to module scope in `src/app.rs`:

```rust
laravel::db::migrations!(fn migrations = "database/migrations");
```

Change the builder call to `.with_migrations(migrations())`. Keep the existing
migration files.

### App dependencies

In a manually created app, add these dependencies if needed.

```sh
cargo add laravel-rust@=0.4.0 --rename laravel
cargo add serde --features derive
```

## Register the provider

Add the imports, input type and activity to the scaffold's `src/app.rs`.

```rust
use durable_workflow_laravel::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub(crate) struct Order {
    pub id: u64,
}

async fn charge(_ctx: ActivityContext, order: Order) -> laravel::Result<String> {
    Ok(format!("charged order {}", order.id))
}
```

In the same file, add the `.with_providers(...)` call to the existing builder
chain in `configure()`. Keep the scaffold's routing, migrations and middleware.

### Add the provider

```rust
Application::configure()
    .with_providers(|providers| {
        providers.add(DurableWorkflowServiceProvider::new().worker(|mut worker, app| {
            worker.register_typed_workflow("orders.checkout", |ctx: WorkflowContext, order: Order| async move {
                ctx.activity_typed::<_, String>("orders.charge", order).await
            });
            worker.register_typed_laravel_activity("orders.charge", app, charge);
            Ok(worker)
        }));
    })
```

The `worker` callback receives the `durable_workflow::Worker` that `durable-workflow:work` runs,
so it can register workflows, activities, queries and updates and set any worker option.
`register_typed_laravel_activity` runs each attempt in a Laravel application scope, where
`laravel::resolve`, database and config helpers are available. Use `register_laravel_activity`
for a dynamic JSON handler. An ordinary `laravel::Error` becomes a retryable
`LaravelActivityError` with the fixed message `Laravel activity failed`. Return an
`ActivityError` directly or through `laravel::Result` to set the public type, message and retry
marker yourself. An SDK error for a lost activity claim keeps the SDK's existing settlement.
Callbacks registered with `laravel::context::on_finish` run after the handler returns and before
the attempt reports its result. Their errors are reported and don't change that result.

## Local development

To try the workflow over HTTP, add the imports and handler to `src/routes/api.rs`.
Add `route.post("/durable-demo/{order_id}", checkout);` inside `routes`, before
its fallback route.

```rust
use crate::app::Order;
use durable_workflow_laravel::DurableWorkflow;

async fn checkout(
    workflows: Inject<DurableWorkflow>,
    Params(order_id): Params<u64>,
) -> laravel::Result<String> {
    let workflow = workflows.start("orders.checkout", Order { id: order_id }).await?;
    Ok(workflow.result::<String>().await?)
}
```

Start the development Server in one terminal.

```sh
dw server:start-dev
```

Run your Laravel application in a second terminal. The demo endpoint runs
without a Laravel database. The development Server has its own SQLite database.

```sh
laravel serve
```

Start its worker in a third terminal.

```sh
laravel durable-workflow:work
```

Send a request after the worker prints `orders.checkout` and `orders.charge`
on the `default` queue.

```sh
curl --fail --request POST http://127.0.0.1:8000/api/durable-demo/17
# charged order 17
```

With `APP_ENV=local` and a loopback runtime, the service provider uses the
Server's development credential when all three Durable Workflow credential
settings are absent. The application logs that it selected the development
credential without printing the value. Use the configuration below for remote
runtimes or other application environments. If the runtime rejects authentication,
the integration names the credential setting for the client or worker.

### Run the workflow worker with Laravel dev

Use Native Server 3.39.0 or later and resolve Durable Workflow Rust SDK 5.7.0
or later before adding the worker to the source-edit loop. If your application
already uses `durable-workflow-laravel` 0.7.0 and Cargo still resolves an older
Rust SDK, update it to the minimum tested version:

```sh
cargo update -p durable-workflow --precise 5.7.0
```

In `package.json`, copy the scaffold's `dev:queue` script to a new
`dev:durable-workflow` script. Keep its watch paths, delay and SIGTERM, and
change its command from `queue:work` to `durable-workflow:work`. Add
`"npm run dev:durable-workflow"` to the existing `concurrently` command in
`dev` and include a matching `workflow` process name and color.

Run the Laravel app migrations and start Native Server, then use
`laravel dev`. Submit a request after the workflow worker reports its
registrations. After editing Rust source, wait for the web app and replacement
worker to start, then submit another request.

## Configure

| Setting | Variable, then accepted aliases in order | Default |
| --- | --- | --- |
| `runtime_url` | `DURABLE_WORKFLOW_SERVER_URL`, then `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` |
| `namespace` | `DURABLE_WORKFLOW_NAMESPACE`, then `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` |
| `task_queue` | `DURABLE_WORKFLOW_TASK_QUEUE` | `default` |
| `token` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| `control_token` | `DURABLE_WORKFLOW_CLIENT_TOKEN` | none |
| `worker_token` | `DURABLE_WORKFLOW_WORKER_TOKEN` | none |
| `poll_timeout_seconds` | `DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS` | `5`, at most `60` |
| `request_timeout_seconds` | `DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS` | the SDK's 60 seconds |
| `worker_id` | `DURABLE_WORKFLOW_WORKER_ID` | generated |
| `avro_json` | `DURABLE_WORKFLOW_AVRO_JSON` | `false` |

The first name in each row is canonical, and every Durable Workflow SDK and
integration reads it. The other names are accepted aliases. A canonical name
wins over its aliases, and an empty variable counts as unset. The worker's
credential resolves as `DURABLE_WORKFLOW_WORKER_TOKEN`, then
`DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN`. The client's
credential resolves as `DURABLE_WORKFLOW_CLIENT_TOKEN`, then the same shared
names. A config callback overrides every variable.

The PHP and Rust integrations share the `default` task queue. If your existing
workers and runs use the previous Rust default, set
`DURABLE_WORKFLOW_TASK_QUEUE=rust-workers` before upgrading to keep using it.

`runtime_url` is the Server origin or the complete Cloud namespace runtime URL, without `/api`.
The application's client uses `token` or `control_token` and never receives `worker_token`, so a
web process can run without the worker credential. The worker uses `worker_token` (or `token`) for
task polling and `control_token` (or `token`) for control-plane requests.
The section's `Debug` output redacts every credential. An invalid setting stops the application
at boot with a message that names it.

`avro_json` opts both clients and the worker in to Avro JSON payloads where the Server advertises
them, like the PHP package's `durable-workflow.avro_json` setting. Laravel reads `true`, `1`, `on`,
`yes` and `(true)` as on. When it is off, or the Server doesn't advertise Avro JSON, every payload
stays binary Avro.

Change a setting in code with a config callback, which runs after the provider:

```rust
laravel::Application::configure().with_config(|config, _env| {
    config.section_mut::<DurableWorkflowConfig>().task_queue = "orders".to_owned();
});
```

## Start and interact with workflows

```rust
use durable_workflow_laravel::DurableWorkflow;
use laravel::prelude::*;
use serde::Serialize;

#[derive(Serialize)]
struct Order {
    id: u64,
}

async fn checkout(workflows: Inject<DurableWorkflow>, Params(order_id): Params<u64>) -> laravel::Result<String> {
    let (workflow, _newly_started) = workflows
        .start_once(&format!("order-{order_id}"), "orders.checkout", Order { id: order_id })
        .await?;

    Ok(workflow.id().to_owned())
}

async fn approve(workflows: Inject<DurableWorkflow>, Params(id): Params<String>) -> laravel::Result<()> {
    workflows.signal(&id, "approve", ()).await?;
    let _status: String = workflows.query(&id, "status", ()).await?;
    let _note: String = workflows.update(&id, "note", "gift wrap").await?;

    Ok(())
}
```

`start` uses the configured task queue and a generated workflow ID such as
`orders-checkout-<uuid>`. The returned `WorkflowInstance` signals, queries, updates, cancels and
waits for the typed result (`result::<T>()`). `workflows.workflow(id)` returns the same kind of
instance for a workflow started elsewhere, such as in an earlier request. `DurableWorkflow::client()`
returns the SDK client for everything else.

Use a stable ID with `start_once` for a form or webhook that may arrive twice.
A duplicate of the same workflow type returns the active run with `newly_started=false`
and keeps its original input. An active run of another type returns
`Error::WorkflowIdReservedForType`. An already closed run returns an SDK
`Error::Http` with status 409, available through the integration error's `sdk()` accessor.
Use `start_with` with `StartOptions` when the caller needs routing or deadlines.

## Send a signal from a link

`signal_url` builds a signed link that sends one signal, with fixed arguments, to one workflow
run, such as an "Approve" button in an email. Register the routes that serve it, outside groups
that need a session or CSRF token, because the signature is the authorization:

```rust
use durable_workflow_laravel::{DurableWorkflow, WorkflowInstance};
use laravel::time::ToSpan;

fn approve_link(workflows: &DurableWorkflow, workflow: &WorkflowInstance) -> laravel::Result<String> {
    let run_id = workflow.run_id().expect("the run that the link targets");
    workflows
        .signal_url(workflow.id(), run_id, "decide", "approved", 3.days())
        .map_err(|error| laravel::abort_with(500, error.to_string()))?
        .build()
}

// In the application's routing:
// routing.api(durable_workflow_laravel::signal_url::routes);
```

- The link carries the workflow ID, run ID, signal name, arguments, a random request ID and the
  expiry. Laravel signs all of them with `APP_KEY`, so a changed or expired link gets `403`.
- `GET` shows a confirmation page and sends nothing, so mail scanners that open links don't send
  the signal. The page's button sends a `POST`, which sends the signal to exactly that run.
- Every `POST` of one link sends the same request ID, and the Server records the signal once.
  Signal URLs therefore need a Server that deduplicates request IDs
  (`capabilities.command_request_keys`, native Server 3.9.0 and later). Against any other
  Server, `POST` is refused with `501 Not Implemented` and sends nothing.
  `workflows.signal_urls_supported()` reports which case applies.
- A link that was already used keeps answering `202 Accepted`, even after the run closes,
  because the Server returns the stored receipt for its request ID. An unused link answers
  `410 Gone` once the run has finished or continued as new.
- Anyone with the link can send the signal until it expires and can read its arguments. Choose
  a short expiry, and put no secrets in the arguments, which are limited to 2 KiB of JSON.
- The link's `signature` query parameter is the credential. Redact it in reverse-proxy and
  load-balancer access logs. The integration never logs it.
- The routes allow 30 requests a minute per client IP address (per user for signed-in users).
  Behind a load balancer or proxy, configure Laravel's trusted proxies
  (`MiddlewareConfig::trust_proxies`) so the limit counts each client, not the proxy.

Read the signal in the workflow with `ctx.next_signal(name)`, which also returns a signal sent
before the workflow reached the read.

## Run a worker

Run the worker with the `laravel` CLI during development using
`laravel durable-workflow:work`. Without the CLI, run it through Cargo.

```sh
cargo run -- durable-workflow:work
cargo run -- durable-workflow:work --queue orders --poll-timeout 10 --worker-id web-1
```

In production, pass the command to your release binary, for example
`./example-app durable-workflow:work`.

The service provider registers `durable-workflow:work` itself. Laravel for Rust
discovers your application's own `#[command]` functions in the library crate
named `app`. The `laravel new` scaffold already uses that library name. For a
custom Cargo layout, set `name = "app"` under `[lib]` in `Cargo.toml` or
register command structs with `commands.add`.

The command builds a worker with the worker credential, runs the `worker` callbacks, and polls
until Ctrl+C or SIGTERM. It then finishes its current tasks and exits with status 0. It refuses
to start without registered workflows or activities, or with a handler name registered twice.

After the runtime confirms registration, the worker prints the runtime host,
namespace, task queue, and sorted workflow and activity types. This is the
output from the provider above with `--queue orders`.

```text
Registered and polling: runtime=localhost:8080 namespace=default queue=orders workflows=[orders.checkout] activities=[orders.charge] credential_role=worker.
```

## Test with the fake

```rust
use durable_workflow_laravel::prelude::{DurableWorkflow, json};
use laravel::testing::prelude::*;

#[laravel::test]
async fn checkout_starts_the_workflow(app: Application) {
    let workflows = DurableWorkflow::fake(&app);
    workflows.set_query_result("order-42", "status", "approved");

    app.post("/api/orders/42/checkout")
        .json(json!({ "id": 42 }))
        .await
        .assert_ok();

    workflows
        .assert_workflow_started_with("orders.checkout", json!({ "id": 42 }))
        .assert_workflow_started_where("orders.checkout", |started| started.workflow_id == "order-42");
}
```

The fake records starts, signals, queries, updates, result waits and cancellations, and answers
queries, updates and results with values set by `set_query_result`, `set_update_result` and
`set_workflow_result`. Its assertions are `assert_workflow_started`,
`assert_workflow_started_with`, `assert_workflow_started_where`, `assert_workflow_started_times`,
`assert_workflow_not_started`, `assert_nothing_started`, `assert_signal_sent`,
`assert_signal_sent_with`, `assert_signal_not_sent`, `assert_query_requested`,
`assert_query_requested_with`, `assert_update_requested`, `assert_update_requested_with`,
`assert_result_requested` and `assert_cancel_requested`.

## Development

The crate is a standalone package with its own `Cargo.lock`, so the core SDK's lock and MSRV
never include Laravel. From this directory:

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

In a repository checkout, `tests/laravel_app.rs` runs a real Laravel application without a Server. `tests/server.rs`
qualifies the integration against a real Server: the example application
(`examples/laravel_app.rs`) runs `durable-workflow:work` as its own process while the test
starts, queries, updates and signals workflows through the application's HTTP routes.
Install the Apache Avro Python dependency with the repository's
`scripts/ci/official-avro-consumers/requirements.txt`, then point
`OFFICIAL_AVRO_PYTHON` at that Python interpreter.

```sh
cargo build --locked --example laravel_app
DURABLE_WORKFLOW_RUNTIME_URL=http://127.0.0.1:8080 DURABLE_WORKFLOW_TOKEN=... \
  LARAVEL_APP_BIN=target/debug/examples/laravel_app OFFICIAL_AVRO_PYTHON=python3 \
  cargo test --locked --test server -- --ignored --nocapture
```
