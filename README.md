# Durable Workflow Rust SDK

[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=durable-workflow_sdk-rust&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=durable-workflow_sdk-rust)
[![CI](https://github.com/durable-workflow/sdk-rust/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/durable-workflow/sdk-rust/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/durable-workflow.svg)](https://crates.io/crates/durable-workflow)
[![API docs](https://img.shields.io/badge/docs-rust.durable--workflow.com-0f766e.svg)](https://rust.durable-workflow.com/)
[![Rust 1.89+](https://img.shields.io/badge/rust-1.89%2B-orange.svg)](https://github.com/durable-workflow/sdk-rust/blob/main/Cargo.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/durable-workflow/sdk-rust/blob/main/LICENSE)

Write long-running processes as ordinary Rust code that survives crashes, restarts and
deployments, with [Durable Workflow](https://durable-workflow.com/).

## Run your first workflow

You need Docker, and Rust 1.89 or later. Start a Server on your machine:

```sh
docker rm -f durable-workflow-server >/dev/null 2>&1 || true
docker run -d --pull always --name durable-workflow-server \
  -p 127.0.0.1:8080:8080 \
  -v durable-workflow-quickstart:/app/database \
  -e DW_AUTH_TOKEN=dev-token \
  -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false \
  durableworkflow/server:3 &&
until curl -sf http://localhost:8080/api/ready >/dev/null; do sleep 1; done &&
echo "The Server is ready."
```

Create a project:

```sh
cargo new hello-workflow && cd hello-workflow
cargo add durable-workflow
cargo add tokio --features macros,rt-multi-thread
```

Save this program as `src/main.rs`. It is a worker, which runs your workflow and its
activity, and a client, which starts a run and waits for the result.

```rust,no_run
use durable_workflow::{Client, Uuid, Worker, WorkflowResultOptions};

#[tokio::main]
async fn main() {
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

The worker says that it started, and the last line is the result:

```text
Hello, Durable Workflow!
```

Open <http://localhost:8080/waterline> and enter `dev-token` to see the run and its history.
This removes the Server and its data:
`docker rm -f durable-workflow-server && docker volume rm durable-workflow-quickstart`.

**Next:** [write your second workflow](https://durable-workflow.com/docs/second-workflow),
which retries a failing activity and waits for a signal.

## A worker that runs for good

A worker in a process of its own runs until it is asked to stop:

```rust,ignore
worker.run_until(durable_workflow::stop_signal()).await
```

On SIGTERM, which `docker stop`, systemd and Kubernetes send, and on Ctrl+C, it
takes no new tasks, finishes the running ones for up to 25 seconds, and returns.
With `worker.run().await` the process would end at once, and a running activity
would be lost.

In production, install a `tracing` subscriber such as `tracing-subscriber` to get all of the
worker's messages. Without one, only the most important ones go to standard error.

## Learn more

- [Guide](https://rust.durable-workflow.com/durable_workflow/guide/): signals and updates,
  activities, parallel work, cancellation, tests, changing a workflow that has open runs
- [API reference](https://rust.durable-workflow.com/durable_workflow/)
- [Rust in the main documentation](https://durable-workflow.com/docs/polyglot/rust/)
- [Server for production](https://durable-workflow.com/docs/polyglot/server/), with your own database and tokens
- [Examples](https://github.com/durable-workflow/sdk-rust/tree/main/examples) and the
  [Laravel for Rust integration](https://github.com/durable-workflow/sdk-rust/tree/main/integrations/laravel)
- [Upgrade to version 6](https://github.com/durable-workflow/sdk-rust/blob/main/docs/migrate-5-to-6.md),
  [changelog](https://github.com/durable-workflow/sdk-rust/blob/main/CHANGELOG.md),
  [contributing](https://github.com/durable-workflow/sdk-rust/blob/main/CONTRIBUTING.md)

The SDK is available under the [MIT License](https://github.com/durable-workflow/sdk-rust/blob/main/LICENSE).
