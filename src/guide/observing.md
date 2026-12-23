# Logs, metrics and interceptors

For traces, enable the feature `telemetry`.

## Log from a workflow

Workflow code runs again when it is replayed. [`ctx.logger()`](crate::WorkflowContext::logger)
writes a line only when the code runs for the first time:

```rust
use durable_workflow::{json, Worker};
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let mut worker = Worker::new(durable_workflow::Client::new("http://localhost:8080")?, "test");

worker.register_workflow("order", |ctx, _input| async move {
    ctx.logger().info("order accepted");
    ctx.activity("charge", json!([42])).await
});
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# env.mock_activity("charge", |_, _| async { Ok(json!("charged")) });
# assert_eq!(env.run_workflow("order", ()).await?, json!("charged"));
# Ok(())
# }
```

The line goes to the `tracing` subscriber of your program, with the target
`durable_workflow::workflow` and the IDs of the workflow and the run. After a crash or a failed
task it can appear twice.

## Metrics

With the feature `metrics-prometheus`, the SDK counts its requests, polls and tasks, and
measures how long they take:

```rust,no_run
# #[cfg(feature = "metrics-prometheus")]
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use durable_workflow::{metrics::PrometheusMetrics, Client};
use std::sync::Arc;

let metrics = Arc::new(PrometheusMetrics::new()?);
let client = Client::builder("http://localhost:8080")
    .metrics_recorder(metrics.clone())
    .build()?;
// Workers made from this client use the same recorder.
let body: Vec<u8> = metrics.encode()?;
# let _ = (client, body);
# Ok(())
# }
# #[cfg(not(feature = "metrics-prometheus"))]
# fn main() {}
```

Return `body` from the metrics route of your program, with
`Content-Type: text/plain; version=0.0.4`. For another system, implement
[`MetricsRecorder`](crate::metrics::MetricsRecorder).

| Counter | Duration in seconds | Tags |
| --- | --- | --- |
| `durable_workflow_client_requests` | `durable_workflow_client_request_duration_seconds` | `method`, `route`, `plane`, `status_code`, `outcome` |
| `durable_workflow_worker_polls` | `durable_workflow_worker_poll_duration_seconds` | `task_kind`, `task_queue`, `outcome` |
| `durable_workflow_worker_tasks` | `durable_workflow_worker_task_duration_seconds` | `task_kind`, `task_queue`, `outcome` |

`durable_workflow_worker_task_schedule_to_start_seconds` is how long a task was ready before a
worker took it. If it grows, add workers.

## Run code around every task

An interceptor sees every task of a worker, for example for an audit log:

```rust,no_run
use durable_workflow::interceptors::{ActivityInterceptorContext, ActivityNext, InterceptorFuture};
use durable_workflow::{AvroValue, Client, Result, Worker, WorkerInterceptor};

struct AuditLog;

impl WorkerInterceptor for AuditLog {
    fn execute_activity(
        &self,
        context: ActivityInterceptorContext,
        next: ActivityNext,
    ) -> InterceptorFuture<'_, Result<AvroValue>> {
        Box::pin(async move {
            let activity = context.activity_type().to_owned();
            let result = next.run(context).await;
            println!("{activity}: ok={}", result.is_ok());
            result
        })
    }
}
# fn configure(client: Client) {

let worker = Worker::new(client, "orders").interceptor(AuditLog);
# let _ = worker;
# }
```

There are hooks for workflow tasks, activities, queries and update validation, and you implement
only those that you need: [`WorkerInterceptor`](crate::WorkerInterceptor). The first interceptor
that you add is the outermost. An activity's interceptor can change the arguments and the result.
One for workflow tasks can only look: if it returns an error, the Server tries the task again.
