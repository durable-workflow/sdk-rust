# Cancellation

## Clean up when the run is cancelled

[`Client::request_workflow_cancellation`](crate::Client::request_workflow_cancellation)
gives a run time to clean up, 10 minutes unless you set `cleanup_timeout_seconds`. The step
that the workflow waits for returns an error for which
[`Error::is_cancellation`](crate::Error::is_cancellation) is true:

```rust
use durable_workflow::{json, Client, Worker};
use std::time::Duration;
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let client = Client::new("http://localhost:8080")?;

let mut worker = Worker::new(client, "orders").cooperative_cancellation(true);
worker.register_workflow("order", |ctx, _input| async move {
    ctx.activity("reserve", json!([42])).await?;
    match ctx.sleep(Duration::from_secs(3600)).await {
        Err(error) if error.is_cancellation() => {
            // No cancellation reaches the steps while the guard lives.
            let _shield = ctx.cancellation_shield()?;
            ctx.activity("release", json!([42])).await?;
            return Err(error);
        }
        other => other?,
    }
    ctx.activity("ship", json!([42])).await
});
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# for activity in ["reserve", "release", "ship"] {
#     env.mock_activity(activity, move |_, _| async move { Ok(json!(activity)) });
# }
# assert_eq!(env.run_workflow("order", ()).await?, json!("ship"));
# env.cancel_after(Duration::from_secs(60), "customer withdrew");
# assert!(env.run_workflow("order", ()).await.is_err());
# assert!(env.last_history().unwrap().events().iter().any(|event| {
#     event.event_type == "ActivityCompleted" && event.payload["activity_type"] == "release"
# }));
# Ok(())
# }
```

Return the error after the cleanup. The run then ends as cancelled. The worker needs
`cooperative_cancellation(true)`, as here.
[`Client::cancel_workflow`](crate::Client::cancel_workflow) is something else: it ends the
run at once, without cleanup.

## Cancel part of a workflow

A cancellation scope groups steps, so that you can cancel them together while the
workflow goes on. It needs a worker with
[`cooperative_cancellation(true)`](crate::Worker::cooperative_cancellation).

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

- Steps that you start from `scope.context()` belong to the scope.
- [`ctx.start`](crate::WorkflowContext::start) starts a step without waiting for it. Await
  what it returns later.
- After `scope.cancel`, the step that the workflow waits for returns
  [`Error::CancellationScopeRequested`](crate::Error::CancellationScopeRequested). A result
  that was already there stays.
- Child workflows follow their `CancellationPolicy`. An activity with
  `CancellationPolicy::Abandon` runs on.
- Scopes can be nested. Cancelling the run also cancels its scopes, except those that you
  opened with `open_cancellation_scope(true)`.

### Clean up a scope

A cancelled scope starts no new steps. Clean up after the scope, or inside it while you
hold the guard that
[`ctx.cancellation_shield()`](crate::WorkflowContext::cancellation_shield) returns.

### Wait for a signal or a condition in a scope

These waits belong to a scope as well:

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

A signal that arrives after the cancellation isn't lost.
[`next_signal`](crate::WorkflowContext::next_signal) returns it.

### Wait in a race

If the workflow waits in `select` for a condition or a child workflow, put the race into a
scope. Otherwise the cancellation of the run never reaches the workflow, and the run is
closed without its cleanup when the time for it is over.

```rust
use durable_workflow::{
    json, Client, ConditionWaitOptions, ParallelOperation, SelectionKey, Worker,
};
use std::time::Duration;
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let client = Client::new("http://localhost:8080")?;

let mut worker = Worker::new(client, "orders").cooperative_cancellation(true);
worker.register_workflow("order-with-approval", |ctx, _input| async move {
    let scope = ctx.open_cancellation_scope(false).await?;
    let signals = ctx.clone();
    let first = scope
        .context()
        .select(vec![
            ParallelOperation::condition(ConditionWaitOptions::new("approved", "v1"), move || {
                Ok(signals.signals("approve")?.iter().any(|args| args[0] == true))
            }),
            ParallelOperation::timer(Duration::from_secs(48 * 3600)),
        ])
        .await;
    match first {
        Err(error) if error.is_cancellation() => {
            let _shield = ctx.cancellation_shield()?;
            ctx.activity("release", json!([42])).await?;
            Err(error)
        }
        first => Ok(json!(first?.key == SelectionKey::Index(0))),
    }
});
worker.declare_workflow_signals("order-with-approval", &["approve"])?;
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# assert_eq!(env.run_workflow("order-with-approval", ()).await?, json!(false));
# env.signal_after(Duration::from_secs(60), "approve", json!([false]))?;
# env.signal_after(Duration::from_secs(90), "approve", json!([true]))?;
# assert_eq!(env.run_workflow("order-with-approval", ()).await?, json!(true));
# Ok(())
# }
```

Without another step in the race, you don't need `select` or a scope. Give the condition a
time limit: `ConditionWaitOptions::new("approved", "v1").timeout(Duration::from_secs(48 * 3600))`.

### Cancel a scope from an update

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

If the handler returns an error, nothing is cancelled. Queries can't cancel.

## A step that the worker can't run

Local activities and service calls can't belong to a scope. Older Servers don't support
scopes, or signal and condition waits in them. The workflow task then fails, and the log says
why. Your workflow doesn't get an error, so it doesn't undo its work by mistake. The run
goes on when the Server supports the step, or when you deploy code without it.
