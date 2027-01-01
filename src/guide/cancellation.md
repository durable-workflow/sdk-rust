# Cancellation

## Clean up when the run is cancelled

[`Client::cancel_workflow`](crate::Client::cancel_workflow) cancels a run and gives it time to
clean up, 10 minutes unless you set a `cleanup_timeout`. The step that the workflow waits
for returns an error for which [`Error::is_cancellation`](crate::Error::is_cancellation) is true:

```rust
use durable_workflow::{json, Client, Worker};
use std::time::Duration;
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let client = Client::new("http://localhost:8080")?;

let mut worker = Worker::new(client, "orders");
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

Return the error unchanged after the cleanup. The run then ends as cancelled. When the time
for the cleanup is over, the Server closes the run, also as cancelled.

If the workflow returns another error, the cleanup failed. That also goes for an error that wraps
the cancellation, and for the cancellation of a scope that you cancelled yourself. The run still ends as cancelled, and
[`WorkflowHandle::result`](crate::WorkflowHandle::result) returns
[`Error::WorkflowCancelled`](crate::Error::WorkflowCancelled) with the reason `cleanup_failed`
and that error in its message.

[`Client::terminate_workflow`](crate::Client::terminate_workflow) ends a run at once, without
cleanup.

What had ended before the cancellation keeps its result, and the next step returns the error.
That also goes for a condition that the worker found true, and for a local activity that ended
while the cancellation arrived.

### Activities that are running

A running activity learns of the cancellation from its next
[`heartbeat`](crate::ActivityContext::heartbeat), which returns an error. It can then clean up
and return. An activity that sends no heartbeats runs to its end, and its result is dropped.

The `CancellationPolicy` in the activity's options says what the workflow does meanwhile:

- `TryCancel`, the default: the workflow goes on with its cleanup at once.
- `WaitCancellationCompleted`: the workflow waits until the activity's code has ended, at most
  until the time for the cleanup is over.
- `Abandon`: the activity runs on and hears nothing. It needs a schedule-to-close timeout.

To stop activities that don't look, set
[`Worker::drop_cancelled_activities(true)`](crate::Worker::drop_cancelled_activities). The
worker then drops the future of a cancelled activity at its next `.await`.

## Cancel part of a workflow

A cancellation scope groups steps, so that you can cancel them together while the
workflow goes on.

```rust,no_run
use durable_workflow::{json, ChildWorkflowOptions, Error, Value, Worker};
use std::time::Duration;
# fn configure(worker: &mut Worker) {

worker.register_workflow("order", |ctx, _input| async move {
    let ended = ctx.cancellation_scope(false, |work| async move {
        // Start the scope's work without waiting for it.
        let payment = work.start(work.activity("charge-card", json!([42])));
        let hold = work.start(work.sleep(Duration::from_secs(3600)));
        let shipping = work.start(work.start_child_workflow(
            "ship",
            ChildWorkflowOptions::new("shipping"),
            json!([42]),
        ));
        if let Some(scope) = work.current_cancellation_scope() {
            scope.cancel(Some("customer withdrew"))?;
        }
        let shipped = shipping.await;
        let _ = (payment.await, hold.await);
        shipped
    });
    match ended.await {
        Err(Error::CancellationScopeRequested(_)) => {
            ctx.activity("refund", json!([42])).await?;
        }
        other => {
            other?;
        }
    }
    // The workflow keeps running after its scope was cancelled.
    Ok(Value::Null)
});
# }
```

- Steps that you start from the context in the closure belong to the scope.
- [`ctx.start`](crate::WorkflowContext::start) starts a step without waiting for it. Await
  what it returns later. A cancellation arrives at the step the workflow waits for, not at one it has
  only started.
- After `scope.cancel`, the step that the workflow waits for returns
  [`Error::CancellationScopeRequested`](crate::Error::CancellationScopeRequested). A result
  that was already there stays.
- Activities and child workflows in the scope are cancelled. One with
  `CancellationPolicy::Abandon` runs on.
- Scopes can be nested. Cancelling the run also cancels its scopes, except those that you
  opened with `cancellation_scope(true, …)`.
- If several nested scopes are cancelled, the cancellation of the outermost one that was requested before
  the step's end arrives at the step. The others follow at the next step.
- To keep a step or the scope's handle for later code, return it from the closure.

### Clean up a scope

A cancelled scope starts no new steps. The easiest place for the cleanup is after the scope, as
in the example.

If the whole run was cancelled, that cancellation arrives together with the scope's error where it
leaves the outermost scope. The steps after that run without a shield. Before the workflow goes on
with other work, ask
[`ctx.is_cancellation_requested()`](crate::WorkflowContext::is_cancellation_requested): if it's
true, clean up and return the error. If you handle the error inside the scope and don't return it,
the next step outside the scope gets the run's cancellation.

To clean up inside the scope, hold the guard that
[`ctx.cancellation_shield()`](crate::WorkflowContext::cancellation_shield) returns meanwhile.

- While the workflow is in a shield, the cancellation of the run and of the scopes around the
  shield waits.
- If the workflow has left a scope, that scope's own `cancel` reaches its steps, also when you
  await them in a shield, and also when the run was cancelled before.
- After the shield, a waiting cancellation arrives at the next wait and stops all open steps that
  it covers, including those that were started in the shield. A step that must go on belongs in a
  scope that you open with `cancellation_scope(true, …)`.

### Wait for a signal or a condition in a scope

These waits belong to a scope as well:

```rust,no_run
use durable_workflow::{json, ConditionWaitOptions, Error, Worker};
use std::time::Duration;
# fn configure(worker: &mut Worker) {

worker.register_workflow("approval", |ctx, _input| async move {
    let ended = ctx.cancellation_scope(false, |scoped| async move {
        let approval = scoped.start(scoped.wait_signal("approve"));
        let ready = scoped.start(scoped.wait_condition(
            ConditionWaitOptions::new("ready", "sha256:ready").timeout(Duration::from_secs(3600)),
            || Ok(false),
        ));
        if let Some(scope) = scoped.current_cancellation_scope() {
            scope.cancel(Some("no longer needed"))?;
        }
        let approved = approval.await;
        let _ = ready.await;
        approved
    });
    match ended.await {
        Err(Error::CancellationScopeRequested(_)) => {}
        other => {
            other?;
        }
    }
    Ok(json!("done"))
});
# }
```

A signal that arrives after the cancellation isn't lost.
[`next_signal`](crate::WorkflowContext::next_signal) returns it.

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

Local activities and service calls can't belong to a scope. The workflow task then fails, and
the log says why. Your workflow doesn't get an error, so it doesn't undo its work by mistake.
The run goes on when you deploy code without that step.
