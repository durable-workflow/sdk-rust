# Parallel work

[`ctx.parallel`](crate::WorkflowContext::parallel) waits for several steps and returns
their results in the order in which you wrote them. If one fails, it returns
[`Error::ParallelFailed`](crate::Error::ParallelFailed), and the others keep running.

## When one of them fails

Choose another behavior by name, and allow it on the worker:

```rust,no_run
use durable_workflow::{Client, ParallelFailurePolicy, Worker};
# fn configure(client: Client) {

let worker = Worker::new(client, "payments").parallel_group_policies([
    ParallelFailurePolicy::CancelRemaining,
    ParallelFailurePolicy::Settle,
]);
# }
```

| Method | What it does |
| --- | --- |
| `parallel_cancel_remaining` | Cancels the others and returns the first failure |
| `parallel_settled` | Waits for all of them and returns each result or failure |
| `parallel_propagate` | Returns the failure that happened first. The others keep running |

Use one policy for a whole group, and don't change it for runs that already started.

## The first of two

[`ctx.select`](crate::WorkflowContext::select) and
[`ctx.select_keyed`](crate::WorkflowContext::select_keyed) wait for the first of two
steps, for example an activity and a timer. The other one keeps running. `cancel()` on its
handle stops it. The Server lists the
[pairs that it supports](https://durable-workflow.com/docs/features/concurrency#selection-pairs).

```rust
use durable_workflow::{json, ConditionWaitOptions, ParallelOperation, Worker};
use std::time::Duration;
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let mut worker = Worker::new(durable_workflow::Client::new("http://localhost:8080")?, "test");

worker.register_workflow("payment", |ctx, _input| async move {
    let signals = ctx.clone();
    let withdrawn = ConditionWaitOptions::new("withdrawn", "v1");
    let race = ctx
        .select(vec![
            ParallelOperation::condition(withdrawn, move || {
                Ok(!signals.signals("withdraw")?.is_empty())
            }),
            ParallelOperation::timer(Duration::from_secs(3600)),
        ])
        .await?;
    if race.index == 0 {
        return Ok(json!("withdrawn"));
    }
    ctx.activity("charge", json!([42])).await
});
worker.declare_workflow_signals("payment", &["withdraw"])?;
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# env.mock_activity("charge", |_, _| async { Ok(json!("charged")) });
# assert_eq!(env.run_workflow("payment", ()).await?, json!("charged"));
# env.signal_after(Duration::from_secs(60), "withdraw", ())?;
# assert_eq!(env.run_workflow("payment", ()).await?, json!("withdrawn"));
# Ok(())
# }
```

If one of them is already decided when the race begins, it wins at once, and the race
starts nothing: a signal that has arrived, or a condition that is true. If there are
several, the first one in the list wins. So when the signal has already arrived, an
activity in the race doesn't start. If it has to run in any case, call it after the race.
