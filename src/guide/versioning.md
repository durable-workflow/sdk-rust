# Change a workflow that has open runs

An open run must take the same steps as before when it is replayed. Keep the old code for it,
and choose with a patch:

```rust
# use durable_workflow::{json, Value, Worker};
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let mut worker = Worker::new(durable_workflow::Client::new("http://localhost:8080")?, "test");
worker.register_workflow("orders", |ctx, order: Value| async move {
    if ctx.patched("pricing-v2")? {
        ctx.activity("price-v2", order).await
    } else {
        ctx.activity("price", order).await
    }
});
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# env.mock_activity("price-v2", |_, _| async { Ok(json!(42)) });
# assert_eq!(env.run_workflow("orders", ()).await?, json!(42));
# Ok(())
# }
```

A run that was already past this point takes the old branch, and new runs take the new one.
[`get_version`](crate::WorkflowContext::get_version) does the same with numbers.

To switch a whole queue at one moment, declare the patch with
[`Worker::supported_patch_ids`](crate::Worker::supported_patch_ids) and activate it on the
Server, which needs `DW_WORKFLOW_TURN_ENROLLMENT=true` for that:
[staged patches](https://durable-workflow.com/docs/features/versioning#staged-patches).

## Change an option of a step

Task queues, timeouts, retry and cancellation policies, the duration of a timer and the time
limit of a condition need no patch. A step that has begun keeps the options that it began with,
and the change applies to steps that begin afterwards. A child's explicit workflow ID isn't such
an option: another ID is another child.

## Remove the old branch

First check that no open run needs it. This takes a token of an operator or admin:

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

Keep the branch while any run is legacy or unknown. Then replace the `if` with
`ctx.deprecate_patch("pricing-v2")?` and the new branch. Remove that call too when no run that
recorded the patch is replayed any more.

## Conditions

[`wait_condition!`](crate::wait_condition) records an identity made from the module's path and
the condition's code. If you move or change the condition while a run waits for it, that run no
longer fits. With [`ConditionWaitOptions::new`](crate::ConditionWaitOptions::new) you choose the
identity yourself. Change it when the condition means something else.

## The time in a workflow

[`ctx.replay_now()`](crate::WorkflowContext::replay_now) returns the time of the last recorded
step that the workflow has waited for, or the start of the run if there is none. It stays the
same until the next one, and on every replay. It isn't the time at which the code runs.

| After | The time is |
| --- | --- |
| An activity, a timer or a child workflow | When it ended, or failed |
| [`wait_signal`](crate::WorkflowContext::wait_signal) | When the signal arrived |
| `wait_condition!` | When the condition was met, or its time limit ended |
| A group | When its last member ended, or when the failure happened that you get |
| A race | When it was decided |

A side effect, a local activity or a version marker doesn't move it. It never goes back: a
signal that arrived before the last step leaves the time as it is.
