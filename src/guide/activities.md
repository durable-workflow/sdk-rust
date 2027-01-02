# Activities

An activity does the work that can fail, so it can run more than once. Make its effects
safe to repeat, for example with an idempotency key.

## Say which errors are worth a retry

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

[`ActivityError::new`](crate::ActivityError::new) alone is retried as the retry policy
says. `non_retryable(true)` ends the activity at once. So does a type that the policy
lists in
[`non_retryable_error_types`](crate::ActivityRetryPolicy::non_retryable_error_types).
Workflow code gets [`Error::ActivityFailed`](crate::Error::ActivityFailed) with the
type and the number of the attempt.

## More than one argument

An activity gets a list of arguments, which a Rust tuple matches:

```rust
use durable_workflow::{json, Value, Worker};
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let mut worker = Worker::new(durable_workflow::Client::new("http://localhost:8080")?, "test");

worker.register_typed_activity_args(
    "orders.charge",
    |_ctx, (order, cents): (String, u64)| async move { Ok(format!("{order}: {cents}")) },
);
worker.register_workflow("order", |ctx, _input: Value| async move {
    let receipt: String = ctx.activity_typed("orders.charge", ("order-42", 500_u64)).await?;
    Ok(json!(receipt))
});
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# assert_eq!(env.run_workflow("order", ()).await?, json!("order-42: 500"));
# Ok(())
# }
```

In PHP the same call is `$context->activity('orders.charge', ['order-42', 500])`. To pass one
argument that is a list, write `(vec![12_u64, 34],)`.

## Retries and their delays

Without a retry policy, a failed activity runs again without a limit, after 1, 2, 4, 8, 16, 32
and 64 seconds, and then every 100 seconds. The worker's log names the error, the attempt and
the time to the next one. A step that must not run twice needs a policy with one attempt:

```rust
use durable_workflow::ActivityRetryPolicy;
use std::time::Duration;

let once = ActivityRetryPolicy::new(1);

// 9 attempts, with 1, 2, 4, 8, 16, 32, 60 and 60 seconds between them.
let policy = ActivityRetryPolicy::new(9).exponential_backoff(
    Duration::from_secs(1),
    2,
    Some(Duration::from_secs(60)),
);

// No limit, with 5 seconds between the attempts.
let steady = ActivityRetryPolicy::unlimited().backoff_intervals([Duration::from_secs(5)]);
# let _ = (once, policy, steady);
```

The number counts the first attempt. What a policy doesn't name is as without a policy. A
[local activity](crate::WorkflowContext::local_activity) runs inside the workflow's task and
has one attempt, unless its policy names a number. If the workflow starts one and returns without
awaiting it, the worker still runs it before the workflow ends.

You can change these options while runs are open. The change applies to activities that start
afterwards.

Inside the activity, [`ctx.retry_info()`](crate::ActivityContext::retry_info) tells which
attempt it is, and `is_last_configured_attempt()` whether another one can follow. It returns
`None` if the worker doesn't know the policy, as in a local activity.

## Go on where the last attempt stopped

A long activity records its progress with
[`ActivityContext::heartbeat`](crate::ActivityContext::heartbeat). The next attempt can
read the last progress that the Server recorded:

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

`Err` means that the Server can't tell, for example in a test without a Server. The last
progress before a crash can be missing, so an item may be processed twice. The
[batch example](https://github.com/durable-workflow/sdk-rust/blob/main/examples/CHECKPOINTED_BATCH.md)
shows how to deal with that.

If the workflow was cancelled, `heartbeat` returns an error. Clean up and return, or pass the
error on with `?`. An activity without heartbeats runs to its end, and its result is dropped.
[`Worker::drop_cancelled_activities(true)`](crate::Worker::drop_cancelled_activities) stops it
at its next `.await` instead.

After a timeout, `heartbeat` returns an error too. The worker then stops the activity at its
next `.await`, because the next attempt may already run. Only `Drop` implementations still run.

## Code that blocks

Activities run on Tokio. Run blocking code and long calculations with
`tokio::task::spawn_blocking`. Otherwise they also stop the worker's other tasks, and
the worker can't stop an activity that timed out.

A workflow mustn't block its thread either, for example with `std::thread::sleep`. The
results of activities that have ended on the same worker can then arrive late, so the
Server may run such an activity again.

While an activity runs, the worker renews its lease. You don't need heartbeats for
that. If the Server can't be reached, the activity goes on until its last confirmed
lease is about to end. Then the worker stops the activity, and its retry policy decides
whether it runs again.

## Large inputs and results

If the namespace has payload storage, large values go there by themselves. Without it, a
result above the Server's limit fails the activity with `ActivityResultTooLarge`, and it
isn't retried. A worker loads up to 64 MiB of stored values for one answer. Change that with
[`ClientBuilder::max_external_payload_bytes`](crate::ClientBuilder::max_external_payload_bytes).

A single workflow task can also schedule too much at once. The run then fails with
`Structural limit exceeded`. Start the activities in smaller groups, or move groups into
child workflows.
