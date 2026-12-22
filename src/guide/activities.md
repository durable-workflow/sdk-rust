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

## Code that blocks

Activities run on Tokio. Run blocking code and long calculations with
`tokio::task::spawn_blocking`. Otherwise they also stop the worker's other tasks, and
the worker can't stop an activity that was cancelled or timed out.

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
