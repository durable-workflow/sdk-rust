# Signals and updates

## Read signals in order

[`ctx.next_signal(name)`](crate::WorkflowContext::next_signal) returns the earliest signal
that no earlier call has returned, also one that came while the workflow did something
else. If there is none, it waits:

```rust
use durable_workflow::{json, Worker};
use std::time::Duration;
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let mut worker = Worker::new(durable_workflow::Client::new("http://localhost:8080")?, "test");

worker.register_workflow("expense", |ctx, _input| async move {
    let mut approvals = 0;
    while approvals < 2 {
        match ctx.next_signal("vote").timeout(Duration::from_secs(5 * 86_400)).await? {
            Some(vote) if vote.first() == Some(&json!(true)) => approvals += 1,
            Some(_) => return Ok(json!("rejected")),
            None => return Ok(json!("expired")),
        }
    }
    Ok(json!("approved"))
});
worker.declare_workflow_signal::<(bool,)>("expense", "vote")?;
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# env.signal("vote", [true])?;
# env.signal_after(Duration::from_secs(86_400), "vote", [true])?;
# assert_eq!(env.run_workflow("expense", ()).await?, json!("approved"));
# env.signal("vote", [false])?;
# assert_eq!(env.run_workflow("expense", ()).await?, json!("rejected"));
# assert_eq!(env.run_workflow("expense", ()).await?, json!("expired"));
# Ok(())
# }
```

A call that times out returns `None` and takes no signal. Wait for one `next_signal` per name
at a time, and don't mix it with `wait_signal` for the same name.
[`ctx.signals(name)`](crate::WorkflowContext::signals) returns all signals of that name so
far. Use it in conditions.

A workflow sees the signals and updates that arrived before its next recorded step. If one
arrives while an activity runs, the workflow sees it after the activity. A replay sees the
same. When a task brings updates, their handlers run first, in order, and then the workflow
goes on.

## Signals with types

[`ctx.wait_signal_as::<T>(name)`](crate::WorkflowContext::wait_signal_as) and
[`ctx.signals_as::<T>(name)`](crate::WorkflowContext::signals_as) read the whole argument list
as `T`. For a single boolean, that's `(bool,)`.

A signal stays in the history of the run. If you change the type, the new one must still read
the old arguments. Otherwise the workflow task fails with `payload_type_mismatch`, and the run
waits for a worker that can read them. If you convert the arguments yourself and return the
error, the workflow fails, or in a replay the run gets stuck.

## Send again after a lost answer

The SDK never sends a signal or an update a second time by itself. If you may have to
do it, choose the request ID yourself and keep it. The Server then recognizes the
second one and returns the first receipt:

```rust,no_run
# async fn approve(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
match client
    .signal_workflow_with_request_id("order-1", "approve", ["Grace"], "approve-order-1")
    .await
{
    Err(error) if error.is_request_id_conflict() => {
        let conflict = error.request_id_conflict().expect("conflict details");
        eprintln!("{} is already {:?}", conflict.request_id, conflict.retained_command_id);
    }
    other => {
        other?;
    }
}
# Ok(())
# }
```

The same ID with another name, other arguments or another run is refused, as in the
example. An ID has 1 to 255 characters.

If the error is [`is_request_id_ambiguous`](crate::Error::is_request_id_ambiguous),
the ID belongs to several old commands and the Server did nothing. Look at the run's
history, and use a new ID.

## An update that takes longer

[`Client::update_workflow`](crate::Client::update_workflow) waits for the result. If
that takes too long, it returns `Error::UpdateStillPending` with the update's ID. The
update goes on, and you can ask for its result:

```rust,no_run
# async fn rename(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::Error;

let result = match client
    .update_workflow("order-1", "rename", ["Grace"], Some("rename-order-1"))
    .await
{
    Err(Error::UpdateStillPending(pending)) => {
        let update_id = pending.update_id.expect("Server receipt names the update");
        client.update_outcome("order-1", &update_id, Some(30)).await?
    }
    other => other?,
};
# let _ = result;
# Ok(())
# }
```

An update that failed is an `Error::Http` with status 422.

## Refuse an update before it is accepted

A validator checks an update before the workflow sees it:

```rust,no_run
# use std::sync::Arc;
# use durable_workflow::{json, UpdateRejection, Value, Worker};
# #[derive(Clone, Default)]
# struct Order { limit: u64 }
# fn configure(worker: &mut Worker) {
worker.register_update("orders", "approve", |_ctx, args| async move { Ok(args) });

// Reads only the arguments and the committed history in the QueryContext.
worker.register_update_validator("orders", "approve", |_ctx, args: Value| {
    if args[0].as_u64().unwrap_or_default() == 0 {
        return Err(UpdateRejection::new("amount must be positive")
            .with_validation_error("amount", "must be positive"));
    }
    Ok(())
});

// Or read the replayed state of a workflow registered with
// `register_replayed_workflow::<Order, _, _, _>`.
worker.register_replayed_update_validator(
    "orders",
    "increase",
    |_ctx, order: Arc<Order>, args: Value| {
        if args[0].as_u64().unwrap_or_default() > order.limit {
            return Err(UpdateRejection::new("amount exceeds the order limit"));
        }
        Ok(())
    },
);
# }
```

A validator only reads. It can't start activities, and changes that it makes to the
state are thrown away. The caller gets the reason:

```rust,no_run
# async fn approve(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
match client
    .update_workflow("order-1", "approve", [0], Some("approve-order-1"))
    .await
{
    Err(error) if error.is_update_validator_rejected() => {
        let rejection = error.update_validator_rejection().expect("rejection");
        eprintln!("rejected: {} {:?}", rejection.message, rejection.validation_errors);
    }
    other => {
        other?;
    }
}
# Ok(())
# }
```

## When an update's arguments don't fit

An accepted update whose arguments the worker can't read fails with
`update_argument_decode_failed`. The workflow goes on. The caller finds the IDs of the workflow,
the run, the update and the failure in
[`Error::update_execution_failure()`](crate::Error::update_execution_failure). A handler that
reads its arguments itself can return
[`Error::UpdateArgumentDecode`](crate::Error::UpdateArgumentDecode).
