# Signals and updates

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
