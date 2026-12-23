# Work with other workflows

## Choose a child workflow's ID

Give a child an ID that you can work out later, so that other code can signal or query it:

```rust
# use durable_workflow::{json, ChildWorkflowOptions, Worker};
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let mut worker = Worker::new(durable_workflow::Client::new("http://localhost:8080")?, "test");
worker.register_workflow("orders.parent", |ctx, input| async move {
    let order = input[0].as_str().unwrap_or_default().to_string();
    let shipment = ctx
        .start_child_workflow(
            "orders.ship",
            ChildWorkflowOptions::new("shipping").workflow_id(format!("{order}-shipment")),
            json!([order]),
        )
        .await?;
    Ok(json!({"shipment": shipment.child.workflow_id, "result": shipment.result}))
});
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# env.mock_child_workflow("orders.ship", |_| async { Ok(json!("sent")) });
# let result = env.run_workflow("orders.parent", ["order-42"]).await?;
# assert_eq!(result, json!({"shipment": "order-42-shipment", "result": "sent"}));
# Ok(())
# }
```

The ID has 1 to 128 ASCII letters, digits or `._:-`. It must not belong to another
workflow in the namespace, open or closed. Otherwise the parent waits with the error
`child_workflow_id_unavailable` in the worker's log.

Changing the ID for runs that already started the child breaks their replay. Use a
[patch](crate::guide::versioning) for that.

## Signal another workflow

```rust
# use durable_workflow::{Client, ExternalSignalOutcome, Worker, json};
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let client = Client::new("http://localhost:8080")?;
let mut worker = Worker::new(client, "orders");
worker.register_workflow("orders.approve", |ctx, _input| async move {
    let sent = ctx
        .signal_external_workflow("order-42", "approve", json!(["manager"]))
        .await?;
    match sent.outcome {
        ExternalSignalOutcome::Delivered => Ok(json!("approved")),
        // target_not_found, target_closed or rejected, with a stable reason
        // such as instance_not_found, run_not_active or unknown_signal.
        _ => Ok(json!({"not_delivered": sent.outcome.as_str(), "reason": sent.reason})),
    }
});
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# assert_eq!(env.run_workflow("orders.approve", ()).await?, json!("approved"));
# assert_eq!(env.sent_signals()[0].workflow_id, "order-42");
# Ok(())
# }
```

The signal is sent once, also when the workflow is replayed. If it can't be delivered,
that isn't an error: `outcome` says so, and your code decides. Add `.run_id(run_id)` to
signal only one run.

## Continue as new with the promoted build

[`continue_as_new`](crate::WorkflowContext::continue_as_new) starts the next run on the
same build as this one. To move to the build that is promoted by then, return

```rust,ignore
ctx.continue_as_new_with_target(ContinueAsNewOptions::new(), ContinueAsNewTarget::Promoted, args)
```

That build must understand the arguments that you pass.
