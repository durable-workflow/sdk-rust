# Errors

## Use your own error types in an activity

`?` in an activity accepts [`Error`](enum@crate::Error). For another error, take its message:

```rust
use durable_workflow::{Error, Result};

fn read_price_list(path: &str) -> Result<String> {
    std::fs::read_to_string(path).map_err(|error| Error::activity_handler(error.to_string()))
}
```

For a type of your own, implement `From` once. The name that you give to
[`ActivityError::new`](crate::ActivityError::new) is shown in the history and in Waterline:

```rust
use durable_workflow::{ActivityError, Error};

enum ShopError {
    OutOfStock(String),
}

impl From<ShopError> for Error {
    fn from(error: ShopError) -> Self {
        match error {
            ShopError::OutOfStock(item) => {
                ActivityError::new("shop.out_of_stock", format!("{item} is out of stock")).into()
            }
        }
    }
}
```

The retry policy applies to both. See
[which errors are worth a retry](crate::guide::activities#say-which-errors-are-worth-a-retry).

## Tell the workflow the cause

An activity can report why it failed, the nearest cause first:

```rust
use durable_workflow::{ActivityError, Error, FailureCause};

fn ledger_failure() -> Error {
    ActivityError::new("ledger.unavailable", "The entry was not posted")
        .with_source(
            FailureCause::new("ledger.busy", "Storage busy")
                .with_source(FailureCause::new("ledger.connection_reset", "Connection reset")),
        )
        .into()
}
```

Workflow code reads the list with [`ActivityFailure::causes()`](crate::ActivityFailure::causes):

```rust
use durable_workflow::{json, Error, Worker};
# #[tokio::main]
# async fn main() -> durable_workflow::Result<()> {
# let mut worker = Worker::new(durable_workflow::Client::new("http://localhost:8080")?, "test");

worker.register_workflow("booking", |ctx, _input| async move {
    match ctx.activity("ledger.post", json!([])).await {
        Err(Error::ActivityFailed(failure)) => {
            let types: Vec<_> = failure.causes().iter().map(|cause| cause.failure_type).collect();
            Ok(json!(types))
        }
        other => other,
    }
});
# let mut env = durable_workflow::testing::WorkflowEnvironment::from_worker(worker);
# env.mock_activity("ledger.post", |_, _| async {
#     Err(durable_workflow::ActivityError::new("ledger.unavailable", "not posted")
#         .non_retryable(true)
#         .with_source(durable_workflow::FailureCause::new("ledger.busy", "Storage busy"))
#         .into())
# });
# assert_eq!(env.run_workflow("booking", ()).await?, json!(["ledger.busy"]));
# Ok(())
# }
```

The Server passes causes on only if it runs with `DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`.
Upgrade all workers before you turn that on. The history of a run with causes is exported with
[`Client::export_portable_workflow_history`](crate::Client::export_portable_workflow_history).

## Long error messages

The SDK shortens a failure that is too large, and marks the place. A message can have 62 KiB,
and the details 64 KiB. Details that don't fit are left out as a whole. The type of the error
and the decision about a retry always stay.
