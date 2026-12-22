# Look after runs

## Repair a stuck run

A run can wait for a workflow task that failed or got lost. After you have fixed the cause,
let the Server try again:

```rust,no_run
# async fn recover(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
let receipt = client.repair_workflow("order-42").await?;
match receipt.outcome.as_deref() {
    Some("repair_dispatched") => println!("a task was dispatched again"),
    Some("repair_not_needed") => println!("the run could already make progress"),
    other => println!("repair answered {other:?}"),
}
# Ok(())
# }
```

A repair doesn't change the history and doesn't run finished steps again.
[`repair_workflow_run`](crate::Client::repair_workflow_run) repairs one run and refuses if the
workflow has gone on to another.

## See a run's activities

```rust,no_run
# async fn inspect(client: durable_workflow::Client) -> durable_workflow::Result<()> {
let description = client.describe_workflow_run("workflow-id", "run-id").await?;
let view = client.get_run_activities("workflow-id", "run-id").await?;
println!("run status: {}", description.status.as_deref().unwrap_or("unavailable"));
for activity in view.activities {
    println!(
        "activity {:?}: status {:?}, attempts {:?}, last heartbeat {:?}",
        activity.activity_type,
        activity.status,
        activity.attempt_count,
        activity.last_heartbeat_at,
    );
}
# Ok(())
# }
```

A value that the Server doesn't know is `None`.
