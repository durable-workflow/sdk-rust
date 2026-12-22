# Start workflows, now or on a schedule

[`WorkflowStartOptions`](crate::WorkflowStartOptions) sets a run's timeouts, its
memo and its search attributes:

```rust,no_run
# async fn start(client: &durable_workflow::Client) -> Result<(), Box<dyn std::error::Error>> {
use durable_workflow::{json, SearchAttributeUpdate, WorkflowStartOptions};

let options = WorkflowStartOptions::new()
    .execution_timeout_seconds(3600)
    .memo("customer", json!({"name": "Grace", "tier": "gold"}))
    .search_attributes(
        SearchAttributeUpdate::new()
            .keyword("Region", "eu-west")?
            .int("Priority", 2)?,
    );
let handle = client
    .start_workflow_with_options("orders.checkout", "orders", "order-42", options, json!([]))
    .await?;
# let _ = handle;
# Ok(())
# }
```

A memo comes back when you describe or list runs, but you can't search for it.
Search attributes can be searched. Register them first: the Server refuses an
unknown one, or a value of the wrong type, with HTTP 422. Workflow code changes both
with [`upsert_memo`](crate::WorkflowContext::upsert_memo) and
[`upsert_search_attributes`](crate::WorkflowContext::upsert_search_attributes).

## Leave time for cleanup before a timeout

A run that times out normally ends without running any more of your code. With
`timeout_cleanup_seconds`, the last part of the timeout belongs to your cleanup:

```rust,no_run
# async fn start(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::{json, WorkflowStartOptions};

let options = WorkflowStartOptions::new()
    .execution_timeout_seconds(3_600)
    .timeout_cleanup_seconds(300);
client
    .start_workflow_with_options("orders.checkout", "orders", "order-42", options, json!([]))
    .await?;
# Ok(())
# }
```

When that part begins, the next wait in the workflow returns
[`Error::CooperativeCancellationRequested`](crate::Error::CooperativeCancellationRequested)
with the cause `Timeout`. Clean up under
[`cancellation_shield`](crate::WorkflowContext::cancellation_shield), then return the
error. The run ends as timed out.

This needs a running worker with
[`cooperative_cancellation(true)`](crate::Worker::cooperative_cancellation) on the
task queue. Otherwise nothing starts, and the call returns
`Error::TimeoutCleanupNotSupported`.

## Schedules

[`Client::create_schedule`](crate::Client::create_schedule) starts a workflow again
and again, by cron expressions or intervals:

```rust,no_run
use durable_workflow::{
    Client, ScheduleAction, ScheduleOptions, ScheduleOverlapPolicy, ScheduleSpec,
    SearchAttributeUpdate,
};
# async fn create(client: &Client) -> durable_workflow::Result<()> {
let schedule = client
    .create_schedule(
        ScheduleOptions::new(
            ScheduleSpec::new().cron("0 2 * * *").timezone("Europe/Berlin"),
            ScheduleAction::new("reports.nightly", serde_json::json!({"region": "eu"}))?
                .task_queue("reports"),
        )
        .schedule_id("nightly-eu")
        .overlap_policy(ScheduleOverlapPolicy::Skip)
        .search_attributes(SearchAttributeUpdate::new().keyword("Region", "eu")?)?,
    )
    .await?;
schedule.pause(Some("maintenance window")).await?;
schedule.resume(None).await?;
# Ok(())
# }
```

The [`ScheduleHandle`](crate::ScheduleHandle) also describes, updates, triggers,
backfills and deletes the schedule. For an existing one, use
[`Client::schedule_handle`](crate::Client::schedule_handle).

A scheduled run can read which time it was started for. Use that time to choose the
data that the run processes, because the run itself may start later:

```rust,no_run
# use durable_workflow::{Client, Error, Worker, json};
# fn configure(client: Client) {
let mut worker = Worker::new(client, "reports");
worker.register_workflow("reports.daily", |ctx, _input| async move {
    let window_end = ctx
        .schedule_origin()?
        .and_then(|origin| origin.occurrence_time)
        .ok_or_else(|| Error::Codec("start this workflow from a schedule".into()))?;
    ctx.activity("reports.build", json!([window_end])).await
});
# }
```

`occurrence_time` is `None` if somebody triggered the schedule by hand.
