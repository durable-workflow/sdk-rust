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

## Find runs and read their history

```rust,no_run
# async fn find(client: durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::{WorkflowHistoryOptions, WorkflowListOptions};

let mut runs = client.iter_workflows(
    WorkflowListOptions::new()
        .workflow_type("payments")
        .status("running")
        .query("OrderRef = 'order-42'"),
);
while let Some(run) = runs.next().await? {
    println!("{} / {}", run.workflow_id, run.run_id);
}

let mut events =
    client.iter_workflow_history("payment-42", "run-id", WorkflowHistoryOptions::new());
while let Some(event) = events.next().await? {
    println!("{}", event.event_type);
}
# Ok(())
# }
```

The iterators load one page after the other. After an error an iterator ends, so what you have
read until then isn't complete. The status `running` includes runs that wait. For a single page,
use [`Client::list_workflows`](crate::Client::list_workflows).

A list can contain several runs for one search attribute, because child workflows inherit them.

## Keep a closed run

The Server removes closed runs when the retention time of their namespace ends. It keeps a run
that you archive:

```rust,no_run
# async fn keep(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::WorkflowCommandOptions;

let mut options = WorkflowCommandOptions::default();
options.reason = Some("audit 2026".into());
client.archive_workflow("order-42", options).await?;
# Ok(())
# }
```

A run that is still open is refused with the reason `run_not_closed`.

## See the workers and task queues

```rust,no_run
# async fn workers(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::WorkerListOptions;

let queue = client.describe_task_queue("orders").await?;
println!("workflow tasks waiting: {}", queue.stats["workflow_tasks"]["ready_count"]);

let page = client.list_workers(WorkerListOptions::new().task_queue("orders")).await?;
for worker in page.workers {
    println!("{} runs {:?}", worker.worker_id, worker.supported_workflow_types);
}
# Ok(())
# }
```

Workers whose heartbeats have stopped are only listed with `.status("stale")`. If a page has a
`next_page_token`, pass it on to read the next one.

## Namespaces

A client with an admin token can create, change and delete namespaces:

```rust,no_run
# async fn provision(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
use durable_workflow::{CreateNamespaceOptions, NamespaceUpdate};

let created = client
    .create_namespace(
        "billing",
        CreateNamespaceOptions::new().description("Invoices").retention_days(14),
    )
    .await;
match created {
    Err(error) if !error.is_namespace_already_exists() => return Err(error),
    _ => {}
}
client
    .update_namespace("billing", NamespaceUpdate::new().retention_days(30))
    .await?;
# Ok(())
# }
```

An update changes only what you set.
[`Client::delete_namespace`](crate::Client::delete_namespace) deletes the namespace with all its
workflows, histories, schedules and stored values. That can't be undone.
