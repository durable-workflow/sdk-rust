//! `WorkflowContext::next_signal` against an isolated published Server.
use durable_workflow::{
    json,
    testing::{WorkflowEnvironment, WorkflowHistory},
    Client, Value, Worker, WorkflowResultOptions,
};
use std::time::Duration;

const WORKFLOW: &str = "next-signal-votes";

fn client() -> Client {
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

/// A fresh Worker with its own Client, as a replacement process would build.
fn worker(queue: &str) -> Worker {
    let mut worker = Worker::new(client(), queue).poll_timeout(Duration::from_millis(10));
    worker.register_workflow(WORKFLOW, |ctx, _| async move {
        // The first vote arrives while the timer runs, before the first read.
        ctx.sleep(Duration::from_secs(1)).await?;
        let first = ctx.next_signal("vote").await?;
        let second = ctx.next_signal("vote").await?;
        let third = ctx
            .next_signal("vote")
            .timeout(Duration::from_secs(600))
            .await?;
        Ok(json!([first, second, third]))
    });
    worker
        .declare_workflow_signal::<Vec<Value>>(WORKFLOW, "vote")
        .unwrap();
    worker
}

fn next_signal_waits(export: &Value) -> Vec<&Value> {
    export["history_events"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|event| {
            // Exports name the event type `type`; worker tasks name it `event_type`.
            (event["type"] == "ConditionWaitOpened" || event["event_type"] == "ConditionWaitOpened")
                && event["payload"]["condition_key"] == "next_signal:vote"
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires isolated published Server"]
async fn next_signal_reads_early_and_late_signals_across_worker_replacement() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let client = client();
    let queue = format!("rust-next-signal-{}", durable_workflow::Uuid::new_v4());
    let first_worker = worker(&queue);
    first_worker.register().await.unwrap();
    let handle = client
        .start_workflow(WORKFLOW, &queue, &queue, json!([]))
        .await
        .unwrap();
    let run_id = handle.run_id.clone().unwrap();
    handle.signal("vote", json!(["early"])).await.unwrap();

    // The first Worker reads the early vote without a wait, then opens one
    // wait for the second vote. It stops once that wait is in history.
    let watcher = client.clone();
    let (workflow_id, watched_run) = (handle.workflow_id.clone(), run_id.clone());
    tokio::time::timeout(
        Duration::from_secs(45),
        first_worker.run_until(async move {
            loop {
                let export = watcher
                    .export_workflow_history(&workflow_id, &watched_run)
                    .await
                    .unwrap();
                if !next_signal_waits(&export).is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
    drop(first_worker);

    // Both later votes arrive while no Worker runs.
    handle.signal("vote", json!(["second"])).await.unwrap();
    handle.signal("vote", json!(["third"])).await.unwrap();

    let replacement = worker(&queue);
    replacement.register().await.unwrap();
    let watcher = handle.clone();
    tokio::time::timeout(
        Duration::from_secs(45),
        replacement.run_until(async move {
            loop {
                if watcher.describe().await.unwrap().is_terminal() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!([["early"], ["second"], ["third"]])
    );

    let export = client
        .export_workflow_history(&handle.workflow_id, &run_id)
        .await
        .unwrap();
    // Only the second read waited: the first and third found their vote in history.
    assert_eq!(next_signal_waits(&export).len(), 1, "{export}");
    let history = WorkflowHistory::from_export(export).unwrap();
    let report = WorkflowEnvironment::from_worker(worker(&queue))
        .replay(&history)
        .unwrap();
    assert!(report.completed);
    println!(
        "PASS: next_signal read an early vote, a vote that resumed a wait, and a buffered vote across a \
         worker replacement; the export replayed offline"
    );
}
