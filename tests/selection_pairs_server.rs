//! The selection pairs Native 3.67.0 added (Server #1808) against a live
//! Server: a timer racing a child, a group of children or a condition wait.
//! Ordinary cargo tests leave these ignored: they need
//! `DURABLE_WORKFLOW_SERVER_URL` and `DURABLE_WORKFLOW_AUTH_TOKEN` for an
//! isolated Server. The receipt-ordered condition cases also need the Server
//! to let workers author ordered conditions
//! (`DW_ORDERED_CONDITION_WAIT_AUTHORING=1`).
//! `DURABLE_WORKFLOW_SELECTION_FIXTURE_DIR`, when set, receives each run's
//! history export for the replay corpus.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{json, Client, Value, Worker, WorkflowHandle, WorkflowResultOptions};
use std::time::Duration;

#[path = "selection_pair_support/mod.rs"]
mod support;

use support::{pair_worker, PAIR};

fn client() -> Client {
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").expect("isolated Server URL"))
        .token(Some(
            std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").expect("isolated Server token"),
        ))
        .namespace("default")
        .build()
        .unwrap()
}

fn queue() -> String {
    format!("rust-pair-{}", durable_workflow::Uuid::new_v4())
}

async fn tick(worker: &Worker) {
    match worker.run_once().await {
        Ok(_) => {}
        Err(error) if error.to_string().contains("stale_worker_registration") => {
            worker.register().await.expect("re-registration");
        }
        Err(error) => panic!("actual Worker tick: {error:?}"),
    }
}

async fn history(client: &Client, handle: &WorkflowHandle) -> Value {
    client
        .export_workflow_history(&handle.workflow_id, handle.run_id.as_deref().unwrap())
        .await
        .expect("history export")
}

fn events<'a>(export: &'a Value, kind: &str) -> Vec<&'a Value> {
    export["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["type"] == kind || event["event_type"] == kind)
        .collect()
}

/// Tick `worker` (when given) until the run's history records `kind`.
async fn until_recorded(
    worker: Option<&Worker>,
    client: &Client,
    handle: &WorkflowHandle,
    kind: &str,
) -> Value {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match worker {
                Some(worker) => tick(worker).await,
                None => tokio::time::sleep(Duration::from_millis(100)).await,
            }
            let history = history(client, handle).await;
            if !events(&history, kind).is_empty() {
                return history;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{kind} within 30s"))
}

async fn tick_until_closed(worker: &Worker, handle: &WorkflowHandle) -> Value {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            tick(worker).await;
            if let Ok(result) = handle
                .result_selected_run(
                    WorkflowResultOptions::new().timeout(Duration::from_millis(10)),
                )
                .await
            {
                return result;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} did not close within 60s", handle.workflow_id))
}

/// Start the pair's run and tick until its selection is authored.
async fn start(pair: &str) -> (Client, String, Worker, WorkflowHandle) {
    let client = client();
    let queue = queue();
    let worker = pair_worker(&client, &queue);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(PAIR, &queue, &queue, json!([pair]))
        .await
        .unwrap();
    (client, queue, worker, handle)
}

/// Export the closed run (into the fixture directory when set), check its
/// selection, and replay it offline with the same workflow code.
async fn finish(
    client: &Client,
    queue: &str,
    handle: &WorkflowHandle,
    pair: &str,
    winner: &str,
) -> Value {
    let export = history(client, handle).await;
    if let Ok(dir) = std::env::var("DURABLE_WORKFLOW_SELECTION_FIXTURE_DIR") {
        std::fs::write(
            format!("{dir}/selection-{pair}.json"),
            serde_json::to_vec_pretty(&export).unwrap(),
        )
        .unwrap();
    }
    let resolved = events(&export, "SelectionResolved");
    assert_eq!(resolved.len(), 1, "{export}");
    assert_eq!(resolved[0]["payload"]["operation_kind"], winner, "{export}");
    let history = WorkflowHistory::from_export(export.clone()).expect("history export bundle");
    let report = WorkflowEnvironment::from_worker(pair_worker(client, queue))
        .replay(&history)
        .expect("the closed run replays");
    assert!(report.completed, "{report:?}");
    export
}

/// The timer's `SelectionOperationCancelled` and `TimerCancelled`.
fn assert_timer_cancelled(export: &Value, base: u64) {
    let cancelled = events(export, "SelectionOperationCancelled");
    assert_eq!(cancelled.len(), 1, "{export}");
    assert_eq!(cancelled[0]["payload"]["operation_kind"], "timer");
    assert_eq!(cancelled[0]["payload"]["member_base_sequence"], base);
    assert_eq!(events(export, "TimerCancelled").len(), 1, "{export}");
}

#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (selection_member_pairs)"]
async fn server_child_beats_a_timer_and_cancels_it() {
    let pair = "child-beats-timer";
    let (client, queue, worker, handle) = start(pair).await;
    let result = tick_until_closed(&worker, &handle).await;
    println!("{pair} result: {result}");
    assert_eq!(result["kind"], "child", "{result}");
    assert_eq!(result["timer_losers"], json!(["timer"]), "{result}");
    let export = finish(&client, &queue, &handle, pair, "child").await;
    assert_timer_cancelled(&export, 2);
}

#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (selection_member_pairs)"]
async fn server_timer_beats_a_child_that_keeps_running() {
    let pair = "timer-beats-child";
    let (client, queue, worker, handle) = start(pair).await;
    let result = tick_until_closed(&worker, &handle).await;
    println!("{pair} result: {result}");
    assert_eq!(result["kind"], "timer", "{result}");
    let export = finish(&client, &queue, &handle, pair, "timer").await;
    // The losing child completed after the timer won.
    assert_eq!(events(&export, "ChildRunCompleted").len(), 1, "{export}");
    assert!(events(&export, "SelectionOperationCancelled").is_empty());
}

#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (selection_member_pairs)"]
async fn server_child_group_beats_a_timer_and_cancels_it() {
    let pair = "group-beats-timer";
    let (client, queue, worker, handle) = start(pair).await;
    let result = tick_until_closed(&worker, &handle).await;
    println!("{pair} result: {result}");
    assert_eq!(result["kind"], "group", "{result}");
    assert_eq!(result["timer_losers"], json!(["timer"]), "{result}");
    let export = finish(&client, &queue, &handle, pair, "group").await;
    // The timer is the selection's third position.
    assert_timer_cancelled(&export, 3);
    assert_eq!(events(&export, "ChildRunCompleted").len(), 2, "{export}");
}

#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (selection_member_pairs)"]
async fn server_timer_beats_a_condition() {
    let pair = "timer-beats-condition";
    let (client, queue, worker, handle) = start(pair).await;
    let result = tick_until_closed(&worker, &handle).await;
    println!("{pair} result: {result}");
    assert_eq!(result["kind"], "timer", "{result}");
    finish(&client, &queue, &handle, pair, "timer").await;
}

#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (selection_member_pairs)"]
async fn server_condition_beats_a_timer_and_cancels_it() {
    let pair = "condition-beats-timer";
    let (client, queue, worker, handle) = start(pair).await;
    until_recorded(Some(&worker), &client, &handle, "ConditionWaitOpened").await;
    client
        .signal_workflow(&handle.workflow_id, "approve", json!([]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("{pair} result: {result}");
    assert_eq!(result["kind"], "condition", "{result}");
    assert_eq!(result["timer_losers"], json!(["timer"]), "{result}");
    let export = finish(&client, &queue, &handle, pair, "condition").await;
    assert_timer_cancelled(&export, 1);
}

/// A timer that fires while a receipt-ordered condition is open is only a
/// `SelectionCandidateReady`: the condition decides first, over the inputs
/// received before the fire. `approve` arrived first, so the condition wins.
#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later with DW_ORDERED_CONDITION_WAIT_AUTHORING=1"]
async fn server_ordered_condition_decides_before_a_timer_and_wins() {
    let pair = "ordered-condition-beats-timer";
    let (client, queue, worker, handle) = start(pair).await;
    let opened = until_recorded(Some(&worker), &client, &handle, "ConditionWaitOpened").await;
    assert_eq!(
        events(&opened, "ConditionWaitOpened")[0]["payload"]["condition_wait_input_order"],
        "durable_receipt_order",
        "{opened}"
    );
    // With no Worker ticking, the signal is received and then the timer fires.
    client
        .signal_workflow(&handle.workflow_id, "approve", json!([]))
        .await
        .unwrap();
    until_recorded(None, &client, &handle, "TimerFired").await;
    let result = tick_until_closed(&worker, &handle).await;
    println!("{pair} result: {result}");
    assert_eq!(result["kind"], "condition", "{result}");
    let export = finish(&client, &queue, &handle, pair, "condition").await;
    let candidate = events(&export, "SelectionCandidateReady");
    assert_eq!(candidate.len(), 1, "{export}");
    assert_eq!(candidate[0]["payload"]["operation_kind"], "timer");
    let satisfied = events(&export, "ConditionWaitSatisfied");
    assert_eq!(satisfied.len(), 1, "{export}");
    assert!(
        satisfied[0]["payload"]["input_receipt_sequence"].is_u64(),
        "{export}"
    );
}

/// No input satisfied the receipt-ordered condition before the timer fired,
/// so the condition resolves unsatisfied, naming the timer's fire, and the
/// timer wins.
#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later with DW_ORDERED_CONDITION_WAIT_AUTHORING=1"]
async fn server_timer_beats_an_ordered_condition_after_it_decides() {
    let pair = "timer-beats-ordered-condition";
    let (client, queue, worker, handle) = start(pair).await;
    until_recorded(Some(&worker), &client, &handle, "ConditionWaitOpened").await;
    until_recorded(None, &client, &handle, "TimerFired").await;
    let result = tick_until_closed(&worker, &handle).await;
    println!("{pair} result: {result}");
    assert_eq!(result["kind"], "timer", "{result}");
    let export = finish(&client, &queue, &handle, pair, "timer").await;
    let candidate = events(&export, "SelectionCandidateReady");
    assert_eq!(candidate.len(), 1, "{export}");
    assert_eq!(candidate[0]["payload"]["operation_kind"], "timer");
    let resolved = events(&export, "SelectionResolved");
    assert_eq!(
        resolved[0]["payload"]["resolution_event_type"],
        "TimerFired"
    );
}
