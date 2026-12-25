//! Cancellation scopes against a live Server. Ordinary cargo tests leave these
//! ignored: they need `DURABLE_WORKFLOW_SERVER_URL` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN` for an isolated Server.
//! `DURABLE_WORKFLOW_SCOPE_FIXTURE_DIR`, when set, receives each run's
//! history export for the replay corpus.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, ActivityOptions, CancelOptions, CancellationPolicy, ChildWorkflowOptions, Client,
    ConditionWaitOptions, ConditionWaitResult, Error, ParallelOperation, SearchAttributeUpdate,
    Value, Worker, WorkflowHandle, WorkflowResultOptions,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[path = "cancellation_scope_support/mod.rs"]
mod support;

use support::{
    abandoned_activity_worker, scope_worker, ABANDON, ABANDON_ELSEWHERE, ABANDON_UPDATED,
    CONTINUED, NESTED, NESTED_CONFLICT, PARENT, PREFIXED, RUN_CONFLICT, SIGNALLED, UPDATED,
    WAIT_CONDITION, WAIT_GROUP, WAIT_KEPT, WAIT_RESOLVED, WAIT_SELECTED, WAIT_SIGNAL,
};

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
    format!("rust-scope-{}", durable_workflow::Uuid::new_v4())
}

/// One Worker tick. These tests drive `run_once` without the heartbeat loop,
/// so a Server that has marked the worker stale gets a fresh registration.
async fn tick(worker: &Worker) {
    match worker.run_once().await {
        Ok(_) => {}
        Err(error) if error.to_string().contains("stale_worker_registration") => {
            eprintln!("re-registering a worker the Server marked stale");
            worker.register().await.expect("re-registration");
        }
        Err(error) => panic!("actual Worker tick: {error:?}"),
    }
}

async fn tick_until_closed(worker: &Worker, handle: &WorkflowHandle) -> Value {
    let result = tokio::time::timeout(Duration::from_secs(60), async {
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
    .await;
    result.unwrap_or_else(|_| panic!("{} did not close within 60s", handle.workflow_id))
}

async fn export(client: &Client, handle: &WorkflowHandle, name: &str) -> Value {
    let export = client
        .export_workflow_history(&handle.workflow_id, handle.run_id.as_deref().unwrap())
        .await
        .expect("history export");
    if let Ok(dir) = std::env::var("DURABLE_WORKFLOW_SCOPE_FIXTURE_DIR") {
        std::fs::write(
            format!("{dir}/{name}.json"),
            serde_json::to_vec_pretty(&export).unwrap(),
        )
        .unwrap();
    }
    export
}

fn events<'a>(export: &'a Value, kind: &str) -> Vec<&'a Value> {
    export["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["type"] == kind || event["event_type"] == kind)
        .collect()
}

/// Replay the closed run offline with the same workflow code.
fn replays(worker: Worker, export: Value) {
    let history = WorkflowHistory::from_export(export).expect("history export bundle");
    let report = WorkflowEnvironment::from_worker(worker)
        .replay(&history)
        .expect("the closed run replays");
    println!("replay report: {report:?}");
}

async fn run_scope(policy: CancellationPolicy, name: &str) {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, policy);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(PARENT, &queue, &queue, json!([]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("{name} result: {result}");
    let export = export(&client, &handle, name).await;
    let opened = events(&export, "CancellationScopeOpened");
    assert_eq!(opened.len(), 1, "{export}");
    let scope = opened[0]["payload"]["scope_id"].clone();
    assert_eq!(result["child"]["scope_cancelled"], scope, "{result}");
    assert_eq!(result["child"]["reason"], "customer withdrew", "{result}");
    assert_eq!(result["after"], 7);
    let step = events(&export, "ScopeCancellationRequested");
    assert_eq!(step.len(), 1, "{export}");
    assert_eq!(step[0]["payload"]["request_outcome"], "accepted");
    assert_eq!(events(&export, "CancellationScopeDelivered").len(), 1);
    assert_eq!(events(&export, "ActivityCancelled").len(), 1);
    assert_eq!(events(&export, "TimerCancelled").len(), 1);
    assert_eq!(events(&export, "ChildCancellationRequested").len(), 1);
    assert_eq!(events(&export, "WorkflowCompleted").len(), 1);
    replays(scope_worker(&client, &queue, policy), export);
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_cancels_an_activity_timer_and_child_and_the_parent_continues() {
    run_scope(CancellationPolicy::TryCancel, "scope-try-cancel-child").await;
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_waits_for_a_child_that_completes_its_cancellation() {
    run_scope(
        CancellationPolicy::WaitCancellationCompleted,
        "scope-wait-cancellation-completed-child",
    )
    .await;
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_cancellation_reaches_nested_scopes_and_spares_shielded_ones() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(NESTED, &queue, &queue, json!([]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("nested result: {result}");
    assert_eq!(result["inner"]["scope_cancelled"], result["inner_scope"]);
    assert_eq!(result["shielded"], json!({"ok": null}), "{result}");
    let export = export(&client, &handle, "scope-nested-shielded").await;
    assert_eq!(events(&export, "CancellationScopeOpened").len(), 3);
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_is_cancelled_after_a_signal_and_updates_run_beside_it() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(SIGNALLED, &queue, &queue, json!([]))
        .await
        .unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ticking = {
        let worker = worker.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                tick(&worker).await;
            }
        })
    };
    // Wait for the first turn, then update the run that holds an open scope.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let status = client
        .update_workflow(&handle.workflow_id, "status", json!([]), None)
        .await
        .expect("an update beside an open scope");
    assert_eq!(status, json!("open"));
    client
        .signal_workflow(&handle.workflow_id, "withdraw", json!([]))
        .await
        .unwrap();
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    ticking.await.unwrap();
    println!("signalled result: {result}");
    assert_eq!(
        result["hold"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    assert_eq!(result["hold"]["reason"], "withdrawn", "{result}");
    let export = export(&client, &handle, "scope-signal-update").await;
    let step = events(&export, "ScopeCancellationRequested");
    assert_eq!(step[0]["payload"]["cleanup_timeout_seconds"], 120);
    assert_eq!(events(&export, "UpdateCompleted").len(), 1, "{export}");
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_update_handler_cancels_the_scope_the_run_waits_in() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(UPDATED, &queue, &queue, json!([]))
        .await
        .unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ticking = {
        let worker = worker.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                tick(&worker).await;
            }
        })
    };
    // Wait until the run waits on the scope's timer, then send the update.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let history = client
                .export_workflow_history(&handle.workflow_id, handle.run_id.as_deref().unwrap())
                .await
                .expect("history export");
            if !events(&history, "TimerScheduled").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the scope's timer was scheduled");
    let scope = client
        .update_workflow(&handle.workflow_id, "stop", json!([]), None)
        .await
        .expect("the stop update");
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    ticking.await.unwrap();
    println!("updated result: {result}");
    assert_eq!(scope, result["scope"], "{result}");
    assert_eq!(
        result["held"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    assert_eq!(
        result["held"]["reason"], "the stop update arrived",
        "{result}"
    );
    assert_eq!(result["after"], 9, "{result}");
    let export = export(&client, &handle, "scope-update-cancel").await;
    let request = events(&export, "ScopeCancellationRequested");
    assert_eq!(request.len(), 1, "{export}");
    assert_eq!(request[0]["payload"]["cleanup_timeout_seconds"], 30);
    let completed = events(&export, "UpdateCompleted");
    assert_eq!(completed.len(), 1, "{export}");
    // The request rides in the update's completion: replay recognises it as
    // the update's by the workflow task the two share.
    assert!(request[0]["workflow_task_id"].is_string(), "{export}");
    assert_eq!(
        request[0]["workflow_task_id"],
        completed[0]["workflow_task_id"]
    );
    assert_eq!(events(&export, "CancellationScopeDelivered").len(), 1);
    assert_eq!(events(&export, "TimerCancelled").len(), 1);
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_request_rides_a_continue_as_new_batch() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(CONTINUED, &queue, &queue, json!([]))
        .await
        .unwrap();
    let first_run = handle.run_id.clone().unwrap();
    // The chain's final outcome is the successor's.
    let result = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            tick(&worker).await;
            if let Ok(result) = handle
                .result(WorkflowResultOptions::new().timeout(Duration::from_millis(10)))
                .await
            {
                return result;
            }
        }
    })
    .await
    .expect("the continued chain closes within 60s");
    println!("continued result: {result}");
    let mut first = handle.clone();
    first.run_id = Some(first_run);
    let export = export(&client, &first, "scope-continue-as-new").await;
    assert_eq!(events(&export, "ScopeCancellationRequested").len(), 1);
    assert_eq!(events(&export, "WorkflowContinuedAsNew").len(), 1);
    assert_eq!(events(&export, "CancellationScopeDelivered").len(), 0);
    assert!(result["successor_scope"].is_string(), "{result}");
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_opens_after_a_side_effect_in_the_same_turn() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(PREFIXED, &queue, &queue, json!([]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("prefixed result: {result}");
    assert_eq!(result["before"], 5, "{result}");
    let export = export(&client, &handle, "scope-after-side-effect").await;
    let sequence = |kind: &str| events(&export, kind)[0]["payload"]["sequence"].as_u64();
    assert_eq!(sequence("SideEffectRecorded"), Some(1));
    assert_eq!(sequence("CancellationScopeOpened"), Some(2));
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_run_cancellation_reaches_a_scope_that_already_holds_a_request() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(RUN_CONFLICT, &queue, &queue, json!([]))
        .await
        .unwrap();
    // Two turns: the request, then its task, which delivers nothing because
    // the workflow waits outside the scope.
    for _ in 0..4 {
        tick(&worker).await;
    }
    // These ticks are not the heartbeat loop: refresh the registration so
    // that Native keeps offering this worker the run's tasks.
    worker.register().await.unwrap();
    let asked = std::time::Instant::now();
    let request = handle.cancel(CancelOptions::default()).await;
    println!(
        "run cancellation answered in {:?}: {request:?}",
        asked.elapsed()
    );
    request.unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            tick(&worker).await;
            let description = handle.describe().await.unwrap();
            if description.is_terminal() {
                return description;
            }
        }
    })
    .await
    .expect("the cancelled run closes within 60s");
    println!("run conflict status: {closed:?}");
    let export = export(&client, &handle, "scope-then-run-cancelled").await;
    for kind in [
        "ScopeCancellationRequested",
        "CooperativeCancellationRequested",
        "CancellationScopeRequestConflicted",
        "CooperativeCancellationDelivered",
        "WorkflowCancelled",
    ] {
        assert_eq!(events(&export, kind).len(), 1, "{kind}");
    }
    // The run's cancellation is delivered at the wait outside the scope.
    assert_eq!(
        events(&export, "CooperativeCancellationDelivered")[0]["payload"]["sequence"],
        4
    );
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_outer_scope_cancellation_reaches_an_inner_scope_with_its_own_request() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(NESTED_CONFLICT, &queue, &queue, json!([]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("nested conflict result: {result}");
    let export = export(&client, &handle, "scope-inner-then-outer").await;
    assert_eq!(events(&export, "ScopeCancellationRequested").len(), 2);
    assert_eq!(
        events(&export, "CancellationScopeRequestConflicted").len(),
        1,
        "{export}"
    );
    assert_eq!(result["inner"]["scope_cancelled"], result["inner_scope"]);
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

/// Tick the Worker in the background until the returned flag is set.
fn ticking(
    worker: &Worker,
) -> (
    std::sync::Arc<std::sync::atomic::AtomicBool>,
    tokio::task::JoinHandle<()>,
) {
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let task = {
        let worker = worker.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                tick(&worker).await;
            }
        })
    };
    (stop, task)
}

/// Wait until the run's history records `kind`.
async fn recorded(client: &Client, handle: &WorkflowHandle, kind: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let history = client
                .export_workflow_history(&handle.workflow_id, handle.run_id.as_deref().unwrap())
                .await
                .expect("history export");
            if !events(&history, kind).is_empty() {
                return history;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{kind} within 30s"))
}

/// The wait a wait event names.
fn wait_id(event: &Value) -> Value {
    let payload = &event["payload"];
    payload
        .get("signal_wait_id")
        .or_else(|| payload.get("condition_wait_id"))
        .cloned()
        .unwrap_or(Value::Null)
}

#[tokio::test]
#[ignore = "requires Native Server 3.63.0 or later (scoped waits)"]
async fn server_scope_cancels_a_signal_wait_and_a_late_signal_stays_buffered() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(WAIT_SIGNAL, &queue, &queue, json!([]))
        .await
        .unwrap();
    let (stop, task) = ticking(&worker);
    // The late signal arrives after the fence, while no wait is open.
    recorded(&client, &handle, "CancellationScopeDelivered").await;
    client
        .signal_workflow(&handle.workflow_id, "approve", json!(["late"]))
        .await
        .unwrap();
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    task.await.unwrap();
    println!("signal wait result: {result}");
    assert_eq!(
        result["wait"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    assert_eq!(result["wait"]["reason"], "approval withdrawn", "{result}");
    assert_eq!(result["late"], json!(["late"]), "{result}");
    let export = export(&client, &handle, "scope-wait-signal").await;
    let opened = events(&export, "SignalWaitOpened");
    assert_eq!(opened.len(), 1, "{export}");
    assert_eq!(
        opened[0]["payload"]["cancellation_scope_id"],
        result["scope"]
    );
    let cancelled = events(&export, "SignalWaitCancelled");
    assert_eq!(cancelled.len(), 1, "{export}");
    assert_eq!(wait_id(cancelled[0]), wait_id(opened[0]));
    // The late signal is buffered for the run, never applied to the
    // cancelled wait.
    for kind in ["SignalReceived", "SignalApplied"] {
        let signal = events(&export, kind);
        assert_eq!(signal.len(), 1, "{export}");
        assert_ne!(wait_id(signal[0]), wait_id(opened[0]), "{export}");
    }
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires Native Server 3.63.0 or later (scoped waits)"]
async fn server_scope_cancels_a_timed_condition_wait_and_fences_its_timeout() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(WAIT_CONDITION, &queue, &queue, json!([]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("condition wait result: {result}");
    assert_eq!(
        result["wait"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    assert_eq!(result["after"], 11, "{result}");
    let export = export(&client, &handle, "scope-wait-condition").await;
    let opened = events(&export, "ConditionWaitOpened");
    assert_eq!(opened.len(), 1, "{export}");
    assert_eq!(
        opened[0]["payload"]["cancellation_scope_id"],
        result["scope"]
    );
    let timeout = events(&export, "TimerScheduled");
    assert_eq!(timeout.len(), 1, "{export}");
    assert_eq!(
        timeout[0]["payload"]["cancellation_scope_id"],
        result["scope"]
    );
    let cancelled = events(&export, "ConditionWaitCancelled");
    assert_eq!(cancelled.len(), 1, "{export}");
    assert_eq!(
        cancelled[0]["payload"]["timer_id"],
        timeout[0]["payload"]["timer_id"]
    );
    let fenced = events(&export, "TimerCancelled");
    assert_eq!(fenced.len(), 1, "{export}");
    assert_eq!(
        fenced[0]["payload"]["cancellation_scope"]["schema"],
        "durable-workflow.scoped-timer-cancellation/v1"
    );
    assert!(events(&export, "TimerFired").is_empty(), "{export}");
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires Native Server 3.63.0 or later (scoped waits)"]
async fn server_scope_waits_resolved_before_the_cancellation_keep_their_results() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(WAIT_RESOLVED, &queue, &queue, json!([]))
        .await
        .unwrap();
    let (stop, task) = ticking(&worker);
    recorded(&client, &handle, "SignalWaitOpened").await;
    client
        .signal_workflow(&handle.workflow_id, "approve", json!(["yes"]))
        .await
        .unwrap();
    recorded(&client, &handle, "ConditionWaitOpened").await;
    client
        .signal_workflow(&handle.workflow_id, "go", json!([]))
        .await
        .unwrap();
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    task.await.unwrap();
    println!("resolved waits result: {result}");
    assert_eq!(result["signal"], json!(["yes"]), "{result}");
    assert_eq!(result["condition"], "Satisfied", "{result}");
    assert_eq!(
        result["timer"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    let export = export(&client, &handle, "scope-wait-resolved").await;
    let prepared = events(&export, "CancellationScopeDeliveryPrepared");
    assert_eq!(prepared.len(), 1, "{export}");
    // Both waits are frozen members, and neither is cancelled.
    assert_eq!(
        prepared[0]["payload"]["wait_members"]
            .as_array()
            .unwrap()
            .len(),
        2,
        "{export}"
    );
    assert!(
        events(&export, "SignalWaitCancelled").is_empty(),
        "{export}"
    );
    assert!(
        events(&export, "ConditionWaitCancelled").is_empty(),
        "{export}"
    );
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires Native Server 3.63.1 or later (Server #1882)"]
async fn server_scope_wait_ends_with_a_signal_that_arrived_beside_its_cancellation() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(WAIT_KEPT, &queue, &queue, json!([]))
        .await
        .unwrap();
    // The first turn opens the scoped wait.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            tick(&worker).await;
            let history = client
                .export_workflow_history(&handle.workflow_id, handle.run_id.as_deref().unwrap())
                .await
                .expect("history export");
            if !events(&history, "SignalWaitOpened").is_empty() {
                break;
            }
        }
    })
    .await
    .expect("the scoped wait opened");
    // With no Worker ticking, the update's task is open when the signal is
    // received. The Server applies both before it hands out that task.
    let update = {
        let client = client.clone();
        let workflow = handle.workflow_id.clone();
        tokio::spawn(async move {
            client
                .update_workflow(&workflow, "stop", json!([]), None)
                .await
        })
    };
    recorded(&client, &handle, "UpdateAccepted").await;
    client
        .signal_workflow(&handle.workflow_id, "approve", json!(["kept"]))
        .await
        .unwrap();
    recorded(&client, &handle, "SignalReceived").await;
    let (stop, task) = ticking(&worker);
    let scope = update.await.unwrap().expect("the stop update");
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    task.await.unwrap();
    println!("kept signal result: {result}");
    assert_eq!(scope, result["scope"], "{result}");
    assert_eq!(result["wait"], json!({"ok": ["kept"]}), "{result}");
    assert_eq!(result["received"], json!([["kept"]]), "{result}");
    let export = export(&client, &handle, "scope-wait-kept").await;
    let opened = events(&export, "SignalWaitOpened");
    assert_eq!(opened.len(), 1, "{export}");
    assert!(
        events(&export, "SignalWaitCancelled").is_empty(),
        "{export}"
    );
    let applied = events(&export, "SignalApplied");
    assert_eq!(applied.len(), 1, "{export}");
    assert_eq!(wait_id(applied[0]), wait_id(opened[0]));
    assert!(events(&export, "SignalRejected").is_empty(), "{export}");
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires Native Server 3.63.0 or later (selection-handle scope delivery)"]
async fn server_scope_delivers_at_a_selection_handle_and_fences_its_open_wait() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(WAIT_SELECTED, &queue, &queue, json!([]))
        .await
        .unwrap();
    let (stop, task) = ticking(&worker);
    recorded(&client, &handle, "SignalWaitOpened").await;
    client
        .signal_workflow(&handle.workflow_id, "approve", json!([]))
        .await
        .unwrap();
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    task.await.unwrap();
    println!("selection result: {result}");
    assert_eq!(
        result["other"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    let export = export(&client, &handle, "scope-wait-selected").await;
    let delivered = events(&export, "CancellationScopeDelivered");
    assert_eq!(delivered.len(), 1, "{export}");
    assert_eq!(delivered[0]["payload"]["call_kind"], "selection_handle");
    let opened = events(&export, "SignalWaitOpened");
    assert_eq!(opened.len(), 2, "{export}");
    let cancelled = events(&export, "SignalWaitCancelled");
    assert_eq!(cancelled.len(), 1, "{export}");
    assert_eq!(
        delivered[0]["payload"]["operation_sequence"],
        cancelled[0]["payload"]["sequence"]
    );
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

#[tokio::test]
#[ignore = "requires Native Server 3.63.0 or later (scoped waits)"]
async fn server_scope_cancels_a_group_with_a_timed_condition_wait() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(WAIT_GROUP, &queue, &queue, json!([]))
        .await
        .unwrap();
    let (stop, task) = ticking(&worker);
    recorded(&client, &handle, "ConditionWaitOpened").await;
    let scope = client
        .update_workflow(&handle.workflow_id, "stop", json!([]), None)
        .await
        .expect("the stop update");
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    task.await.unwrap();
    println!("group result: {result}");
    assert_eq!(scope, result["scope"], "{result}");
    assert_eq!(
        result["group"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    let export = export(&client, &handle, "scope-wait-group").await;
    let delivered = events(&export, "CancellationScopeDelivered");
    assert_eq!(delivered.len(), 1, "{export}");
    assert_eq!(delivered[0]["payload"]["call_kind"], "parallel");
    let opened = events(&export, "ConditionWaitOpened");
    assert_eq!(opened.len(), 1, "{export}");
    assert!(
        opened[0]["payload"]["parallel_group_path"].is_array(),
        "{export}"
    );
    assert_eq!(
        events(&export, "ConditionWaitCancelled").len(),
        1,
        "{export}"
    );
    // The wait's timeout and the group's timer.
    assert_eq!(events(&export, "TimerCancelled").len(), 2, "{export}");
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

const QUERIED: &str = "tests.rust-scope-queried";

#[derive(Clone, Debug, Default)]
struct ScopeProgress {
    phase: String,
    scope: Option<String>,
    held: Value,
}

/// sdk-rust#595: a run that opens a scope, waits in it until an update
/// cancels it, then waits outside it for a signal. Replayed queries rebuild
/// its state at each step.
fn queried_worker(client: &Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(200));
    worker.register_replayed_workflow(
        QUERIED,
        ScopeProgress::default,
        |ctx, _, state| async move {
            let scope = ctx.open_cancellation_scope(false).await?;
            let id = scope.id().to_string();
            state.update(|progress| {
                progress.phase = "in scope".into();
                progress.scope = Some(id);
            })?;
            let held = support::outcome(
                scope
                    .context()
                    .sleep(Duration::from_secs(3600))
                    .await
                    .map(|()| Value::Null),
            );
            state.update(|progress| {
                progress.phase = "after scope".into();
                progress.held = held;
            })?;
            ctx.wait_signal("finish").await?;
            state.update(|progress| progress.phase = "done".into())?;
            Ok(json!("done"))
        },
    );
    worker.register_replayed_query::<ScopeProgress, _, _>(
        QUERIED,
        "progress",
        |ctx, state, _| async move {
            Ok(json!({
                "phase": state.phase,
                "scope": state.scope,
                "held": state.held,
                "waiting_in": ctx.cancellation_scope_id(),
            }))
        },
    );
    worker.register_query(QUERIED, "waiting_in", |ctx, _| async move {
        Ok(json!(ctx.cancellation_scope_id()))
    });
    worker.register_update(QUERIED, "stop", |ctx, _| async move {
        let scope = ctx.cancellation_scope_id();
        if let Some(scope) = scope.as_deref() {
            ctx.request_scope_cancellation(scope, Some("stopped"))?;
        }
        Ok(json!(scope))
    });
    worker
        .declare_workflow_signals(QUERIED, &["finish"])
        .expect("declared signal");
    worker
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_replayed_query_reads_a_run_with_open_and_closed_scopes() {
    let client = client();
    let queue = queue();
    let worker = queried_worker(&client, &queue);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(QUERIED, &queue, &queue, json!([]))
        .await
        .unwrap();
    let (stop, ticker) = ticking(&worker);
    let history = recorded(&client, &handle, "TimerScheduled").await;
    let scope = events(&history, "CancellationScopeOpened")[0]["payload"]["scope_id"].clone();

    let open = client
        .query_workflow(&handle.workflow_id, "progress", json!([]))
        .await
        .expect("a replayed query on a run waiting in a scope");
    println!("open scope: {open}");
    assert_eq!(open["phase"], "in scope", "{open}");
    assert_eq!(open["scope"], scope, "{open}");
    assert_eq!(open["waiting_in"], scope, "{open}");
    let waiting_in = client
        .query_workflow(&handle.workflow_id, "waiting_in", json!([]))
        .await
        .expect("a snapshot query on a run waiting in a scope");
    assert_eq!(waiting_in, scope);

    let stopped = client
        .update_workflow(&handle.workflow_id, "stop", json!([]), None)
        .await
        .expect("the stop update");
    assert_eq!(stopped, scope);
    recorded(&client, &handle, "SignalWaitOpened").await;
    let closed = client
        .query_workflow(&handle.workflow_id, "progress", json!([]))
        .await
        .expect("a replayed query on a run whose scope closed");
    println!("closed scope: {closed}");
    assert_eq!(closed["phase"], "after scope", "{closed}");
    assert_eq!(closed["held"]["scope_cancelled"], scope, "{closed}");
    assert_eq!(closed["waiting_in"], Value::Null, "{closed}");

    client
        .signal_workflow(&handle.workflow_id, "finish", json!([]))
        .await
        .unwrap();
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    assert_eq!(result, json!("done"));
    let done = client
        .query_workflow(&handle.workflow_id, "progress", json!([]))
        .await
        .expect("a replayed query on the completed run");
    println!("completed: {done}");
    assert_eq!(done["phase"], "done", "{done}");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    ticker.await.unwrap();
}

/// Tick the Worker until a tick handles no task.
async fn drain(worker: &Worker) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match worker.run_once().await {
                Ok(0) => break,
                Ok(_) => {}
                Err(error) if error.to_string().contains("stale_worker_registration") => {
                    worker.register().await.expect("re-registration");
                }
                Err(error) => panic!("actual Worker tick: {error:?}"),
            }
        }
    })
    .await
    .expect("the Worker drained its tasks within 30s");
}

/// Tick `worker` until the run's history records `kind`.
async fn tick_until_recorded(
    worker: &Worker,
    client: &Client,
    handle: &WorkflowHandle,
    kind: &str,
) -> Value {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            tick(worker).await;
            let history = client
                .export_workflow_history(&handle.workflow_id, handle.run_id.as_deref().unwrap())
                .await
                .expect("history export");
            if !events(&history, kind).is_empty() {
                return history;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{kind} within 30s"))
}

/// The position of the first `kind` event in an export.
fn position(export: &Value, kind: &str) -> usize {
    export["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .position(|event| event["type"] == kind || event["event_type"] == kind)
        .unwrap_or_else(|| panic!("{kind} in {export}"))
}

/// What every scoped abandon export records: the activity joined the scope
/// under `abandon` with a schedule-to-close deadline, and Native's delivery
/// wrote no scope fence for it.
fn assert_abandoned_delivery(export: &Value, result: &Value) {
    let scheduled = events(export, "ActivityScheduled");
    assert_eq!(scheduled.len(), 1, "{export}");
    let activity = &scheduled[0]["payload"]["activity"];
    assert_eq!(activity["cancellation_policy"], "abandon", "{export}");
    assert_eq!(
        activity["cancellation_scope_id"], result["scope"],
        "{export}"
    );
    assert!(
        activity["schedule_to_close_deadline_at"].is_string(),
        "{export}"
    );
    assert_eq!(events(export, "CancellationScopeDelivered").len(), 1);
    assert!(
        events(export, "ActivityCancelled")
            .iter()
            .all(|event| event["payload"].get("cancellation_scope").is_none()),
        "{export}"
    );
}

/// A proxy that holds each scope delivery until the test releases it, so
/// the abandoned activity can finish between the preparation and the
/// delivery. Everything else is forwarded unchanged except for connection
/// close.
struct DeliveryHold {
    url: String,
    held: Arc<AtomicBool>,
    release: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl DeliveryHold {
    fn start() -> Self {
        use std::io::{Read, Write};
        let target = std::env::var("DURABLE_WORKFLOW_SERVER_URL")
            .unwrap()
            .strip_prefix("http://")
            .expect("isolated HTTP Server")
            .trim_end_matches('/')
            .to_owned();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let held = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let (seen, released, stopped) = (held.clone(), release.clone(), stop.clone());
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::SeqCst) {
                let (mut incoming, _) = match listener.accept() {
                    Ok(pair) => pair,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(error) => panic!("proxy accept: {error}"),
                };
                incoming.set_nonblocking(false).unwrap();
                incoming
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut bytes = Vec::new();
                let end = loop {
                    let mut buffer = [0; 8192];
                    let read = incoming.read(&mut buffer).unwrap_or(0);
                    if read == 0 {
                        break None;
                    }
                    bytes.extend_from_slice(&buffer[..read]);
                    if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        let header = String::from_utf8_lossy(&bytes[..end]);
                        let length = header
                            .lines()
                            .find_map(|line| {
                                let (key, value) = line.split_once(':')?;
                                key.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        if bytes.len() >= end + 4 + length {
                            break Some(end);
                        }
                    }
                };
                let Some(end) = end else {
                    continue;
                };
                let header = String::from_utf8_lossy(&bytes[..end]).into_owned();
                let path = header.split_whitespace().nth(1).unwrap_or_default();
                if path.ends_with("/cancellation-scopes/deliver") {
                    seen.store(true, Ordering::SeqCst);
                    while !released.load(Ordering::SeqCst) && !stopped.load(Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
                let headers = header
                    .lines()
                    .filter(|line| !line.to_ascii_lowercase().starts_with("connection:"))
                    .collect::<Vec<_>>()
                    .join("\r\n");
                let mut outgoing = std::net::TcpStream::connect(&target).unwrap();
                outgoing
                    .set_read_timeout(Some(Duration::from_secs(30)))
                    .unwrap();
                write!(outgoing, "{headers}\r\nConnection: close\r\n\r\n").unwrap();
                outgoing.write_all(&bytes[end + 4..]).unwrap();
                let mut response = Vec::new();
                let _ = outgoing.read_to_end(&mut response);
                let _ = incoming.write_all(&response);
            }
        });
        Self {
            url,
            held,
            release,
            stop,
            thread: Some(thread),
        }
    }

    fn client(&self) -> Client {
        Client::builder(self.url.clone())
            .token(Some(
                std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").expect("isolated Server token"),
            ))
            .namespace("default")
            .build()
            .unwrap()
    }
}

impl Drop for DeliveryHold {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = std::net::TcpStream::connect(self.url.trim_start_matches("http://"));
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Server #1808: the abandoned activity completes after the scope's
/// preparation and before its delivery (the proxy holds the delivery), so
/// awaiting it returns its result.
#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (scoped abandon activities)"]
async fn server_scope_abandon_returns_an_outcome_recorded_before_the_delivery() {
    let client = client();
    let queue = queue();
    let hold = DeliveryHold::start();
    let worker = scope_worker(&hold.client(), &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let activities = abandoned_activity_worker(&client, &queue);
    activities.register().await.unwrap();
    let handle = client
        .start_workflow(ABANDON, &queue, &queue, json!([]))
        .await
        .unwrap();
    let (stop, task) = ticking(&worker);
    tokio::time::timeout(Duration::from_secs(30), async {
        while !hold.held.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the Worker delivers the scope's cancellation");
    tick_until_recorded(&activities, &client, &handle, "ActivityCompleted").await;
    hold.release.store(true, Ordering::SeqCst);
    let result = handle
        .result_selected_run(WorkflowResultOptions::new().timeout(Duration::from_secs(60)))
        .await
        .unwrap();
    stop.store(true, Ordering::SeqCst);
    task.await.unwrap();
    println!("abandon held result: {result}");
    assert_eq!(
        result["activity"],
        json!({"ok": "abandoned work done"}),
        "{result}"
    );
    assert_eq!(result["after"], 13, "{result}");
    let export = export(&client, &handle, "scope-abandon-held").await;
    assert_abandoned_delivery(&export, &result);
    assert!(
        position(&export, "CancellationScopeDeliveryPrepared")
            < position(&export, "ActivityCompleted")
    );
    assert!(
        position(&export, "ActivityCompleted") < position(&export, "CancellationScopeDelivered")
    );
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

/// An update cancels the scope while the run awaits the abandoned activity,
/// and the activity completes before the next workflow task delivers it:
/// its outcome lies between the update's request and the delivery
/// (sdk-go#424's replay fix), and awaiting it returns that outcome.
#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (scoped abandon activities)"]
async fn server_scope_abandon_reads_an_outcome_between_an_update_request_and_the_delivery() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let activities = abandoned_activity_worker(&client, &queue);
    activities.register().await.unwrap();
    let handle = client
        .start_workflow(ABANDON_UPDATED, &queue, &queue, json!([]))
        .await
        .unwrap();
    tick_until_recorded(&worker, &client, &handle, "ActivityScheduled").await;
    let update = {
        let client = client.clone();
        let workflow = handle.workflow_id.clone();
        tokio::spawn(async move {
            client
                .update_workflow(&workflow, "stop", json!([]), None)
                .await
        })
    };
    recorded(&client, &handle, "UpdateAccepted").await;
    tick_until_recorded(&worker, &client, &handle, "UpdateCompleted").await;
    let scope = update.await.unwrap().expect("the stop update");
    tick_until_recorded(&activities, &client, &handle, "ActivityCompleted").await;
    let result = tick_until_closed(&worker, &handle).await;
    println!("abandon update result: {result}");
    assert_eq!(scope, result["scope"], "{result}");
    assert_eq!(
        result["activity"],
        json!({"ok": "abandoned work done"}),
        "{result}"
    );
    let export = export(&client, &handle, "scope-abandon-update").await;
    assert_abandoned_delivery(&export, &result);
    assert!(
        position(&export, "ScopeCancellationRequested") < position(&export, "ActivityCompleted")
    );
    assert!(
        position(&export, "ActivityCompleted")
            < position(&export, "CancellationScopeDeliveryPrepared")
    );
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

/// The scope's delivery leaves the abandoned activity running, so awaiting
/// it returns the scope's cancellation. The activity completes later, while
/// the run waits for a signal outside the scope: its result wakes the run,
/// which authors nothing new.
#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (scoped abandon activities)"]
async fn server_scope_abandon_raises_the_cancellation_and_reads_a_later_outcome() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let activities = abandoned_activity_worker(&client, &queue);
    activities.register().await.unwrap();
    let handle = client
        .start_workflow(ABANDON, &queue, &queue, json!(["finish"]))
        .await
        .unwrap();
    tick_until_recorded(&worker, &client, &handle, "SignalWaitOpened").await;
    tick_until_recorded(&activities, &client, &handle, "ActivityCompleted").await;
    // The result wakes the run, which authors nothing.
    drain(&worker).await;
    client
        .signal_workflow(&handle.workflow_id, "finish", json!(["done"]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("abandon after result: {result}");
    assert_eq!(
        result["activity"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    assert_eq!(result["activity"]["reason"], "no longer needed", "{result}");
    assert_eq!(result["finish"], json!(["done"]), "{result}");
    let export = export(&client, &handle, "scope-abandon-after").await;
    assert_abandoned_delivery(&export, &result);
    assert!(
        position(&export, "CancellationScopeDelivered") < position(&export, "ActivityCompleted")
    );
    assert!(position(&export, "SignalWaitOpened") < position(&export, "ActivityCompleted"));
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

/// The run closes while the abandoned activity still runs. Native settles
/// it with the run's close.
#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (scoped abandon activities)"]
async fn server_scope_abandon_leaves_the_activity_running_when_the_run_closes() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(ABANDON, &queue, &queue, json!([]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("abandon open result: {result}");
    assert_eq!(
        result["activity"]["scope_cancelled"], result["scope"],
        "{result}"
    );
    let export = export(&client, &handle, "scope-abandon-open").await;
    assert_abandoned_delivery(&export, &result);
    assert!(events(&export, "ActivityCompleted").is_empty(), "{export}");
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

/// The scope's cancellation is delivered at its timer while the abandoned
/// activity runs, and the workflow then awaits the activity: it returns the
/// scope's cancellation. The activity completes later, and replay of the
/// whole run still returns the cancellation there.
#[tokio::test]
#[ignore = "requires Native Server 3.67.0 or later (scoped abandon activities)"]
async fn server_scope_abandon_delivered_at_another_call_raises_the_cancellation() {
    let client = client();
    let queue = queue();
    let worker = scope_worker(&client, &queue, CancellationPolicy::TryCancel);
    worker.register().await.unwrap();
    let activities = abandoned_activity_worker(&client, &queue);
    activities.register().await.unwrap();
    let handle = client
        .start_workflow(ABANDON_ELSEWHERE, &queue, &queue, json!([]))
        .await
        .unwrap();
    tick_until_recorded(&worker, &client, &handle, "SignalWaitOpened").await;
    tick_until_recorded(&activities, &client, &handle, "ActivityCompleted").await;
    drain(&worker).await;
    client
        .signal_workflow(&handle.workflow_id, "finish", json!(["done"]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    println!("abandon elsewhere result: {result}");
    for member in ["timer", "activity"] {
        assert_eq!(
            result[member]["scope_cancelled"], result["scope"],
            "{member}: {result}"
        );
    }
    let export = export(&client, &handle, "scope-abandon-elsewhere").await;
    assert_abandoned_delivery(&export, &result);
    let delivered = events(&export, "CancellationScopeDelivered");
    assert_eq!(delivered[0]["payload"]["call_kind"], "timer", "{export}");
    assert!(
        position(&export, "CancellationScopeDelivered") < position(&export, "ActivityCompleted")
    );
    replays(
        scope_worker(&client, &queue, CancellationPolicy::TryCancel),
        export,
    );
}

const READ_THEN_SCOPE: &str = "tests.rust-scope-after-a-stream-read";

/// Reads a message of a stream, and takes the step `before` directly before it
/// opens a scope.
fn stream_then_scope_worker(client: &Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(200));
    worker.register_workflow(READ_THEN_SCOPE, |ctx, input: Value| async move {
        ctx.message_stream("orders")?.receive_one().await?;
        // The update and the timer come before the next task.
        ctx.sleep(Duration::from_secs(1)).await?;
        for _ in 0..2 {
            match input[0].as_str().unwrap() {
                "side effect" => drop(ctx.side_effect(|| 1)?),
                "version marker" => drop(ctx.get_version("change", 0, 1)?),
                "memo" => ctx.upsert_memo(json!({"step": "scope"}))?,
                "search attribute" => ctx.upsert_search_attributes(
                    SearchAttributeUpdate::new().keyword("Step", "scope")?,
                )?,
                "cancelled loser" => {
                    let quick = ParallelOperation::activity("quick", json!([]));
                    let race = vec![quick, ParallelOperation::timer(Duration::from_secs(600))];
                    let loser = ctx.select(race).await?.handles.remove(1);
                    loser.cancel().await?;
                    ctx.side_effect(|| 1)?;
                    loser.cancel().await?;
                }
                "many" => {
                    for number in 0..150 {
                        ctx.side_effect(|| number)?;
                    }
                }
                _ => {}
            }
            ctx.open_cancellation_scope(false).await?;
        }
        Ok(json!("done"))
    });
    worker.register_activity("quick", |_, _| async { Ok(json!(1)) });
    worker.register_update(READ_THEN_SCOPE, "touch", |_, _| async {
        Ok(json!("touched"))
    });
    worker
}

/// sdk-rust#726: the task ended with the step alone, and the scope never opened.
#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_opens_after_any_step_of_a_run_that_has_read_a_stream() {
    let client = client();
    let mut stuck = Vec::new();
    for before in [
        "update",
        "side effect",
        "version marker",
        "memo",
        "search attribute",
        "many",
        "cancelled loser",
    ] {
        let queue = queue();
        let worker = stream_then_scope_worker(&client, &queue);
        worker.register().await.unwrap();
        let handle = client
            .start_workflow(READ_THEN_SCOPE, &queue, &queue, json!([before]))
            .await
            .unwrap();
        client
            .append_message_stream(&queue, "orders", "one", json!({"n": 1}))
            .await
            .unwrap();
        tick_until_recorded(&worker, &client, &handle, "TimerScheduled").await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let (updated, workflow) = (client.clone(), queue.clone());
        let update = (before == "update").then(|| {
            tokio::spawn(async move {
                updated
                    .update_workflow(&workflow, "touch", json!([]), None)
                    .await
            })
        });
        if update.is_some() {
            recorded(&client, &handle, "UpdateAccepted").await;
        }
        // A race takes some more tasks: its activity, and the turn after it.
        for _ in 0..if before == "cancelled loser" { 5 } else { 1 } {
            tick(&worker).await;
        }
        let result = handle
            .result(WorkflowResultOptions::new().timeout(Duration::from_secs(2)))
            .await;
        let export = export(&client, &handle, "scope-after-a-stream-read").await;
        if result.is_err() {
            stuck.push((before, events(&export, "CancellationScopeOpened").len()));
            continue;
        }
        assert_eq!(
            events(&export, "CancellationScopeOpened").len(),
            2,
            "{before}"
        );
        if let Some(update) = update {
            assert_eq!(update.await.unwrap().unwrap(), "touched");
        }
        replays(stream_then_scope_worker(&client, &queue), export);
    }
    assert!(
        stuck.is_empty(),
        "these stand still, with so many scopes: {stuck:?}"
    );
}

const SCOPE_BEHIND_A_WAIT: &str = "tests.rust-scope-behind-a-wait";
const LIMIT: Duration = Duration::from_secs(4);

/// Starts a wait, opens a scope and works in it, and only then awaits the wait.
fn scope_behind_a_wait_worker(client: &Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(200));
    worker.register_workflow(SCOPE_BEHIND_A_WAIT, |ctx, input: Value| async move {
        let limited = input[1] == "limit";
        let (own, kind) = (ctx.clone(), input[0].as_str().unwrap().to_owned());
        let wait = ctx.start(Box::pin(async move {
            match kind.as_str() {
                "signal" if limited => {
                    let signal = own.next_signal("go").timeout(LIMIT).await?;
                    Ok(json!(signal.is_some()))
                }
                "signal" => own.wait_signal("go").await.map(|_| json!(true)),
                "condition" => {
                    let options = ConditionWaitOptions::new("gone", "signalled");
                    let options = if limited {
                        options.timeout(LIMIT)
                    } else {
                        options
                    };
                    let seen = own.clone();
                    own.wait_condition(options, move || Ok(!seen.signals("go")?.is_empty()))
                        .await
                        .map(|end| json!(end == ConditionWaitResult::Satisfied))
                }
                _ => own
                    .message_stream("orders")?
                    .receive_one()
                    .await
                    .map(|_| json!(true)),
            }
        }));
        let scope = ctx.open_cancellation_scope(false).await?;
        let quick = scope.context().activity("quick", json!([])).await?;
        let ended = wait.await;
        if ended.is_err() {
            let _shield = ctx.cancellation_shield()?;
            ctx.activity("quick", json!([])).await?;
        }
        ended.map(|met| json!([quick, met]))
    });
    worker
        .declare_workflow_signals(SCOPE_BEHIND_A_WAIT, &["go"])
        .unwrap();
    worker.register_activity("quick", |_, _| async { Ok(json!(1)) });
    worker
}

/// sdk-rust#728: the scope opened only when the wait ended. A Server without
/// `checkpoint_waits` still does that.
#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_opens_while_a_wait_is_open() {
    let client = client();
    let info = client.cluster_info().await.unwrap();
    let at_once = info["worker_protocol"]["server_capabilities"]["checkpoint_waits"] == true;
    println!("checkpoint_waits: {at_once}");
    for kind in ["signal", "condition", "stream"] {
        for end in ["before", "later", "limit", "cancel"] {
            if (kind, end) == ("stream", "limit") {
                continue;
            }
            println!("case {kind} {end}");
            let queue = queue();
            let worker = scope_behind_a_wait_worker(&client, &queue);
            worker.register().await.unwrap();
            let handle = client
                .start_workflow(SCOPE_BEHIND_A_WAIT, &queue, &queue, json!([kind, end]))
                .await
                .unwrap();
            let come = async {
                if kind == "stream" {
                    let message = json!({"n": 1});
                    let sent = client.append_message_stream(&queue, "orders", "one", message);
                    sent.await.unwrap();
                } else {
                    let sent = client.signal_workflow(&queue, "go", json!([]));
                    sent.await.unwrap();
                }
            };
            if end == "before" {
                come.await;
            } else {
                if at_once {
                    tick_until_recorded(&worker, &client, &handle, "ActivityCompleted").await;
                } else {
                    tick(&worker).await;
                }
                if end == "later" {
                    come.await;
                }
            }
            if end == "cancel" {
                handle.cancel(CancelOptions::new()).await.unwrap();
                let closed =
                    tick_until_recorded(&worker, &client, &handle, "WorkflowCancelled").await;
                let cleaned = events(&closed, "ActivityCompleted").len();
                // Without the checkpoint, the workflow is still at the opening.
                assert_eq!(cleaned, if at_once { 2 } else { 0 }, "{kind}: {closed}");
            } else {
                let result = tick_until_closed(&worker, &handle).await;
                assert_eq!(result, json!([1, end != "limit"]), "{kind} {end}");
            }
            let export = export(&client, &handle, "scope-behind-a-wait").await;
            if at_once && matches!(end, "later" | "limit") {
                let ends = if end == "limit" {
                    "TimerFired"
                } else {
                    "SignalReceived"
                };
                if kind != "stream" {
                    assert!(
                        position(&export, "CancellationScopeOpened") < position(&export, ends),
                        "{kind} {end}: {export}"
                    );
                }
            }
            // A worker that knows nothing of the run finds the same.
            replays(scope_behind_a_wait_worker(&client, &queue), export);
        }
    }
}

/// Every kind of step ends, and then begins, after a cleanup time of five seconds.
fn long_cleanup_worker(client: &Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client.clone(), queue)
        .local_activities(true)
        .poll_timeout(Duration::from_millis(100));
    worker.register_workflow("long-cleanup", |ctx, input| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let scoped = scope.context();
        let work = ctx.start(scoped.sleep(Duration::from_secs(3600)));
        scope.cancel_with_cleanup_timeout(Some("not needed"), Duration::from_secs(5))?;
        let Err(Error::CancellationScopeRequested(_)) = work.await else {
            panic!("the scope is cancelled");
        };
        let _shield = scoped.cancellation_shield()?;
        scoped.sleep(Duration::from_secs(6)).await?;
        scoped
            .parallel(vec![
                ParallelOperation::timer(Duration::from_secs(1)),
                ParallelOperation::activity("clean", json!([])),
            ])
            .await?;
        let child = ChildWorkflowOptions::new(input[0].as_str().unwrap());
        Ok(json!([
            scoped.activity("clean", json!([])).await?,
            scoped.local_activity("clean", json!([])).await?,
            scoped
                .start_child_workflow("clean-child", child, json!([]))
                .await?
                .result,
        ]))
    });
    worker.register_workflow("clean-child", |_ctx, _input| async { Ok(json!("clean")) });
    worker.register_activity("clean", |_ctx, _input| async { Ok(json!("clean")) });
    worker
}

#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_cleanup_goes_on_after_the_cleanup_time() {
    let (client, queue) = (client(), queue());
    let worker = long_cleanup_worker(&client, &queue);
    worker.register().await.unwrap();
    let handle = client
        .start_workflow("long-cleanup", &queue, &queue, json!([queue]))
        .await
        .unwrap();
    let result = tick_until_closed(&worker, &handle).await;
    assert_eq!(result, json!(["clean", "clean", "clean"]));
    let export = export(&client, &handle, "scope-long-cleanup").await;
    replays(long_cleanup_worker(&client, &queue), export);
}

/// The activity confirms its stop 8 seconds after the cancellation, and that
/// wakes the run.
#[tokio::test]
#[ignore = "requires a Native Server that advertises cancellation_scopes"]
async fn server_scope_waits_for_an_activity_that_is_slow_to_stop() {
    let (client, queue) = (client(), queue());
    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(100));
    worker.register_workflow("slow-stop", |ctx, _input| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let options = ActivityOptions::new()
            .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
        let work = scope
            .context()
            .activity_with_options("slow-stop", options, json!([]));
        let work = ctx.start(work);
        ctx.sleep(Duration::from_secs(2)).await?;
        scope.cancel(Some("not needed"))?;
        let stopped = matches!(work.await, Err(Error::CancellationScopeRequested(_)));
        Ok(json!(stopped))
    });
    worker.register_activity("slow-stop", |ctx, _input| async move {
        // The heartbeat fails once the activity is cancelled.
        while ctx.heartbeat(json!({})).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::sleep(Duration::from_secs(8)).await;
        Ok(Value::Null)
    });
    let handle = client
        .start_workflow("slow-stop", &queue, &queue, json!([]))
        .await
        .unwrap();
    let options = WorkflowResultOptions::new().timeout(Duration::from_secs(30));
    let result = tokio::select! {
        ended = worker.run() => panic!("the worker ended: {ended:?}"),
        result = handle.result_selected_run(options) => result,
    };
    assert_eq!(result.expect("the run ends soon after the stop"), true);
}
