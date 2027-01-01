//! sdk-rust#553: query and validator replay stops at a side effect past the
//! recorded history instead of running its callback (as Go since sdk-go#340
//! and Python do).

use super::*;
use crate::update_validation::UPDATE_VALIDATOR_REJECTED;
use std::sync::atomic::AtomicUsize;

const WORKFLOW: &str = "stamped";

#[derive(Clone, Default)]
struct Stamp {
    stage: &'static str,
    value: Option<String>,
}

/// Each worker counts its own callback runs, so parallel tests don't share one.
fn stamped_worker() -> (Worker, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let client = Client::new("http://127.0.0.1:9").expect("client");
    let mut worker = Worker::new(client, "rust-workers").worker_id("observer");
    worker.register_replayed_workflow(WORKFLOW, Stamp::default, move |ctx, _input, state| {
        let counted = Arc::clone(&counted);
        async move {
            state.update(|stamp| stamp.stage = "waiting")?;
            ctx.sleep(Duration::from_secs(1)).await?;
            state.update(|stamp| stamp.stage = "woke")?;
            let value: String = ctx.side_effect(|| {
                counted.fetch_add(1, Ordering::SeqCst);
                "computed".to_string()
            })?;
            state.update(move |stamp| {
                stamp.stage = "stamped";
                stamp.value = Some(value);
            })?;
            ctx.sleep(Duration::from_secs(3600)).await?;
            Ok(Value::Null)
        }
    });
    worker.register_replayed_query::<Stamp, _, _>(WORKFLOW, "stamp", |_ctx, stamp, _| async move {
        Ok(json!({"stage": stamp.stage, "value": stamp.value}))
    });
    worker.register_update(WORKFLOW, "restamp", |_ctx, args| async move { Ok(args) });
    worker.register_replayed_update_validator(WORKFLOW, "restamp", |_ctx, stamp: Arc<Stamp>, _| {
        match stamp.value.as_deref() {
            None if stamp.stage == "woke" => Ok(()),
            _ => Err(UpdateRejection::new(format!(
                "observed {} with {:?}",
                stamp.stage, stamp.value
            ))),
        }
    });
    (worker, calls)
}

fn timer(kind: &str, sequence: u64, delay: u64) -> Value {
    json!({"event_type": kind, "payload": {
        "sequence": sequence, "timer_id": format!("timer-{sequence}"), "delay_seconds": delay,
    }})
}

fn recorded_side_effect() -> Value {
    json!({"event_type": "SideEffectRecorded", "payload": {
        "sequence": 2,
        "result": encode_value_envelope(&json!("recorded"), DEFAULT_CODEC).unwrap(),
    }})
}

/// A committed snapshot that ends at a `TimerFired` no workflow task has
/// processed yet: the next step is a side effect with no recorded result.
fn unprocessed_wake() -> Value {
    json!([timer("TimerScheduled", 1, 1), timer("TimerFired", 1, 1)])
}

/// The run waits for its first timer.
pub(super) fn waiting() -> Value {
    json!([timer("TimerScheduled", 1, 1)])
}

/// The same run after the wake's task recorded the side effect and the next timer.
fn processed_wake() -> Value {
    json!([
        timer("TimerScheduled", 1, 1),
        timer("TimerFired", 1, 1),
        recorded_side_effect(),
        timer("TimerScheduled", 3, 3600),
    ])
}

fn query(history_events: Value) -> QueryTask {
    let arguments = encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap();
    serde_json::from_value(json!({
        "query_task_id": "query-stamp",
        "workflow_id": "stamp-1",
        "run_id": "stamp-run",
        "workflow_type": WORKFLOW,
        "query_name": "stamp",
        "payload_codec": DEFAULT_CODEC,
        "workflow_arguments": arguments.clone(),
        "query_arguments": arguments,
        "history_events": history_events,
        "run_status": "running",
    }))
    .expect("query task")
}

pub(super) fn validation(history_events: Value) -> Value {
    let arguments = encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap();
    json!({
        "task_kind": "update_validation",
        "update_validation_task_id": "validate-stamp",
        "update_id": "validate-stamp",
        "update_validation_attempt": 1,
        "workflow_id": "stamp-1",
        "run_id": "stamp-run",
        "workflow_type": WORKFLOW,
        "update_name": "restamp",
        "update_arguments": arguments.clone(),
        "payload_codec": DEFAULT_CODEC,
        "task_queue": "rust-workers",
        "lease_owner": "observer",
        "workflow_arguments": arguments,
        "run_status": "running",
        "history_events": history_events,
    })
}

pub(super) async fn observed(worker: &Worker, history_events: Value) -> Value {
    worker
        .execute_query_task(query(history_events))
        .await
        .expect("query result")
        .into_json()
        .expect("query projection")
}

#[tokio::test]
async fn a_query_stops_at_a_side_effect_past_the_processed_history() {
    let (worker, calls) = stamped_worker();

    assert_eq!(
        observed(&worker, unprocessed_wake()).await,
        json!({"stage": "woke", "value": null}),
        "the query reads the state at the side effect"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the callback never runs");

    // Once the wake's task recorded it, the query reads the recorded value.
    assert_eq!(
        observed(&worker, processed_wake()).await,
        json!({"stage": "stamped", "value": "recorded"})
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_validator_stops_at_a_side_effect_past_the_processed_history() {
    let (worker, calls) = stamped_worker();

    worker
        .decide_update_validation(validation(unprocessed_wake()))
        .await
        .expect("the validator reads the state at the side effect");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the callback never runs");

    let (reason, rejection) = worker
        .decide_update_validation(validation(processed_wake()))
        .await
        .expect_err("the processed side effect is visible to the validator");
    assert_eq!(reason, UPDATE_VALIDATOR_REJECTED);
    assert_eq!(
        rejection.message,
        "observed stamped with Some(\"recorded\")"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn a_workflow_task_still_records_the_side_effect_past_the_history() {
    let (worker, calls) = stamped_worker();
    let mut task = workflow_task(
        WORKFLOW,
        serde_json::from_value(unprocessed_wake()).unwrap(),
        DEFAULT_CODEC,
    );
    task.run_id = Some("stamp-run".into());
    let decision = worker.execute_workflow_task_decision(task).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(decision.commands[0]["type"], "record_side_effect");
    assert_eq!(decision.commands[1]["type"], "start_timer");
}

#[tokio::test]
async fn a_body_that_swallows_the_stop_and_completes_is_refused() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "rust-workers");
    worker.register_replayed_workflow(WORKFLOW, Stamp::default, move |ctx, _input, state| {
        let counted = Arc::clone(&counted);
        async move {
            ctx.sleep(Duration::from_secs(1)).await?;
            let value = ctx
                .side_effect(|| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    "computed".to_string()
                })
                .map_err(|error| assert!(matches!(error, Error::ObservationFrontier)))
                .unwrap_or_default();
            state.update(move |stamp| stamp.value = Some(value))?;
            Ok(Value::Null)
        }
    });
    worker.register_replayed_query::<Stamp, _, _>(WORKFLOW, "stamp", |_ctx, stamp, _| async move {
        Ok(json!(stamp.value))
    });
    let failure = worker
        .execute_query_task(query(unprocessed_wake()))
        .await
        .expect_err("a body that ran past the stop is not observable state");
    assert_eq!(failure.reason, "query_workflow_state_unavailable");
    assert!(
        failure.message.contains("Error::ObservationFrontier"),
        "{}",
        failure.message
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}
