//! A recorded activity result that cannot bind to the declared Rust type faults
//! the workflow task (durable-workflow/sdk-rust#411).
//!
//! The shared fixture is vendored byte for byte from durable-workflow/.github
//! `conformance/payloads/activity-result-decode-recovery-v1.json` at
//! e17c25b99d1b2f20fdb02ead809780362e92f01b.

use super::*;
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicBool;

const FIXTURE: &str = include_str!("../../tests/fixtures/activity-result-decode-recovery-v1.json");
const FIXTURE_SHA256: &str = "da0ca463a98c57d6192680b9b16d4f481c70b0c1369da0e22095f0ff6c802e03";
/// `map_keys_0_1` from the packaged Avro golden vectors.
const MAP_KEYS_0_1: &str = "wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA==";
const ACTIVITY: &str = "decode-recovery.map";

fn fixture() -> Value {
    assert_eq!(
        format!("{:x}", Sha256::digest(FIXTURE.as_bytes())),
        FIXTURE_SHA256,
        "the vendored shared fixture changed"
    );
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(
        fixture["fixture_schema"],
        "durable-workflow.activity-result-decode-recovery/v1"
    );
    assert_eq!(
        fixture["input"]["activity_result_golden_case"],
        "map_keys_0_1"
    );
    fixture
}

fn event(sequence: u64, event_type: &str, payload: Value) -> HistoryEvent {
    serde_json::from_value(json!({
        "sequence": sequence,
        "event_type": event_type,
        "payload": payload,
    }))
    .unwrap()
}

/// History through the recorded activity result, as Native 3.33.2 delivers it.
fn history_through_result() -> Vec<HistoryEvent> {
    vec![
        event(1, "StartAccepted", json!({})),
        event(2, "WorkflowStarted", json!({})),
        event(
            3,
            "ActivityScheduled",
            json!({"sequence": 1, "activity_type": ACTIVITY}),
        ),
        event(
            4,
            "ActivityStarted",
            json!({"sequence": 1, "activity_type": ACTIVITY}),
        ),
        event(
            5,
            "ActivityCompleted",
            json!({
                "sequence": 1,
                "activity_type": ACTIVITY,
                "payload_codec": DEFAULT_CODEC,
                "result": {"codec": DEFAULT_CODEC, "blob": MAP_KEYS_0_1},
            }),
        ),
    ]
}

fn task(workflow_type: &str, history: Vec<HistoryEvent>) -> WorkflowTask {
    workflow_task(workflow_type, history, DEFAULT_CODEC)
}

fn worker() -> Worker {
    Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "orders")
}

fn assert_fixture_fault(error: Error, rust_type: &str) -> PayloadTypeMismatch {
    let fixture = fixture();
    let expected = &fixture["expected"]["fault"];
    let Error::PayloadTypeMismatch(mismatch) = error else {
        panic!("expected a payload type mismatch task fault, got {error}");
    };
    assert_eq!(expected["scope"], "workflow_task");
    assert_eq!(mismatch.event, expected["event"].as_str().unwrap());
    assert_eq!(
        mismatch.sequence,
        Some(expected["failure"]["sequence"].as_u64().unwrap())
    );
    assert_eq!(mismatch.activity_type, ACTIVITY);
    assert_eq!(mismatch.rust_type, rust_type);
    let failure = mismatch.task_failure();
    assert_eq!(failure["reason"], expected["failure"]["reason"]);
    assert_eq!(failure["sequence"], expected["failure"]["sequence"]);
    assert!(failure["sequence"].is_u64(), "sequence must be an integer");
    assert_eq!(failure["type"], "RustWorkflowPayloadTypeMismatch");
    mismatch
}

#[test]
fn caught_result_binding_mismatch_faults_the_task_without_commands() {
    let observed = Arc::new(AtomicBool::new(false));
    let seen = observed.clone();
    let mut worker = worker();
    worker.register_workflow("incompatible", move |ctx, _| {
        let seen = seen.clone();
        async move {
            match ctx.activity_typed::<_, i64>(ACTIVITY, ()).await {
                Ok(value) => Ok(json!(value)),
                Err(Error::ResultDecoding { rust_type, .. }) => {
                    assert_eq!(rust_type, "i64");
                    seen.store(true, Ordering::SeqCst);
                    // A callback that handles the error and returns normally.
                    Ok(json!("fallback"))
                }
                Err(error) => Err(error),
            }
        }
    });

    let error = worker
        .execute_workflow_task_decision(task("incompatible", history_through_result()))
        .expect_err("a caught binding mismatch must not complete the run");
    assert!(
        observed.load(Ordering::SeqCst),
        "workflow code saw the error"
    );
    let mismatch = assert_fixture_fault(error, "i64");
    assert!(mismatch
        .to_string()
        .starts_with("payload_type_mismatch: the ActivityCompleted result of activity"));
}

#[test]
fn unusable_result_sequences_still_fault_without_a_sequence() {
    let mut worker = worker();
    worker.register_workflow("incompatible", |ctx, _| async move {
        Ok(json!(ctx
            .activity_typed::<_, i64>(ACTIVITY, ())
            .await
            .unwrap_or_default()))
    });
    // The failure route accepts only an integer in 1..=i64::MAX.
    for sequence in [
        json!(0),
        json!("5"),
        json!(u64::MAX),
        json!(i64::MAX as u64 + 1),
    ] {
        let mut history = history_through_result();
        history[4]
            .raw
            .insert("sequence".to_string(), sequence.clone());
        let error = worker
            .execute_workflow_task_decision(task("incompatible", history))
            .expect_err("the task still faults");
        let Error::PayloadTypeMismatch(mismatch) = error else {
            panic!("expected a payload type mismatch for sequence {sequence}, got {error}");
        };
        assert_eq!(mismatch.sequence, None, "sequence {sequence}");
        let failure = mismatch.task_failure();
        assert_eq!(failure["reason"], "payload_type_mismatch");
        assert!(failure.get("sequence").is_none(), "sequence {sequence}");
    }

    let mut history = history_through_result();
    history[4]
        .raw
        .insert("sequence".to_string(), json!(i64::MAX as u64));
    let Err(Error::PayloadTypeMismatch(mismatch)) =
        worker.execute_workflow_task_decision(task("incompatible", history))
    else {
        panic!("expected a payload type mismatch");
    };
    assert_eq!(mismatch.sequence, Some(i64::MAX as u64));
    assert_eq!(mismatch.task_failure()["sequence"], json!(i64::MAX));
}

#[test]
fn task_fault_message_wording_is_pinned_and_never_requests_repair() {
    let mut worker = worker();
    worker.register_workflow("incompatible", |ctx, _| async move {
        Ok(json!(ctx
            .activity_typed::<_, i64>(ACTIVITY, ())
            .await
            .unwrap_or_default()))
    });
    let Err(Error::PayloadTypeMismatch(mismatch)) =
        worker.execute_workflow_task_decision(task("incompatible", history_through_result()))
    else {
        panic!("expected a payload type mismatch");
    };
    let message = mismatch.task_failure()["message"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        message,
        "payload_type_mismatch: the ActivityCompleted result of activity \
         \"decode-recovery.map\" at history sequence 5 cannot bind to i64 \
         (codec error: avro_value_type_mismatch: could not adapt decoded value: \
         Invalid type map. Expected i64)"
    );
    // Native 3.33.2 stops redelivering a task whose failure message says this.
    assert!(!message.to_ascii_lowercase().contains("replay failed"));

    // Caller-supplied text cannot reintroduce the marker.
    let hostile = PayloadTypeMismatch {
        event: "ActivityCompleted".into(),
        sequence: Some(5),
        activity_type: "Replay Failed".into(),
        rust_type: "replay failed".into(),
        message: "REPLAY FAILED, replay failedreplay failed".into(),
    };
    let message = hostile.task_failure()["message"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!message.to_ascii_lowercase().contains("replay failed"));
    assert!(message.contains("\"Replay-Failed\""));
    assert!(message.contains("cannot bind to replay-failed"));
    assert!(message.contains("REPLAY-FAILED, replay-failedreplay-failed"));
    assert_eq!(hostile.task_failure()["reason"], "payload_type_mismatch");
}

#[test]
fn caught_mismatch_still_faults_when_the_workflow_keeps_going() {
    let mut worker = worker();
    worker.register_workflow("keeps-going", |ctx, _| async move {
        let _ = ctx.activity(ACTIVITY, ()).typed::<i64>().await;
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(json!("unreachable"))
    });
    let error = worker
        .execute_workflow_task_decision(task("keeps-going", history_through_result()))
        .expect_err("the timer command must not be published");
    assert_fixture_fault(error, "i64");
}

#[test]
fn uncaught_mismatch_faults_the_task_instead_of_failing_the_run() {
    let mut worker = worker();
    worker.register_workflow("propagates", |ctx, _| async move {
        let value: i64 = ctx.activity_typed(ACTIVITY, ()).await?;
        Ok(json!(value))
    });
    let error = worker
        .execute_workflow_task_decision(task("propagates", history_through_result()))
        .expect_err("no fail_workflow command may close the run");
    assert_fixture_fault(error, "i64");
}

#[test]
fn compatible_binding_recovers_the_original_run() {
    let mut worker = worker();
    worker.register_workflow("compatible", |ctx, _| async move {
        let map: BTreeMap<String, String> = ctx.activity_typed(ACTIVITY, ()).await?;
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(serde_json::to_value(map)?)
    });

    // The redelivered task binds the result and schedules the timer; it never
    // schedules the activity again.
    let commands = worker
        .execute_workflow_task(task("compatible", history_through_result()))
        .unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "start_timer");
    assert_eq!(commands[0]["delay_seconds"], 1);

    let mut history = history_through_result();
    history.push(event(
        6,
        "TimerScheduled",
        json!({"sequence": 2, "timer_id": "timer-1", "delay_seconds": 1}),
    ));
    history.push(event(
        7,
        "TimerFired",
        json!({"sequence": 2, "timer_id": "timer-1", "delay_seconds": 1}),
    ));
    let commands = worker
        .execute_workflow_task(task("compatible", history))
        .unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "complete_workflow");
    assert_eq!(commands[0]["result"]["codec"], DEFAULT_CODEC);
    assert_eq!(commands[0]["result"]["blob"], MAP_KEYS_0_1);
}

#[test]
fn caught_argument_encode_errors_keep_completing_the_run() {
    let mut worker = worker();
    worker.register_workflow("encode", |ctx, _| async move {
        match ctx.activity_typed::<_, i64>(ACTIVITY, u64::MAX).await {
            Err(Error::ArgumentEncoding { .. }) => Ok(json!("encode error handled")),
            other => panic!("expected an argument encoding error, got {other:?}"),
        }
    });
    let commands = worker
        .execute_workflow_task(task("encode", Vec::new()))
        .unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "complete_workflow");
}

#[test]
fn local_activity_result_binding_errors_are_unchanged() {
    // Local results are not the remote ActivityCompleted boundary.
    let call = ActivityCall {
        local: true,
        ..worker_call()
    };
    assert!(call.bind_result::<i64>(golden_map(), None).is_err());
    assert!(call.ctx.take_payload_type_mismatch().unwrap().is_none());

    // A history without canonical sequences still faults, without the field.
    let remote = worker_call();
    assert!(remote.bind_result::<i64>(golden_map(), None).is_err());
    let mismatch = remote.ctx.take_payload_type_mismatch().unwrap().unwrap();
    assert_eq!(mismatch.sequence, None);
    assert!(mismatch.task_failure().get("sequence").is_none());
    assert_eq!(
        remote
            .bind_result::<BTreeMap<String, String>>(golden_map(), Some(5))
            .unwrap()
            .len(),
        2
    );
    assert!(remote.ctx.take_payload_type_mismatch().unwrap().is_none());

    // The first mismatch in a task is the one reported.
    assert!(remote.bind_result::<i64>(golden_map(), Some(5)).is_err());
    assert!(remote.bind_result::<bool>(golden_map(), Some(9)).is_err());
    let mismatch = remote.ctx.take_payload_type_mismatch().unwrap().unwrap();
    assert_eq!(
        (mismatch.sequence, mismatch.rust_type.as_str()),
        (Some(5), "i64")
    );
}

fn golden_map() -> AvroValue {
    decode_wire_avro_value(
        &json!({"codec": DEFAULT_CODEC, "blob": MAP_KEYS_0_1}),
        DEFAULT_CODEC,
    )
    .unwrap()
}

fn worker_call() -> ActivityCall {
    let ctx = WorkflowContext {
        state: Arc::new(Mutex::new(
            WorkflowState::new(Vec::new(), "orders".into(), DEFAULT_CODEC.into(), None).unwrap(),
        )),
        cancellation_scope_id: "root".into(),
    };
    ctx.activity(ACTIVITY, ())
}

#[tokio::test]
async fn managed_worker_reports_the_fault_on_the_fenced_failure_route() {
    let mut worker = worker();
    worker.register_workflow("incompatible", |ctx, _| async move {
        Ok(json!(ctx
            .activity_typed::<_, i64>(ACTIVITY, ())
            .await
            .unwrap_or_default()))
    });
    let decision = worker
        .execute_workflow_with_local_activities(task("incompatible", history_through_result()))
        .await
        .map(|decision| decision.expect("the task lease is held"));

    let server = MockWorkerServer::workflow_completion("200 OK", r#"{"recorded":true}"#);
    let client = Client::builder(server.base_url())
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let settled = Worker::new(client, "orders")
        .settle_workflow_task_decision(
            "workflow-timeout-task",
            "timeout-worker",
            3,
            Some("run-selected-timeout"),
            decision,
            false,
            None,
        )
        .await
        .unwrap();
    assert_eq!(settled, ManagedPollOutcome::Handled);
    assert_eq!(
        server.request_count("/api/worker/workflow-tasks/workflow-timeout-task/complete"),
        0
    );
    let body = server.request_body("/api/worker/workflow-tasks/workflow-timeout-task/fail");
    let expected = &fixture()["expected"]["fault"]["failure"];
    assert_eq!(body["lease_owner"], "timeout-worker");
    assert_eq!(body["workflow_task_attempt"], 3);
    assert_eq!(body["failure"]["reason"], expected["reason"]);
    assert_eq!(body["failure"]["sequence"], expected["sequence"]);
    assert!(body["failure"]["sequence"].is_u64());
    assert_eq!(body["failure"]["type"], "RustWorkflowPayloadTypeMismatch");
}
