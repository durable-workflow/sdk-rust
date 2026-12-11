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
    let failure = mismatch.task_failure(false);
    assert_eq!(failure["reason"], expected["failure"]["reason"]);
    assert_eq!(failure["sequence"], expected["failure"]["sequence"]);
    assert!(failure["sequence"].is_u64(), "sequence must be an integer");
    assert_eq!(failure["type"], "RustWorkflowPayloadTypeMismatch");
    *mismatch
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
    assert_eq!(
        mismatch.task_failure(false)["stack_trace"],
        json!(mismatch.to_string())
    );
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
        let failure = mismatch.task_failure(false);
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
    assert_eq!(mismatch.task_failure(false)["sequence"], json!(i64::MAX));
}

/// Repair markers that Native `blocks_replay` and the PHP Server look for in
/// a task failure's `type` and the first 4096 bytes of its `message`.
const SERVER_REPAIR_MARKERS: &[&str] = &[
    "nondetermin",
    "non-determin",
    "determinism",
    "replay error",
    "replay failed",
    "history shape",
    "history mismatch",
    "invalidargument",
    "servererror",
    "unexpected history",
    "validationexception",
    "cannot decode workflow start input",
    "cannot replay workflow history",
    "unsupported payload codec",
    "unsupported_payload_codec",
    "workflow task completion failed after commands were produced",
    "no workflow registered",
];

/// The text both Servers scan: `type`, a space, then `message` (byte prefixes).
fn scanned_text(failure: &Value) -> String {
    let prefix = |field: &str, limit: usize| {
        let bytes = failure[field].as_str().unwrap_or("").as_bytes();
        String::from_utf8_lossy(&bytes[..bytes.len().min(limit)]).to_ascii_lowercase()
    };
    format!("{} {}", prefix("type", 512), prefix("message", 4096))
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct PaymentServerError {
    code: String,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
enum Decision {
    Approve,
}

#[test]
fn task_fault_message_is_fixed_sdk_text_and_details_go_to_the_stack_trace() {
    let mut worker = worker();
    worker.register_workflow("marker-type", |ctx, _| async move {
        // A declared type whose name contains a Server repair marker.
        let _ = ctx
            .activity_typed::<_, PaymentServerError>(ACTIVITY, ())
            .await;
        Ok(json!("caught"))
    });
    let Err(Error::PayloadTypeMismatch(mismatch)) =
        worker.execute_workflow_task_decision(task("marker-type", history_through_result()))
    else {
        panic!("expected a payload type mismatch");
    };
    let failure = mismatch.task_failure(false);
    assert_eq!(failure["message"], PAYLOAD_TYPE_MISMATCH_MESSAGE);
    assert_eq!(
        failure["message"],
        "payload_type_mismatch: an activity result could not be bound to the declared workflow type"
    );
    assert_eq!(failure["type"], "RustWorkflowPayloadTypeMismatch");
    assert_eq!(failure["reason"], "payload_type_mismatch");
    assert_eq!(failure["sequence"], 5);
    let stack = failure["stack_trace"].as_str().unwrap();
    assert!(stack.contains("PaymentServerError"), "{stack}");
    assert!(stack.contains("\"decode-recovery.map\""), "{stack}");
    assert!(stack.contains("at history sequence 5"), "{stack}");
    let scanned = scanned_text(&failure);
    for marker in SERVER_REPAIR_MARKERS {
        assert!(!scanned.contains(marker), "{marker:?} in {scanned:?}");
    }
    // The application text is still where an operator can read it.
    assert!(stack.to_ascii_lowercase().contains("servererror"));
}

#[test]
fn marker_like_activity_names_and_decoder_text_stay_out_of_the_message() {
    let hostile = PayloadTypeMismatch {
        event: "ActivityCompleted".into(),
        sequence: Some(5),
        activity_type: "replay failed: nondeterminism".into(),
        rust_type: "InvalidArgument".into(),
        message: "unknown variant `ServerError`, expected `Approve`; ValidationException".into(),
        value_kind_mismatch: false,
    };
    let failure = hostile.task_failure(false);
    assert_eq!(failure["message"], PAYLOAD_TYPE_MISMATCH_MESSAGE);
    let scanned = scanned_text(&failure);
    for marker in SERVER_REPAIR_MARKERS {
        assert!(!scanned.contains(marker), "{marker:?} in {scanned:?}");
    }
    let stack = failure["stack_trace"].as_str().unwrap();
    for detail in [
        "replay failed: nondeterminism",
        "InvalidArgument",
        "unknown variant `ServerError`",
        "ValidationException",
    ] {
        assert!(stack.contains(detail), "{detail:?} missing from {stack:?}");
    }

    // A real serde diagnostic naming a marker-like variant.
    let decoded = decode_caller_result::<Decision>(
        AvroValue::String("ServerError".into()),
        HandlerKind::Activity,
        ACTIVITY,
    );
    let Err(Error::ResultDecoding { source, .. }) = decoded else {
        panic!("expected a result decoding error");
    };
    let serde = PayloadTypeMismatch {
        message: source.to_string(),
        ..hostile
    };
    assert!(serde.message.contains("ServerError"), "{}", serde.message);
    assert_eq!(
        serde.task_failure(false)["message"],
        PAYLOAD_TYPE_MISMATCH_MESSAGE
    );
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
    assert!(call.ctx.take_payload_binding_fault().unwrap().is_none());

    // A history without canonical sequences still faults, without the field.
    let remote = worker_call();
    assert!(remote.bind_result::<i64>(golden_map(), None).is_err());
    let Some(Error::PayloadTypeMismatch(mismatch)) =
        remote.ctx.take_payload_binding_fault().unwrap()
    else {
        panic!("expected a recorded activity-result binding fault");
    };
    assert_eq!(mismatch.sequence, None);
    assert!(mismatch.task_failure(false).get("sequence").is_none());
    assert_eq!(
        remote
            .bind_result::<BTreeMap<String, String>>(golden_map(), Some(5))
            .unwrap()
            .len(),
        2
    );
    assert!(remote.ctx.take_payload_binding_fault().unwrap().is_none());

    // The first mismatch in a task is the one reported.
    assert!(remote.bind_result::<i64>(golden_map(), Some(5)).is_err());
    assert!(remote.bind_result::<bool>(golden_map(), Some(9)).is_err());
    let Some(Error::PayloadTypeMismatch(mismatch)) =
        remote.ctx.take_payload_binding_fault().unwrap()
    else {
        panic!("expected a recorded activity-result binding fault");
    };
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
        .execute_workflow_with_local_activities(
            task("incompatible", history_through_result()),
            None,
        )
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
    assert_eq!(body["failure"]["message"], PAYLOAD_TYPE_MISMATCH_MESSAGE);
    assert!(body["failure"]["stack_trace"]
        .as_str()
        .unwrap()
        .contains("cannot bind to i64"));
}

/// A recorded string result that a `Decision` enum cannot bind.
fn history_with_string_result(value: &str) -> Vec<HistoryEvent> {
    let mut history = history_through_result();
    history[4].payload["result"] = fixture_envelope(json!(value));
    history
}

#[tokio::test]
async fn unprotected_failures_keep_their_decoder_diagnostics() {
    const VALUE: &str = "ServerError-visible-4242";
    let mut worker = worker();
    worker.register_workflow("bind", |ctx, _| async move {
        let _ = ctx.activity_typed::<_, Decision>(ACTIVITY, ()).await;
        Ok(json!("caught"))
    });
    worker.register_workflow("serde", |ctx, _| async move {
        let value = ctx.activity(ACTIVITY, ()).await?;
        let decision: Decision = serde_json::from_value(value)?;
        Ok(json!(format!("{decision:?}")))
    });

    let Err(Error::PayloadTypeMismatch(mismatch)) =
        worker.execute_workflow_task_decision(task("bind", history_with_string_result(VALUE)))
    else {
        panic!("expected a payload type mismatch");
    };
    let failure = mismatch.task_failure(false);
    assert_eq!(failure["stack_trace"], json!(mismatch.to_string()));
    // The Avro adapter's diagnostic names the recorded value.
    assert!(failure["stack_trace"]
        .as_str()
        .unwrap()
        .contains(&format!("Unknown variant {VALUE}")));

    let commands = worker
        .execute_workflow_task(task("serde", history_with_string_result(VALUE)))
        .unwrap();
    assert_eq!(commands[0]["type"], "fail_workflow");
    let message = commands[0]["message"].as_str().unwrap();
    assert!(
        message.contains(&format!("unknown variant `{VALUE}`")),
        "{message}"
    );
    assert!(!message.contains(PROTECTED_DIAGNOSTIC));
    assert_eq!(commands[0]["exception"]["message"], commands[0]["message"]);
}

#[test]
fn protection_withholds_only_decoder_diagnostics_from_reported_errors() {
    const VALUE: &str = "secret-4242";
    let serde = serde_json::from_value::<u64>(json!(VALUE)).unwrap_err();
    let codec = || Error::Codec(format!("avro_value_type_mismatch: {VALUE}"));
    let cases = vec![
        (
            Error::ResultDecoding {
                operation: HandlerKind::Activity,
                name: ACTIVITY.into(),
                rust_type: "u64",
                source: Box::new(codec()),
            },
            vec!["activity", ACTIVITY, "u64"],
        ),
        (
            Error::HandlerType {
                handler_kind: HandlerKind::Workflow,
                handler_name: "checkout".into(),
                value_kind: HandlerValueKind::Input,
                rust_type: "(u64,)",
                message: format!("invalid type: string {VALUE:?}"),
            },
            vec!["\"checkout\"", "(u64,)"],
        ),
        (
            Error::ArgumentEncoding {
                operation: "activity",
                name: ACTIVITY.into(),
                source: Box::new(codec()),
            },
            vec!["could not encode arguments for activity", ACTIVITY],
        ),
        (codec(), vec!["codec error"]),
        (Error::Json(serde), vec!["json error"]),
        (
            Error::ParallelFailed(ParallelFailure {
                group_id: "group-1".into(),
                member_path: vec![0],
                group_path: Vec::new(),
                completed: Vec::new(),
                cause: Box::new(codec()),
            }),
            vec!["parallel group group-1 member [0] failed: codec error"],
        ),
        (
            Error::SagaCompensationFailed(SagaCompensationFailure {
                initiating_failure: Box::new(codec()),
                compensation_failure: Box::new(codec()),
                compensation_activity_type: "refund".into(),
                compensation_registration_order: 1,
            }),
            vec!["compensation activity refund (registration 1)"],
        ),
    ];
    for (error, kept) in cases {
        let open = reportable_error_message(&error, false);
        assert_eq!(open, error.to_string());
        assert!(open.contains(VALUE), "{open}");
        let withheld = reportable_error_message(&error, true);
        assert!(!withheld.contains(VALUE), "{withheld}");
        assert!(withheld.contains(PROTECTED_DIAGNOSTIC), "{withheld}");
        for structure in kept {
            assert!(
                withheld.contains(structure),
                "{structure:?} missing: {withheld}"
            );
        }
        let command = workflow_failure_command(&error, None, true);
        assert!(!command.to_string().contains(VALUE), "{command}");
        assert_eq!(command["message"], json!(withheld));
        let command = workflow_failure_command(&error, None, false);
        assert_eq!(command["message"], json!(open));
    }

    // Errors that carry no decoder diagnostic keep their text.
    let other = Error::WorkerLoop("application error 4242".into());
    assert_eq!(reportable_error_message(&other, true), other.to_string());
}
