//! With payload protection, decoder diagnostics that could quote a decrypted
//! value never reach the Server in a workflow-task failure or a
//! `fail_workflow` command (durable-workflow/sdk-rust#411).

use super::*;
use crate::payload_protection::{PayloadProtection, ProtectionContext};

const NAMESPACE: &str = "tenant-a";
const ACTIVITY: &str = "decode-recovery.map";
const SECRET: &str = "ServerError-secret-4242";
const TASK: &str = "workflow-timeout-task";

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
enum Decision {
    Approve,
}

fn protection() -> Arc<PayloadProtection> {
    Arc::new(
        PayloadProtection::new([("fixture".into(), [17; 32])], Some("fixture".into())).unwrap(),
    )
}

fn protected(value: &AvroValue, boundary: Boundary) -> Value {
    serde_json::to_value(
        protection()
            .protect(value, ProtectionContext::new(NAMESPACE, boundary).unwrap())
            .unwrap(),
    )
    .unwrap()
}

fn protected_client(server: &MockWorkerServer) -> Client {
    Client::builder(server.base_url())
        .namespace(NAMESPACE)
        .payload_protection(protection())
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap()
}

/// A claim whose recorded activity result is the encrypted secret string.
fn task(workflow_type: &str, arguments: Value) -> WorkflowTask {
    serde_json::from_value(json!({
        "task_id": TASK,
        "workflow_id": "wf",
        "run_id": "run-selected-timeout",
        "workflow_type": workflow_type,
        "payload_codec": "avro",
        "arguments": arguments,
        "workflow_task_attempt": 3,
        "lease_owner": "timeout-worker",
        "history_events": [
            {"sequence": 3, "event_type": "ActivityScheduled",
                "payload": {"sequence": 1, "activity_type": ACTIVITY}},
            {"sequence": 5, "event_type": "ActivityCompleted",
                "payload": {"sequence": 1, "activity_type": ACTIVITY, "payload_codec": "avro",
                    "result": protected(&AvroValue::String(SECRET.into()), Boundary::ActivityResult)}},
        ],
    }))
    .unwrap()
}

fn no_arguments() -> Value {
    protected(&AvroValue::Array(Vec::new()), Boundary::WorkflowInput)
}

async fn settle(worker: &Worker, task: WorkflowTask) {
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .map(|decision| decision.expect("the task lease is held"));
    let settled = worker
        .settle_workflow_task_decision(
            TASK,
            "timeout-worker",
            3,
            Some("run-selected-timeout"),
            decision,
            None,
        )
        .await
        .unwrap();
    assert_eq!(settled, ManagedPollOutcome::Handled);
}

fn assert_secret_withheld(body: &Value) {
    let text = body.to_string();
    assert!(
        !text.contains("secret-4242"),
        "protected value sent: {text}"
    );
    assert!(
        !text.to_ascii_lowercase().contains("unknown variant"),
        "decoder diagnostic sent: {text}"
    );
    assert!(text.contains(PROTECTED_DIAGNOSTIC), "{text}");
}

#[tokio::test]
async fn protected_binding_mismatch_fault_withholds_the_decoder_diagnostic() {
    let server = MockWorkerServer::workflow_completion("200 OK", r#"{"recorded":true}"#);
    let mut worker = Worker::new(protected_client(&server), "queue");
    worker.register_workflow("bind", |ctx, _| async move {
        // The caught error still carries the full diagnostic in process.
        let error = ctx
            .activity_typed::<_, Decision>(ACTIVITY, ())
            .await
            .unwrap_err();
        assert!(error.to_string().contains(SECRET));
        Ok(json!("caught"))
    });
    settle(&worker, task("bind", no_arguments())).await;
    assert_eq!(
        server.request_count(&format!("/api/worker/workflow-tasks/{TASK}/complete")),
        0
    );
    let body = server.request_body(&format!("/api/worker/workflow-tasks/{TASK}/fail"));
    assert_secret_withheld(&body);
    let failure = &body["failure"];
    assert_eq!(failure["reason"], "payload_type_mismatch");
    assert_eq!(failure["type"], "RustWorkflowPayloadTypeMismatch");
    assert_eq!(failure["sequence"], 5);
    // Non-sensitive structure stays for operators.
    let message = failure["message"].as_str().unwrap();
    assert!(message.contains(&format!("{ACTIVITY:?}")), "{message}");
    assert!(message.contains("at history sequence 5"), "{message}");
    assert!(message.contains("Decision"), "{message}");
}

#[tokio::test]
async fn protected_uncaught_decode_error_fails_the_run_without_the_value() {
    let server = MockWorkerServer::workflow_completion("200 OK", r#"{"recorded":true}"#);
    let mut worker = Worker::new(protected_client(&server), "queue");
    worker.register_workflow("serde", |ctx, _| async move {
        // An application-side decode of the untyped result, propagated.
        let value = ctx.activity(ACTIVITY, ()).await?;
        let decision: Decision = serde_json::from_value(value)?;
        Ok(json!(format!("{decision:?}")))
    });
    settle(&worker, task("serde", no_arguments())).await;
    let body = server.request_body(&format!("/api/worker/workflow-tasks/{TASK}/complete"));
    let command = &body["commands"][0];
    assert_eq!(command["type"], "fail_workflow");
    assert_secret_withheld(&body);
    assert_eq!(
        command["message"],
        format!("json error: {PROTECTED_DIAGNOSTIC}")
    );
    assert_eq!(command["exception"]["message"], command["message"]);
}

#[tokio::test]
async fn protected_entry_input_mismatch_withholds_the_input_value() {
    let server = MockWorkerServer::workflow_completion("200 OK", r#"{"recorded":true}"#);
    let mut worker = Worker::new(protected_client(&server), "queue");
    worker.register_typed_workflow("typed", |_ctx, (count,): (u64,)| async move { Ok(count) });
    let arguments = protected(
        &AvroValue::Array(vec![AvroValue::String(SECRET.into())]),
        Boundary::WorkflowInput,
    );
    settle(&worker, task("typed", arguments)).await;
    let body = server.request_body(&format!("/api/worker/workflow-tasks/{TASK}/fail"));
    assert_eq!(
        body["failure"]["reason"],
        "workflow_entry_arguments_mismatch"
    );
    let text = body.to_string();
    assert!(
        !text.contains("secret-4242"),
        "protected value sent: {text}"
    );
    assert!(text.contains(PROTECTED_DIAGNOSTIC), "{text}");
    let message = body["failure"]["message"].as_str().unwrap();
    assert!(message.contains("\"typed\""), "{message}");
    assert!(message.contains("(u64,)"), "{message}");
}

const ACTIVITY_FAIL: &str = "/api/worker/activity-tasks/protected-activity/fail";

/// One leased activity task whose single encrypted argument is the secret.
fn activity_poll(path: &str, activity_type: &str) -> Option<(&'static str, String)> {
    match path {
        "/api/worker/activity-tasks/poll" => Some((
            "200 OK",
            json!({"task": {
                "task_id": "protected-activity",
                "activity_attempt_id": "protected-attempt",
                "workflow_id": "wf",
                "run_id": "run",
                "activity_type": activity_type,
                "payload_codec": "avro",
                "arguments": protected(
                    &AvroValue::Array(vec![AvroValue::String(SECRET.into())]),
                    Boundary::ActivityInput,
                ),
                "attempt_number": 1,
                "lease_owner": "protected-worker",
            }})
            .to_string(),
        )),
        ACTIVITY_FAIL => Some(("200 OK", json!({"recorded": true}).to_string())),
        _ => None,
    }
}

fn typed_activity_poll(path: &str) -> Option<(&'static str, String)> {
    activity_poll(path, "probe.typed")
}

fn serde_activity_poll(path: &str) -> Option<(&'static str, String)> {
    activity_poll(path, "probe.serde")
}

async fn activity_failure(response: ResponseOverride, worker: impl FnOnce(&mut Worker)) -> Value {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        response_override: Some(response),
        ..Default::default()
    });
    let mut activity_worker = Worker::new(protected_client(&server), "queue")
        .worker_id("protected-worker")
        .poll_timeout(Duration::from_millis(10));
    worker(&mut activity_worker);
    activity_worker.run_once().await.unwrap();
    server.request_body(ACTIVITY_FAIL)
}

#[tokio::test]
async fn protected_activity_input_decode_failure_withholds_the_decrypted_value() {
    let body = activity_failure(typed_activity_poll, |worker| {
        worker.register_typed_activity("probe.typed", |_ctx, decision: Decision| async move {
            Ok(format!("{decision:?}"))
        });
    })
    .await;
    assert_secret_withheld(&body);
    let message = body["failure"]["message"].as_str().unwrap();
    // The handler name and input type stay; the decoder text does not.
    assert!(message.contains("\"probe.typed\""), "{message}");
    assert!(message.contains("Decision"), "{message}");
    assert_eq!(body["failure"]["type"], "ActivityCodecError");
    assert_eq!(body["failure"]["non_retryable"], true);
}

#[tokio::test]
async fn protected_activity_propagated_serde_error_withholds_the_decrypted_value() {
    let body = activity_failure(serde_activity_poll, |worker| {
        worker.register_activity("probe.serde", |_ctx, input| async move {
            // An application decode passed up with `?`.
            let (decision,): (Decision,) = serde_json::from_value(input)?;
            Ok(json!(format!("{decision:?}")))
        });
    })
    .await;
    assert_secret_withheld(&body);
    assert_eq!(
        body["failure"]["message"],
        format!("json error: {PROTECTED_DIAGNOSTIC}")
    );
    assert_eq!(body["failure"]["type"], "RustActivityFailure");
}

#[tokio::test]
async fn protected_application_errors_keep_their_text_in_the_worker() {
    let body = activity_failure(serde_activity_poll, |worker| {
        worker.register_activity("probe.serde", |_ctx, _| async move {
            Err(ActivityError::new("Declined", format!("declined: {SECRET}")).into())
        });
    })
    .await;
    assert_eq!(
        body["failure"],
        json!({"message": PROTECTED_TEXT, "type": "Declined", "non_retryable": false})
    );

    let server = MockWorkerServer::workflow_completion("200 OK", r#"{"recorded":true}"#);
    let mut worker = Worker::new(protected_client(&server), "queue")
        .changed_arguments(crate::ChangedArguments::Block);
    worker.register_workflow("fails", |ctx, _| async move {
        ctx.activity(ACTIVITY, ()).await?;
        Err(Error::WorkerLoop(format!("declined: {SECRET}")))
    });
    worker.register_workflow("changed", |ctx, _| async move {
        // The key of a map can be a value, and a difference names the key.
        ctx.activity(ACTIVITY, json!([{SECRET: 1}])).await
    });
    settle(&worker, task("fails", no_arguments())).await;
    let body = server.request_body(&format!("/api/worker/workflow-tasks/{TASK}/complete"));
    assert_eq!(body["commands"][0]["message"], PROTECTED_TEXT);
    assert!(!body.to_string().contains("secret-4242"), "{body}");

    let mut changed = task("changed", no_arguments());
    changed.history_events[0].payload["activity"] = json!({"arguments": protected(
        &AvroValue::Array(vec![AvroValue::from_serialize(&json!({"other": 1})).unwrap()]),
        Boundary::ActivityInput,
    )});
    settle(&worker, changed).await;
    let body = server.request_body(&format!("/api/worker/workflow-tasks/{TASK}/fail"));
    assert_eq!(body["failure"]["reason"], "activity_identity_mismatch");
    let message = body["failure"]["message"].as_str().unwrap();
    assert!(message.contains("arguments of activity"), "{message}");
    assert!(!body.to_string().contains("secret-4242"), "{body}");
}
