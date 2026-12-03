use super::*;
use crate::payload_protection::{
    PayloadProtection, PreparedPayloadCommand, ProtectionContext, ProtectionError,
};

const UPDATE_PATH: &str = "/api/workflows/wf/runs/run/update/approve";
const SIGNAL_PATH: &str = "/api/workflows/wf/signal/wake";
const ATOMIC_SIGNAL_PATH: &str = "/api/workflows/wf/signal-with-start/wake";
const NAMESPACE: &str = "tenant-a";

fn protection(writer: bool) -> Arc<PayloadProtection> {
    Arc::new(
        PayloadProtection::new(
            [("fixture".into(), [17; 32])],
            writer.then(|| "fixture".into()),
        )
        .unwrap(),
    )
}

fn client(server: &MockWorkerServer, namespace: &str, writer: bool) -> Client {
    Client::builder(server.base_url())
        .namespace(namespace)
        .payload_protection(protection(writer))
        .build()
        .unwrap()
}

fn protected(value: &AvroValue, boundary: Boundary) -> Value {
    serde_json::to_value(
        protection(true)
            .protect(value, ProtectionContext::new(NAMESPACE, boundary).unwrap())
            .unwrap(),
    )
    .unwrap()
}

fn open(value: &Value, boundary: Boundary) -> AvroValue {
    let context = ProtectionContext::new(NAMESPACE, boundary).unwrap();
    protection(false)
        .open(&serde_json::from_value(value.clone()).unwrap(), context)
        .unwrap()
}

fn payload_response(path: &str) -> Option<(&'static str, String)> {
    if path == UPDATE_PATH {
        return Some((
            "200 OK",
            json!({"namespace":NAMESPACE, "update_status":"completed", "update_id":"retained", "retained":true,
                "result_envelope":protected(&AvroValue::Long(i64::MAX),Boundary::UpdateResult)}).to_string(),
        ));
    }
    if path == SIGNAL_PATH {
        return Some((
            "200 OK",
            json!({"namespace":NAMESPACE,"retained":true}).to_string(),
        ));
    }
    if path.ends_with("/query/plain-alias") {
        return Some(("200 OK", json!({"result":"plain"}).to_string()));
    }
    if path.ends_with("/query/wrong-namespace") {
        return Some((
            "200 OK",
            json!({"namespace":"foreign","result_envelope":
            protected(&AvroValue::Long(i64::MAX),Boundary::QueryResult)})
            .to_string(),
        ));
    }
    if path.ends_with("/query/state") {
        return Some((
            "200 OK",
            json!({"namespace":NAMESPACE, "result_envelope":
            protected(&AvroValue::Long(i64::MAX),Boundary::QueryResult)})
            .to_string(),
        ));
    }
    if path == "/api/workflows" {
        return Some((
            "200 OK",
            json!({"workflow_id":"wf","run_id":"run","workflow_type":"wf.type"}).to_string(),
        ));
    }
    if path == "/api/workflows/wf/runs/run" {
        let preview = json!({"$type":"protected","version":1});
        return Some((
            "200 OK",
            json!({"namespace":NAMESPACE, "status":"Completed", "workflow_id":"wf",
            "run_id":"run","input":preview,"output":preview,
            "input_envelope":protected(&AvroValue::Array(vec![]),Boundary::WorkflowInput),
            "output_envelope":protected(&AvroValue::Long(i64::MAX),Boundary::WorkflowResult)})
            .to_string(),
        ));
    }
    None
}

fn drop_first_update(path: &str, number: usize) -> bool {
    path == UPDATE_PATH && number == 1
}

#[tokio::test]
async fn prepared_admissions_keep_exact_ciphertext_across_lost_reply_and_restoration() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        response_override: Some(payload_response),
        drop_request: Some(drop_first_update),
        ..Default::default()
    });
    let writer = client(&server, NAMESPACE, true);
    let payload = (i64::MAX, None::<u8>, "λ");
    let prepared = writer
        .prepare_update(
            "wf",
            Some("run"),
            "approve",
            payload,
            Some("same"),
            UpdateWaitStage::Completed,
        )
        .await
        .unwrap();
    let persisted = serde_json::to_string(&prepared).unwrap();
    assert!(!persisted.contains('λ'));
    assert!(!persisted.contains("token"));
    assert!(matches!(
        writer.send_prepared_command(&prepared).await,
        Err(Error::Transport(_))
    ));
    drop(writer);

    let reader = client(&server, NAMESPACE, false);
    let restored: PreparedPayloadCommand = serde_json::from_str(&persisted).unwrap();
    let receipt = reader.send_prepared_command(&restored).await.unwrap();
    assert_eq!(receipt["request_id"], "same");
    assert_eq!(receipt["retained"], true);
    assert_eq!(
        open(&receipt["result_envelope"], Boundary::UpdateResult),
        AvroValue::Long(i64::MAX)
    );
    let captured = server.request_bodies(UPDATE_PATH);
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0], captured[1]);
    assert_eq!(captured[1]["wait_for"], "completed");
    assert_eq!(
        open(&captured[1]["input"], Boundary::UpdateInput),
        AvroValue::Array(vec![
            AvroValue::Long(i64::MAX),
            AvroValue::Null,
            AvroValue::String("λ".into())
        ])
    );

    let signal = client(&server, NAMESPACE, true)
        .prepare_signal("wf", None, "wake", payload, Some("signal-once"))
        .await
        .unwrap();
    let restored = serde_json::from_slice(&serde_json::to_vec(&signal).unwrap()).unwrap();
    reader.send_prepared_command(&restored).await.unwrap();
    reader.send_prepared_command(&restored).await.unwrap();
    assert_eq!(
        server.request_bodies(SIGNAL_PATH)[0],
        server.request_bodies(SIGNAL_PATH)[1]
    );

    let foreign = client(&server, "other", false);
    assert!(matches!(
        foreign.send_prepared_command(&restored).await,
        Err(Error::PayloadProtection(
            ProtectionError::AuthenticationFailed
        ))
    ));
    assert_eq!(server.request_count(SIGNAL_PATH), 2);
}

#[tokio::test]
async fn protected_atomic_signal_restores_both_ciphertexts_and_start_options() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        response_override: Some(|path| match path {
            "/api/cluster/info" => Some((
                "200 OK",
                json!({"capabilities":{"signal_with_start":true}}).to_string(),
            )),
            ATOMIC_SIGNAL_PATH => Some((
                "201 Created",
                json!({"namespace":NAMESPACE,"retained":true}).to_string(),
            )),
            _ => None,
        }),
        drop_request: Some(|path, number| path == ATOMIC_SIGNAL_PATH && number == 1),
        ..Default::default()
    });
    let writer = client(&server, NAMESPACE, true);
    let options = SignalWithStartOptions::new()
        .request_id("atomic-once")
        .business_key("order-42")
        .closed_run_policy(ClosedRunPolicy::StartNewRun)
        .start(WorkflowStartOptions::new().execution_timeout_seconds(7200));
    let command = writer
        .prepare_signal_with_start(
            "echo",
            "queue",
            "wf",
            "wake",
            (i64::MIN, None::<u8>, "private start λ"),
            Vec::<i64>::new(),
            options,
        )
        .await
        .unwrap();
    let persisted = serde_json::to_string(&command).unwrap();
    assert!(!persisted.contains("private start"));
    assert!(matches!(
        writer.send_prepared_command(&command).await,
        Err(Error::Transport(_))
    ));
    drop(writer);

    let restored = serde_json::from_str(&persisted).unwrap();
    let reader = client(&server, NAMESPACE, false);
    let receipt = reader.send_prepared_command(&restored).await.unwrap();
    assert_eq!(receipt["request_id"], "atomic-once");
    assert_eq!(receipt["retained"], true);
    let requests = server.request_bodies(ATOMIC_SIGNAL_PATH);
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[1]["closed_run_policy"], "start_new_run");
    assert_eq!(requests[1]["business_key"], "order-42");
    assert_eq!(requests[1]["execution_timeout_seconds"], 7200);
    assert_eq!(requests[1].get("run_timeout_seconds"), None);
    assert_eq!(
        open(&requests[1]["input"], Boundary::WorkflowInput),
        AvroValue::Array(vec![
            AvroValue::Long(i64::MIN),
            AvroValue::Null,
            AvroValue::String("private start λ".into()),
        ])
    );
    assert_eq!(
        open(&requests[1]["signal_input"], Boundary::SignalInput),
        AvroValue::Array(vec![])
    );

    let mut swapped: Value = serde_json::from_str(&persisted).unwrap();
    swapped["operation"]["signal_input"] = swapped["input"].clone();
    let swapped = serde_json::from_value(swapped).unwrap();
    assert!(matches!(
        reader.send_prepared_command(&swapped).await,
        Err(Error::PayloadProtection(
            ProtectionError::AuthenticationFailed
        ))
    ));
    assert_eq!(server.request_count(ATOMIC_SIGNAL_PATH), 2);
}

#[tokio::test]
async fn start_query_and_description_use_distinct_boundaries_and_refuse_plain_results() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        response_override: Some(payload_response),
        ..Default::default()
    });
    let client = client(&server, NAMESPACE, true);
    let workflow = client
        .start_workflow("wf.type", "queue", "wf", (i64::MIN,))
        .await
        .unwrap();
    let start = server.request_body("/api/workflows");
    assert_eq!(
        open(&start["input"], Boundary::WorkflowInput),
        AvroValue::Array(vec![AvroValue::Long(i64::MIN)])
    );
    assert_eq!(
        workflow
            .result_selected_run_avro_value(Default::default())
            .await
            .unwrap(),
        AvroValue::Long(i64::MAX)
    );
    assert_eq!(
        workflow
            .query_avro_value("state", (i64::MIN,))
            .await
            .unwrap(),
        AvroValue::Long(i64::MAX)
    );
    let query = server.request_body("/api/workflows/wf/query/state");
    assert_eq!(
        open(&query["input"], Boundary::QueryInput),
        AvroValue::Array(vec![AvroValue::Long(i64::MIN)])
    );
    assert!(matches!(
        workflow.query("plain-alias", ()).await,
        Err(Error::PayloadProtection(
            ProtectionError::ProtectionRequired
        ))
    ));
    assert!(matches!(
        workflow.query("wrong-namespace", ()).await,
        Err(Error::PayloadProtection(
            ProtectionError::AuthenticationFailed
        ))
    ));

    let sent = server.captured_paths();
    assert!(matches!(
        client
            .append_message_stream("wf", "stream", "id", ("private",))
            .await,
        Err(Error::PayloadProtection(
            ProtectionError::BoundaryUnsupported
        ))
    ));
    assert!(matches!(
        client
            .control_plane_request(RawRequest::post(["workflows"]).json(json!({"input":"private"})))
            .await,
        Err(Error::PayloadProtection(
            ProtectionError::BoundaryUnsupported
        ))
    ));
    assert_eq!(server.captured_paths(), sent);
}

static UPLOADED: Mutex<String> = Mutex::new(String::new());

fn external_payload_response(path: &str, body: &str, _: usize) -> Option<(&'static str, String)> {
    if path == "/api/cluster/info" {
        return Some(("200 OK", runtime_uploads::policy().to_string()));
    }
    if path == "/api/external-payloads/v1" {
        *UPLOADED.lock().unwrap() = body.into();
        return Some((
            "201 Created",
            json!({
                "schema":"durable-workflow.v2.runtime-external-payload-upload.v1",
                "transport_version":1, "reference":runtime_uploads::reference(body),
            })
            .to_string(),
        ));
    }
    if path.starts_with("/api/external-payloads/v1/") {
        return Some(("200 OK", UPLOADED.lock().unwrap().clone()));
    }
    payload_response(path)
}

#[tokio::test]
async fn external_preparation_keeps_reference_and_refuses_plaintext_in_a_restored_record() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(external_payload_response),
        ..Default::default()
    });
    let writer = client(&server, NAMESPACE, true);
    let prepared = writer
        .prepare_signal("wf", None, "wake", (i64::MAX, "external"), Some("same"))
        .await
        .unwrap();
    let persisted = serde_json::to_value(&prepared).unwrap();
    assert!(persisted["input"]["external_payload"].is_object());
    assert!(persisted["input"].get("blob").is_none());
    let restored = serde_json::from_value(persisted.clone()).unwrap();
    let reader = client(&server, NAMESPACE, false);
    reader.send_prepared_command(&restored).await.unwrap();
    reader.send_prepared_command(&restored).await.unwrap();
    assert_eq!(server.request_count("/api/external-payloads/v1"), 1);
    assert_eq!(
        server.request_bodies(SIGNAL_PATH)[0]["input"],
        persisted["input"]
    );
    assert_eq!(
        server.request_bodies(SIGNAL_PATH)[0],
        server.request_bodies(SIGNAL_PATH)[1]
    );

    let plaintext = encode_avro_value(&AvroValue::String("private".into()))
        .unwrap()
        .blob;
    *UPLOADED.lock().unwrap() = plaintext.clone();
    let mut forged = persisted;
    forged["input"]["external_payload"] = runtime_uploads::reference(&plaintext);
    let forged = serde_json::from_value(forged).unwrap();
    assert!(matches!(
        reader.send_prepared_command(&forged).await,
        Err(Error::PayloadProtection(
            ProtectionError::ProtectionRequired
        ))
    ));
    assert_eq!(server.request_count(SIGNAL_PATH), 2);
}

fn migration_response(path: &str) -> Option<(&'static str, String)> {
    if path == "/api/cluster/info" {
        return Some((
            "200 OK",
            json!({"capabilities":{"update_outcome_reads":true}}).to_string(),
        ));
    }
    if path == "/api/workflows/legacy" {
        return Some(("200 OK", json!({
            "namespace":NAMESPACE, "status":"Completed", "input":[4], "output":"preview",
            "input_envelope":encode_avro_value(&AvroValue::Array(vec![AvroValue::Long(4)])).unwrap(),
            "output_envelope":encode_avro_value(&AvroValue::Long(i64::MIN)).unwrap(),
        }).to_string()));
    }
    if path.contains("/updates/legacy-update") {
        return Some(("200 OK", json!({
            "namespace":NAMESPACE, "update_status":"completed", "update_id":"legacy-update", "result":"preview",
            "result_envelope":encode_avro_value(&AvroValue::Long(i64::MAX)).unwrap(),
        }).to_string()));
    }
    if path.contains("/updates/suspicious-echo") {
        return Some(("200 OK", json!({
            "namespace":NAMESPACE, "update_status":"completed", "update_id":"suspicious-echo", "result":"preview",
            "result_envelope":protected(&AvroValue::Long(i64::MAX), Boundary::UpdateResult),
        }).to_string()));
    }
    None
}

#[tokio::test]
async fn migration_readers_use_authoritative_plain_envelopes_and_reject_encrypted_echoes() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        response_override: Some(migration_response),
        ..Default::default()
    });
    let strict = client(&server, NAMESPACE, false);
    assert!(matches!(
        strict.describe_workflow("legacy").await,
        Err(Error::PayloadProtection(
            ProtectionError::ProtectionRequired
        ))
    ));
    let migration = Arc::new(
        PayloadProtection::new([("fixture".into(), [17; 32])], None)
            .unwrap()
            .allow_plaintext_reads(),
    );
    let reader = Client::builder(server.base_url())
        .namespace(NAMESPACE)
        .payload_protection(migration)
        .build()
        .unwrap();
    assert_eq!(
        reader
            .describe_workflow("legacy")
            .await
            .unwrap()
            .output_avro_value,
        Some(AvroValue::Long(i64::MIN))
    );
    assert_eq!(
        reader
            .update_outcome_avro_value("legacy", "legacy-update", None)
            .await
            .unwrap(),
        AvroValue::Long(i64::MAX)
    );
    assert!(matches!(
        reader
            .update_outcome_avro_value("legacy", "suspicious-echo", None)
            .await,
        Err(Error::PayloadProtection(
            ProtectionError::ProtectionRequired
        ))
    ));
}

const WORKFLOW_COMPLETE: &str = "/api/worker/workflow-tasks/protected-replay/complete";
const ACTIVITY_COMPLETE: &str = "/api/worker/activity-tasks/protected-activity/complete";

fn drop_first_completion(path: &str, number: usize) -> bool {
    matches!(path, WORKFLOW_COMPLETE | ACTIVITY_COMPLETE) && number == 1
}

fn completion_response(path: &str) -> Option<(&'static str, String)> {
    matches!(path, WORKFLOW_COMPLETE | ACTIVITY_COMPLETE).then(|| {
        (
            "200 OK",
            json!({"protocol_version":WORKER_PROTOCOL_VERSION,"outcome":"completed"}).to_string(),
        )
    })
}

#[tokio::test]
async fn protected_replay_reuses_the_committed_side_effect_and_seals_new_commands_once() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        response_override: Some(completion_response),
        drop_request: Some(drop_first_completion),
        ..Default::default()
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let mut worker = Worker::new(client(&server, NAMESPACE, true), "queue");
    worker.register_workflow_avro_value("closed", {
        let calls = Arc::clone(&calls);
        move |ctx, input| {
            let calls = Arc::clone(&calls);
            async move {
                let side = ctx.side_effect_avro_value(|| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    AvroValue::Null
                })?;
                Ok(AvroValue::Array(vec![input, side]))
            }
        }
    });
    let input = AvroValue::Array(vec![AvroValue::Long(i64::MAX), AvroValue::Null]);
    let side = AvroValue::String("private side effect λ".into());
    let task: WorkflowTask = serde_json::from_value(json!({
        "task_id":"protected-replay",
        "workflow_id":"wf",
        "run_id":"run",
        "workflow_type":"closed",
        "payload_codec":"avro",
        "arguments":protected(&input, Boundary::WorkflowInput),
        "history_events":[{"event_type":"SideEffectRecorded", "payload":{
            "sequence":1,
            "result":protected(&side, Boundary::SideEffectResult)["blob"]
        }}]
    }))
    .unwrap();
    let original_blob = task.history_events[0].payload["result"].clone();
    for _ in 0..2 {
        let commands = worker.execute_workflow_task(task.clone()).unwrap();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0]["type"], "complete_workflow");
        assert_eq!(
            decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC).unwrap(),
            AvroValue::Array(vec![input.clone(), side.clone()]),
        );
        assert_eq!(task.history_events[0].payload["result"], original_blob);
    }
    let commands = worker.execute_workflow_task(task).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    worker = worker.with_storage_admission(Arc::default());
    worker
        .client
        .complete_workflow_task("protected-replay", "worker", 1, commands)
        .await
        .unwrap();
    let submitted = server.request_bodies(WORKFLOW_COMPLETE);
    assert_eq!(submitted.len(), 2);
    assert_eq!(submitted[0], submitted[1]);
    assert_eq!(
        open(
            &submitted[0]["commands"][0]["result"],
            Boundary::WorkflowResult
        ),
        AvroValue::Array(vec![input, side]),
    );
    assert!(!submitted[0].to_string().contains("private side effect"));
}

#[tokio::test]
async fn protected_activity_reuses_result_frame_after_an_uncertain_completion() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        response_override: Some(completion_response),
        drop_request: Some(drop_first_completion),
        ..Default::default()
    });
    let worker = Worker::new(client(&server, NAMESPACE, true), "queue");
    let value = AvroValue::Array(vec![
        AvroValue::String("private activity".into()),
        AvroValue::Null,
    ]);
    let result = worker
        .settle_activity_completion(
            "protected-activity",
            "original-attempt",
            "worker",
            Some(tokio::time::Instant::now() + Duration::from_secs(10)),
            &value,
            DEFAULT_CODEC,
        )
        .await
        .unwrap();
    assert!(matches!(result, (ActivitySettlement::Recorded, false)));
    let submitted = server.request_bodies(ACTIVITY_COMPLETE);
    assert_eq!(submitted.len(), 2);
    assert_eq!(submitted[0], submitted[1]);
    assert_eq!(submitted[0]["activity_attempt_id"], "original-attempt");
    assert_eq!(
        open(&submitted[0]["result"], Boundary::ActivityResult),
        value
    );
    assert!(!submitted[0].to_string().contains("private activity"));
}

#[tokio::test]
async fn protected_update_validation_requires_the_original_offer_and_matches_its_argument_contract()
{
    let server = MockWorkerServer::start();
    let mut worker = Worker::new(client(&server, NAMESPACE, true), "queue").worker_id("validator");
    worker.register_workflow_avro_value("protected", |_ctx, args| async move { Ok(args) });
    let ran = Arc::new(AtomicUsize::new(0));
    worker.register_update_avro_value("protected", "approve", {
        let ran = Arc::clone(&ran);
        move |_, args| {
            let ran = Arc::clone(&ran);
            async move {
                ran.fetch_add(1, Ordering::SeqCst);
                Ok(args)
            }
        }
    });
    let args = protected(
        &AvroValue::Array(vec![AvroValue::Long(i64::MAX)]),
        Boundary::UpdateInput,
    );
    let valid = json!({
        "namespace":NAMESPACE, "lease_owner":"validator",
        "update_validation_task_id":"token", "update_validation_attempt":1,
        "workflow_id":"wf", "run_id":"run", "workflow_type":"protected", "update_name":"approve",
        "payload_codec":"avro",
        "workflow_arguments":protected(&AvroValue::Array(vec![]), Boundary::WorkflowInput),
        "update_arguments":args,
        "protected_update":{"require_validator":false,"contract":argument_vector_contracts(&["approve".into()])[0]},
    });
    assert!(worker.decide_update_validation(valid.clone()).await.is_ok());
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    for field in ["contract", "require_validator"] {
        let mut altered = valid.clone();
        altered["protected_update"][field] = json!(true);
        assert_eq!(
            worker
                .decide_update_validation(altered)
                .await
                .unwrap_err()
                .0,
            "invalid_update_arguments"
        );
    }
    let mut stale = valid;
    stale["lease_owner"] = json!("previous-worker");
    assert_eq!(
        worker.decide_update_validation(stale).await.unwrap_err().0,
        "invalid_update_arguments"
    );
    assert_eq!(ran.load(Ordering::SeqCst), 0);
}

#[test]
fn protected_worker_refuses_scalar_and_cross_boundary_start_arguments() {
    let server = MockWorkerServer::start();
    let mut worker = Worker::new(client(&server, NAMESPACE, true), "queue");
    let calls = Arc::new(AtomicUsize::new(0));
    worker.register_workflow_avro_value("entry", {
        let calls = Arc::clone(&calls);
        move |_, args| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(args) }
        }
    });
    let frame = json!({
        "task_id":"protected-entry",
        "workflow_id":"wf",
        "run_id":"run",
        "workflow_type":"entry",
        "payload_codec":"avro"
    });
    let args = AvroValue::Long(i64::MAX);
    for (frame_value, context) in [
        (args.clone(), Boundary::WorkflowInput),
        (AvroValue::Array(vec![args]), Boundary::ActivityInput),
    ] {
        let mut invalid = frame.clone();
        invalid["arguments"] = protected(&frame_value, context);
        let task = serde_json::from_value(invalid).unwrap();
        assert!(worker.execute_workflow_task(task).is_err());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn typed_protected_signal_binding_reports_a_fixed_fenced_fault() {
    const WORKFLOW: &str = "typed-protected-signal";
    let server = MockWorkerServer::start();
    let signal = protected(
        &AvroValue::Array(vec![AvroValue::String("private fixture".into())]),
        Boundary::SignalInput,
    );
    let mut received = history_event(
        "SignalReceived",
        json!({"signal_id":"receipt", "signal_name":"adjust", "arguments":signal}),
    );
    received.raw.insert("sequence".into(), json!(4));
    let mut task = workflow_task(WORKFLOW, vec![received], DEFAULT_CODEC);
    task.arguments = Some(protected(
        &AvroValue::Array(vec![]),
        Boundary::WorkflowInput,
    ));
    let mut incompatible = Worker::new(client(&server, NAMESPACE, true), "queue");
    incompatible.register_workflow(WORKFLOW, |context, _| async move {
        context.signals_as::<(i64,)>("adjust")?;
        Ok(json!("unreachable"))
    });
    let Err(Error::SignalReplayFault {
        sequence: Some(4), ..
    }) = incompatible.execute_workflow_task(task.clone())
    else {
        panic!("expected the recorded protected signal's binding fault");
    };
    assert_eq!(
        signal_replay_task_failure(Some(4)),
        json!({
            "type":"RustWorkflowPayloadTypeMismatch",
            "reason":"payload_type_mismatch",
            "message":"The worker could not decode the recorded signal payload.",
            "sequence":4,
        })
    );

    let mut compatible = Worker::new(client(&server, NAMESPACE, true), "queue");
    compatible.register_workflow(WORKFLOW, |context, _| async move {
        assert_eq!(context.signals_as::<(String,)>("adjust")?.len(), 1);
        Ok(json!("read"))
    });
    let commands = compatible.execute_workflow_task(task).unwrap();
    assert_eq!(commands[0]["type"], "complete_workflow");
}

#[test]
fn protected_signal_replay_checks_the_recorded_event_before_the_claim_projection() {
    const WORKFLOW: &str = "protected-condition-signal";
    let server = MockWorkerServer::start();
    let make_worker = |protection| {
        let client = Client::builder(server.base_url())
            .namespace(NAMESPACE)
            .payload_protection(protection)
            .build()
            .unwrap();
        let mut worker = Worker::new(client, "queue");
        worker.register_workflow(WORKFLOW, |context, _| async move {
            let satisfied = crate::wait_condition!(context, "test-ready", {
                let reads = context.clone();
                move || Ok(!reads.signals_avro_value("adjust")?.is_empty())
            })
            .await?;
            Ok(json!(satisfied))
        });
        worker
    };
    let rotated = Arc::new(
        PayloadProtection::new(
            [
                ("fixture".into(), [17; 32]),
                ("signal-key".into(), [19; 32]),
            ],
            Some("signal-key".into()),
        )
        .unwrap(),
    );
    let protected_signal = serde_json::to_value(
        rotated
            .protect(
                &AvroValue::Array(vec![AvroValue::String("private signal fixture".into())]),
                ProtectionContext::new(NAMESPACE, Boundary::SignalInput).unwrap(),
            )
            .unwrap(),
    )
    .unwrap();
    let mut received = history_event(
        "SignalReceived",
        json!({
            "signal_id":"adjustment", "signal_name":"adjust", "workflow_sequence":1,
            "arguments":protected_signal,
        }),
    );
    received.raw.insert("sequence".into(), json!(5));
    let mut task = workflow_task(WORKFLOW, vec![received], DEFAULT_CODEC);
    task.arguments = Some(protected(
        &AvroValue::Array(vec![]),
        Boundary::WorkflowInput,
    ));
    task.signal_arguments = Some(protected_signal);

    let incompatible = make_worker(protection(true));
    let Err(Error::SignalReplayFault { sequence, .. }) =
        incompatible.execute_workflow_task(task.clone())
    else {
        panic!("the incompatible worker must fault the recorded signal event");
    };
    assert_eq!(sequence, Some(5));
    let fault = signal_replay_task_failure(sequence);
    assert_eq!(fault["reason"], "payload_type_mismatch");
    assert!(!fault.to_string().contains("signal-key"));
    assert!(!fault.to_string().contains("private signal fixture"));

    let compatible = make_worker(rotated);
    let commands = compatible.execute_workflow_task(task).unwrap();
    assert_eq!(commands[0]["type"], "complete_workflow");
}

#[test]
fn protected_update_decode_errors_follow_the_claimed_and_committed_boundaries() {
    const WORKFLOW: &str = "protected-update-replay";
    const UPDATE_ID: &str = "update";
    let server = MockWorkerServer::start();
    let mut worker = Worker::new(client(&server, NAMESPACE, true), "queue");
    worker.register_workflow(WORKFLOW, |context, _| async move {
        Ok(json!(context.updates_avro_value("approve")?.len()))
    });
    worker.register_update_avro_value(WORKFLOW, "approve", |_, _| async { Ok(AvroValue::Null) });

    let arguments = AvroValue::Array(vec![AvroValue::String("private fixture".into())]);
    let other_writer =
        PayloadProtection::new([("other-key".into(), [25; 32])], Some("other-key".into())).unwrap();
    let unknown_key = |value, boundary| {
        serde_json::to_value(
            other_writer
                .protect(value, ProtectionContext::new(NAMESPACE, boundary).unwrap())
                .unwrap(),
        )
        .unwrap()
    };
    let accepted = |arguments| {
        let mut event = history_event(
            "UpdateAccepted",
            json!({"update_id":UPDATE_ID, "update_name":"approve", "arguments":arguments}),
        );
        event.raw.insert("sequence".into(), json!(7));
        event
    };
    let completed = |result| {
        let mut event = history_event(
            "UpdateCompleted",
            json!({"update_id":UPDATE_ID, "update_name":"approve", "result":result}),
        );
        event.raw.insert("sequence".into(), json!(8));
        event
    };
    let make_task = |events| {
        let mut task = workflow_task(WORKFLOW, events, DEFAULT_CODEC);
        task.arguments = Some(protected(
            &AvroValue::Array(vec![]),
            Boundary::WorkflowInput,
        ));
        task
    };

    let bad_input = unknown_key(&arguments, Boundary::UpdateInput);
    let mut claimed = make_task(vec![accepted(bad_input.clone())]);
    claimed.workflow_update_id = Some(UPDATE_ID.into());
    let mut commands = worker.execute_workflow_task(claimed).unwrap();
    assert_eq!(
        commands,
        [update_replay::argument_decode_failure(UPDATE_ID)]
    );
    worker.client.seal_workflow_commands(&mut commands).unwrap();
    assert_eq!(commands[0]["message"], "Protected update failed.");
    assert_eq!(
        commands[0]["exception_type"],
        "update_argument_decode_failed"
    );

    let good_input = protected(&arguments, Boundary::UpdateInput);
    let good_result = protected(&AvroValue::Null, Boundary::UpdateResult);
    assert_eq!(
        worker
            .execute_workflow_task(make_task(vec![
                accepted(good_input.clone()),
                completed(good_result.clone()),
            ]))
            .unwrap()[0]["type"],
        "complete_workflow"
    );

    let terminal_protected_failure = || {
        history_event(
            "UpdateCompleted",
            json!({
                "update_id":UPDATE_ID, "update_name":"approve", "failure_id":"failure",
                "exception_type":null, "exception_class":"ProtectedUpdateFailed",
            }),
        )
    };
    for (inputs, expected) in [(good_input.clone(), 1), (bad_input.clone(), 0)] {
        let commands = worker
            .execute_workflow_task(make_task(vec![
                accepted(inputs),
                terminal_protected_failure(),
            ]))
            .unwrap();
        assert_eq!(
            decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC).unwrap(),
            AvroValue::Long(expected)
        );
    }

    for (events, expected_sequence) in [
        (vec![accepted(bad_input), completed(good_result)], 7),
        (
            vec![
                accepted(good_input),
                completed(unknown_key(&AvroValue::Null, Boundary::UpdateResult)),
            ],
            8,
        ),
    ] {
        let Err(Error::UpdateReplayFault { sequence, .. }) =
            worker.execute_workflow_task(make_task(events))
        else {
            panic!("expected an unreadable protected update to fault the recorded event");
        };
        assert_eq!(sequence, Some(expected_sequence));
        let failure = update_replay::task_failure(sequence);
        assert_eq!(failure["reason"], PAYLOAD_TYPE_MISMATCH);
        let reported = failure.to_string();
        assert!(!reported.contains("private fixture"));
        assert!(!reported.contains("other-key"));
    }
}

#[tokio::test]
async fn protected_signal_validation_authenticates_its_offer_without_entering_the_workflow() {
    struct UpdateOnly;

    impl WorkerInterceptor for UpdateOnly {
        fn execute_update_validation_task<'a>(
            &'a self,
            _context: &'a crate::interceptors::UpdateValidationInterceptorContext,
            _next: crate::interceptors::UpdateValidationNext<'a>,
        ) -> crate::interceptors::InterceptorFuture<'a, Result<UpdateValidationOutcome>> {
            panic!("signal argument validation must not enter the update interceptor")
        }
    }

    let approve_path = "/api/worker/update-validation-tasks/claim/approve";
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, _, _| {
            (path == "/api/worker/update-validation-tasks/claim/approve")
                .then(|| ("200 OK", json!({"outcome":"approved"}).to_string()))
        }),
        ..Default::default()
    });
    let mut worker = Worker::new(client(&server, NAMESPACE, true), "queue")
        .worker_id("validator")
        .interceptor(UpdateOnly);
    worker.register_workflow_avro_value("protected", |_, _| async move {
        panic!("validation must not enter the workflow")
    });
    worker
        .declare_workflow_signals("protected", &["wake"])
        .unwrap();
    let valid = json!({
        "namespace":NAMESPACE,"lease_owner":"validator","workflow_type":"protected",
        "update_validation_task_id":"claim","update_validation_attempt":2,
        "signal_name":"wake","payload_codec":DEFAULT_CODEC,
        "signal_arguments":protected(&AvroValue::Array(vec![AvroValue::Long(i64::MAX)]), Boundary::SignalInput),
        "protected_signal":{"contract":argument_vector_contracts(&["wake".into()])[0]},
    });
    assert!(worker.decide_update_validation(valid.clone()).await.is_ok());
    worker.execute_update_validation_task(valid.clone()).await;
    assert_eq!(
        server.request_body(approve_path),
        json!({"lease_owner":"validator","update_validation_attempt":2})
    );
    let private = AvroValue::String("private scalar signal".into());
    let mut scalar = valid.clone();
    scalar["signal_arguments"] = protected(&private, Boundary::SignalInput);
    let (reason, rejection) = worker.decide_update_validation(scalar).await.unwrap_err();
    assert_eq!(reason, "invalid_signal_arguments");
    assert!(!rejection.to_string().contains("private scalar signal"));
    for (field, changed) in [
        ("namespace", json!("other")),
        ("lease_owner", json!("other")),
        ("signal_name", json!("undeclared")),
        ("protected_signal", json!({"contract":null})),
        (
            "signal_arguments",
            protected(&AvroValue::Array(vec![]), Boundary::UpdateInput),
        ),
    ] {
        let mut invalid = valid.clone();
        invalid[field] = changed;
        assert_eq!(
            worker
                .decide_update_validation(invalid)
                .await
                .unwrap_err()
                .0,
            "protected_signal_validation_failed"
        );
    }
}

#[tokio::test]
async fn protected_signal_registration_requires_the_multiplexed_validation_capability() {
    fn discovery(path: &str, _: &str, _: usize) -> Option<(&'static str, String)> {
        if path != "/api/cluster/info" {
            return None;
        }
        let mut info = super::update_validation::capable_info();
        info["worker_protocol"]["server_capabilities"]["protected_signal_validation_v1"] =
            json!(true);
        Some(("200 OK", info.to_string()))
    }

    for supported in [false, true] {
        let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
            request_override: supported.then_some(discovery),
            ..Default::default()
        });
        let mut worker =
            Worker::new(client(&server, NAMESPACE, true), "queue").worker_id("validator");
        worker.register_workflow_avro_value("protected", |_, args| async move { Ok(args) });
        worker
            .declare_workflow_signals("protected", &["wake"])
            .unwrap();
        let registered = worker.register().await;
        if supported {
            assert!(registered.unwrap().registered);
            assert!(worker.update_validation_poll_slot().unwrap().is_some());
            let body = server.request_body("/api/worker/register");
            assert_eq!(
                body["workflow_command_contracts"]["protected"]["signal_contracts"],
                json!(argument_vector_contracts(&["wake".into()]))
            );
            let capabilities = body["capabilities"].as_array().unwrap();
            assert!(capabilities.contains(&json!("protected_signal_validation_v1")));
            assert!(capabilities.contains(&json!(UPDATE_VALIDATION_TASKS_CAPABILITY)));
        } else {
            assert!(
                matches!(registered, Err(Error::UpdateValidationUnavailable(message)) if message.contains("protected pre-accept signal validation"))
            );
            assert!(server.request_bodies("/api/worker/register").is_empty());
        }
    }
    assert!(
        crate::worker_session::validate_resource_capability("protected_signal_validation_v1")
            .is_err()
    );
}
