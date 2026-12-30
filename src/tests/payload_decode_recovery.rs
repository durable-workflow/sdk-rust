//! Offline Rust adapter for the shared payload-decode fixture.
use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const CORPUS: &str = include_str!("../../tests/fixtures/payload-decode-recovery-v1.json");
// durable-workflow/.github at 55eddb71adb9b493b1b622865b95315f3234ad61.
const CORPUS_SHA256: &str = "14870e1ce672fe54ff26c3bb57ec6401152bdb019c1385ebc07350cc5d451852";
const WORKFLOW: &str = "decode-recovery";
const ACTIVITY: &str = "decode-recovery.map";
const SIGNAL: &str = "decode-recovery.signal";
const UPDATE: &str = "decode-recovery.update";
const CHILD: &str = "decode-recovery.child";

fn case(id: &str) -> Value {
    assert_eq!(format!("{:x}", Sha256::digest(CORPUS)), CORPUS_SHA256);
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    assert_eq!(
        corpus["fixture_schema"],
        "durable-workflow.payload-decode-recovery/v1"
    );
    corpus["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["id"] == id)
        .unwrap()
        .clone()
}

/// Where a workflow first sees the message: the Server applies it before it
/// hands out the task, and the update arrived while the timer ran.
const SIGNAL_APPLIED: u64 = 6;
const TIMER_FIRED: u64 = 11;

fn frame(payload: &Value) -> Value {
    json!({"codec": payload["codec"], "blob": payload["blob"]})
}

fn task(case: &Value, checkpoint: u64) -> WorkflowTask {
    let history = case["history"].as_array().unwrap();
    let update = history
        .iter()
        .find(|event| event["type"] == "UpdateAccepted" && !event["payload"].is_null())
        .map(|event| {
            assert_eq!(event["payload"]["value_pointer"], "/arguments/0/Value");
            let result = frame(&event["payload"]);
            let value = decode_wire_avro_value(&result, DEFAULT_CODEC).unwrap();
            let record = AvroValue::Map(BTreeMap::from([("Value".to_owned(), value)]));
            let arguments =
                encode_typed_envelope(&AvroValue::Array(vec![record]), DEFAULT_CODEC).unwrap();
            (event["sequence"].as_u64().unwrap(), arguments, result)
        });
    let signal_arguments = history
        .iter()
        .find(|event| event["type"] == "SignalReceived")
        .map(|event| {
            assert_eq!(event["payload"]["value_pointer"], "/arguments/0");
            let value = decode_wire_avro_value(&frame(&event["payload"]), DEFAULT_CODEC).unwrap();
            encode_typed_envelope(&AvroValue::Array(vec![value]), DEFAULT_CODEC).unwrap()
        });
    let history = history
        .iter()
        .take_while(|event| event["sequence"].as_u64().unwrap() <= checkpoint)
        .map(|event| {
            let kind = event["type"].as_str().unwrap();
            let payload = match kind {
                "StartAccepted" | "WorkflowStarted" | "MessageCursorAdvanced" => json!({}),
                "ActivityScheduled" | "ActivityStarted" => {
                    json!({"sequence": 1, "activity_type": ACTIVITY})
                }
                "ActivityCompleted" => json!({
                    "sequence": 1, "activity_type": ACTIVITY, "result": frame(&event["payload"]),
                }),
                "SignalWaitOpened" => json!({"sequence": 1, "signal_name": SIGNAL}),
                "SignalReceived" => json!({
                    "signal_id": "recorded", "signal_name": SIGNAL, "arguments": signal_arguments,
                }),
                "SignalApplied" => json!({
                    "sequence": 1, "signal_id": "recorded", "signal_name": SIGNAL,
                }),
                "UpdateAccepted" | "UpdateApplied" | "UpdateCompleted" => {
                    let (sequence, arguments, result) = update.as_ref().unwrap();
                    let is_selected = event["sequence"].as_u64().unwrap() >= *sequence;
                    let (id, name) = if is_selected {
                        ("recorded", UPDATE)
                    } else {
                        ("earlier", "decode-recovery.earlier-update")
                    };
                    if kind == "UpdateCompleted" {
                        json!({"update_id": id, "update_name": name, "result": result})
                    } else {
                        json!({"update_id": id, "update_name": name, "arguments": arguments})
                    }
                }
                "ChildWorkflowScheduled" | "ChildRunStarted" | "ChildRunCompleted" => {
                    let mut child = json!({
                        "sequence": 1, "child_call_id": "recorded-child",
                        "child_workflow_instance_id": "child-id",
                        "child_workflow_run_id": "child-run",
                        "child_workflow_type": CHILD,
                    });
                    if kind == "ChildRunCompleted" {
                        child["result"] = frame(&event["payload"]);
                    }
                    child
                }
                "TimerScheduled" | "TimerFired" => {
                    let command = if update.is_some() { 1 } else { 2 };
                    json!({"sequence": command, "timer_id": "fixture-timer", "delay_seconds": 1})
                }
                _ => panic!("fixture event has no Rust adapter: {kind}"),
            };
            let mut adapted = history_event(kind, payload);
            adapted
                .raw
                .insert("sequence".into(), event["sequence"].clone());
            adapted
        })
        .collect();
    workflow_task(WORKFLOW, history, DEFAULT_CODEC)
}

fn worker() -> Worker {
    Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "fixture")
}

fn assert_fault(result: Result<Vec<Value>>, case: &Value) {
    let result = result.expect_err("the recorded binding must fault despite the fallback");
    match &result {
        Error::PayloadTypeMismatch(mismatch) => {
            assert_eq!(mismatch.event, case["expected_fault"]["event_type"]);
        }
        Error::SignalReplayFault { .. } => {
            assert_eq!(case["expected_fault"]["event_type"], "SignalReceived");
        }
        Error::UpdateReplayFault { .. } => {
            assert_eq!(case["expected_fault"]["event_type"], "UpdateAccepted");
        }
        Error::ChildResultReplayFault { .. } => {
            assert_eq!(case["expected_fault"]["event_type"], "ChildRunCompleted");
        }
        other => panic!("expected a recorded payload binding fault, got {other}"),
    }
    let failure = payload_replay_task_failure(&result, false).unwrap();
    assert_eq!(
        json!({
            "reason": failure["reason"], "sequence": failure["sequence"],
            "codec_error": failure["codec_error"],
        }),
        case["expected_fault"]["failure"]
    );
}

fn assert_repaired(compatible: &Worker, case: &Value, original_task: &WorkflowTask) {
    let completion = case["history"].as_array().unwrap().last().unwrap();
    assert_eq!(completion["type"], "WorkflowCompleted");
    let resumed_task = task(case, completion["sequence"].as_u64().unwrap() - 1);
    assert_eq!(resumed_task.run_id, original_task.run_id);
    let retained = &resumed_task.history_events[..original_task.history_events.len()];
    assert_eq!(json!(retained), json!(original_task.history_events));
    let commands = compatible.execute_workflow_task(resumed_task).unwrap();
    assert_eq!(commands.len(), 1, "replay must not author another command");
    assert_eq!(commands[0]["type"], "complete_workflow");
    assert_eq!(
        commands[0]["result"],
        frame(&case["repair"]["recovered_payload"])
    );
}

#[test]
fn shared_activity_result_fault_and_compatible_replay() {
    let case = case("activity_result");
    let original = task(&case, case["fault_checkpoint_sequence"].as_u64().unwrap());
    let mut incompatible = worker();
    incompatible.register_workflow(WORKFLOW, |context, _| async move {
        let value = context.activity_typed::<_, i64>(ACTIVITY, ()).await;
        assert!(matches!(value, Err(Error::ResultDecoding { .. })));
        Ok(json!("caught"))
    });
    assert_fault(incompatible.execute_workflow_task(original.clone()), &case);

    let mut compatible = worker();
    compatible.register_workflow(WORKFLOW, |context, _| async move {
        let value = context
            .activity_typed::<_, BTreeMap<String, String>>(ACTIVITY, ())
            .await?;
        context.sleep(Duration::from_secs(1)).await?;
        Ok(json!(value))
    });
    assert_repaired(&compatible, &case, &original);
}

#[test]
fn shared_signal_input_fault_and_compatible_replay() {
    let case = case("signal_input");
    let original = task(&case, SIGNAL_APPLIED);
    let mut incompatible = worker();
    incompatible.register_workflow(WORKFLOW, |context, _| async move {
        // The first typed read fits, so the signal stays.
        context
            .wait_signal_as::<(BTreeMap<String, String>,)>(SIGNAL)
            .await?;
        let value = context.signals_as::<(i64,)>(SIGNAL);
        assert!(matches!(value, Err(Error::SignalReplayFault { .. })));
        Ok(json!("caught"))
    });
    assert_fault(incompatible.execute_workflow_task(original.clone()), &case);

    let mut compatible = worker();
    compatible.register_workflow(WORKFLOW, |context, _| async move {
        let (value,) = context
            .wait_signal_as::<(BTreeMap<String, String>,)>(SIGNAL)
            .await?;
        context.sleep(Duration::from_secs(1)).await?;
        Ok(json!(value))
    });
    assert_repaired(&compatible, &case, &original);
}

#[test]
fn codec_corpus_distinguishes_binding_refusal_from_a_truncated_frame() {
    let codec_fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/codec-regressions/recorded-payload-binding-classification.json"
    ))
    .unwrap();
    let evidence = &codec_fixture["recorded_binding"];
    assert_eq!(evidence["declared_kind"], "map");
    let wire = json!({"codec": DEFAULT_CODEC, "blob": codec_fixture["framing"]["wire_base64"]});
    let decoded = decode_wire_avro_value(&wire, DEFAULT_CODEC).unwrap();
    let arguments = encode_typed_envelope(&AvroValue::Array(vec![decoded]), DEFAULT_CODEC).unwrap();
    let truncated = json!({"codec": DEFAULT_CODEC, "blob": evidence["truncated_frame_base64"]});
    let template = case("signal_input");
    let original = task(&template, SIGNAL_APPLIED);
    let mut worker = worker();
    worker.register_workflow(WORKFLOW, |context, _| async move {
        context
            .wait_signal_as::<(BTreeMap<String, i64>,)>(SIGNAL)
            .await?;
        Ok(json!(null))
    });

    for (envelope, expected) in [
        (arguments, &evidence["decoded_value_codec_error"]),
        (truncated, &evidence["truncated_frame_codec_error"]),
    ] {
        let mut delivery = original.clone();
        delivery
            .history_events
            .iter_mut()
            .find(|event| event.event_type == "SignalReceived")
            .unwrap()
            .payload["arguments"] = envelope;
        // A recorded step follows the signal, so it stays.
        delivery.history_events.push(history_event(
            "TimerScheduled",
            json!({"sequence": 2, "timer_id": "timer-2", "delay_seconds": 1}),
        ));
        let error = worker.execute_workflow_task(delivery).unwrap_err();
        let failure = payload_replay_task_failure(&error, false);
        let failure = failure.unwrap_or_else(|| panic!("{error}"));
        assert_eq!(failure["reason"], "payload_type_mismatch");
        assert_eq!(failure["sequence"], evidence["sequence"]);
        assert_eq!(&failure["codec_error"], expected);
    }
}

#[test]
fn serde_range_and_length_errors_are_not_kind_mismatches() {
    let range = AvroValue::Long(300)
        .deserialize_binding::<i8>()
        .unwrap_err();
    let length = AvroValue::Array(vec![AvroValue::Long(1)])
        .deserialize_binding::<[i64; 2]>()
        .unwrap_err();
    assert!(!is_avro_kind_mismatch(&range));
    assert!(!is_avro_kind_mismatch(&length));
}

#[test]
fn shared_committed_update_input_fault_and_compatible_replay() {
    let case = case("update_input");
    let original = task(&case, TIMER_FIRED);
    let mut incompatible = worker();
    incompatible.register_workflow(WORKFLOW, |context, _| async move {
        context.sleep(Duration::from_secs(1)).await?;
        let value = context.updates_as::<(BTreeMap<String, BTreeMap<String, i64>>,)>(UPDATE);
        assert!(matches!(value, Err(Error::UpdateReplayFault { .. })));
        Ok(json!("caught"))
    });
    assert_fault(incompatible.execute_workflow_task(original.clone()), &case);

    let mut compatible = worker();
    compatible.register_workflow(WORKFLOW, |context, _| async move {
        context.sleep(Duration::from_secs(1)).await?;
        let updates = context.updates_as::<(BTreeMap<String, i64>,)>(UPDATE)?;
        assert_eq!(updates.len(), 1, "the committed update is read once");
        Ok(json!(updates[0].0["Value"]))
    });
    assert_repaired(&compatible, &case, &original);
}

#[test]
fn shared_child_result_fault_and_compatible_replay() {
    let case = case("child_result");
    let original = task(&case, case["fault_checkpoint_sequence"].as_u64().unwrap());
    let mut incompatible = worker();
    incompatible.register_workflow(WORKFLOW, |context, _| async move {
        let value = context
            .start_child_workflow_typed::<_, i64>(CHILD, ChildWorkflowOptions::new("fixture"), ())
            .await;
        assert!(matches!(value, Err(Error::ChildResultReplayFault { .. })));
        Ok(json!("caught"))
    });
    assert_fault(incompatible.execute_workflow_task(original.clone()), &case);

    let mut compatible = worker();
    compatible.register_workflow(WORKFLOW, |context, _| async move {
        let value = context
            .start_child_workflow_typed::<_, BTreeMap<String, String>>(
                CHILD,
                ChildWorkflowOptions::new("fixture"),
                (),
            )
            .await?;
        context.sleep(Duration::from_secs(1)).await?;
        Ok(json!(value))
    });
    assert_repaired(&compatible, &case, &original);
}

const CLAIM: &str = "/api/worker/workflow-tasks/fixture-external";
const EXTERNAL_PAYLOAD: &str = "/api/external-payloads/v1/ep_00000000000000000000000000";

fn external_reply(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let fixture = case("external_payload");
    let sequence = fixture["fault_checkpoint_sequence"].as_u64().unwrap();
    let expected = &fixture["history"][sequence as usize - 1]["payload"]["external_storage"];
    match path {
        "/api/worker/workflow-tasks/poll" => {
            let mut modeled = fixture.clone();
            modeled["history"][sequence as usize - 1]["payload"] =
                fixture["repair"]["recovered_payload"].clone();
            let mut task = task(&modeled, sequence + 2);
            let result = &mut task.history_events[sequence as usize - 1].payload["result"];
            *result = json!({"codec":"avro","external_payload":{
                "schema": crate::runtime_payloads::SCHEMA, "codec":"avro",
                "reference_id": "ep_00000000000000000000000000",
                "size_bytes": expected["size_bytes"], "sha256": expected["sha256"],
            }});
            Some(("200 OK", json!({"task": {
                "task_id":"fixture-external", "workflow_task_attempt":number,
                "lease_owner":"fixture-worker", "workflow_id":"original-workflow","run_id":"original-run",
                "workflow_type":WORKFLOW, "payload_codec":"avro", "arguments":task.arguments,
                "history_events":task.history_events,
            }}).to_string()))
        }
        "/api/worker/workflow-tasks/fixture-external/heartbeat" => {
            let body: Value = serde_json::from_str(body).unwrap();
            Some(("200 OK", json!({
                "task_id":"fixture-external", "workflow_task_attempt":body["workflow_task_attempt"],
                "lease_owner":"fixture-worker", "renewed":true, "reason":null, "task_status":"leased",
                "run_status":"waiting","lease_expires_at":"2099-01-01T00:00:00Z","cancellation_request":null,
            }).to_string()))
        }
        EXTERNAL_PAYLOAD => {
            let phase = if number <= 2 {
                "before_repair"
            } else {
                "after_repair"
            };
            Some((
                "200 OK",
                fixture["external_object"][phase]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            ))
        }
        "/api/worker/workflow-tasks/fixture-external/fail"
        | "/api/worker/workflow-tasks/fixture-external/complete" => {
            let body: Value = serde_json::from_str(body).unwrap();
            Some(("200 OK", json!({
                "task_id":"fixture-external", "workflow_task_attempt":body["workflow_task_attempt"],
                "outcome":if path.ends_with("/fail") {"failed"} else {"completed"},
                "run_id":"original-run","recorded":true,
            }).to_string()))
        }
        _ => None,
    }
}

fn native_external_reply(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == EXTERNAL_PAYLOAD {
        return Some((
            "422 Unprocessable Entity",
            json!({
                "schema":"durable-workflow.v2.runtime-external-payload-error.v1",
                "reason":"external_payload_integrity_mismatch","status":422,"retryable":false,
            })
            .to_string(),
        ));
    }
    external_reply(path, body, number)
}

fn external_fixture_worker(server: &MockWorkerServer) -> Worker {
    let mut worker =
        Worker::new(Client::new(server.base_url()).unwrap(), "fixture").worker_id("fixture-worker");
    worker.register_workflow(WORKFLOW, |context, _| async move {
        let result = context
            .activity_typed::<_, BTreeMap<String, String>>(ACTIVITY, ())
            .await?;
        context.sleep(Duration::from_secs(1)).await?;
        Ok(json!(result))
    });
    worker
}

#[tokio::test]
async fn shared_external_digest_mismatch_settles_only_the_current_claim() {
    let fixture = case("external_payload");
    let content = &fixture["external_object"];
    let before = content["before_repair"].as_str().unwrap();
    let after = content["after_repair"].as_str().unwrap();
    let reference = &fixture["history"][4]["payload"]["external_storage"];
    assert_eq!(before.len(), after.len());
    assert_eq!(json!(after.len()), reference["size_bytes"]);
    assert_eq!(format!("{:x}", Sha256::digest(after)), reference["sha256"]);
    assert_ne!(format!("{:x}", Sha256::digest(before)), reference["sha256"]);
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(external_reply),
        ..Default::default()
    });
    let running = external_fixture_worker(&server);
    let fail = format!("{CLAIM}/fail");
    let complete = format!("{CLAIM}/complete");
    for attempt in 1..=2 {
        let claimed = running
            .run_once()
            .await
            .unwrap_or_else(|error| panic!("{error}; requests: {:?}", server.captured_paths()));
        assert_eq!(claimed, 1);
        assert_eq!(server.request_count(&complete), 0);
        let reports = server.request_bodies(&fail);
        assert_eq!(reports.len(), attempt);
        let report = &reports[attempt - 1];
        assert_eq!(report["lease_owner"], "fixture-worker");
        assert_eq!(report["workflow_task_attempt"], attempt);
        assert_eq!(
            json!({
                "reason": report["failure"]["reason"], "sequence": report["failure"]["sequence"],
                "codec_error": report["failure"]["codec_error"],
            }),
            fixture["expected_fault"]["failure"]
        );
        assert!(report["failure"].get("source_codec_error").is_none());
        let encoded = report["failure"].to_string();
        assert!(!encoded.contains(before) && !encoded.contains(after));
        assert!(!encoded.contains("fixture://"));
    }
    assert_eq!(running.run_once().await.unwrap(), 1);
    let command = server.request_body(&complete)["commands"][0].clone();
    assert_eq!(server.request_count(&complete), 1);
    assert_eq!(command["type"], "complete_workflow");
    assert_eq!(
        command["result"],
        frame(&fixture["repair"]["recovered_payload"])
    );
    assert_eq!(server.request_count(&fail), 2);
}

#[tokio::test]
async fn native_integrity_refusal_keeps_its_source_code_without_qualifying_the_digest() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(native_external_reply),
        ..Default::default()
    });
    let running = external_fixture_worker(&server);
    assert_eq!(running.run_once().await.unwrap(), 1);
    let failure = server.request_body(&format!("{CLAIM}/fail"))["failure"].clone();
    assert_eq!(failure["reason"], "payload_type_mismatch");
    assert_eq!(failure["sequence"], 5);
    assert_eq!(
        failure["source_codec_error"],
        "external_payload_integrity_mismatch"
    );
    assert!(failure.get("codec_error").is_none());
    assert_eq!(server.request_count(&format!("{CLAIM}/complete")), 0);
}
