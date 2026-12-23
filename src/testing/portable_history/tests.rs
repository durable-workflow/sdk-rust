use super::{canonical_object, hmac, Sha256};
use crate::testing::{WorkflowEnvironment, WorkflowHistory};
use crate::{encode_typed_envelope, json, AvroValue, Error, Value, DEFAULT_CODEC};
use sha2::Digest;

const WORKFLOW_TYPE: &str = "portable-activity-causes";
const SIGNING_KEY: &str = "synthetic-fixture-key";

fn avro(value: Value) -> Value {
    encode_typed_envelope(&AvroValue::from_serialize(&value).unwrap(), DEFAULT_CODEC).unwrap()
}

fn envelope(tracked: bool) -> Value {
    // Shared fixture from durable-workflow/.github#595 at 3da54cf6.
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/activity-failure-causes-v1.json"
    ))
    .unwrap();
    let causes = fixture["causes"].clone();
    assert_eq!(
        serde_json::to_vec(&causes).unwrap().len() as u64,
        fixture["encoded_causes_bytes"].as_u64().unwrap()
    );
    let [retry, terminal] = fixture["attempts"].as_array().unwrap().as_slice() else {
        panic!("expected one retry and one terminal failure in the shared fixture");
    };
    let exception = json!({
        "type":"ledger.limit_exceeded",
        "message":"The ledger limit was exceeded",
        "causes":causes,
        "details":avro(json!(7)),
    });
    let mut body = json!({
        "history_complete":true,
        "workflow":{"workflow_type":WORKFLOW_TYPE,"instance_id":"invoice","run_id":"invoice-run",
            "last_history_sequence":5},
        "payloads":{"codec":DEFAULT_CODEC,"arguments":{"available":true,"data":avro(json!(["Ada"]))}},
        "history_events":[
            {"sequence":1,"type":"WorkflowStarted","payload":{"workflow_type":WORKFLOW_TYPE}},
            {"sequence":2,"type":"ActivityScheduled","payload":{"sequence":1,"activity_type":"settle"}},
            {"sequence":3,"type":retry["expected_event"],"payload":{"sequence":1,
                "activity_type":"settle","non_retryable":retry["report_non_retryable"],"exception":exception}},
            {"sequence":4,"type":terminal["expected_event"],"payload":{"sequence":1,
                "activity_type":"settle","non_retryable":terminal["report_non_retryable"],"exception":exception}},
            {"sequence":5,"type":"WorkflowCompleted","payload":{"output":avro(causes)}},
        ],
    });
    if tracked {
        body["workflow_task_turns"] = json!([
            {"turn_sequence":1,"history_start_sequence":1,"history_end_sequence":2},
            {"turn_sequence":2,"history_start_sequence":4,"history_end_sequence":5},
        ]);
        body["workflow_task_turn_inputs"] = json!([{"history_sequence":4,"turn_sequence":2}]);
    }
    json!({"schema":super::SCHEMA,"schema_version":1,"replay_body":body})
}

fn seal(mut export: Value, key: Option<&str>) -> Value {
    let mut canonical = String::new();
    canonical_object(&mut canonical, export.as_object().unwrap(), true).unwrap();
    let mut integrity = json!({
        "canonicalization":"json-recursive-ksort-v1",
        "checksum_algorithm":"sha256",
        "checksum":format!("{:x}", Sha256::digest(canonical.as_bytes())),
    });
    if let Some(key) = key {
        let key = hmac::Key::new(hmac::HMAC_SHA256, key.as_bytes());
        let signature = hmac::sign(&key, canonical.as_bytes());
        integrity["signature_algorithm"] = json!("hmac-sha256");
        integrity["signature"] = json!(signature
            .as_ref()
            .iter()
            .map(|octet| format!("{octet:02x}"))
            .collect::<String>());
    }
    export["integrity"] = integrity;
    export
}

#[test]
fn tracked_and_untracked_replay_preserve_ordered_causes_and_integrity() {
    let mut environment = WorkflowEnvironment::new().unwrap();
    environment.register_workflow(WORKFLOW_TYPE, |ctx, arguments| async move {
        assert_eq!(arguments, json!(["Ada"]));
        let Error::ActivityFailed(failure) =
            ctx.activity("settle", json!(["Ada"])).await.unwrap_err()
        else {
            panic!("expected the recorded remote activity failure");
        };
        assert!(failure.non_retryable);
        assert_eq!(
            failure.exception_type.as_deref(),
            Some("ledger.limit_exceeded")
        );
        assert_eq!(
            failure.exception.as_ref().unwrap()["details"],
            avro(json!(7))
        );
        Ok(json!(failure
            .causes()
            .iter()
            .map(|cause| json!({
                "type":cause.failure_type,"message":cause.message,
            }))
            .collect::<Vec<_>>()))
    });

    let untracked = seal(envelope(false), None);
    let tracked = seal(envelope(true), None);
    assert!(WorkflowHistory::from_export(tracked.clone()).is_err());
    assert!(WorkflowHistory::from_tracked_export(untracked.clone(), &[]).is_err());
    for (export, history) in [
        (
            &untracked,
            WorkflowHistory::from_export(untracked.clone()).unwrap(),
        ),
        (
            &tracked,
            WorkflowHistory::from_tracked_export(tracked.clone(), &[]).unwrap(),
        ),
    ] {
        assert!(environment.replay(&history).unwrap().completed);
        assert_eq!(history.export(), *export);
    }
}

#[test]
fn signed_envelope_checks_schema_body_and_key_before_replay() {
    let signed = seal(envelope(false), Some(SIGNING_KEY));
    assert!(WorkflowHistory::from_portable_export(signed.clone(), Some(SIGNING_KEY), None).is_ok());
    assert!(WorkflowHistory::from_export(signed.clone()).is_err());
    assert!(WorkflowHistory::from_portable_export(signed.clone(), Some("wrong"), None).is_err());
    for (path, value) in [
        ("/schema", json!("durable-workflow.v2.history-export")),
        ("/schema_version", json!(4)),
        (
            "/replay_body/history_events/3/payload/exception/causes/0/message",
            json!("different"),
        ),
    ] {
        let mut changed = signed.clone();
        *changed.pointer_mut(path).unwrap() = value;
        assert!(WorkflowHistory::from_portable_export(changed, Some(SIGNING_KEY), None).is_err());
    }
    assert!(WorkflowHistory::from_portable_export(
        seal(envelope(false), None),
        Some(SIGNING_KEY),
        None
    )
    .is_err());
}

#[test]
fn byte_reader_rejects_duplicate_keys_and_invalid_unicode() {
    let signed = seal(envelope(false), Some(SIGNING_KEY));
    let source = serde_json::to_string(&signed).unwrap();
    let admitted =
        WorkflowHistory::from_portable_export_json(source.as_bytes(), Some(SIGNING_KEY), None)
            .unwrap();
    assert_eq!(admitted.export(), signed);

    for (original, duplicate) in [
        (
            r#""schema_version":1"#,
            r#""schema\u005fversion":1,"schema_version":1"#,
        ),
        (
            r#""type":"ledger.storage_busy""#,
            r#""\u0074ype":"ledger.storage_busy","type":"ledger.storage_busy""#,
        ),
        (r#""type":"ledger.storage_busy""#, r#""type":"\ud800""#),
    ] {
        let changed = source.replacen(original, duplicate, 1);
        assert_ne!(changed, source);
        assert!(WorkflowHistory::from_portable_export_json(
            changed.as_bytes(),
            Some(SIGNING_KEY),
            None
        )
        .is_err());
    }
}

#[test]
fn malformed_causes_and_open_turns_are_refused_with_valid_checksums() {
    for causes in [
        json!([]),
        json!([{"type":"test","message":"","unexpected":true}]),
        json!([{"type":"test","message":"é".repeat(1025)}]),
        json!(vec![
            json!({"type":"test","message":"\u{0000}".repeat(2048)});
            2
        ]),
    ] {
        let mut export = envelope(false);
        export["replay_body"]["history_events"][2]["payload"]["exception"]["causes"] = causes;
        assert!(WorkflowHistory::from_export(seal(export, None)).is_err());
    }
    let mut bundled = envelope(true);
    bundled["replay_body"]["workflow_task_turns"][1]["history_end_sequence"] = Value::Null;
    assert!(WorkflowHistory::from_tracked_export(seal(bundled, None), &[]).is_err());

    let mut legacy = envelope(false)["replay_body"].clone();
    legacy["schema"] = json!("durable-workflow.v2.history-export");
    assert!(WorkflowHistory::from_export(legacy).is_err());
}

#[tokio::test]
async fn the_client_requests_and_verifies_the_portable_envelope() {
    let signed = seal(envelope(false), Some(SIGNING_KEY));
    let mut tampered = signed.clone();
    tampered["replay_body"]["history_events"][2]["payload"]["exception"]["causes"][0]["message"] =
        json!("changed");
    let (client, requests) = crate::update_outcome::tests::server(vec![
        (200, signed.clone()),
        (200, signed.clone()),
        (200, tampered),
        (200, envelope(false)["replay_body"].clone()),
    ])
    .await;
    let exported = client
        .export_portable_workflow_history("invoice", "invoice-run", Some(SIGNING_KEY))
        .await
        .unwrap();
    assert_eq!(exported, signed);
    assert!(WorkflowHistory::from_portable_export(exported, Some(SIGNING_KEY), None).is_ok());
    // Without a key the checksum still binds the envelope; a signature
    // cannot be checked, so it is refused rather than ignored.
    assert!(client
        .export_portable_workflow_history("invoice", "invoice-run", None)
        .await
        .is_err());
    assert!(client
        .export_portable_workflow_history("invoice", "invoice-run", Some(SIGNING_KEY))
        .await
        .is_err());
    assert!(client
        .export_portable_workflow_history("invoice", "invoice-run", None)
        .await
        .is_err());
    for request in requests.await.unwrap() {
        assert_eq!(request.method, "GET");
        assert_eq!(
            request.path,
            "/api/workflows/invoice/runs/invoice-run/history/export?schema=durable-workflow.portable.history-export&schema_version=1"
        );
    }
}

/// The run's argument and memo hold an empty map and a map with the keys 0 and 1.
/// The checksum of 3.76.0 covers another form of the file.
#[test]
fn an_export_with_empty_and_numbered_maps_replays() {
    let mut environment = WorkflowEnvironment::new().unwrap();
    environment.register_workflow("shared.echo", |_, arguments| async move {
        Ok(arguments[0].clone())
    });
    for text in [
        include_str!("../../../tests/fixtures/history-exports/server-3.76.0-portable.json"),
        include_str!("../../../tests/fixtures/history-exports/server-3.77.0-portable.json"),
    ] {
        let export: Value = serde_json::from_str(text).unwrap();
        let history = WorkflowHistory::from_portable_export(export.clone(), None, None).unwrap();
        assert!(environment.replay(&history).unwrap().completed);

        let mut changed = export;
        changed["replay_body"]["workflow"]["memo"]["order"]["empty_map"] = Value::Null;
        assert!(WorkflowHistory::from_portable_export(changed, None, None).is_err());
    }
}
