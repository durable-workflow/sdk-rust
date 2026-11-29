use super::*;
use crate::payload_protection::{
    PayloadProtection, PreparedPayloadCommand, ProtectionContext, ProtectionError,
};

const UPDATE_PATH: &str = "/api/workflows/wf/runs/run/update/approve";
const SIGNAL_PATH: &str = "/api/workflows/wf/signal/wake";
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
