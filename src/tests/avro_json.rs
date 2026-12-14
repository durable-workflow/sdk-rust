//! Avro JSON payloads through the client's request path (server#1598).

use super::*;

const INGRESS: [&str; 7] = [
    "avro_json_signal_input_v1",
    "avro_json_selected_run_signal_input_v1",
    "avro_json_signal_with_start_input_v1",
    "avro_json_update_input_v1",
    "avro_json_message_stream_input_v1",
    "avro_json_activity_worker_input_v1",
    "avro_json_workflow_worker_input_v1",
];
const RESPONSES: &str = "avro_json_workflow_task_responses_v1";
const ARGUMENTS: &str = "avro_json_activity_arguments_v1";
const RESPONSES_V2: &str = "avro_json_workflow_task_responses_v2";
const ARGUMENTS_V2: &str = "avro_json_activity_arguments_v2";
const DELIVERY: &str = "activity_delivery_release_v1";
const TOKEN: &str = "0123456789abcdef0123456789abcdef";

const SIGNAL: &str = "/api/workflows/order-1/signal/paid";
const RUN_SIGNAL: &str = "/api/workflows/order-1/runs/run-1/signal/paid";
const SIGNAL_WITH_START: &str = "/api/workflows/order-1/signal-with-start/paid";
const UPDATE: &str = "/api/workflows/order-1/update/adjust";
const STREAM: &str = "/api/workflows/order-1/message-streams/inbox/messages";
const START: &str = "/api/workflows";
const QUERY: &str = "/api/workflows/order-1/query/status";
const DISCOVERY: &str = "/api/cluster/info";

fn binary(value: &AvroValue) -> Value {
    encode_typed_envelope(value, DEFAULT_CODEC).unwrap()
}

fn datum(envelope: &Value) -> Value {
    crate::avro_json::blob_to_datum(envelope["blob"].as_str().unwrap()).unwrap()
}

fn avro_json(value: &AvroValue) -> Value {
    json!({"codec": "avro-json", "value": datum(&binary(value))})
}

fn arguments(values: Value) -> AvroValue {
    normalize_avro_arguments(AvroValue::from_serialize(&values).unwrap())
}

fn supported(names: &[&str]) -> Value {
    names
        .iter()
        .map(|name| {
            let version = if name.ends_with("_v2") { 2 } else { 1 };
            (
                (*name).to_owned(),
                json!({"supported": true, "version": version}),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

fn discovery(ingress: &[&str], worker: &[&str]) -> Value {
    let mut capabilities = supported(ingress);
    capabilities["signal_with_start"] = json!(true);
    json!({"capabilities": capabilities,
        "worker_protocol": {"server_capabilities": supported(worker)},
        "limits": {"max_payload_bytes": 2097152}})
}

/// Native 3.57.0 and later advertise both versions of each projection.
fn switches_on() -> Value {
    discovery(
        &INGRESS,
        &[RESPONSES, RESPONSES_V2, ARGUMENTS, ARGUMENTS_V2, DELIVERY],
    )
}

fn switches_off() -> Value {
    discovery(&[], &[DELIVERY])
}

/// Answers for the control routes, with `discovery` at `/api/cluster/info`.
fn control(discovery: Value, path: &str, body: &str) -> Option<(&'static str, String)> {
    let request: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let receipt = |extra: Value| {
        let mut receipt = json!({"outcome": "accepted", "command_status": "accepted",
            "command_id": "cmd-1", "request_id": request["request_id"], "run_id": "run-1",
            "workflow_id": "order-1"});
        receipt
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        Some(("202 Accepted", receipt.to_string()))
    };
    match path {
        DISCOVERY => Some(("200 OK", discovery.to_string())),
        SIGNAL | RUN_SIGNAL => receipt(json!({})),
        SIGNAL_WITH_START => receipt(json!({"start_outcome": "started_new"})),
        UPDATE => receipt(json!({"update_id": "upd-1", "update_status": "completed",
            "result_envelope": binary(&AvroValue::Long(42))})),
        STREAM => receipt(json!({"message_id": request["message_id"]})),
        START => receipt(json!({"workflow_type": "order"})),
        QUERY => Some((
            "200 OK",
            json!({"workflow_id": "order-1", "query_name": "status",
                "result_envelope": binary(&AvroValue::String("paid".into()))})
            .to_string(),
        )),
        _ => None,
    }
}

fn client(server: &MockWorkerServer, opted_in: bool) -> Client {
    Client::builder(server.base_url())
        .timeout(Duration::from_secs(5))
        .avro_json(opted_in)
        .build()
        .unwrap()
}

async fn send_every_control_command(client: &Client) {
    // Signal-with-start first: its own discovery read also serves Avro JSON.
    client
        .signal_with_start(
            "order",
            "orders",
            "order-1",
            "paid",
            json!({"total": 5}),
            json!(["card"]),
            SignalWithStartOptions::default(),
        )
        .await
        .unwrap();
    client
        .start_workflow("order", "order-1", "orders", json!({"total": 5}))
        .await
        .unwrap();
    client
        .signal_workflow("order-1", "paid", json!(["card"]))
        .await
        .unwrap();
    client
        .signal_workflow_run("order-1", "run-1", "paid", json!(["card"]))
        .await
        .unwrap();
    let updated = client
        .update_workflow("order-1", "adjust", json!([1]), None)
        .await
        .unwrap();
    assert_eq!(updated, json!(42));
    client
        .append_message_stream("order-1", "inbox", "msg-1", json!(["hello"]))
        .await
        .unwrap();
    let status = client
        .query_workflow("order-1", "status", json!(["detail"]))
        .await
        .unwrap();
    assert_eq!(status, json!("paid"));
}

#[tokio::test]
async fn an_opted_in_client_sends_avro_json_on_every_advertised_control_route() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, body, _| control(switches_on(), path, body)),
        ..MockWorkerBehavior::default()
    });
    send_every_control_command(&client(&server, true)).await;

    let card = arguments(json!(["card"]));
    for (path, slot) in [
        (SIGNAL, "input"),
        (RUN_SIGNAL, "input"),
        (SIGNAL_WITH_START, "signal_input"),
        (UPDATE, "input"),
        (STREAM, "input"),
    ] {
        let body = server.request_body(path);
        assert_eq!(body[slot]["codec"], "avro-json", "{path}: {body}");
        assert!(body[slot].get("blob").is_none(), "{path}");
        let expected = match path {
            UPDATE => arguments(json!([1])),
            STREAM => arguments(json!(["hello"])),
            _ => card.clone(),
        };
        assert_eq!(body[slot], avro_json(&expected), "{path}");
        assert!(body["request_id"].is_string() || body["message_id"] == "msg-1");
        assert!(body.get("registration_token").is_none(), "{path}");
    }
    // Start input, signal-with-start's start input and query arguments have
    // no Avro JSON switch and stay binary.
    assert_eq!(server.request_body(START)["input"]["codec"], "avro");
    assert_eq!(
        server.request_body(SIGNAL_WITH_START)["input"]["codec"],
        "avro"
    );
    assert_eq!(server.request_body(QUERY)["input"]["codec"], "avro");
    // Signal-with-start's capability check and the payload policy read
    // discovery for any client; Avro JSON shares those reads.
    assert_eq!(server.request_count(DISCOVERY), 2);
}

#[tokio::test]
async fn every_route_stays_binary_when_switched_off_or_not_opted_in() {
    let off = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, body, _| control(switches_off(), path, body)),
        ..MockWorkerBehavior::default()
    });
    send_every_control_command(&client(&off, true)).await;
    let not_opted_in = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, body, _| control(switches_on(), path, body)),
        ..MockWorkerBehavior::default()
    });
    send_every_control_command(&client(&not_opted_in, false)).await;

    for server in [&off, &not_opted_in] {
        for (path, slot) in [
            (SIGNAL, "input"),
            (RUN_SIGNAL, "input"),
            (SIGNAL_WITH_START, "signal_input"),
            (UPDATE, "input"),
            (STREAM, "input"),
            (START, "input"),
        ] {
            assert_eq!(server.request_body(path)[slot]["codec"], "avro", "{path}");
        }
    }
    assert_eq!(not_opted_in.request_count(DISCOVERY), 2);
}

#[tokio::test]
async fn discovery_is_read_again_after_a_minute() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, body, _| control(switches_on(), path, body)),
        ..MockWorkerBehavior::default()
    });
    let client = client(&server, true);
    for _ in 0..3 {
        client
            .signal_workflow("order-1", "paid", json!(["card"]))
            .await
            .unwrap();
    }
    assert_eq!(server.request_count(DISCOVERY), 1);
    client
        .avro_json
        .as_ref()
        .unwrap()
        .backdate(Duration::from_secs(60));
    client
        .signal_workflow("order-1", "paid", json!(["card"]))
        .await
        .unwrap();
    assert_eq!(server.request_count(DISCOVERY), 2);
}

fn refused(reason: &str) -> (&'static str, String) {
    let body = match reason {
        "unsupported_payload_codec" => json!({"reason": reason,
            "message": "The avro-json payload codec is not enabled on this server."}),
        _ => json!({"reason": "validation_failed", "message": "The given data was invalid.",
            "errors": {"input.codec": ["unsupported_payload_codec: avro-json is not enabled."]}}),
    };
    ("422 Unprocessable Entity", body.to_string())
}

/// A Server instance whose discovery was read before its switches went off.
fn stale_discovery(path: &str, body: &str, _: usize) -> Option<(&'static str, String)> {
    if body.contains("avro-json") {
        let reason = if path.contains("/worker/activity-tasks/") {
            "unsupported_payload_codec"
        } else {
            "validation_failed"
        };
        return Some(refused(reason));
    }
    match path {
        "/api/worker/workflow-tasks/wt-1/complete" => Some((
            "200 OK",
            json!({"task_id": "wt-1", "workflow_task_attempt": 2, "recorded": true}).to_string(),
        )),
        "/api/worker/activity-tasks/at-1/complete" => {
            Some(("200 OK", json!({"recorded": true}).to_string()))
        }
        _ => control(switches_on(), path, body),
    }
}

#[tokio::test]
async fn a_refusal_of_either_shape_is_resent_once_in_binary_under_the_same_key() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(stale_discovery),
        ..MockWorkerBehavior::default()
    });
    let client = client(&server, true);
    client
        .signal_workflow_with_request_id("order-1", "paid", json!(["card"]), "sig-1")
        .await
        .unwrap();
    let sent = server.request_bodies(SIGNAL);
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0]["input"], avro_json(&arguments(json!(["card"]))));
    assert_eq!(sent[1]["input"], binary(&arguments(json!(["card"]))));
    assert_eq!(sent[0]["request_id"], "sig-1");
    assert_eq!(sent[1]["request_id"], "sig-1");

    // The member stays binary until the next discovery read; others do not.
    client
        .signal_workflow("order-1", "paid", json!(["card"]))
        .await
        .unwrap();
    assert_eq!(server.request_bodies(SIGNAL)[2]["input"]["codec"], "avro");
    assert_eq!(server.request_count(SIGNAL), 3);
    client
        .update_workflow("order-1", "adjust", json!([1]), Some("upd-key"))
        .await
        .unwrap();
    let updates = server.request_bodies(UPDATE);
    assert_eq!(updates.len(), 2);
    assert_eq!(updates[0]["input"]["codec"], "avro-json");
    assert_eq!(updates[1]["input"]["codec"], "avro");

    // Workflow-task completion answers `validation_failed`; the resend keeps
    // the same lease.
    let result = json!({"type": "complete_workflow", "result": binary(&AvroValue::Long(7))});
    client
        .complete_workflow_task("wt-1", "worker-1", 2, vec![result])
        .await
        .unwrap();
    let completions = server.request_bodies("/api/worker/workflow-tasks/wt-1/complete");
    assert_eq!(completions.len(), 2);
    assert_eq!(
        completions[0]["commands"][0]["result"],
        avro_json(&AvroValue::Long(7))
    );
    assert_eq!(
        completions[1]["commands"][0]["result"],
        binary(&AvroValue::Long(7))
    );
    for key in ["lease_owner", "workflow_task_attempt"] {
        assert_eq!(completions[0][key], completions[1][key], "{key}");
    }

    // Activity routes answer `unsupported_payload_codec`.
    client
        .complete_activity_task("at-1", "attempt-1", "worker-1", json!("done"), "avro")
        .await
        .unwrap();
    let activity = server.request_bodies("/api/worker/activity-tasks/at-1/complete");
    assert_eq!(activity.len(), 2);
    assert_eq!(activity[0]["result"]["codec"], "avro-json");
    assert_eq!(
        activity[1]["result"],
        binary(&AvroValue::String("done".into()))
    );
    assert_eq!(
        activity[0]["activity_attempt_id"],
        activity[1]["activity_attempt_id"]
    );

    // A new discovery read makes the refused members available again.
    client
        .avro_json
        .as_ref()
        .unwrap()
        .backdate(Duration::from_secs(60));
    let _ = client
        .signal_workflow("order-1", "paid", json!(["card"]))
        .await;
    assert_eq!(
        server.request_bodies(SIGNAL)[3]["input"]["codec"],
        "avro-json"
    );
}

#[tokio::test]
async fn other_refusals_are_reported_without_a_resend() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, body, _| match path {
            SIGNAL => Some((
                "422 Unprocessable Entity",
                json!({"reason": "validation_failed", "message": "The input is invalid.",
                    "errors": {"input": ["The input must be a payload envelope."]}})
                .to_string(),
            )),
            // A binary request is never resent, whatever the refusal says.
            START => Some(refused("unsupported_payload_codec")),
            _ => control(switches_on(), path, body),
        }),
        ..MockWorkerBehavior::default()
    });
    let client = client(&server, true);
    client
        .signal_workflow("order-1", "paid", json!(["card"]))
        .await
        .unwrap_err();
    assert_eq!(server.request_count(SIGNAL), 1);
    client
        .start_workflow("order", "order-1", "orders", json!({}))
        .await
        .unwrap_err();
    assert_eq!(server.request_count(START), 1);
}

#[tokio::test]
async fn unkeyed_and_external_payloads_stay_binary() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, body, _| match path {
            "/api/worker/activity-tasks/at-1/fail" => {
                Some(("200 OK", json!({"recorded": true}).to_string()))
            }
            "/api/worker/activity-tasks/at-1/heartbeat" => Some((
                "200 OK",
                json!({"activity_attempt_id": "attempt-1", "can_continue": true,
                    "cancel_requested": false, "heartbeat_recorded": true})
                .to_string(),
            )),
            _ => control(switches_on(), path, body),
        }),
        ..MockWorkerBehavior::default()
    });
    let client = client(&server, true);
    client
        .heartbeat_activity_task("at-1", "attempt-1", "worker-1", json!({"progress": 1}))
        .await
        .unwrap();
    // Heartbeat details are plain JSON in this SDK, not an envelope.
    let heartbeat = server.request_body("/api/worker/activity-tasks/at-1/heartbeat");
    assert!(!heartbeat.to_string().contains("avro-json"), "{heartbeat}");
    client
        .fail_activity_task_with_failure(
            "at-1",
            "attempt-1",
            "worker-1",
            json!({"message": "boom", "details": binary(&AvroValue::Long(1))}),
        )
        .await
        .unwrap();
    let failure = server.request_body("/api/worker/activity-tasks/at-1/fail");
    assert_eq!(
        failure["failure"]["details"],
        avro_json(&AvroValue::Long(1))
    );
    assert_eq!(failure["failure"]["message"], "boom");

    // An externally stored payload is a reference, not a value.
    let external = json!({"codec": "avro", "external_payload": {"reference_id": "ep_1",
        "uri": "s3://bucket/ep_1", "sha256": "0".repeat(64), "size_bytes": 1}});
    let route = crate::avro_json::transport::route(
        &reqwest::Method::POST,
        "/workflows/order-1/signal/paid",
        &json!({"request_id": "k", "input": external}),
    )
    .unwrap();
    let (converted, count) = crate::avro_json::transport::convert(
        &json!({"request_id": "k", "input": external}),
        &route,
        usize::MAX,
    );
    assert_eq!(count, 0);
    assert_eq!(converted["input"], external);
}

#[test]
fn the_option_is_off_by_default_and_shown_in_debug() {
    let builder = Client::builder("http://127.0.0.1:1");
    assert!(format!("{builder:?}").contains("avro_json: false"));
    let client = builder.build().unwrap();
    assert!(client.avro_json.is_none());
    assert!(format!("{client:?}").contains("avro_json: false"));
    let client = Client::builder("http://127.0.0.1:1")
        .avro_json(true)
        .build()
        .unwrap();
    assert!(format!("{client:?}").contains("avro_json: true"));
}

const WORKER_POLL: &str = "/api/worker/workflow-tasks/poll";
const WORKER_COMPLETE: &str = "/api/worker/workflow-tasks/wt-9/complete";
const ACTIVITY_POLL: &str = "/api/worker/activity-tasks/poll";
const ACTIVITY_COMPLETE: &str = "/api/worker/activity-tasks/at-9/complete";
const ADMIT: &str = "/api/worker/activity-tasks/at-9/admit";
const RENEW: &str = "/api/worker/activity-tasks/at-9/renew-lease";

fn timestamp(after: Duration) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap() + after;
    crate::wire_time::format_micros(
        crate::wire_time::Timestamp::new(now.as_secs() as i64, now.subsec_nanos() as i32).unwrap(),
    )
}

/// A Server with every switch on: the registration acknowledges whatever the
/// worker listed, and tasks carry Avro JSON when the poll names the token.
fn worker_server(path: &str, body: &str, _: usize) -> Option<(&'static str, String)> {
    let request: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let granted = request["registration_token"] == TOKEN;
    let payload = |value: AvroValue| {
        if granted {
            avro_json(&value)
        } else {
            binary(&value)
        }
    };
    let value = match path {
        DISCOVERY => switches_on(),
        "/api/worker/register" => {
            let listed: Vec<&str> = request["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(Value::as_str)
                .collect();
            json!({"registered": true, "worker_id": "avro-worker", "task_queue": "orders",
                "namespace": "default", "registration_token": TOKEN,
                "server_capabilities": supported(&[RESPONSES, RESPONSES_V2, ARGUMENTS, ARGUMENTS_V2, DELIVERY]
                    .into_iter()
                    .filter(|flag| listed.contains(flag))
                    .collect::<Vec<_>>())})
        }
        WORKER_POLL => json!({"task": {"task_id": "wt-9", "workflow_id": "order-9",
            "run_id": "run-9", "workflow_type": "order", "payload_codec": "avro",
            "arguments": payload(arguments(json!([{"total": 9007199254740993_i64}]))),
            "history_events": [], "workflow_task_attempt": 1, "lease_owner": "avro-worker"}}),
        WORKER_COMPLETE => json!({"task_id": "wt-9", "workflow_task_attempt": 1, "recorded": true}),
        ACTIVITY_POLL => {
            json!({"server_time": timestamp(Duration::ZERO), "task": {"task_id": "at-9", "workflow_id": "order-9",
            "run_id": "run-9", "activity_execution_id": "ae-9", "activity_attempt_id": "aa-9",
            "activity_type": "charge", "attempt_number": 1, "lease_owner": "avro-worker",
            "namespace": "default", "task_queue": "orders", "payload_codec": "avro",
            "admission_required": true, "deadlines": {},
            "lease_expires_at": timestamp(Duration::from_secs(10)),
            "arguments": payload(arguments(json!([{"amount": -0.0}])))}})
        }
        ADMIT => json!({"task_id": "at-9", "activity_attempt_id": "aa-9",
            "lease_owner": "avro-worker", "outcome": "admitted", "attempt_number": 1,
            "lease_expires_at": timestamp(Duration::from_secs(10)), "deadlines": {}}),
        RENEW => json!({"lease_renewed": true, "can_continue": true,
            "lease_expires_at": timestamp(Duration::from_secs(10))}),
        ACTIVITY_COMPLETE => json!({"recorded": true}),
        _ => return None,
    };
    Some(("200 OK", value.to_string()))
}

fn worker(server: &MockWorkerServer, opted_in: bool) -> Worker {
    let mut worker = Worker::new(client(server, opted_in), "orders")
        .worker_id("avro-worker")
        .poll_timeout(Duration::from_millis(10));
    worker.register_workflow(
        "order",
        |_ctx, input| async move { Ok(json!({"seen": input})) },
    );
    worker.register_activity("charge", |_ctx, input| async move {
        Ok(json!({"charged": input}))
    });
    worker
}

#[tokio::test]
async fn an_opted_in_worker_registers_receives_and_answers_avro_json() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(worker_server),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let worker = worker(&server, true);
    worker.register().await.unwrap();
    let listed = server.request_body("/api/worker/register")["capabilities"].clone();
    let listed = listed.as_array().unwrap();
    for flag in [RESPONSES_V2, ARGUMENTS_V2, DELIVERY] {
        assert!(listed.iter().any(|item| item == flag), "{flag}");
    }
    // server#1794: one flag per projection, version 2 where advertised.
    for flag in [RESPONSES, ARGUMENTS] {
        assert!(!listed.iter().any(|item| item == flag), "{flag}");
    }

    worker.poll_workflow_once().await.unwrap();
    assert_eq!(
        server.request_body(WORKER_POLL)["registration_token"],
        TOKEN
    );
    let completion = server.request_body(WORKER_COMPLETE);
    assert_eq!(completion["registration_token"], TOKEN);
    // The Avro JSON argument read as the exact long, and the result is sent
    // back as Avro JSON.
    let expected =
        AvroValue::from_serialize(&json!({"seen": [{"total": 9007199254740993_i64}]})).unwrap();
    assert_eq!(completion["commands"][0]["type"], "complete_workflow");
    assert_eq!(completion["commands"][0]["result"], avro_json(&expected));

    worker.poll_activity_once().await.unwrap();
    assert_eq!(
        server.request_body(ACTIVITY_POLL)["registration_token"],
        TOKEN
    );
    let result = server.request_body(ACTIVITY_COMPLETE);
    let expected = AvroValue::from_serialize(&json!({"charged": [{"amount": -0.0}]})).unwrap();
    assert_eq!(result["result"], avro_json(&expected));
    assert_eq!(result["registration_token"], TOKEN);
}

#[tokio::test]
async fn a_worker_that_did_not_opt_in_lists_nothing_and_gets_binary() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(worker_server),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let worker = worker(&server, false);
    worker.register().await.unwrap();
    let listed = server.request_body("/api/worker/register")["capabilities"].to_string();
    assert!(!listed.contains("avro_json"), "{listed}");
    worker.poll_workflow_once().await.unwrap();
    worker.poll_activity_once().await.unwrap();
    assert!(server
        .request_body(WORKER_POLL)
        .get("registration_token")
        .is_none());
    assert!(server
        .request_body(ACTIVITY_POLL)
        .get("registration_token")
        .is_none());
    assert_eq!(
        server.request_body(WORKER_COMPLETE)["commands"][0]["result"]["codec"],
        "avro"
    );
    assert_eq!(
        server.request_body(ACTIVITY_COMPLETE)["result"]["codec"],
        "avro"
    );
}

#[cfg(feature = "payload-protection")]
#[test]
fn payload_protection_turns_avro_json_off() {
    let protection = Arc::new(
        crate::payload_protection::PayloadProtection::new(
            [("fixture".into(), [17; 32])],
            Some("fixture".into()),
        )
        .unwrap(),
    );
    let client = Client::builder("http://127.0.0.1:1")
        .avro_json(true)
        .payload_protection(protection)
        .build()
        .unwrap();
    assert!(client.avro_json.is_none());
    assert!(format!("{client:?}").contains("avro_json: false"));
}

#[tokio::test]
async fn deregistration_forgets_the_avro_json_registration() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, body, number| match path {
            "/api/worker/deregister" => Some(("200 OK", json!({"deregistered": true}).to_string())),
            _ => worker_server(path, body, number),
        }),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let worker = worker(&server, true);
    worker.register().await.unwrap();
    worker
        .client
        .deregister_worker_registration("avro-worker")
        .await
        .unwrap();
    worker.poll_workflow_once().await.unwrap();
    assert!(server
        .request_body(WORKER_POLL)
        .get("registration_token")
        .is_none());
    assert_eq!(
        server.request_body(WORKER_COMPLETE)["commands"][0]["result"]["codec"],
        "avro-json",
        "workflow-worker input does not depend on the registration"
    );
}

/// A Server before server#1794 (up to Native 3.56.0) advertises only
/// version 1. The SDK's maps are sorted, so that Server's sorted Avro JSON
/// ingress stores the same bytes, and the worker lists version 1.
fn v1_only_server(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    match path {
        DISCOVERY => Some((
            "200 OK",
            discovery(&INGRESS, &[RESPONSES, ARGUMENTS, DELIVERY]).to_string(),
        )),
        _ => worker_server(path, body, number),
    }
}

#[tokio::test]
async fn a_worker_lists_version_one_where_only_version_one_is_advertised() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(v1_only_server),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let worker = worker(&server, true);
    worker.register().await.unwrap();
    let listed = server.request_body("/api/worker/register")["capabilities"].clone();
    let listed = listed.as_array().unwrap();
    for flag in [RESPONSES, ARGUMENTS, DELIVERY] {
        assert!(listed.iter().any(|item| item == flag), "{flag}");
    }
    for flag in [RESPONSES_V2, ARGUMENTS_V2] {
        assert!(!listed.iter().any(|item| item == flag), "{flag}");
    }
    worker.poll_workflow_once().await.unwrap();
    assert_eq!(
        server.request_body(WORKER_POLL)["registration_token"],
        TOKEN
    );
    worker.poll_activity_once().await.unwrap();
    assert_eq!(
        server.request_body(ACTIVITY_POLL)["registration_token"],
        TOKEN
    );
}
