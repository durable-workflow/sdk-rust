//! Shared activity-result decode recovery fixture against an isolated live
//! Server (durable-workflow/sdk-rust#411). The caller owns the isolated
//! Server, the exact package and producer proof, and cleanup.
//!
//! A recording relay sits between the workers and the Server, so the test
//! observes the exact fenced workflow-task failure request and its receipt.
//! Run against a numeric-loopback native Server with:
//!
//! ```sh
//! DURABLE_WORKFLOW_LOCAL_ISOLATED=1 \
//! DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port> \
//! DURABLE_WORKFLOW_AUTH_TOKEN=<token> \
//! DURABLE_WORKFLOW_EXPECT_SERVER_VERSION=3.33.2 \
//! cargo test --locked --test activity_result_decode_recovery_server -- --ignored --nocapture
//! ```
use durable_workflow::{json, Client, Value, Worker, WorkflowContext};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const FIXTURE: &str = include_str!("fixtures/activity-result-decode-recovery-v1.json");
const FIXTURE_SHA256: &str = "da0ca463a98c57d6192680b9b16d4f481c70b0c1369da0e22095f0ff6c802e03";
/// `map_keys_0_1` in the shared Avro golden vectors (`schema/avro-value-v1-golden.json`).
const MAP_KEYS_0_1: &str = "wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA==";
const ACTIVITY: &str = "decode-recovery.map";

#[derive(Clone, Debug)]
struct Exchange {
    path: String,
    request: Value,
    status: u16,
    response: Value,
}

/// Forwards each request to the Server unchanged and records the exchange.
struct Relay {
    url: String,
    exchanges: Arc<Mutex<Vec<Exchange>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Relay {
    async fn start(origin: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let exchanges = Arc::new(Mutex::new(Vec::new()));
        let recorded = exchanges.clone();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(90))
            .build()
            .unwrap();
        let task = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let origin = origin.clone();
                let recorded = recorded.clone();
                let http = http.clone();
                tokio::spawn(async move {
                    let mut bytes = Vec::new();
                    let (header_end, length) = loop {
                        let mut buffer = [0; 8192];
                        let n = stream.read(&mut buffer).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        bytes.extend_from_slice(&buffer[..n]);
                        if let Some(index) = bytes.windows(4).position(|v| v == b"\r\n\r\n") {
                            let headers = String::from_utf8_lossy(&bytes[..index]);
                            let length = headers
                                .lines()
                                .find_map(|line| {
                                    let (key, value) = line.split_once(':')?;
                                    key.eq_ignore_ascii_case("content-length")
                                        .then(|| value.trim().parse::<usize>().unwrap())
                                })
                                .unwrap_or(0);
                            break (index + 4, length);
                        }
                    };
                    while bytes.len() < header_end + length {
                        let mut buffer = [0; 8192];
                        let n = stream.read(&mut buffer).await.unwrap();
                        assert_ne!(n, 0);
                        bytes.extend_from_slice(&buffer[..n]);
                    }
                    let head = String::from_utf8_lossy(&bytes[..header_end]).to_string();
                    let mut lines = head.lines();
                    let mut start = lines.next().unwrap().split_whitespace();
                    let method = start.next().unwrap().to_string();
                    let target = start.next().unwrap().to_string();
                    let body = bytes[header_end..header_end + length].to_vec();
                    let mut request =
                        http.request(method.parse().unwrap(), format!("{origin}{target}"));
                    for line in lines {
                        let Some((key, value)) = line.split_once(':') else {
                            continue;
                        };
                        if ["host", "connection", "content-length", "keep-alive"]
                            .contains(&key.trim().to_ascii_lowercase().as_str())
                        {
                            continue;
                        }
                        request = request.header(key.trim(), value.trim());
                    }
                    let response = request.body(body.clone()).send().await.unwrap();
                    let status = response.status().as_u16();
                    let headers: Vec<(String, String)> = response
                        .headers()
                        .iter()
                        .filter(|(key, _)| {
                            ![
                                "connection",
                                "content-length",
                                "transfer-encoding",
                                "keep-alive",
                            ]
                            .contains(&key.as_str())
                        })
                        .map(|(key, value)| {
                            (
                                key.to_string(),
                                value.to_str().unwrap_or_default().to_string(),
                            )
                        })
                        .collect();
                    let payload = response.bytes().await.unwrap();
                    recorded.lock().unwrap().push(Exchange {
                        path: target.split('?').next().unwrap().to_string(),
                        request: serde_json::from_slice(&body).unwrap_or(Value::Null),
                        status,
                        response: serde_json::from_slice(&payload).unwrap_or(Value::Null),
                    });
                    let mut reply = format!(
                        "HTTP/1.1 {status} {}\r\n",
                        reqwest::StatusCode::from_u16(status)
                            .unwrap()
                            .canonical_reason()
                            .unwrap_or("Status")
                    );
                    for (key, value) in headers {
                        reply.push_str(&format!("{key}: {value}\r\n"));
                    }
                    reply.push_str(&format!(
                        "content-length: {}\r\nconnection: close\r\n\r\n",
                        payload.len()
                    ));
                    let mut reply = reply.into_bytes();
                    reply.extend_from_slice(&payload);
                    let _ = stream.write_all(&reply).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self {
            url,
            exchanges,
            task,
        }
    }

    fn exchanges(&self) -> Vec<Exchange> {
        self.exchanges.lock().unwrap().clone()
    }
}

fn client(url: &str, token: &str) -> Client {
    Client::builder(url)
        .namespace("default")
        .timeout(Duration::from_secs(10))
        .token(Some(token.to_string()))
        .build()
        .unwrap()
}

fn register_activity(worker: &mut Worker, invocations: Arc<AtomicUsize>) {
    worker.register_activity(ACTIVITY, move |_ctx, _input| {
        let invocations = invocations.clone();
        async move {
            invocations.fetch_add(1, Ordering::SeqCst);
            let mut map = BTreeMap::new();
            map.insert("0".to_string(), "zero".to_string());
            map.insert("1".to_string(), "one".to_string());
            Ok(serde_json::to_value(map)?)
        }
    });
}

/// The incompatible binding expects a long; the callback catches the error.
async fn incompatible(
    ctx: WorkflowContext,
    caught: Arc<AtomicUsize>,
) -> durable_workflow::Result<Value> {
    match ctx.activity_typed::<_, i64>(ACTIVITY, ()).await {
        Ok(value) => Ok(json!(value)),
        Err(error) => {
            caught.fetch_add(1, Ordering::SeqCst);
            Ok(json!(format!("caught: {error}")))
        }
    }
}

/// The workflow under test: one activity, a one-second timer, the recovered map.
async fn compatible(ctx: WorkflowContext) -> durable_workflow::Result<Value> {
    let map: BTreeMap<String, String> = ctx.activity_typed(ACTIVITY, ()).await?;
    ctx.sleep(Duration::from_secs(1)).await?;
    Ok(serde_json::to_value(map)?)
}

fn event_type(event: &Value) -> &str {
    event["type"]
        .as_str()
        .or_else(|| event["event_type"].as_str())
        .unwrap()
}

#[tokio::test]
#[ignore = "requires an isolated live Server"]
async fn live_caught_activity_result_mismatch_faults_the_task_and_recovers_the_run() {
    assert_eq!(
        format!("{:x}", Sha256::digest(FIXTURE.as_bytes())),
        FIXTURE_SHA256
    );
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    let expected_fault = &fixture["expected"]["fault"];
    let expected_recovery = &fixture["expected"]["recovery"];
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let origin = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    assert!(origin
        .strip_prefix("http://127.0.0.1:")
        .and_then(|port| port.parse::<u16>().ok())
        .is_some_and(|port| port > 0));
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let expected_version = std::env::var("DURABLE_WORKFLOW_EXPECT_SERVER_VERSION").unwrap();
    let control = client(&origin, &token);
    let cluster = control.cluster_info().await.unwrap();
    assert_eq!(cluster["version"], expected_version);

    let id = format!("rust-decode-recovery-{}", durable_workflow::Uuid::new_v4());
    let kind = format!("qualification.decode-recovery.{id}");
    let invocations = Arc::new(AtomicUsize::new(0));
    let caught = Arc::new(AtomicUsize::new(0));
    let relay = Relay::start(origin.clone()).await;

    let incompatible_id = format!("{id}-incompatible");
    let worker_client = client(&relay.url, &token);
    let mut worker = Worker::new(worker_client.clone(), &id)
        .worker_id(&incompatible_id)
        .poll_timeout(Duration::from_millis(200));
    let observed = caught.clone();
    worker.register_workflow(&kind, move |ctx, _| incompatible(ctx, observed.clone()));
    register_activity(&mut worker, invocations.clone());
    worker.register().await.unwrap();

    let handle = control
        .start_workflow(&kind, &id, &id, json!([]))
        .await
        .unwrap();
    let run = handle.run_id.clone().unwrap();

    let deadline = Instant::now() + Duration::from_secs(60);
    let failure = loop {
        assert!(
            Instant::now() < deadline,
            "no workflow-task failure observed"
        );
        worker.run_once().await.unwrap();
        let exchanges = relay.exchanges();
        if let Some(completion) = exchanges.iter().find(|exchange| {
            exchange.path.ends_with("/complete")
                && exchange.request["commands"]
                    .as_array()
                    .is_some_and(|commands| {
                        commands
                            .iter()
                            .any(|command| command["type"] == "complete_workflow")
                    })
        }) {
            panic!(
                "the incompatible worker completed the run instead of faulting the task: {}",
                completion.request
            );
        }
        if let Some(failure) = exchanges.iter().find(|exchange| {
            exchange.path.starts_with("/api/worker/workflow-tasks/")
                && exchange.path.ends_with("/fail")
        }) {
            break failure.clone();
        }
    };
    let exchanges = relay.exchanges();
    let task_id = failure
        .path
        .trim_start_matches("/api/worker/workflow-tasks/")
        .trim_end_matches("/fail")
        .to_string();
    let claim = exchanges
        .iter()
        .rev()
        .find(|exchange| {
            exchange.path == "/api/worker/workflow-tasks/poll"
                && exchange.response["task"]["task_id"] == task_id.as_str()
        })
        .expect("the failed task was claimed through the relay");
    println!(
        "observed fail request: {}",
        json!({"path": failure.path, "request": failure.request,
            "status": failure.status, "response": failure.response})
    );
    assert_eq!(
        caught.load(Ordering::SeqCst),
        1,
        "workflow code caught the error"
    );
    assert!(
        (200..300).contains(&failure.status),
        "the Server accepted the failure"
    );
    assert!(
        !exchanges
            .iter()
            .any(|exchange| exchange.path
                == format!("/api/worker/workflow-tasks/{task_id}/complete")),
        "the incompatible worker sent no completion for the faulted task"
    );
    assert_eq!(
        failure.request["lease_owner"],
        claim.response["task"]["lease_owner"]
    );
    assert_eq!(
        failure.request["workflow_task_attempt"],
        claim.response["task"]["workflow_task_attempt"]
    );
    assert_eq!(
        failure.request["failure"]["reason"],
        expected_fault["failure"]["reason"]
    );
    assert!(failure.request["failure"]["sequence"].is_u64());
    assert_eq!(
        failure.request["failure"]["sequence"],
        expected_fault["failure"]["sequence"]
    );

    let history = control.export_workflow_history(&id, &run).await.unwrap();
    println!("history after the fault: {history}");
    let events = history["history_events"].as_array().unwrap();
    let sequence = failure.request["failure"]["sequence"].as_u64().unwrap();
    let recorded = events
        .iter()
        .find(|event| event["sequence"].as_u64() == Some(sequence))
        .expect("the failure sequence names a history event");
    assert_eq!(
        event_type(recorded),
        expected_fault["event"].as_str().unwrap()
    );
    assert_eq!(recorded["payload"]["result"]["blob"], MAP_KEYS_0_1);
    let description = handle.describe_selected_run().await.unwrap();
    println!("run after the fault: {:?}", description.status);
    assert!(!description.is_terminal());
    assert_eq!(
        description.status.as_deref(),
        expected_fault["run_status"].as_str()
    );

    // Stop the incompatible worker before the replacement takes the task.
    worker_client
        .deregister_worker_registration(&incompatible_id)
        .await
        .unwrap();
    drop(worker);

    let replacement_client = client(&relay.url, &token);
    let mut replacement = Worker::new(replacement_client.clone(), &id)
        .worker_id(format!("{id}-compatible"))
        .poll_timeout(Duration::from_millis(200));
    replacement.register_workflow(&kind, |ctx, _| compatible(ctx));
    register_activity(&mut replacement, invocations.clone());
    replacement.register().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        assert!(
            Instant::now() < deadline,
            "the replacement did not finish the run"
        );
        replacement.run_once().await.unwrap();
        if handle.describe_selected_run().await.unwrap().is_terminal() {
            break;
        }
    }
    let description = handle.describe_selected_run().await.unwrap();
    assert_eq!(
        description.status.as_deref(),
        expected_recovery["run_status"].as_str()
    );
    assert_eq!(handle.run_id.as_deref(), Some(run.as_str()));
    let history = control.export_workflow_history(&id, &run).await.unwrap();
    println!("history after recovery: {history}");
    let kinds: Vec<&str> = history["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .map(event_type)
        .collect();
    let expected_history: Vec<&str> = expected_recovery["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|kind| kind.as_str().unwrap())
        .collect();
    assert_eq!(kinds, expected_history);
    let completed = history["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event_type(event) == "WorkflowCompleted")
        .unwrap();
    println!("completed event: {completed}");
    let result = handle
        .result_selected_run_avro_value(Default::default())
        .await
        .unwrap();
    assert_eq!(
        durable_workflow::encode_avro_value(&result).unwrap().blob,
        MAP_KEYS_0_1,
        "the recovered map matches the golden frame"
    );
    assert_eq!(
        invocations.load(Ordering::SeqCst),
        expected_recovery["activity_invocations"].as_u64().unwrap() as usize
    );
    let fails = relay
        .exchanges()
        .iter()
        .filter(|exchange| {
            exchange.path.starts_with("/api/worker/workflow-tasks/")
                && exchange.path.ends_with("/fail")
        })
        .count();
    assert_eq!(fails, 1, "only the incompatible worker faulted a task");
    replacement_client
        .deregister_worker_registration(&format!("{id}-compatible"))
        .await
        .unwrap();
}
