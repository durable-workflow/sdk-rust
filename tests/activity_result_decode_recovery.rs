//! Shared activity-result decode recovery fixture through the public worker
//! loop, also run unchanged against the installed crate
//! (durable-workflow/sdk-rust#411).
//!
//! `fixtures/activity-result-decode-recovery-v1.json` is vendored byte for byte
//! from durable-workflow/.github `conformance/payloads/` at
//! e17c25b99d1b2f20fdb02ead809780362e92f01b and pinned by SHA-256 below.
//!
//! A local stand-in for Native records history with canonical sequences. An
//! incompatible worker, whose activity result binding expects a long, catches
//! the conversion error. The fenced workflow-task failure must carry
//! `payload_type_mismatch` and the integer history sequence of the recorded
//! result, and the run must stay waiting. A compatible replacement then
//! processes the redelivered task and completes the original run.
mod server_fields;

use durable_workflow::{json, Client, Value, Worker, WorkflowContext};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const FIXTURE: &str = include_str!("fixtures/activity-result-decode-recovery-v1.json");
const FIXTURE_SHA256: &str = "da0ca463a98c57d6192680b9b16d4f481c70b0c1369da0e22095f0ff6c802e03";
/// `map_keys_0_1` in the shared Avro golden vectors (`schema/avro-value-v1-golden.json`).
const MAP_KEYS_0_1: &str = "wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA==";
const WORKFLOW: &str = "activity-result-decode-recovery";
const ACTIVITY: &str = "decode-recovery.map";
const RUN_ID: &str = "run-decode-recovery";
const QUEUE: &str = "decode-recovery";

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
    assert_eq!(fixture["id"], "activity_result_incompatible_type");
    assert_eq!(
        fixture["input"]["activity_result_golden_case"],
        "map_keys_0_1"
    );
    assert_eq!(fixture["input"]["incompatible_result_kind"], "long");
    assert_eq!(fixture["input"]["compatible_result_kind"], "map");
    fixture
}

#[derive(Default)]
struct Native {
    history: Vec<Value>,
    /// Open workflow task: (task id, attempt, lease owner once claimed).
    workflow_task: Option<(String, u64, Option<String>)>,
    activity_task: Option<Value>,
    task_counter: u64,
    status: &'static str,
    result: Option<Value>,
    activity_schedules: usize,
    requests: Vec<(String, Value)>,
}

impl Native {
    fn append(&mut self, event_type: &str, payload: Value) {
        let sequence = self.history.len() + 1;
        self.history.push(json!({
            "id": format!("event-{sequence}"),
            "sequence": sequence,
            "event_type": event_type,
            "payload": payload,
        }));
    }

    fn ready_workflow_task(&mut self) {
        self.task_counter += 1;
        self.workflow_task = Some((format!("wft-{}", self.task_counter), 1, None));
    }

    fn kinds(&self) -> Vec<String> {
        self.history
            .iter()
            .map(|event| event["event_type"].as_str().unwrap().to_string())
            .collect()
    }

    fn route(&mut self, path: &str, request: Value) -> (u16, Value) {
        self.requests.push((path.to_string(), request.clone()));
        if path.ends_with("/cluster/info") {
            return (200, json!({"version": "3.77.0"}));
        }
        if path == "/api/worker/register" {
            let worker = &request["worker_id"];
            return (200, json!({"worker_id": worker, "registered": true}));
        }
        if path == "/api/worker/workflow-tasks/poll" {
            let worker = request["worker_id"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let Some((task_id, attempt, owner)) = self.workflow_task.as_mut() else {
                return (200, json!({"task": null}));
            };
            if owner.is_some() {
                return (200, json!({"task": null}));
            }
            *owner = Some(worker.clone());
            let total = self.history.len();
            return (
                200,
                json!({"task": {
                    "task_id": task_id,
                    "workflow_id": "wf-decode-recovery",
                    "run_id": RUN_ID,
                    "workflow_type": WORKFLOW,
                    "payload_codec": "avro",
                    "arguments": {"codec": "avro", "blob": "wwHioz3/VYAiNwwA"},
                    "history_events": self.history,
                    "total_history_events": total,
                    "last_history_sequence": total,
                    "workflow_task_attempt": attempt,
                    "lease_owner": worker,
                }}),
            );
        }
        if path == "/api/worker/activity-tasks/poll" {
            let Some(mut task) = self.activity_task.take() else {
                return (200, json!({"task": null}));
            };
            task["lease_owner"] = request["worker_id"].clone();
            self.append(
                "ActivityStarted",
                json!({"sequence": 1, "activity_type": ACTIVITY,
                    "activity_execution_id": "activity-1"}),
            );
            return (200, json!({"task": task}));
        }
        if path.starts_with("/api/worker/activity-tasks/") && path.ends_with("/complete") {
            self.append(
                "ActivityCompleted",
                json!({"sequence": 1, "activity_type": ACTIVITY,
                    "activity_execution_id": "activity-1", "payload_codec": "avro",
                    "result": request["result"]}),
            );
            self.ready_workflow_task();
            return (200, json!({"recorded": true}));
        }
        if let Some(rest) = path.strip_prefix("/api/worker/workflow-tasks/") {
            let (task_id, action) = rest.split_once('/').unwrap();
            let Some((open_id, attempt, Some(owner))) = self.workflow_task.clone() else {
                return (409, json!({"reason": "task_not_leased", "recorded": false}));
            };
            // The lease fence: only the claimed attempt may settle the task.
            if task_id != open_id
                || request["lease_owner"] != owner.as_str()
                || request["workflow_task_attempt"] != attempt
            {
                return (409, json!({"reason": "task_not_leased", "recorded": false}));
            }
            if action == "fail" {
                // Native keeps the run open and redelivers the task.
                self.workflow_task = Some((open_id, attempt + 1, None));
                return (200, json!({"recorded": true}));
            }
            assert_eq!(action, "complete", "unexpected workflow task route {path}");
            self.workflow_task = None;
            for command in request["commands"].as_array().unwrap() {
                match command["type"].as_str().unwrap() {
                    "schedule_activity" => {
                        self.activity_schedules += 1;
                        self.append(
                            "ActivityScheduled",
                            json!({"sequence": 1, "activity_type": command["activity_type"],
                                "activity_execution_id": "activity-1"}),
                        );
                        self.activity_task = Some(json!({
                            "task_id": "activity-task-1",
                            "activity_attempt_id": "activity-attempt-1",
                            "activity_execution_id": "activity-1",
                            "workflow_id": "wf-decode-recovery",
                            "run_id": RUN_ID,
                            "activity_type": command["activity_type"],
                            "payload_codec": "avro",
                            "arguments": command["arguments"],
                            "attempt_number": 1,
                        }));
                    }
                    "start_timer" => {
                        let delay = command["delay_seconds"].clone();
                        self.append(
                            "TimerScheduled",
                            json!({"sequence": 2, "timer_id": "timer-1", "delay_seconds": delay}),
                        );
                        // The stand-in fires the timer at once.
                        self.append(
                            "TimerFired",
                            json!({"sequence": 2, "timer_id": "timer-1", "delay_seconds": delay}),
                        );
                        self.ready_workflow_task();
                    }
                    "complete_workflow" => {
                        self.append("WorkflowCompleted", json!({"result": command["result"]}));
                        self.result = Some(command["result"].clone());
                        self.status = "completed";
                    }
                    other => panic!("unexpected workflow command {other}: {command}"),
                }
            }
            return (200, json!({"recorded": true}));
        }
        server_fields::unanswered(path)
    }
}

struct Server {
    url: String,
    native: Arc<Mutex<Native>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    async fn start() -> Self {
        let mut native = Native {
            status: "waiting",
            ..Native::default()
        };
        native.append("StartAccepted", json!({}));
        native.append("WorkflowStarted", json!({}));
        native.ready_workflow_task();
        let native = Arc::new(Mutex::new(native));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let state = native.clone();
        let task = tokio::spawn(async move {
            let tasks = server_fields::Tasks::default();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let (header_end, length) = loop {
                    let mut buffer = [0; 4096];
                    let n = stream.read(&mut buffer).await.unwrap();
                    assert_ne!(n, 0);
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
                    let mut buffer = [0; 4096];
                    let n = stream.read(&mut buffer).await.unwrap();
                    assert_ne!(n, 0);
                    bytes.extend_from_slice(&buffer[..n]);
                }
                let headers = String::from_utf8_lossy(&bytes[..header_end]);
                let path = headers
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .split('?')
                    .next()
                    .unwrap()
                    .to_string();
                let request: Value =
                    serde_json::from_slice(&bytes[header_end..header_end + length])
                        .unwrap_or(Value::Null);
                let answer = state.lock().unwrap().route(&path, request.clone());
                let (status, body) = tasks.complete(&path, &request, answer);
                let body = body.to_string();
                let reason = if status == 200 { "OK" } else { "Conflict" };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
        });
        Self { url, native, task }
    }

    fn worker(&self, worker_id: &str) -> Worker {
        let client = Client::builder(&self.url)
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        Worker::new(client, QUEUE)
            .worker_id(worker_id)
            .poll_timeout(Duration::from_millis(10))
    }

    fn native(&self) -> std::sync::MutexGuard<'_, Native> {
        self.native.lock().unwrap()
    }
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

/// The incompatible binding: the callback catches the conversion error and
/// returns normally. It matches no particular error variant, so this file also
/// compiles against published crates that predate `Error::ResultDecoding`.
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

#[tokio::test]
async fn caught_activity_result_mismatch_faults_the_task_and_a_compatible_worker_recovers_the_run()
{
    let fixture = fixture();
    let expected_fault = &fixture["expected"]["fault"];
    let expected_recovery = &fixture["expected"]["recovery"];
    let server = Server::start().await;
    let invocations = Arc::new(AtomicUsize::new(0));
    let caught = Arc::new(AtomicUsize::new(0));

    {
        let mut worker = server.worker("incompatible");
        let observed = caught.clone();
        worker.register_workflow(WORKFLOW, move |ctx, _input| {
            incompatible(ctx, observed.clone())
        });
        register_activity(&mut worker, invocations.clone());

        // Schedule the activity, then run it.
        assert_eq!(worker.run_once().await.unwrap(), 2);
        assert_eq!(server.native().kinds().len(), 5);
        let (task_id, attempt) = {
            let native = server.native();
            let (task_id, attempt, _) = native.workflow_task.clone().unwrap();
            (task_id, attempt)
        };

        // Claim the next workflow task with the long binding.
        worker.run_once().await.unwrap();
        assert_eq!(
            caught.load(Ordering::SeqCst),
            1,
            "workflow code caught the error"
        );

        let native = server.native();
        let fail_path = format!("/api/worker/workflow-tasks/{task_id}/fail");
        let complete_path = format!("/api/worker/workflow-tasks/{task_id}/complete");
        assert!(
            !native
                .requests
                .iter()
                .any(|(path, _)| *path == complete_path),
            "the incompatible worker must not complete the original task"
        );
        let failures: Vec<_> = native
            .requests
            .iter()
            .filter(|(path, _)| *path == fail_path)
            .map(|(_, body)| body.clone())
            .collect();
        assert_eq!(failures.len(), 1, "one fenced workflow-task failure");
        let failure = &failures[0];
        assert_eq!(failure["lease_owner"], "incompatible");
        assert_eq!(failure["workflow_task_attempt"], attempt);
        assert_eq!(expected_fault["scope"], "workflow_task");
        assert_eq!(
            failure["failure"]["reason"],
            expected_fault["failure"]["reason"]
        );
        assert!(
            failure["failure"]["sequence"].is_u64(),
            "sequence is an integer"
        );
        assert_eq!(
            failure["failure"]["sequence"],
            expected_fault["failure"]["sequence"]
        );
        let sequence = failure["failure"]["sequence"].as_u64().unwrap() as usize;
        assert_eq!(
            native.history[sequence - 1]["event_type"],
            expected_fault["event"],
            "the sequence names the recorded activity result"
        );
        assert_eq!(native.history[sequence - 1]["sequence"], sequence);
        assert_eq!(
            native.history[sequence - 1]["payload"]["result"]["blob"],
            MAP_KEYS_0_1,
            "Native recorded the golden map byte for byte"
        );
        assert_eq!(
            native.status,
            expected_fault["run_status"].as_str().unwrap()
        );
        assert!(native.result.is_none());
        assert!(!native
            .kinds()
            .iter()
            .any(|kind| kind.starts_with("Workflow") && kind != "WorkflowStarted"));
        // The incompatible worker stops here.
    }

    let mut worker = server.worker("compatible");
    worker.register_workflow(WORKFLOW, |ctx, _input| compatible(ctx));
    register_activity(&mut worker, invocations.clone());
    // The redelivered original task binds the map and starts the timer.
    assert_eq!(worker.run_once().await.unwrap(), 1);
    // The timer fired; the next task completes the same run.
    assert_eq!(worker.run_once().await.unwrap(), 1);

    let native = server.native();
    assert_eq!(expected_recovery["same_run"], true);
    assert_eq!(
        native.status,
        expected_recovery["run_status"].as_str().unwrap()
    );
    assert_eq!(
        native.result.as_ref().unwrap(),
        &json!({"codec": "avro", "blob": MAP_KEYS_0_1}),
        "the recovered map matches the golden frame"
    );
    assert_eq!(
        invocations.load(Ordering::SeqCst),
        expected_recovery["activity_invocations"].as_u64().unwrap() as usize
    );
    assert_eq!(
        native.activity_schedules, 1,
        "the activity was never rescheduled"
    );
    let expected_history: Vec<String> = expected_recovery["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|kind| kind.as_str().unwrap().to_string())
        .collect();
    assert_eq!(native.kinds(), expected_history);
    assert_eq!(
        native
            .kinds()
            .iter()
            .filter(|kind| *kind == "ActivityCompleted")
            .count(),
        1
    );
}
