//! Runs one case of the shared payload decode-recovery corpus
//! (durable-workflow/.github conformance/payloads/payload-decode-recovery-v1.json)
//! against an installed `durable-workflow` crate and a live Native Server.
//!
//! The incompatible worker (or a tampered external object) must fault the
//! workflow task twice, recoverably and fenced, while the run stays open and
//! its committed history is unchanged. A compatible worker (or the restored
//! object) must then complete the same run without repeating settled work, and
//! the completed export must replay offline. One JSON report goes to stdout.
use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{json, ChildWorkflowOptions, Client, Value, Worker, WorkflowContext};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const CORPUS: &str = include_str!("../payload-decode-recovery-v1.json");
/// durable-workflow/.github `conformance/payloads/payload-decode-recovery-v1.json`
/// at 37ad3ee60b2be001adeae8cb07f0ff7c11df7a2f (unchanged through 55eddb71).
const CORPUS_SHA256: &str = "14870e1ce672fe54ff26c3bb57ec6401152bdb019c1385ebc07350cc5d451852";
const MAP_KEYS_0_1: &str = "wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA==";

type Map = BTreeMap<String, String>;

fn golden() -> Map {
    Map::from([("0".into(), "zero".into()), ("1".into(), "one".into())])
}

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"))
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

// --- recording relay ---------------------------------------------------------

#[derive(Clone, Debug)]
struct Exchange {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    request: Vec<u8>,
    status: u16,
    response: Value,
    sent_at: f64,
    received_at: f64,
}

impl Exchange {
    fn body(&self) -> Value {
        serde_json::from_slice(&self.request).unwrap_or(Value::Null)
    }
    fn is_task_failure(&self) -> bool {
        self.path.starts_with("/api/worker/workflow-tasks/") && self.path.ends_with("/fail")
    }
    fn is_task_completion(&self) -> bool {
        self.path.starts_with("/api/worker/workflow-tasks/") && self.path.ends_with("/complete")
    }
}

/// Forwards worker requests to the Server unchanged and records each exchange,
/// so the report carries the exact fenced failure requests and their receipts.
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
                let Ok((mut stream, _)) = listener.accept().await else {
                    continue;
                };
                let origin = origin.clone();
                let recorded = recorded.clone();
                let http = http.clone();
                tokio::spawn(async move {
                    let mut bytes = Vec::new();
                    let (header_end, length) = loop {
                        let mut buffer = [0; 8192];
                        let n = stream.read(&mut buffer).await.unwrap_or(0);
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
                                        .then(|| value.trim().parse::<usize>().unwrap_or(0))
                                })
                                .unwrap_or(0);
                            break (index + 4, length);
                        }
                    };
                    while bytes.len() < header_end + length {
                        let mut buffer = [0; 8192];
                        let n = stream.read(&mut buffer).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        bytes.extend_from_slice(&buffer[..n]);
                    }
                    let head = String::from_utf8_lossy(&bytes[..header_end]).to_string();
                    let mut lines = head.lines();
                    let mut start = lines.next().unwrap_or_default().split_whitespace();
                    let method = start.next().unwrap_or("GET").to_string();
                    let target = start.next().unwrap_or("/").to_string();
                    let body = bytes[header_end..header_end + length].to_vec();
                    let mut request =
                        http.request(method.parse().unwrap(), format!("{origin}{target}"));
                    let mut forwarded = Vec::new();
                    for line in lines {
                        let Some((key, value)) = line.split_once(':') else {
                            continue;
                        };
                        let key = key.trim().to_string();
                        if ["host", "connection", "content-length", "keep-alive"]
                            .contains(&key.to_ascii_lowercase().as_str())
                        {
                            continue;
                        }
                        request = request.header(&key, value.trim());
                        forwarded.push((key, value.trim().to_string()));
                    }
                    let sent_at = now();
                    let Ok(response) = request.body(body.clone()).send().await else {
                        return;
                    };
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
                    let payload = response.bytes().await.unwrap_or_default();
                    let received_at = now();
                    recorded.lock().unwrap().push(Exchange {
                        method,
                        path: target.split('?').next().unwrap_or_default().to_string(),
                        headers: forwarded,
                        request: body,
                        status,
                        response: serde_json::from_slice(&payload).unwrap_or(Value::Null),
                        sent_at,
                        received_at,
                    });
                    let mut reply = format!(
                        "HTTP/1.1 {status} {}\r\n",
                        reqwest::StatusCode::from_u16(status)
                            .ok()
                            .and_then(|s| s.canonical_reason())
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

    fn failures(&self) -> Vec<Exchange> {
        self.exchanges()
            .into_iter()
            .filter(Exchange::is_task_failure)
            .collect()
    }
}

// --- harness state -----------------------------------------------------------

struct Harness {
    origin: String,
    token: String,
    prefix: String,
    http: reqwest::Client,
    control: Client,
    relay: Relay,
    report: Value,
    notes: Vec<String>,
    faults: Vec<Value>,
}

impl Harness {
    async fn new(case: &str) -> Self {
        let origin = env("DW_ENDPOINT");
        let token = env("DW_AUTH_TOKEN");
        let prefix = format!("{}-{}", env("DR_PREFIX"), case.replace('_', "-"));
        let control = client(&origin, &token);
        let relay = Relay::start(origin.clone()).await;
        Self {
            origin,
            token,
            prefix,
            http: reqwest::Client::new(),
            control,
            relay,
            report: json!({"case": case}),
            notes: Vec::new(),
            faults: Vec::new(),
        }
    }

    fn worker(&self, queue: &str, id: &str) -> Worker {
        Worker::new(client(&self.relay.url, &self.token), queue)
            .worker_id(id)
            .poll_timeout(Duration::from_millis(500))
    }

    async fn api(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.origin))
            .bearer_auth(&self.token)
            .header("X-Durable-Workflow-Control-Plane-Version", "2")
            .header("Accept", "application/json");
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.expect("control-plane request");
        let status = response.status().as_u16();
        let body = response.json::<Value>().await.unwrap_or(Value::Null);
        (status, body)
    }

    async fn describe(&self, wid: &str, rid: &str) -> Value {
        self.api(
            reqwest::Method::GET,
            &format!("/api/workflows/{wid}/runs/{rid}"),
            None,
        )
        .await
        .1
    }

    /// The control-plane history keeps recorded external references as
    /// stored, so it stays readable while an external object is tampered.
    async fn events(&self, wid: &str, rid: &str) -> Vec<Value> {
        let (status, body) = self
            .api(
                reqwest::Method::GET,
                &format!("/api/workflows/{wid}/runs/{rid}/history"),
                None,
            )
            .await;
        assert_eq!(status, 200, "history: {body}");
        body["events"].as_array().cloned().unwrap_or_default()
    }

    /// Runs one worker step and snapshots the run description after every new
    /// fenced failure the relay saw, so each fault keeps its own retry view.
    async fn step(&mut self, worker: &Worker, wid: &str, rid: &str) {
        if let Err(error) = worker.run_once().await {
            eprintln!("worker step: {error}");
            self.notes.push(format!("worker step: {error}"));
        }
        let failures = self.relay.failures();
        while self.faults.len() < failures.len() {
            let exchange = &failures[self.faults.len()];
            let description = self.describe(wid, rid).await;
            let body = exchange.body();
            let available_after_response_ms = description["workflow_task_retry"]["available_at"]
                .as_str()
                .and_then(|text| text.parse::<durable_workflow::jiff::Timestamp>().ok())
                .map(|at| ((at.as_millisecond() as f64) - exchange.received_at * 1000.0).round());
            self.faults.push(json!({
                "retry_available_after_response_ms": available_after_response_ms,
                "task_id": exchange.path.trim_start_matches("/api/worker/workflow-tasks/").trim_end_matches("/fail"),
                "workflow_task_attempt": body["workflow_task_attempt"],
                "lease_owner": body["lease_owner"],
                "failure": {
                    "reason": body["failure"]["reason"],
                    "sequence": body["failure"]["sequence"],
                    "codec_error": body["failure"]["codec_error"],
                    "source_codec_error": body["failure"]["source_codec_error"],
                    "type": body["failure"]["type"],
                    "message": body["failure"]["message"],
                },
                "response_status": exchange.status,
                "response": exchange.response,
                "sent_at": exchange.sent_at,
                "received_at": exchange.received_at,
                "run_status": description["status"],
                "workflow_task_retry": description["workflow_task_retry"],
            }));
        }
    }

    /// Drives the incompatible worker until the run reports two fenced faults.
    /// Lets the worker fault twice. `claimed` says whether the events after
    /// `prefix` are the ones that Native records itself when the first task is
    /// claimed. Nothing may follow them.
    async fn fault_twice(
        &mut self,
        worker: &Worker,
        wid: &str,
        rid: &str,
        prefix: &[Value],
        claimed: impl Fn(&[Value]) -> bool,
    ) {
        let mut expected = prefix.to_vec();
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut prefix_preserved = true;
        let mut open = true;
        while self.faults.len() < 2 {
            assert!(
                Instant::now() < deadline,
                "only {} faults observed",
                self.faults.len()
            );
            let before = self.faults.len();
            self.step(worker, wid, rid).await;
            if self.faults.len() > before {
                let events = self.events(wid, rid).await;
                if before == 0 {
                    let added = events.get(prefix.len()..).unwrap_or_default();
                    prefix_preserved &= claimed(added);
                    expected.extend_from_slice(added);
                }
                prefix_preserved &= events == expected;
                open &= !terminal(&self.describe(wid, rid).await);
            }
        }
        let completions = self
            .relay
            .exchanges()
            .iter()
            .filter(|exchange| {
                exchange.is_task_completion()
                    && self.faults.iter().any(|fault| {
                        exchange
                            .path
                            .contains(fault["task_id"].as_str().unwrap_or("-"))
                    })
            })
            .count();
        self.report["incompatible_completions_for_faulted_tasks"] = json!(completions);
        self.report["prefix_preserved_during_faults"] = json!(prefix_preserved);
        self.report["run_open_during_faults"] = json!(open);
        self.stale_fence(wid, rid, &expected).await;
    }

    /// Resubmits the first fault's exact request after the second claim:
    /// Native must refuse the obsolete fence and leave history unchanged.
    async fn stale_fence(&mut self, wid: &str, rid: &str, prefix: &[Value]) {
        let first = self.relay.failures()[0].clone();
        let mut request = self.http.request(
            first.method.parse().unwrap(),
            format!("{}{}", self.origin, first.path),
        );
        for (key, value) in &first.headers {
            request = request.header(key, value);
        }
        let response = request.body(first.request.clone()).send().await.unwrap();
        let status = response.status().as_u16();
        let body = response.json::<Value>().await.unwrap_or(Value::Null);
        let events = self.events(wid, rid).await;
        let description = self.describe(wid, rid).await;
        self.report["stale_fence"] = json!({
            "status": status,
            "reason": body["reason"],
            "recorded": body["recorded"],
            "history_unchanged": events == prefix,
            "consecutive_fault_count_after": description["workflow_task_retry"]["consecutive_fault_count"],
        });
    }

    async fn complete(&mut self, worker: &Worker, wid: &str, rid: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            assert!(Instant::now() < deadline, "run did not finish after repair");
            if let Err(error) = worker.run_once().await {
                self.notes.push(format!("replacement step: {error}"));
            }
            let description = self.describe(wid, rid).await;
            if terminal(&description) {
                return description["status"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
            }
        }
    }

    async fn deregister(&self, id: &str) {
        let _ = self.control.deregister_worker_registration(id).await;
    }

    async fn replay_offline(&mut self, worker: Worker, wid: &str, rid: &str) {
        let export = self
            .control
            .export_workflow_history(wid, rid)
            .await
            .expect("history export");
        self.report["export_schema_version"] = export["schema_version"].clone();
        let history = WorkflowHistory::from_export(export.clone())
            .or_else(|_| WorkflowHistory::from_tracked_export(export, &[]));
        let outcome = match history {
            Ok(history) => match WorkflowEnvironment::from_worker(worker).replay(&history) {
                Ok(report) if report.completed => "pass".to_string(),
                Ok(report) => format!("incomplete: {:?}", report.commands),
                Err(error) => format!("error: {error}"),
            },
            Err(error) => format!("import error: {error}"),
        };
        self.report["offline_replay"] = json!(outcome);
    }

    /// Applies the shared pass conditions and prints the report.
    fn finish(mut self, event: &str, sequence: u64, expected_codec: &str, extra: bool) -> bool {
        let faults = self.faults.clone();
        let mut pass = extra && faults.len() >= 2;
        let mut checks = BTreeMap::new();
        if faults.len() >= 2 {
            let (first, second) = (&faults[0], &faults[1]);
            for fault in [first, second] {
                pass &= fault["failure"]["reason"] == "payload_type_mismatch";
                pass &= fault["failure"]["sequence"].as_u64() == Some(sequence);
                pass &= fault["failure"]["codec_error"] == expected_codec
                    || fault["failure"]["source_codec_error"] == expected_codec;
                pass &= (200..300).contains(&fault["response_status"].as_u64().unwrap_or(0));
                pass &= fault["run_status"] != "completed" && fault["run_status"] != "failed";
            }
            let counts = (
                first["workflow_task_retry"]["consecutive_fault_count"].as_u64(),
                second["workflow_task_retry"]["consecutive_fault_count"].as_u64(),
            );
            checks.insert("fault_counts_1_then_2", counts == (Some(1), Some(2)));
            let distinct = (
                first["task_id"].clone(),
                first["workflow_task_attempt"].clone(),
            ) != (
                second["task_id"].clone(),
                second["workflow_task_attempt"].clone(),
            );
            checks.insert("distinct_fences", distinct);
            let gap = second["sent_at"].as_f64().unwrap() - first["received_at"].as_f64().unwrap();
            self.report["fault_gap_seconds"] = json!((gap * 1000.0).round() / 1000.0);
            checks.insert("backoff_at_least_1s", gap >= 1.0);
        }
        checks.insert(
            "prefix_preserved",
            self.report["prefix_preserved_during_faults"] == true
                && self.report["prefix_preserved_after_repair"] == true,
        );
        checks.insert(
            "run_open_during_faults",
            self.report["run_open_during_faults"] == true,
        );
        checks.insert(
            "no_completion_for_faulted_tasks",
            self.report["incompatible_completions_for_faulted_tasks"] == 0,
        );
        let stale = &self.report["stale_fence"];
        checks.insert(
            "stale_fence_refused",
            stale["status"] == 409
                && stale["recorded"] != true
                && stale["history_unchanged"] == true,
        );
        checks.insert(
            "same_run_completed",
            self.report["final_status"] == "completed",
        );
        checks.insert("offline_replay", self.report["offline_replay"] == "pass");
        for value in checks.values() {
            pass &= *value;
        }
        self.report["fault_event"] = json!(event);
        self.report["fault_sequence"] = json!(sequence);
        self.report["faults"] = json!(faults);
        self.report["checks"] = json!(checks);
        self.report["notes"] = json!(self.notes);
        self.report["pass"] = json!(pass);
        println!("{}", serde_json::to_string_pretty(&self.report).unwrap());
        pass
    }
}

fn client(url: &str, token: &str) -> Client {
    Client::builder(url)
        .namespace("default")
        .timeout(Duration::from_secs(30))
        .token(Some(token.to_string()))
        .build()
        .unwrap()
}

fn terminal(description: &Value) -> bool {
    matches!(
        description["status"].as_str(),
        Some("completed" | "failed" | "cancelled" | "terminated" | "timed_out")
    )
}

fn kind(event: &Value) -> &str {
    event["type"]
        .as_str()
        .or_else(|| event["event_type"].as_str())
        .unwrap_or_default()
}

fn sequence_of(events: &[Value], event_type: &str) -> u64 {
    events
        .iter()
        .find(|event| kind(event) == event_type)
        .and_then(|event| event["sequence"].as_u64())
        .unwrap_or(0)
}

fn count(events: &[Value], event_type: &str) -> usize {
    events
        .iter()
        .filter(|event| kind(event) == event_type)
        .count()
}

fn through(events: &[Value], sequence: u64) -> Vec<Value> {
    events
        .iter()
        .filter(|event| event["sequence"].as_u64().unwrap_or(u64::MAX) <= sequence)
        .cloned()
        .collect()
}

// --- activity_result and external_payload -----------------------------------

const ACTIVITY: &str = "dr.produce";

fn activity_worker(
    h: &Harness,
    queue: &str,
    id: &str,
    flow: &str,
    compatible: bool,
    runs: Arc<AtomicUsize>,
) -> Worker {
    let mut worker = h.worker(queue, id);
    if compatible {
        worker.register_workflow(flow, |ctx: WorkflowContext, _| async move {
            let map: Map = ctx.activity_typed(ACTIVITY, ()).await?;
            ctx.sleep(Duration::from_secs(1)).await?;
            Ok(json!(map))
        });
    } else {
        // The incompatible binding expects a long and catches the error: the
        // task must still fault rather than complete with the fallback.
        worker.register_workflow(flow, |ctx: WorkflowContext, _| async move {
            match ctx.activity_typed::<_, i64>(ACTIVITY, ()).await {
                Ok(value) => Ok(json!(value)),
                Err(error) => Ok(json!(format!("caught: {error}"))),
            }
        });
    }
    worker.register_activity(ACTIVITY, move |_ctx, _input| {
        let runs = runs.clone();
        async move {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(json!(golden()))
        }
    });
    worker
}

async fn activity_case(name: &str, external: bool) -> bool {
    let mut h = Harness::new(name).await;
    let queue = h.prefix.clone();
    let wid = queue.clone();
    let flow = format!("dr.{name}");
    let runs = Arc::new(AtomicUsize::new(0));
    let mut tampered = None;
    if external {
        let (status, body) = h
            .api(
                reqwest::Method::PUT,
                "/api/namespaces/default/external-storage",
                Some(
                    json!({"driver": "local", "enabled": true, "threshold_bytes": 16,
                    "config": {"uri": "file:///external"}}),
                ),
            )
            .await;
        assert!(
            (200..300).contains(&status),
            "external storage: {status} {body}"
        );
    }
    // The external case keeps a compatible binding: the stored object is wrong.
    let a_id = format!("{queue}-a");
    let a = activity_worker(&h, &queue, &a_id, &flow, external, runs.clone());
    a.register().await.unwrap();
    let handle = h
        .control
        .start_workflow(&flow, &queue, &wid, json!([]))
        .await
        .unwrap();
    let rid = handle.run_id.clone().unwrap();
    h.report["workflow_id"] = json!(wid);
    h.report["run_id"] = json!(rid);
    let mut completed = 0;
    let deadline = Instant::now() + Duration::from_secs(60);
    while completed == 0 {
        assert!(Instant::now() < deadline, "activity did not complete");
        h.step(&a, &wid, &rid).await;
        completed = sequence_of(&h.events(&wid, &rid).await, "ActivityCompleted");
    }
    let events = h.events(&wid, &rid).await;
    let prefix = through(&events, completed);
    if external {
        tampered = Some(tamper(&mut h, &events, completed));
    }
    h.fault_twice(&a, &wid, &rid, &prefix, <[Value]>::is_empty)
        .await;
    h.deregister(&a_id).await;
    drop(a);
    if let Some((path, original)) = &tampered {
        std::fs::write(path, original).unwrap();
        h.notes
            .push("restored the original external object bytes".into());
    }
    let b_id = format!("{queue}-b");
    let b = activity_worker(&h, &queue, &b_id, &flow, true, runs.clone());
    b.register().await.unwrap();
    let status = h.complete(&b, &wid, &rid).await;
    h.report["final_status"] = json!(status);
    h.deregister(&b_id).await;
    let final_events = h.events(&wid, &rid).await;
    h.report["prefix_preserved_after_repair"] = json!(through(&final_events, completed) == prefix);
    let result = handle
        .result_selected_run_avro_value(Default::default())
        .await
        .map(|value| durable_workflow::encode_avro_value(&value).map(|frame| frame.blob));
    let result_matches = matches!(&result, Ok(Ok(blob)) if blob == MAP_KEYS_0_1);
    h.report["result_is_map_keys_0_1"] = json!(result_matches);
    h.report["settled_work"] = json!({
        "activity_executions": runs.load(Ordering::SeqCst),
        "activity_scheduled_events": count(&final_events, "ActivityScheduled"),
        "activity_completed_events": count(&final_events, "ActivityCompleted"),
    });
    if external {
        let fetches: Vec<Value> = h
            .relay
            .exchanges()
            .iter()
            .filter(|exchange| exchange.path.starts_with("/api/external-payloads/v1/"))
            .map(|exchange| json!({"status": exchange.status, "reason": exchange.response["reason"]}))
            .collect();
        h.report["external_fetches"] = json!(fetches);
    }
    let replay = activity_worker(
        &h,
        &queue,
        "offline",
        &flow,
        true,
        Arc::new(AtomicUsize::new(0)),
    );
    h.replay_offline(replay, &wid, &rid).await;
    let extra = result_matches
        && runs.load(Ordering::SeqCst) == 1
        && count(&final_events, "ActivityScheduled") == 1;
    let codec = if external {
        "external_payload_integrity_mismatch"
    } else {
        "value_kind_mismatch"
    };
    h.finish("ActivityCompleted", completed, codec, extra)
}

/// Replaces the referenced object in Native's local store with the corpus's
/// same-length `before_repair` bytes when the stored object equals its
/// `after_repair` bytes, returning the original for the repair.
fn tamper(h: &mut Harness, events: &[Value], sequence: u64) -> (PathBuf, Vec<u8>) {
    let event = events
        .iter()
        .find(|event| event["sequence"].as_u64() == Some(sequence))
        .unwrap();
    let reference = find_key(event, "sha256")
        .unwrap_or_else(|| panic!("external reference in ActivityCompleted: {event}"));
    let digest = reference.as_str().unwrap().to_string();
    let root = PathBuf::from(env("DR_EXTERNAL_ROOT"));
    let path = root.join("avro").join(&digest[..2]).join(&digest);
    let original = std::fs::read(&path).unwrap_or_else(|error| panic!("{path:?}: {error}"));
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    let case = corpus["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["id"] == "external_payload")
        .unwrap();
    let after = case["external_object"]["after_repair"].as_str().unwrap();
    let before = case["external_object"]["before_repair"].as_str().unwrap();
    let altered = if original == after.as_bytes() {
        h.notes.push(
            "stored object equals the corpus after_repair bytes; wrote its before_repair bytes"
                .into(),
        );
        before.as_bytes().to_vec()
    } else {
        let mut altered = original.clone();
        let i = altered.len() / 2;
        altered[i] = if altered[i] == b'A' { b'B' } else { b'A' };
        h.notes.push(
            "stored object differs from the corpus bytes; substituted one middle byte".into(),
        );
        altered
    };
    assert_eq!(altered.len(), original.len());
    h.report["external_object"] = json!({
        "reference_sha256": digest,
        "stored_sha256": format!("{:x}", Sha256::digest(&original)),
        "stored_bytes": original.len(),
        "stored_text": String::from_utf8_lossy(&original[..original.len().min(400)]),
        "substituted_sha256": format!("{:x}", Sha256::digest(&altered)),
        "substituted_bytes": altered.len(),
    });
    std::fs::write(&path, &altered).unwrap();
    (path, original)
}

fn find_key<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    match value {
        Value::Object(map) => map
            .get(key)
            .or_else(|| map.values().find_map(|child| find_key(child, key))),
        Value::Array(items) => items.iter().find_map(|child| find_key(child, key)),
        _ => None,
    }
}

// --- signal_input --------------------------------------------------------------

const SIGNAL: &str = "dr.signal.value";

fn signal_worker(h: &Harness, queue: &str, id: &str, flow: &str, compatible: bool) -> Worker {
    let mut worker = h.worker(queue, id);
    if compatible {
        worker.register_workflow(flow, |ctx: WorkflowContext, _| async move {
            let (map,): (Map,) = ctx.wait_signal_as(SIGNAL).await?;
            ctx.sleep(Duration::from_secs(1)).await?;
            Ok(json!(map))
        });
    } else {
        worker.register_workflow(flow, |ctx: WorkflowContext, _| async move {
            match ctx.wait_signal_as::<(i64,)>(SIGNAL).await {
                Ok((value,)) => Ok(json!(value)),
                Err(error) => Ok(json!(format!("caught: {error}"))),
            }
        });
    }
    worker.declare_workflow_signals(flow, &[SIGNAL]).unwrap();
    worker
}

/// Whether `added` is what Native records when it hands out the task for
/// `signal`, and no more: the signal's own `SignalApplied`, then the step of the
/// run's message cursor to it.
fn handed_out(signal: &Value, added: &[Value]) -> bool {
    let [applied, cursor] = added else {
        return false;
    };
    let id = &signal["payload"]["signal_id"];
    let position = &signal["payload"]["command"]["message_sequence"];
    let stream = cursor["payload"]["stream_key"].as_str();
    kind(signal) == "SignalReceived"
        && kind(applied) == "SignalApplied"
        && id.is_string()
        && applied["payload"]["signal_id"] == *id
        && kind(cursor) == "MessageCursorAdvanced"
        && stream.is_some_and(|key| key.starts_with("instance:"))
        && position.is_u64()
        && cursor["payload"]["new_position"] == *position
}

#[test]
fn only_the_signals_own_two_events_may_follow_it() {
    let event = |kind: &str, payload: Value| json!({"event_type": kind, "payload": payload});
    let command = json!({"message_sequence": 3});
    let signal = event(
        "SignalReceived",
        json!({"signal_id": "s", "command": command}),
    );
    let applied = |id: &str| event("SignalApplied", json!({"signal_id": id}));
    let cursor = |stream: &str, position: u64| {
        let payload = json!({"stream_key": stream, "new_position": position});
        event("MessageCursorAdvanced", payload)
    };
    let own = [applied("s"), cursor("instance:w", 3)];
    assert!(handed_out(&signal, &own));
    for wrong in [
        vec![],
        vec![own[0].clone()],
        vec![own[1].clone(), own[0].clone()],
        vec![own[0].clone(), own[1].clone(), applied("s")],
        [own.clone(), own.clone()].concat(),
        vec![applied("other"), own[1].clone()],
        vec![own[0].clone(), cursor("instance:w", 4)],
        vec![own[0].clone(), cursor("orders", 3)],
    ] {
        assert!(!handed_out(&signal, &wrong), "{wrong:?}");
    }
}

async fn signal_case() -> bool {
    let mut h = Harness::new("signal_input").await;
    let queue = h.prefix.clone();
    let wid = queue.clone();
    let flow = "dr.signal_input".to_string();
    let a_id = format!("{queue}-a");
    let a = signal_worker(&h, &queue, &a_id, &flow, false);
    a.register().await.unwrap();
    let handle = h
        .control
        .start_workflow(&flow, &queue, &wid, json!([]))
        .await
        .unwrap();
    let rid = handle.run_id.clone().unwrap();
    h.report["workflow_id"] = json!(wid);
    h.report["run_id"] = json!(rid);
    // Let the first task commit the wait before the signal arrives.
    for _ in 0..6 {
        h.step(&a, &wid, &rid).await;
        if count(&h.events(&wid, &rid).await, "WorkflowStarted") == 1
            && h.relay.exchanges().iter().any(Exchange::is_task_completion)
        {
            break;
        }
    }
    h.control
        .signal_workflow(&wid, SIGNAL, json!([golden()]))
        .await
        .unwrap();
    let events = h.events(&wid, &rid).await;
    let received = sequence_of(&events, "SignalReceived");
    assert_ne!(received, 0, "the signal was not recorded");
    let prefix = through(&events, received);
    let signal = prefix.last().unwrap().clone();
    h.fault_twice(&a, &wid, &rid, &prefix, |added| handed_out(&signal, added))
        .await;
    h.deregister(&a_id).await;
    drop(a);
    let b_id = format!("{queue}-b");
    let b = signal_worker(&h, &queue, &b_id, &flow, true);
    b.register().await.unwrap();
    let status = h.complete(&b, &wid, &rid).await;
    h.report["final_status"] = json!(status);
    h.deregister(&b_id).await;
    let final_events = h.events(&wid, &rid).await;
    h.report["prefix_preserved_after_repair"] = json!(through(&final_events, received) == prefix);
    let result = handle.result_selected_run(Default::default()).await.ok();
    let result_matches = result.as_ref() == Some(&json!(golden()));
    h.report["result"] = json!(result);
    h.report["settled_work"] = json!({
        "signal_received_events": count(&final_events, "SignalReceived"),
    });
    let replay = signal_worker(&h, &queue, "offline", &flow, true);
    h.replay_offline(replay, &wid, &rid).await;
    let extra = result_matches && count(&final_events, "SignalReceived") == 1;
    h.finish("SignalReceived", received, "value_kind_mismatch", extra)
}

// --- update_input --------------------------------------------------------------

const UPDATE: &str = "dr.update.value";

fn update_worker(
    h: &Harness,
    queue: &str,
    id: &str,
    flow: &str,
    compatible: bool,
    applied: Arc<AtomicUsize>,
) -> Worker {
    let mut worker = h.worker(queue, id);
    if compatible {
        worker.register_workflow(flow, |ctx: WorkflowContext, _| async move {
            ctx.sleep(Duration::from_secs(4)).await?;
            let updates: Vec<(BTreeMap<String, i64>,)> = ctx.updates_as(UPDATE)?;
            Ok(json!(updates.first().map(|(record,)| record["Value"])))
        });
        worker.register_update(flow, UPDATE, move |_ctx, arguments| {
            let applied = applied.clone();
            async move {
                applied.fetch_add(1, Ordering::SeqCst);
                Ok(arguments[0]["Value"].clone())
            }
        });
    } else {
        worker.register_workflow(flow, |ctx: WorkflowContext, _| async move {
            ctx.sleep(Duration::from_secs(4)).await?;
            match ctx.updates_as::<(BTreeMap<String, Map>,)>(UPDATE) {
                Ok(updates) => Ok(json!(updates.len())),
                Err(error) => Ok(json!(format!("caught: {error}"))),
            }
        });
        worker.register_update(flow, UPDATE, move |_ctx, _arguments| {
            let applied = applied.clone();
            async move {
                applied.fetch_add(1, Ordering::SeqCst);
                Ok(Value::Null)
            }
        });
    }
    worker
}

async fn update_case() -> bool {
    let mut h = Harness::new("update_input").await;
    let queue = h.prefix.clone();
    let wid = queue.clone();
    let flow = "dr.update_input".to_string();
    let applied = Arc::new(AtomicUsize::new(0));
    // A compatible worker accepts and completes the update before the timer.
    let b1_id = format!("{queue}-b1");
    let b1 = update_worker(&h, &queue, &b1_id, &flow, true, applied.clone());
    b1.register().await.unwrap();
    let handle = h
        .control
        .start_workflow(&flow, &queue, &wid, json!([]))
        .await
        .unwrap();
    let rid = handle.run_id.clone().unwrap();
    h.report["workflow_id"] = json!(wid);
    h.report["run_id"] = json!(rid);
    for _ in 0..10 {
        h.step(&b1, &wid, &rid).await;
        if count(&h.events(&wid, &rid).await, "TimerScheduled") == 1 {
            break;
        }
    }
    let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        b1.run_until(async move {
            let _ = stopped.await;
        })
        .await
    });
    let value = h
        .control
        .update_workflow(
            &wid,
            UPDATE,
            [BTreeMap::from([("Value", i64::MAX)])],
            Some("recorded-input"),
        )
        .await;
    h.report["update_result"] = json!(value.as_ref().map_err(|error| error.to_string()));
    let _ = shutdown.send(());
    let _ = running.await;
    h.deregister(&b1_id).await;
    let events = h.events(&wid, &rid).await;
    let accepted = sequence_of(&events, "UpdateAccepted");
    assert_ne!(accepted, 0, "the update was not accepted");
    assert_eq!(
        count(&events, "UpdateCompleted"),
        1,
        "the update did not complete"
    );
    assert_eq!(
        count(&events, "TimerFired"),
        0,
        "the timer fired before the handoff"
    );
    // Let the timer fire so the incompatible worker cold-replays the update.
    let deadline = Instant::now() + Duration::from_secs(20);
    while count(&h.events(&wid, &rid).await, "TimerFired") == 0 {
        assert!(Instant::now() < deadline, "timer did not fire");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let events = h.events(&wid, &rid).await;
    let committed = events.last().unwrap()["sequence"].as_u64().unwrap();
    let prefix = through(&events, committed);
    h.notes.push(format!(
        "history committed through {committed} before the faults"
    ));
    let a_id = format!("{queue}-a");
    let a = update_worker(&h, &queue, &a_id, &flow, false, applied.clone());
    a.register().await.unwrap();
    h.fault_twice(&a, &wid, &rid, &prefix, <[Value]>::is_empty)
        .await;
    h.deregister(&a_id).await;
    drop(a);
    let b2_id = format!("{queue}-b2");
    let b2 = update_worker(&h, &queue, &b2_id, &flow, true, applied.clone());
    b2.register().await.unwrap();
    let status = h.complete(&b2, &wid, &rid).await;
    h.report["final_status"] = json!(status);
    h.deregister(&b2_id).await;
    let final_events = h.events(&wid, &rid).await;
    h.report["prefix_preserved_after_repair"] = json!(through(&final_events, committed) == prefix);
    let result = handle.result_selected_run(Default::default()).await.ok();
    let result_matches = result.as_ref() == Some(&json!(i64::MAX));
    h.report["result"] = json!(result);
    h.report["settled_work"] = json!({
        "update_accepted_events": count(&final_events, "UpdateAccepted"),
        "update_completed_events": count(&final_events, "UpdateCompleted"),
        "update_handler_calls": applied.load(Ordering::SeqCst),
    });
    let replay = update_worker(
        &h,
        &queue,
        "offline",
        &flow,
        true,
        Arc::new(AtomicUsize::new(0)),
    );
    h.replay_offline(replay, &wid, &rid).await;
    let extra = result_matches
        && count(&final_events, "UpdateAccepted") == 1
        && count(&final_events, "UpdateCompleted") == 1
        && applied.load(Ordering::SeqCst) == 1;
    h.finish("UpdateAccepted", accepted, "value_kind_mismatch", extra)
}

// --- child_result --------------------------------------------------------------

fn child_worker(
    h: &Harness,
    queue: &str,
    id: &str,
    parent: &str,
    leaf: &str,
    compatible: bool,
    runs: Arc<AtomicUsize>,
) -> Worker {
    let mut worker = h.worker(queue, id);
    let leaf_type = leaf.to_string();
    let child_queue = queue.to_string();
    if compatible {
        worker.register_workflow(parent, move |ctx: WorkflowContext, _| {
            let (leaf_type, child_queue) = (leaf_type.clone(), child_queue.clone());
            async move {
                let map: Map = ctx
                    .start_child_workflow_typed(
                        leaf_type,
                        ChildWorkflowOptions::new(child_queue),
                        (),
                    )
                    .await?;
                ctx.sleep(Duration::from_secs(1)).await?;
                Ok(json!(map))
            }
        });
    } else {
        worker.register_workflow(parent, move |ctx: WorkflowContext, _| {
            let (leaf_type, child_queue) = (leaf_type.clone(), child_queue.clone());
            async move {
                match ctx
                    .start_child_workflow_typed::<_, i64>(
                        leaf_type,
                        ChildWorkflowOptions::new(child_queue),
                        (),
                    )
                    .await
                {
                    Ok(value) => Ok(json!(value)),
                    Err(error) => Ok(json!(format!("caught: {error}"))),
                }
            }
        });
    }
    worker.register_workflow(leaf, move |_ctx: WorkflowContext, _| {
        let runs = runs.clone();
        async move {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(json!(golden()))
        }
    });
    worker
}

async fn child_case() -> bool {
    let mut h = Harness::new("child_result").await;
    let queue = h.prefix.clone();
    let wid = queue.clone();
    let (parent, leaf) = ("dr.child_result.parent", "dr.child_result.leaf");
    let runs = Arc::new(AtomicUsize::new(0));
    let a_id = format!("{queue}-a");
    let a = child_worker(&h, &queue, &a_id, parent, leaf, false, runs.clone());
    a.register().await.unwrap();
    let handle = h
        .control
        .start_workflow(parent, &queue, &wid, json!([]))
        .await
        .unwrap();
    let rid = handle.run_id.clone().unwrap();
    h.report["workflow_id"] = json!(wid);
    h.report["run_id"] = json!(rid);
    let mut completed;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        completed = sequence_of(&h.events(&wid, &rid).await, "ChildRunCompleted");
        if completed != 0 {
            break;
        }
        assert!(Instant::now() < deadline, "child did not complete");
        h.step(&a, &wid, &rid).await;
    }
    let events = h.events(&wid, &rid).await;
    let prefix = through(&events, completed);
    h.fault_twice(&a, &wid, &rid, &prefix, <[Value]>::is_empty)
        .await;
    h.deregister(&a_id).await;
    drop(a);
    let b_id = format!("{queue}-b");
    let b = child_worker(&h, &queue, &b_id, parent, leaf, true, runs.clone());
    b.register().await.unwrap();
    let status = h.complete(&b, &wid, &rid).await;
    h.report["final_status"] = json!(status);
    h.deregister(&b_id).await;
    let final_events = h.events(&wid, &rid).await;
    h.report["prefix_preserved_after_repair"] = json!(through(&final_events, completed) == prefix);
    let result = handle.result_selected_run(Default::default()).await.ok();
    let result_matches = result.as_ref() == Some(&json!(golden()));
    h.report["result"] = json!(result);
    h.report["settled_work"] = json!({
        "child_scheduled_events": count(&final_events, "ChildWorkflowScheduled"),
        "child_started_events": count(&final_events, "ChildRunStarted"),
        "leaf_executions": runs.load(Ordering::SeqCst),
    });
    let replay = child_worker(
        &h,
        &queue,
        "offline",
        parent,
        leaf,
        true,
        Arc::new(AtomicUsize::new(0)),
    );
    h.replay_offline(replay, &wid, &rid).await;
    let extra = result_matches
        && count(&final_events, "ChildWorkflowScheduled") == 1
        && count(&final_events, "ChildRunStarted") == 1
        && runs.load(Ordering::SeqCst) == 1;
    h.finish("ChildRunCompleted", completed, "value_kind_mismatch", extra)
}

#[tokio::main]
async fn main() {
    assert_eq!(
        format!("{:x}", Sha256::digest(CORPUS.as_bytes())),
        CORPUS_SHA256
    );
    let case = std::env::args().nth(1).expect("case name");
    let run = async {
        match case.as_str() {
            "activity_result" => activity_case("activity_result", false).await,
            "external_payload" => activity_case("external_payload", true).await,
            "signal_input" => signal_case().await,
            "update_input" => update_case().await,
            "child_result" => child_case().await,
            other => panic!("unknown case {other}"),
        }
    };
    let pass = tokio::time::timeout(Duration::from_secs(300), run)
        .await
        .expect("case timed out");
    std::process::exit(if pass { 0 } else { 1 });
}
