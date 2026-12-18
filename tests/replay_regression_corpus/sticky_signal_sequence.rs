//! sdk-rust#589 / server#1878: a worker's `SignalReceived` gains
//! `workflow_sequence` once the view holds the signal's application
//! (`docs/contracts/signal-received-late-sequence.md`), but a sticky history
//! suffix starts after the events the worker already caches. A cached receipt
//! keeps its earlier form unless the worker brings it up to date.
//!
//! One sticky worker claims the run's tasks in turn: the start cold, then the
//! signal task, an update and the activity resume as sticky suffixes. Cold
//! workers replay the same tasks from full history. An update handler reads
//! the committed signals' `workflow_sequence` (`QuerySignal`), so a stale
//! cached receipt changes the update's result.
//!
//! - `declared`: `wait_signal` applies the signal; Native records the
//!   `SignalApplied` with the wait's `sequence`.
//! - `condition`: an undeclared signal consumed by a condition wait; Native
//!   records `ConditionWaitSatisfied` naming it and no `SignalApplied`.
//! - `unnamed`: the condition wait's application records no event naming the
//!   signal (an ordered condition wait). The sticky worker cannot bring the
//!   receipt up to date and reads authoritative history instead.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.sticky-late-signal-sequence";
const WORKER_ID: &str = "sticky-sequence-worker";
const FINGERPRINT: &str = "sha256:nudged-v1";

fn envelope(value: Value) -> Value {
    serde_json::to_value(encode_payload(&value, DEFAULT_CODEC).expect("encode corpus payload"))
        .expect("serialize corpus payload")
}

fn event(sequence: u64, event_type: &str, payload: Value) -> Value {
    json!({"sequence": sequence, "event_type": event_type, "payload": payload})
}

/// The run's history as a worker reads it through `last`. Once the view holds
/// the signal's application, Native adds `workflow_sequence` to its receipt.
fn history(variant: &str, last: u64) -> Vec<Value> {
    let applied = last >= 5;
    let mut received = json!({"signal_id": "signal-1", "workflow_command_id": "command-1",
        "signal_name": "nudge", "arguments": envelope(json!(["go"]))});
    if applied {
        received["workflow_sequence"] = json!(1);
    }
    let condition = json!({"sequence": 1, "condition_wait_id": "wait-1",
        "condition_wait_occurrence_id": "rust:condition-wait:0", "condition_key": "nudged",
        "condition_definition_fingerprint": FINGERPRINT});
    let mut satisfied = condition.clone();
    if variant == "condition" {
        satisfied["workflow_signal_id"] = json!("signal-1");
        satisfied["signal_name"] = json!("nudge");
    }
    let (opened, application) = match variant {
        "declared" => (
            event(
                2,
                "SignalWaitOpened",
                json!({"sequence": 1, "signal_name": "nudge", "signal_wait_id": "wait-1"}),
            ),
            event(
                5,
                "SignalApplied",
                json!({"sequence": 1, "signal_name": "nudge", "signal_wait_id": "wait-1",
                    "signal_id": "signal-1", "workflow_command_id": "command-1",
                    "value": envelope(json!("go"))}),
            ),
        ),
        _ => (
            event(2, "ConditionWaitOpened", condition),
            event(5, "ConditionWaitSatisfied", satisfied),
        ),
    };
    let events = vec![
        event(
            1,
            "WorkflowStarted",
            json!({"workflow_type": WORKFLOW_TYPE}),
        ),
        opened,
        event(3, "SignalReceived", received),
        event(
            4,
            "MessageCursorAdvanced",
            json!({"stream_key": "instance:workflow", "previous_position": 0, "new_position": 1}),
        ),
        application,
        event(
            6,
            "ActivityScheduled",
            json!({"sequence": 2, "activity_type": "work", "activity_execution_id": "a1"}),
        ),
        event(
            7,
            "UpdateAccepted",
            json!({"update_id": "update-1", "update_name": "receipts",
                "workflow_command_id": "update-command-1", "arguments": envelope(json!([]))}),
        ),
        event(
            8,
            "UpdateCompleted",
            json!({"update_id": "update-1", "update_name": "receipts",
                "workflow_command_id": "update-command-1", "result": envelope(json!([]))}),
        ),
        event(
            9,
            "ActivityCompleted",
            json!({"sequence": 2, "activity_type": "work", "activity_execution_id": "a1",
                "result": envelope(json!("done"))}),
        ),
    ];
    events.into_iter().take(last as usize).collect()
}

#[derive(Clone)]
struct Task {
    id: &'static str,
    after: u64,
    last: u64,
    extra: Value,
}

fn signal_task() -> Value {
    json!({"resume_source_kind": "workflow_signal", "resume_source_id": "signal-1",
        "workflow_signal_id": "signal-1", "workflow_command_id": "command-1", "signal_name": "nudge"})
}

fn update_task() -> Value {
    json!({"resume_source_kind": "workflow_update", "workflow_update_id": "update-1",
        "update_name": "receipts", "workflow_command_id": "update-command-1"})
}

fn wire(variant: &str, task: &Task) -> Value {
    let full = history(variant, task.last);
    let mut wire = json!({"task_id": task.id, "workflow_id": "workflow", "run_id": "run",
        "workflow_type": WORKFLOW_TYPE, "payload_codec": DEFAULT_CODEC,
        "arguments": envelope(json!([])), "workflow_task_attempt": 1, "lease_owner": WORKER_ID,
        "history_events": full[task.after as usize..], "total_history_events": task.last,
        "last_history_sequence": task.last, "next_history_page_token": null,
        "sticky_replay_mode": if task.after > 0 { "sticky_hit_expected" } else { "cold_replay" }});
    if task.after > 0 {
        wire["history_after_sequence"] = json!(task.after);
        wire["history_last_sequence"] = json!(task.last);
    }
    for (field, value) in task.extra.as_object().into_iter().flatten() {
        wire[field] = value.clone();
    }
    wire
}

#[derive(Default)]
struct Served {
    polls: usize,
    fetches: usize,
    completions: BTreeMap<String, Vec<Value>>,
}

/// A stand-in for Native's worker routes that hands out `tasks` in order.
struct ScenarioServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    served: Arc<Mutex<Served>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl ScenarioServer {
    fn start(variant: &'static str, tasks: Vec<Task>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind sticky scenario server");
        listener
            .set_nonblocking(true)
            .expect("configure sticky scenario listener");
        let addr = listener.local_addr().expect("sticky scenario address");
        let stop = Arc::new(AtomicBool::new(false));
        let served = Arc::new(Mutex::new(Served::default()));
        let (server_stop, server_served) = (Arc::clone(&stop), Arc::clone(&served));
        let thread = thread::spawn(move || {
            while !server_stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        respond(&mut stream, variant, &tasks, &server_served);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            stop,
            served,
            thread: Some(thread),
        }
    }
}

impl Drop for ScenarioServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(thread) = self.thread.take() {
            thread.join().expect("join sticky scenario server");
        }
    }
}

fn respond(stream: &mut TcpStream, variant: &str, tasks: &[Task], served: &Mutex<Served>) {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    let mut request = Vec::new();
    let mut buffer = [0_u8; 8192];
    while !request_is_complete(&request) {
        match stream.read(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(read) => request.extend_from_slice(&buffer[..read]),
        }
    }
    let request = String::from_utf8_lossy(&request);
    let path = request
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default()
        .to_string();
    let body: Value = request
        .split_once("\r\n\r\n")
        .and_then(|(_, body)| serde_json::from_str(body).ok())
        .unwrap_or(Value::Null);
    let mut served = served.lock().expect("sticky scenario state");
    let current = served
        .polls
        .checked_sub(1)
        .and_then(|index| tasks.get(index));
    let reply = match path.as_str() {
        "/api/worker/register" => json!({
            "worker_id": body["worker_id"], "namespace": "default",
            "task_queue": body["task_queue"], "build_id": body["build_id"], "registered": true,
            "protocol_version": "1.18", "heartbeat_interval_seconds": 3600,
            "capabilities": body["capabilities"], "capability_manifest": body["capability_manifest"],
            "server_capabilities": {"sticky_execution": {"supported": true},
                "sticky_history_suffix": {"supported": true, "version": 1}}}),
        "/api/worker/workflow-tasks/poll" => {
            let task = tasks.get(served.polls).map(|task| wire(variant, task));
            served.polls += 1;
            json!({"task": task})
        }
        "/api/worker/activity-tasks/poll" => json!({"task": null}),
        path if path.ends_with("/history") => {
            // An authoritative read: the whole history at the claim's cut.
            served.fetches += 1;
            let task = current.expect("history read outside a claim");
            let events = history(variant, task.last);
            json!({"task_id": task.id, "workflow_task_attempt": 1, "history_events": events,
                "total_history_events": task.last, "next_history_page_token": null})
        }
        path if path.ends_with("/complete") => {
            let task = current.expect("completion outside a claim");
            let commands = body["commands"].as_array().cloned().unwrap_or_default();
            served.completions.insert(task.id.to_string(), commands);
            json!({})
        }
        path if path.ends_with("/heartbeat") => json!({"task_id": current.map(|task| task.id),
            "workflow_task_attempt": 1, "lease_owner": WORKER_ID, "renewed": true, "reason": null,
            "task_status": "leased", "run_status": "running",
            "lease_expires_at": "2099-01-01T00:00:00Z", "cancellation_request": null}),
        "/api/cluster/info" => json!({"limits": {"max_payload_bytes": 2097152}}),
        _ => json!({"message": "not found"}),
    };
    drop(served);
    let reply = reply.to_string();
    let status = if reply.contains("\"not found\"") {
        "404 Not Found"
    } else {
        "200 OK"
    };
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
        reply.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

fn register(worker: &mut Worker, variant: &str) {
    if variant == "declared" {
        worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
            let nudge = ctx.wait_signal("nudge").await?;
            ctx.activity("work", json!([])).await?;
            Ok(json!({"nudge": nudge, "nudges": ctx.signals("nudge")?}))
        });
    } else {
        worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
            let predicate = ctx.clone();
            ctx.wait_condition(
                ConditionWaitOptions::new("nudged", FINGERPRINT),
                move || Ok(!predicate.signals("nudge")?.is_empty()),
            )
            .await?;
            ctx.activity("work", json!([])).await?;
            Ok(json!({"nudges": ctx.signals("nudge")?}))
        });
    }
    worker.register_update(WORKFLOW_TYPE, "receipts", |ctx, _arguments| async move {
        Ok(json!(ctx
            .signal_events()
            .iter()
            .map(
                |signal| json!({"name": signal.name, "workflow_sequence": signal.workflow_sequence})
            )
            .collect::<Vec<_>>()))
    });
}

/// One worker claims each task in turn and completes it.
async fn run_worker(
    variant: &'static str,
    tasks: Vec<Task>,
) -> Result<(BTreeMap<String, Value>, usize, Value), String> {
    let count = tasks.len();
    let server = ScenarioServer::start(variant, tasks);
    let client = Client::builder(format!("http://{}", server.addr))
        .timeout(Duration::from_secs(2))
        .build()
        .map_err(|error| error.to_string())?;
    let mut worker = Worker::new(client, "sticky-sequence")
        .worker_id(WORKER_ID)
        .poll_timeout(Duration::from_millis(10))
        .build_id("sticky-sequence-build")
        .sticky_cache(StickyCacheOptions::new(4))
        .map_err(|error| error.to_string())?;
    register(&mut worker, variant);
    worker.register().await.map_err(|error| error.to_string())?;
    for index in 0..count {
        let handled = worker
            .run_once()
            .await
            .map_err(|error| format!("task {index}: {error}"))?;
        if handled != 1 {
            return Err(format!("task {index} handled {handled} tasks"));
        }
    }
    let served = server.served.lock().expect("sticky scenario state");
    let mut completions = BTreeMap::new();
    for (task, commands) in &served.completions {
        let commands = commands
            .iter()
            .map(normalize_command)
            .collect::<Result<Vec<_>, _>>()?;
        completions.insert(task.clone(), Value::Array(commands));
    }
    let metrics = serde_json::to_value(
        worker
            .sticky_cache_metrics()
            .map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())?;
    Ok((completions, served.fetches, metrics))
}

/// The sticky worker's last two completions and a cold worker's completions of
/// the same claims.
pub(super) async fn run(variant: &'static str) -> Result<Value, String> {
    let sticky_tasks = vec![
        Task {
            id: "start",
            after: 0,
            last: 1,
            extra: json!({}),
        },
        Task {
            id: "signal",
            after: 1,
            last: 3,
            extra: signal_task(),
        },
        Task {
            id: "update",
            after: 3,
            last: 7,
            extra: update_task(),
        },
        Task {
            id: "resume",
            after: 7,
            last: 9,
            extra: json!({}),
        },
    ];
    let (sticky, fetches, metrics) = run_worker(variant, sticky_tasks.clone()).await?;
    let mut cold = BTreeMap::new();
    for task in &sticky_tasks[2..] {
        let cold_task = Task {
            after: 0,
            ..task.clone()
        };
        let (completions, _, _) = run_worker(variant, vec![cold_task]).await?;
        cold.extend(completions);
    }
    Ok(json!({
        "sticky": {"update": sticky["update"], "resume": sticky["resume"]},
        "cold": {"update": cold["update"], "resume": cold["resume"]},
        "cold_replay_matches": sticky["update"] == cold["update"] && sticky["resume"] == cold["resume"],
        "authoritative_fetches": fetches,
        "sticky_cache_metrics": metrics,
    }))
}

pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let variant = match fixture["workflow"]["variant"].as_str() {
        Some("declared") => "declared",
        Some("condition") => "condition",
        Some("unnamed") => "unnamed",
        other => return Err(format!("unknown sticky signal sequence variant {other:?}")),
    };
    let observed = run(variant).await?;
    fixture_matches(
        &fixture["command_sequence"],
        &observed["sticky"]["resume"],
        "sticky late signal sequence command_sequence",
    )?;
    fixture_matches(
        &fixture["expected"],
        &observed,
        "sticky late signal sequence",
    )?;
    Ok(observed)
}

#[tokio::test]
async fn sticky_replay_observes_the_signals_a_cold_replay_observes() {
    for variant in ["declared", "condition", "unnamed"] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "tests/fixtures/replay-regressions/sticky-late-signal-sequence-{variant}.json"
        ));
        let fixture: Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("read fixture"))
                .expect("parse fixture");
        execute_fixture(&fixture)
            .await
            .unwrap_or_else(|error| panic!("{variant}: {error}"));
    }
}
