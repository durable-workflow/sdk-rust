//! A managed worker retries idempotent workflow-task control requests
//! (`prepare`, `deliver`, `open`, `deliver-cancellation`, and `checkpoint`)
//! when the first connection never answers (sdk-rust#663).

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

type Handler = Arc<dyn Fn(&str, &str, usize) -> Option<(&'static str, String)> + Send + Sync>;

struct HangingServer {
    base_url: String,
    requests: Arc<Mutex<Vec<(String, String)>>>,
    release: Arc<Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl HangingServer {
    async fn start(hang_suffix: &'static str, handler: Handler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let requests = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let counts = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
        let release = Arc::new(Notify::new());
        let recorded = Arc::clone(&requests);
        let release_connections = Arc::clone(&release);
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let recorded = Arc::clone(&recorded);
                let counts = Arc::clone(&counts);
                let handler = Arc::clone(&handler);
                let release = Arc::clone(&release_connections);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0_u8; 4096];
                    loop {
                        let Ok(read) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..read]);
                        if mock_request_is_complete(&buf) {
                            break;
                        }
                    }
                    let text = String::from_utf8_lossy(&buf);
                    let path = text
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or_default()
                        .to_owned();
                    let body = text
                        .split_once("\r\n\r\n")
                        .map(|(_, body)| body)
                        .unwrap_or_default()
                        .to_owned();
                    recorded.lock().unwrap().push((path.clone(), body.clone()));
                    let number = {
                        let mut counts = counts.lock().unwrap();
                        let entry = counts.entry(path.clone()).or_insert(0);
                        *entry += 1;
                        *entry
                    };
                    if path.ends_with(hang_suffix) && number == 1 {
                        // Hold the connection open without answering, as a dead TCP peer does.
                        release.notified().await;
                        return;
                    }
                    let (status, response_body) = if path.ends_with("/cluster/info") {
                        ("200 OK", "{}".to_owned())
                    } else {
                        handler(&path, &body, number)
                            .unwrap_or_else(|| ("404 Not Found", json!({"path": path}).to_string()))
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response_body}",
                        response_body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self {
            base_url: format!("http://{addr}"),
            requests,
            release,
            task,
        }
    }

    fn count(&self, suffix: &str) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(path, _)| path.ends_with(suffix))
            .count()
    }
}

impl Drop for HangingServer {
    fn drop(&mut self) {
        self.release.notify_waiters();
        self.task.abort();
    }
}

fn fast_worker(base_url: &str, namespace: &str) -> Worker {
    let client = Client::builder(base_url)
        .namespace(namespace)
        .worker_token(Some("worker-only".into()))
        .build()
        .expect("client");
    Worker::new(client, "queue")
        .worker_id("original")
        .poll_timeout(Duration::ZERO)
        .retry_policy(WorkerRetryPolicy {
            max_retries: 3,
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(50),
        })
        .with_storage_admission(Arc::new(AtomicBool::new(false)))
}

fn future_lease() -> (String, String) {
    let now = crate::wire_time::now().unwrap();
    let end = now + jiff::SignedDuration::from_secs(60);
    (
        crate::wire_time::format_micros(now),
        crate::wire_time::format_micros(end),
    )
}

fn scope_fixture_handler() -> Handler {
    let raw = include_str!("../../tests/fixtures/committed-scope-delivery.json");
    let all: Value =
        serde_json::from_str(&raw.replace("2026-10-04", "2029-10-04")).expect("scope fixture");
    let mut source = all["unshielded"].clone();
    if let Some(events) = source["history"].as_array_mut() {
        for event in events {
            if event["event_type"] == "CancellationScopeDelivered" {
                event["payload"]["wait_cancellations"] = json!([]);
            }
        }
    }
    Arc::new(move |path: &str, body: &str, _number: usize| {
        let (now, lease_end) = future_lease();
        let events = source["history"].as_array().unwrap();
        let prep_pos = events
            .iter()
            .position(|row| row["event_type"] == "CancellationScopeDeliveryPrepared")
            .unwrap();
        let prepared = events[prep_pos].clone();
        let delivered = events
            .iter()
            .find(|row| row["event_type"] == "CancellationScopeDelivered")
            .unwrap()
            .clone();
        if path.ends_with("/poll") {
            return Some((
                "200 OK",
                json!({
                    "protocol_version": "1.20",
                    "server_time": now,
                    "task": {
                        "task_id": "task/one",
                        "run_id": source["task"]["run_id"],
                        "workflow_id": source["task"]["workflow_id"],
                        "workflow_type": "scope",
                        "lease_owner": "original",
                        "lease_expires_at": lease_end,
                        "workflow_task_attempt": 4,
                        "payload_codec": DEFAULT_CODEC,
                        "history_events": events[..prep_pos].to_vec(),
                    }
                })
                .to_string(),
            ));
        }
        if path.ends_with("/complete") {
            return Some(("200 OK", "{}".into()));
        }
        let delivering =
            path.ends_with("/deliver") || (path.ends_with("/history") && body.contains("deliver-"));
        if path.ends_with("/prepare") || path.ends_with("/deliver") {
            let mut result = prepared["payload"].clone();
            result["task_id"] = json!("task/one");
            result["lease_owner"] = json!("original");
            result["workflow_task_attempt"] = json!(4);
            result["prepared"] = json!(true);
            result["delivered"] = json!(delivering);
            result["claim_released"] = json!(false);
            result["created_task_ids"] = json!([]);
            result["reason"] = Value::Null;
            result["preparation_history_event_id"] = prepared["id"].clone();
            result["history_event_id"] = if delivering {
                delivered["id"].clone()
            } else {
                prepared["id"].clone()
            };
            if delivering {
                result["wait_cancellations"] = json!([]);
            }
            result["history_refresh_page_token"] = json!(if delivering {
                "deliver-start"
            } else {
                "prepare-start"
            });
            return Some(("200 OK", result.to_string()));
        }
        if path.ends_with("/history") {
            let mut slice = events.clone();
            if !delivering {
                slice.pop();
            }
            return Some((
                "200 OK",
                json!({
                    "task_id": "task/one",
                    "workflow_task_attempt": 4,
                    "history_events": slice,
                    "next_history_page_token": Value::Null,
                })
                .to_string(),
            ));
        }
        None
    })
}

async fn run_scope_cleanup_with_hung(hang_suffix: &'static str) {
    let server = HangingServer::start(hang_suffix, scope_fixture_handler()).await;
    let cleanup = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&cleanup);
    let mut worker = fast_worker(&server.base_url, "sdk-scope-fixture");
    worker.register_workflow("scope", move |ctx, _| {
        let observed = Arc::clone(&observed);
        async move {
            ctx.cancellation_scope(false, move |outer| async move {
                outer
                    .cancellation_scope(false, move |inner| async move {
                        match inner.sleep(Duration::from_secs(3600)).await {
                            Err(Error::CancellationScopeRequested(_)) => {
                                observed.fetch_add(1, Ordering::SeqCst);
                                let _shield = inner.cancellation_shield()?;
                                inner.sleep(Duration::from_secs(1)).await?;
                                Ok(Value::Null)
                            }
                            Err(error) => Err(error),
                            Ok(()) => panic!("cancelled timer cannot complete ordinarily"),
                        }
                    })
                    .await
            })
            .await
        }
    });

    assert_eq!(
        worker.poll_workflow_once().await.unwrap(),
        ManagedPollOutcome::Handled
    );
    assert_eq!(cleanup.load(Ordering::SeqCst), 1);
    assert_eq!(server.count(hang_suffix), 2);
    assert_eq!(server.count("/complete"), 1);
}

#[tokio::test]
async fn unanswered_scope_prepare_is_retried_and_runs_cleanup() {
    run_scope_cleanup_with_hung("/cancellation-scopes/prepare").await;
}

#[tokio::test]
async fn unanswered_scope_deliver_is_retried_and_runs_cleanup() {
    run_scope_cleanup_with_hung("/cancellation-scopes/deliver").await;
}

#[tokio::test]
async fn unanswered_scope_open_is_retried_and_completes_task() {
    let handler: Handler = Arc::new(|path: &str, _body: &str, _number: usize| {
        let (now, lease_end) = future_lease();
        let started = json!({
            "id": "evt-start",
            "sequence": 1,
            "namespace": "tenant",
            "event_type": "WorkflowStarted",
            "payload": {},
        });
        let opened = json!({
            "id": "evt-scope-1",
            "sequence": 2,
            "namespace": "tenant",
            "event_type": "CancellationScopeOpened",
            "payload": {
                "schema": "durable-workflow.cancellation-scope/v1",
                "workflow_run_id": "run-open",
                "sequence": 1,
                "scope_id": "scope-one",
                "parent_scope_id": "root",
                "shield_parent": false,
            },
        });
        if path.ends_with("/poll") {
            return Some((
                "200 OK",
                json!({
                    "protocol_version": "1.20",
                    "server_time": now,
                    "task": {
                        "task_id": "task-open",
                        "run_id": "run-open",
                        "workflow_id": "wf-open",
                        "workflow_type": "open-scope",
                        "lease_owner": "original",
                        "lease_expires_at": lease_end,
                        "workflow_task_attempt": 1,
                        "payload_codec": DEFAULT_CODEC,
                        "history_events": [started],
                    }
                })
                .to_string(),
            ));
        }
        if path.ends_with("/cancellation-scopes/open") {
            return Some((
                "200 OK",
                json!({
                    "task_id": "task-open",
                    "workflow_run_id": "run-open",
                    "lease_owner": "original",
                    "workflow_task_attempt": 1,
                    "sequence": 1,
                    "scope_id": "scope-one",
                    "parent_scope_id": "root",
                    "shield_parent": false,
                    "opened": true,
                    "duplicate": false,
                    "claim_released": false,
                    "created_task_ids": [],
                    "reason": Value::Null,
                    "history_event_id": "evt-scope-1",
                    "history_refresh_page_token": "open-token",
                })
                .to_string(),
            ));
        }
        if path.ends_with("/history") {
            return Some((
                "200 OK",
                json!({
                    "task_id": "task-open",
                    "workflow_task_attempt": 1,
                    "history_events": [started, opened],
                    "next_history_page_token": Value::Null,
                })
                .to_string(),
            ));
        }
        if path.ends_with("/complete") {
            return Some(("200 OK", "{}".into()));
        }
        None
    });

    let server = HangingServer::start("/cancellation-scopes/open", handler).await;
    let mut worker = fast_worker(&server.base_url, "tenant");
    worker.register_workflow("open-scope", |ctx, _| async move {
        ctx.cancellation_scope(false, |_scope| async move { Ok(json!("opened")) })
            .await
    });

    assert_eq!(
        worker.poll_workflow_once().await.unwrap(),
        ManagedPollOutcome::Handled
    );
    assert_eq!(server.count("/cancellation-scopes/open"), 2);
    assert_eq!(server.count("/complete"), 1);
}

#[tokio::test]
async fn unanswered_deliver_cancellation_is_retried_and_runs_cleanup() {
    let delivered_flag = Arc::new(AtomicBool::new(false));
    let delivered_flag_handler = Arc::clone(&delivered_flag);
    let (now, lease_end) = future_lease();
    let cleanup_deadline = crate::wire_time::format_micros(
        crate::wire_time::now().unwrap() + jiff::SignedDuration::from_secs(300),
    );
    let handler: Handler = Arc::new(move |path: &str, _body: &str, _number: usize| {
        let context = json!({
            "schema": "durable-workflow.cancellation-context/v1",
            "request_id": "req-1",
            "root_request_id": "req-1",
            "root_workflow_instance_id": "wf-cancel",
            "root_workflow_run_id": "run-cancel",
            "parent_request_id": Value::Null,
            "reason": "stop",
            "requester": {"type": "operator", "id": "op-1", "label": "Operator"},
            "source": "control_plane",
            "requested_at": now,
            "cleanup_deadline_at": cleanup_deadline,
            "lineage": [{
                "request_id": "req-1",
                "workflow_instance_id": "wf-cancel",
                "workflow_run_id": "run-cancel",
            }],
        });
        let request_event = json!({
            "id": "evt-req",
            "sequence": 2,
            "namespace": "tenant",
            "event_type": "CooperativeCancellationRequested",
            "recorded_at": now,
            "payload": {
                "workflow_command_id": "req-1",
                "workflow_instance_id": "wf-cancel",
                "workflow_run_id": "run-cancel",
                "reason": "stop",
                "cleanup_deadline_at": cleanup_deadline,
                "cancellation": context,
            },
        });
        let delivery_event = json!({
            "id": "evt-del",
            "sequence": 3,
            "namespace": "tenant",
            "event_type": "CooperativeCancellationDelivered",
            "recorded_at": now,
            "payload": {
                "workflow_command_id": "req-1",
                "workflow_run_id": "run-cancel",
                "sequence": 1,
                "call_kind": "timer",
                "sequence_span": 1,
                "operation_sequence": Value::Null,
                "operation_sequence_span": 1,
                "cancellation": context,
            },
        });
        let started = json!({
            "id": "evt-start",
            "sequence": 1,
            "namespace": "tenant",
            "event_type": "WorkflowStarted",
            "payload": {},
        });
        if path.ends_with("/poll") {
            return Some((
                "200 OK",
                json!({
                    "protocol_version": "1.20",
                    "server_time": now,
                    "task": {
                        "task_id": "task-cancel",
                        "run_id": "run-cancel",
                        "workflow_id": "wf-cancel",
                        "workflow_type": "cancel-run",
                        "lease_owner": "original",
                        "lease_expires_at": lease_end,
                        "workflow_task_attempt": 1,
                        "payload_codec": DEFAULT_CODEC,
                        "history_events": [started, request_event],
                        "cancel_requested": true,
                        "cancellation_request": {
                            "request_id": "req-1",
                            "reason": "stop",
                            "requested_at": now,
                            "cleanup_deadline_at": cleanup_deadline,
                            "history_refresh_page_token": "cancel-token",
                        },
                    },
                })
                .to_string(),
            ));
        }
        if path.ends_with("/deliver-cancellation") {
            delivered_flag_handler.store(true, Ordering::SeqCst);
            return Some((
                "200 OK",
                json!({
                    "delivered": true,
                    "task_id": "task-cancel",
                    "workflow_run_id": "run-cancel",
                    "reason": Value::Null,
                    "request_id": "req-1",
                    "sequence": 1,
                    "call_kind": "timer",
                    "sequence_span": 1,
                    "operation_sequence": Value::Null,
                    "operation_sequence_span": 1,
                })
                .to_string(),
            ));
        }
        if path.ends_with("/history") {
            let mut events = vec![started, request_event];
            if delivered_flag_handler.load(Ordering::SeqCst) {
                events.push(delivery_event);
            }
            return Some((
                "200 OK",
                json!({
                    "task_id": "task-cancel",
                    "workflow_task_attempt": 1,
                    "history_events": events,
                    "next_history_page_token": Value::Null,
                })
                .to_string(),
            ));
        }
        if path.ends_with("/complete") {
            return Some(("200 OK", "{}".into()));
        }
        None
    });

    let server = HangingServer::start("/deliver-cancellation", handler).await;
    let cleanup = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&cleanup);
    let mut worker = fast_worker(&server.base_url, "tenant");
    worker.register_workflow("cancel-run", move |ctx, _| {
        let observed = Arc::clone(&observed);
        async move {
            match ctx.sleep(Duration::from_secs(3600)).await {
                Err(error) if error.is_cancellation() => {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Err(error)
                }
                other => other.map(|()| Value::Null),
            }
        }
    });

    assert_eq!(
        worker.poll_workflow_once().await.unwrap(),
        ManagedPollOutcome::Handled
    );
    assert_eq!(cleanup.load(Ordering::SeqCst), 1);
    assert_eq!(server.count("/deliver-cancellation"), 2);
    assert_eq!(server.count("/complete"), 1);
}

#[tokio::test]
async fn unanswered_scope_checkpoint_is_retried_and_opens_scope() {
    let checkpointed = Arc::new(AtomicBool::new(false));
    let checkpointed_handler = Arc::clone(&checkpointed);
    let opened_flag = Arc::new(AtomicBool::new(false));
    let opened_handler = Arc::clone(&opened_flag);
    let handler: Handler = Arc::new(move |path: &str, _body: &str, _number: usize| {
        let (now, lease_end) = future_lease();
        let started = json!({
            "id": "evt-start",
            "sequence": 1,
            "namespace": "tenant",
            "event_type": "WorkflowStarted",
            "payload": {},
        });
        let side_effect = json!({
            "id": "evt-se-1",
            "sequence": 2,
            "namespace": "tenant",
            "event_type": "SideEffectRecorded",
            "payload": {
                "sequence": 1,
                "result": fixture_envelope(json!("ok")),
            },
        });
        let scope_opened = json!({
            "id": "evt-scope-2",
            "sequence": 3,
            "namespace": "tenant",
            "event_type": "CancellationScopeOpened",
            "payload": {
                "schema": "durable-workflow.cancellation-scope/v1",
                "workflow_run_id": "run-ckpt",
                "sequence": 2,
                "scope_id": "scope-two",
                "parent_scope_id": "root",
                "shield_parent": false,
            },
        });
        if path.ends_with("/poll") {
            return Some((
                "200 OK",
                json!({
                    "protocol_version": "1.20",
                    "server_time": now,
                    "task": {
                        "task_id": "task-ckpt",
                        "run_id": "run-ckpt",
                        "workflow_id": "wf-ckpt",
                        "workflow_type": "ckpt-scope",
                        "lease_owner": "original",
                        "lease_expires_at": lease_end,
                        "workflow_task_attempt": 1,
                        "payload_codec": DEFAULT_CODEC,
                        "history_events": [started],
                    }
                })
                .to_string(),
            ));
        }
        if path.ends_with("/cancellation-scopes/checkpoint") {
            checkpointed_handler.store(true, Ordering::SeqCst);
            return Some((
                "200 OK",
                json!({
                    "checkpointed": true,
                    "duplicate": false,
                    "reason": Value::Null,
                    "task_id": "task-ckpt",
                    "workflow_run_id": "run-ckpt",
                    "workflow_task_attempt": 1,
                    "lease_owner": "original",
                    "checkpoint_id": "rust-scope-prefix-1",
                    "start_sequence": 1,
                    "next_sequence": 2,
                    "fingerprint": "fp-1",
                    "created_task_ids": [],
                    "history_refresh_page_token": "ckpt-token",
                })
                .to_string(),
            ));
        }
        if path.ends_with("/cancellation-scopes/open") {
            opened_handler.store(true, Ordering::SeqCst);
            return Some((
                "200 OK",
                json!({
                    "task_id": "task-ckpt",
                    "workflow_run_id": "run-ckpt",
                    "lease_owner": "original",
                    "workflow_task_attempt": 1,
                    "sequence": 2,
                    "scope_id": "scope-two",
                    "parent_scope_id": "root",
                    "shield_parent": false,
                    "opened": true,
                    "duplicate": false,
                    "claim_released": false,
                    "created_task_ids": [],
                    "reason": Value::Null,
                    "history_event_id": "evt-scope-2",
                    "history_refresh_page_token": "open-token",
                })
                .to_string(),
            ));
        }
        if path.ends_with("/history") {
            let mut events = vec![started];
            if checkpointed_handler.load(Ordering::SeqCst) {
                events.push(side_effect);
            }
            if opened_handler.load(Ordering::SeqCst) {
                events.push(scope_opened);
            }
            return Some((
                "200 OK",
                json!({
                    "task_id": "task-ckpt",
                    "workflow_task_attempt": 1,
                    "history_events": events,
                    "next_history_page_token": Value::Null,
                })
                .to_string(),
            ));
        }
        if path.ends_with("/complete") {
            return Some(("200 OK", "{}".into()));
        }
        None
    });

    let server = HangingServer::start("/cancellation-scopes/checkpoint", handler).await;
    let mut worker = fast_worker(&server.base_url, "tenant");
    worker.register_workflow("ckpt-scope", |ctx, _| async move {
        let _ = ctx.side_effect(|| json!("ok"))?;
        ctx.cancellation_scope(false, |_scope| async move { Ok(json!("done")) })
            .await
    });

    assert_eq!(
        worker.poll_workflow_once().await.unwrap(),
        ManagedPollOutcome::Handled
    );
    assert_eq!(server.count("/cancellation-scopes/checkpoint"), 2);
    assert_eq!(server.count("/cancellation-scopes/open"), 1);
    assert_eq!(server.count("/complete"), 1);
}
