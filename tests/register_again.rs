//! A running worker survives its Server: it registers again when the Server no
//! longer knows it, and tries again when a connection breaks.
mod server_fields;

use durable_workflow::{json, Client, Error, Value, Worker};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};

#[derive(Default)]
struct State {
    known: bool,
    registrations: usize,
    polls: usize,
    stale_queries: bool,
    stale_query_polls: usize,
    refuse: bool,
    offer: bool,
    results: usize,
    requested: Vec<String>,
    /// Offer a workflow task, and forget the worker at its request that ends so.
    forget_at: Option<&'static str>,
    offered: bool,
    task_requests: Vec<String>,
    /// How many answers for each path break off halfway, and their status.
    breaks: (usize, u16),
    broken: HashMap<String, usize>,
}

struct Server {
    url: String,
    state: Arc<Mutex<State>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read_request(stream: &mut TcpStream) -> Option<(String, Value)> {
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let n = stream.read(&mut buffer).await.ok()?;
        if n == 0 {
            return None;
        }
        bytes.extend_from_slice(&buffer[..n]);
        let Some(end) = bytes.windows(4).position(|v| v == b"\r\n\r\n") else {
            continue;
        };
        let headers = String::from_utf8_lossy(&bytes[..end]).to_lowercase();
        let length = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .map_or(0, |value| value.trim().parse::<usize>().unwrap());
        if bytes.len() >= end + 4 + length {
            let body = serde_json::from_slice(&bytes[end + 4..]).unwrap_or_default();
            return Some((headers.split_whitespace().nth(1).unwrap().to_owned(), body));
        }
    }
}

fn answer(state: &mut State, path: &str) -> (u16, Value) {
    if path.ends_with("/cluster/info") {
        return (200, json!({}));
    }
    if path.ends_with("/register") {
        if state.refuse {
            return (422, json!({"reason": "invalid_registration"}));
        }
        state.registrations += 1;
        state.known = true;
        return (
            200,
            json!({"registered": true, "worker_id": "forgotten", "namespace": "default",
                "task_queue": "orders", "protocol_version": "1.20", "server_capabilities": {}}),
        );
    }
    if path.ends_with("/admit") || path.ends_with("/renew-lease") {
        return server_fields::unanswered(path);
    }
    if path.contains("/workflow-tasks/") && !path.ends_with("/poll") {
        // As Servers since 3.76.0 answer.
        let request = path.rsplit('/').next().unwrap();
        state.task_requests.push(request.to_owned());
        state.known &= state.forget_at != Some(request);
        if !state.known {
            return (409, json!({"reason": "worker_not_registered"}));
        }
        return (
            200,
            json!({"task_id": "task-1", "workflow_task_attempt": 1, "lease_owner": "forgotten",
                "renewed": true, "reason": null, "task_status": "leased", "run_status": "waiting",
                "lease_expires_at": "2099-01-01T00:00:00Z", "cancellation_request": null}),
        );
    }
    if path.ends_with("/complete") || path.ends_with("/fail") {
        state.results += 1;
        return (404, json!({"reason": "task_not_found"}));
    }
    if path.ends_with("/query-tasks/poll") && (state.stale_queries || !state.known) {
        // As Servers before 3.76.0 answer.
        state.stale_query_polls += 1;
        return (
            200,
            json!({"task": null, "poll_status": "stale_worker_registration"}),
        );
    }
    if path.ends_with("/poll") {
        if !state.known {
            return (409, json!({"reason": "worker_not_registered"}));
        }
        state.polls += 1;
        if let (true, Some(at), true) = (path.contains("workflow"), state.forget_at, !state.offered)
        {
            state.offered = true;
            let more = ["heartbeat", "history"].contains(&at).then_some("more");
            return (
                200,
                json!({"task": {"task_id": "task-1", "workflow_id": "order-1", "run_id": "run-1",
                    "workflow_type": "order", "payload_codec": "avro", "workflow_task_attempt": 1,
                    "lease_owner": "forgotten", "next_history_page_token": more,
                    "history_events": [{"sequence": 1, "event_type": "WorkflowStarted", "payload": {}}]}}),
            );
        }
        if path.contains("activity") && std::mem::take(&mut state.offer) {
            return (
                200,
                json!({"task": {"task_id": "task-1", "activity_attempt_id": "attempt-1",
                    "activity_type": "slow", "payload_codec": "avro", "attempt_number": 1,
                    "lease_owner": "forgotten"}}),
            );
        }
        return (200, json!({"task": null}));
    }
    state.requested.push(path.to_owned());
    (
        200,
        json!({"worker_id": "forgotten", "acknowledged": true, "outcome": "deregistered", "recovered_workflow_task_count": 0}),
    )
}

impl Server {
    async fn start(offer: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(State {
            offer,
            ..State::default()
        }));
        let shared = state.clone();
        let task = tokio::spawn(async move {
            let tasks = Arc::new(server_fields::Tasks::default());
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (shared, tasks) = (shared.clone(), tasks.clone());
                tokio::spawn(async move {
                    let Some((path, request)) = read_request(&mut stream).await else {
                        return;
                    };
                    if path.ends_with("/poll") {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    let breaks = {
                        let mut state = shared.lock().unwrap();
                        let (limit, status) = state.breaks;
                        let count = state.broken.entry(path.clone()).or_default();
                        (*count < limit).then(|| {
                            *count += 1;
                            status
                        })
                    };
                    if let Some(status) = breaks {
                        let half = format!(
                            "HTTP/1.1 {status} Answer\r\ncontent-type: application/json\r\ncontent-length: 200\r\n\r\n{{\"half\":"
                        );
                        let _ = stream.write_all(half.as_bytes()).await;
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        let _ = stream.set_zero_linger();
                        return;
                    }
                    let reply = answer(&mut shared.lock().unwrap(), &path);
                    let (status, body) = tasks.complete(&path, &request, reply);
                    let body = body.to_string();
                    let response = format!(
                        "HTTP/1.1 {status} Answer\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self { url, state, task }
    }

    async fn until(&self, what: &str, reached: impl Fn(&State) -> bool) {
        for _ in 0..500 {
            if reached(&self.state.lock().unwrap()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting for {what}");
    }

    fn worker(&self) -> Worker {
        let client = Client::builder(&self.url)
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        Worker::new(client, "orders").worker_id("forgotten")
    }
}

#[tokio::test]
async fn a_forgotten_worker_registers_again_and_its_activity_finishes() {
    let server = Server::start(true).await;
    let (running, finish) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut worker = server.worker();
    let (started, released) = (running.clone(), finish.clone());
    worker.register_activity("slow", move |_ctx, _input| {
        let (started, released) = (started.clone(), released.clone());
        async move {
            started.notify_one();
            released.notified().await;
            Ok(json!("done"))
        }
    });
    worker.register_workflow("idle", |_ctx, _input| async { Ok(Value::Null) });
    let stop = Arc::new(Notify::new());
    let stopped = stop.clone();
    let run = tokio::spawn(async move {
        worker
            .run_until(async move { stopped.notified().await })
            .await
    });
    running.notified().await;
    let before = {
        let mut state = server.state.lock().unwrap();
        state.known = false;
        state.polls
    };
    server
        .until("polls of the new registration", |state| {
            state.registrations == 2 && state.polls > before + 3
        })
        .await;
    assert_eq!(server.state.lock().unwrap().results, 0);
    finish.notify_one();
    server
        .until("the activity's result", |state| state.results > 0)
        .await;
    let polls = server.state.lock().unwrap().polls;
    server
        .until("polls after the result", |state| state.polls > polls + 3)
        .await;
    stop.notify_one();
    run.await.unwrap().unwrap();
    assert_eq!(server.state.lock().unwrap().registrations, 2);
}

#[tokio::test]
async fn a_query_poll_leaves_the_registration_to_the_other_polls() {
    let server = Server::start(false).await;
    server.state.lock().unwrap().stale_queries = true;
    let mut worker = server.worker();
    worker.register_workflow("idle", |_ctx, _input| async { Ok(Value::Null) });
    worker.register_query("idle", "state", |_ctx, _input| async { Ok(Value::Null) });
    let stop = Arc::new(Notify::new());
    let stopped = stop.clone();
    let run = tokio::spawn(async move {
        worker
            .run_until(async move { stopped.notified().await })
            .await
    });
    server
        .until("a query poll", |state| state.stale_query_polls > 0)
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    {
        let state = server.state.lock().unwrap();
        assert_eq!((state.stale_query_polls, state.registrations), (1, 1));
    }
    stop.notify_one();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_refused_registration_ends_the_worker() {
    let server = Server::start(false).await;
    let mut worker = server.worker();
    worker.register_activity("slow", |_ctx, _input| async { Ok(Value::Null) });
    let run = tokio::spawn(async move { worker.run_until(std::future::pending()).await });
    server.until("a poll", |state| state.polls > 0).await;
    {
        let mut state = server.state.lock().unwrap();
        (state.known, state.refuse) = (false, true);
    }
    let error = tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        error.to_string().contains("invalid_registration"),
        "{error}"
    );
    assert!(matches!(error, Error::Http { .. }), "{error:?}");
}

#[tokio::test]
async fn a_worker_that_is_forgotten_during_a_workflow_task_drops_the_task() {
    for (at, requests) in [
        ("complete", vec!["complete"]),
        ("fail", vec!["fail"]),
        ("heartbeat", vec!["heartbeat"]),
        ("history", vec!["heartbeat", "history"]),
    ] {
        let server = Server::start(false).await;
        server.state.lock().unwrap().forget_at = Some(at);
        let mut worker = server.worker();
        worker.register_workflow("order", move |_ctx, _input| async move {
            assert!(at != "fail", "a fault in the workflow's code");
            Ok(json!("done"))
        });
        let stop = Arc::new(Notify::new());
        let stopped = stop.clone();
        let run = tokio::spawn(async move {
            worker
                .run_until(async move { stopped.notified().await })
                .await
        });
        server
            .until("the workflow task", |state| !state.task_requests.is_empty())
            .await;
        let polls = server.state.lock().unwrap().polls;
        server
            .until("polls of the new registration", |state| {
                state.registrations == 2 && state.polls > polls + 3
            })
            .await;
        stop.notify_one();
        run.await.unwrap().unwrap();
        let state = server.state.lock().unwrap();
        assert_eq!(state.registrations, 2);
        assert_eq!(state.task_requests, requests);
    }
}

#[tokio::test]
async fn a_broken_answer_does_not_end_the_worker() {
    let server = Server::start(true).await;
    server.state.lock().unwrap().breaks = (2, 200);
    let mut worker = server.worker();
    worker.register_activity("slow", |_ctx, _input| async { Ok(json!("done")) });
    worker.register_workflow("idle", |_ctx, _input| async { Ok(Value::Null) });
    let stop = Arc::new(Notify::new());
    let stopped = stop.clone();
    let run = tokio::spawn(async move {
        worker
            .run_until(async move { stopped.notified().await })
            .await
    });
    server
        .until("the activity's result", |state| {
            state.results == 1 && state.polls > 3
        })
        .await;
    // The deregistration of a stopping worker isn't tried again.
    server.state.lock().unwrap().breaks = (0, 200);
    stop.notify_one();
    run.await.unwrap().unwrap();
    let state = server.state.lock().unwrap();
    for request in ["/register", "/activity-tasks/poll", "/complete"] {
        let broken = state
            .broken
            .iter()
            .find(|(path, _)| path.ends_with(request));
        assert_eq!(broken.map(|(_, count)| *count), Some(2), "{request}");
    }
}

#[tokio::test]
async fn a_refusal_with_a_broken_text_is_still_a_refusal() {
    let server = Server::start(false).await;
    let mut worker = server.worker();
    worker.register_activity("slow", |_ctx, _input| async { Ok(Value::Null) });
    let run = tokio::spawn(async move { worker.run_until(std::future::pending()).await });
    server.until("a poll", |state| state.polls > 0).await;
    server.state.lock().unwrap().breaks = (usize::MAX, 422);
    let error = tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("422"), "{error}");
}
