//! sdk-rust#644: the workflow reaches a cancellation scope after its run's
//! cancellation was requested and before it is delivered. The histories were
//! recorded live.

use super::*;
use std::io::{Read, Write};
use std::net::TcpListener;

const TASK: &str = "task-644";

fn recorded(name: &str) -> Value {
    // The cleanup time of the recorded runs is over by now.
    let text = include_str!("fixtures/scope-opened-after-the-request.json");
    let mut fixture: Value = serde_json::from_str(text).unwrap();
    let mut run = fixture[name].take();
    extend_deadlines(&mut run);
    run
}

fn extend_deadlines(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            for (key, field) in fields {
                if key == "cleanup_deadline_at" {
                    *field = json!("2099-01-01T00:00:00.000000Z");
                } else {
                    extend_deadlines(field);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(extend_deadlines),
        _ => {}
    }
}

/// Serves the claim's routes and returns the requested ones in order. It
/// refuses the first boundary route after the opening.
fn serve(run: Value, refuse_opening: bool) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let routes = Arc::clone(&seen);
    std::thread::spawn(move || {
        let events = run["history"].as_array().unwrap();
        let opening = &events[3];
        let mut opened = false;
        while let Ok((mut stream, _)) = listener.accept() {
            let (route, body) = read_request(&mut stream);
            let (status, answer) = match route.as_str() {
                "history" => {
                    let shown = if opened { events.len() } else { 3 };
                    (
                        "200 OK",
                        json!({"task_id":TASK, "workflow_task_attempt":1,
                            "history_events":events[..shown], "next_history_page_token":null}),
                    )
                }
                "open" if !refuse_opening => {
                    opened = true;
                    let mut answer = body.clone();
                    for (key, value) in [
                        ("task_id", json!(TASK)),
                        ("workflow_run_id", run["run_id"].clone()),
                        ("scope_id", opening["payload"]["scope_id"].clone()),
                        ("history_event_id", opening["id"].clone()),
                        ("opened", json!(true)),
                        ("duplicate", json!(false)),
                        ("claim_released", json!(false)),
                        ("created_task_ids", json!([])),
                        ("reason", Value::Null),
                        ("history_refresh_page_token", json!("after-opening")),
                    ] {
                        answer[key] = value;
                    }
                    ("200 OK", answer)
                }
                "heartbeat" => {
                    let mut answer = body.clone();
                    let mut request = events[2]["payload"]["cancellation"].clone();
                    request["history_refresh_page_token"] = json!("page");
                    for (key, value) in [
                        ("task_id", json!(TASK)),
                        ("renewed", json!(true)),
                        ("reason", Value::Null),
                        ("task_status", json!("leased")),
                        ("run_status", json!("running")),
                        ("lease_expires_at", json!("2099-01-01T00:00:00Z")),
                        ("cancellation_request", request),
                    ] {
                        answer[key] = value;
                    }
                    ("200 OK", answer)
                }
                _ => (
                    "409 Conflict",
                    json!({"opened":false, "reason":"cancellation_scope_run_not_active"}),
                ),
            };
            routes.lock().unwrap().push(route);
            let answer = answer.to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                answer.len()
            );
        }
    });
    (format!("http://{address}"), seen)
}

fn read_request(stream: &mut std::net::TcpStream) -> (String, Value) {
    let mut request = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        let read = stream.read(&mut buffer).unwrap();
        assert!(read > 0, "request ended early");
        request.extend_from_slice(&buffer[..read]);
        let text = String::from_utf8_lossy(&request);
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        if let Ok(body) = serde_json::from_str(body) {
            let path = head.split(' ').nth(1).unwrap();
            return (path.rsplit('/').next().unwrap().to_owned(), body);
        }
    }
}

async fn replay(
    name: &str,
    refuse_opening: bool,
) -> (Result<Option<WorkflowTaskDecision>>, Vec<String>) {
    replay_claimed(name, refuse_opening, true).await
}

/// `known`: the task was claimed after the run's cancellation was requested.
async fn replay_claimed(
    name: &str,
    refuse_opening: bool,
    known: bool,
) -> (Result<Option<WorkflowTaskDecision>>, Vec<String>) {
    let run = recorded(name);
    let shielded = name == "shielded";
    let (base, seen) = serve(run.clone(), refuse_opening);
    let client = Client::builder(base).build().unwrap();
    let mut worker = Worker::new(client, "queue");
    worker.register_workflow("late-scope", move |ctx, _| async move {
        let scope = ctx.cancellation_scope(shielded, crate::tests::kept).await?;
        scope.context().sleep(Duration::from_secs(200)).await?;
        Ok(Value::Null)
    });
    let task: WorkflowTask = serde_json::from_value(json!({
        "task_id":TASK, "workflow_id":run["workflow_id"], "run_id":run["run_id"],
        "workflow_type":"late-scope", "lease_owner":worker.worker_id, "workflow_task_attempt":1,
        "payload_codec":crate::DEFAULT_CODEC, "history_events":run["history"].as_array().unwrap()[..if known { 3 } else { 2 }],
    }))
    .unwrap();
    let mut observation = run["history"][2]["payload"]["cancellation"].clone();
    observation["history_refresh_page_token"] = json!("page");
    let claim = CooperativeWorkflowTask {
        lease: None,
        task,
        times: Default::default(),
        cancellation_request: known
            .then(|| CancellationRequest::from_observation(&observation).unwrap()),
        sticky_snapshot: None,
        verified_payloads: Default::default(),
        has_turns: false,
    };
    let decision = worker
        .replay_workflow_claim(&claim, None, None, &AtomicBool::new(false))
        .await;
    let routes = seen.lock().unwrap().clone();
    (decision, routes)
}

#[tokio::test]
async fn a_shielded_scope_opens_and_its_work_starts() {
    let (decision, routes) = replay("shielded", false).await;
    let decision = decision.unwrap().unwrap();
    assert_eq!(routes, ["history", "open", "history"]);
    assert_eq!(decision.commands.len(), 1);
    assert_eq!(decision.commands[0]["type"], "start_timer");
    assert!(decision.cancellation_scope_opening.is_none());
    assert!(decision.cancellation_delivery.is_none());
}

#[tokio::test]
async fn another_scope_opens_and_takes_the_cancellation_at_its_first_wait() {
    let (_, routes) = replay("plain", false).await;
    assert_eq!(routes, ["history", "open", "history", "prepare"]);
}

#[tokio::test]
async fn a_request_that_came_after_the_claim_is_known_once_a_scope_shows_it() {
    let (_, routes) = replay_claimed("plain", false, false).await;
    assert_eq!(
        routes,
        ["open", "history", "heartbeat", "history", "prepare"]
    );
}

#[tokio::test]
async fn a_refused_opening_is_an_error_of_this_task_only() {
    for name in ["plain", "shielded"] {
        let (decision, routes) = replay(name, true).await;
        assert!(
            matches!(&decision, Err(Error::Http { status, .. }) if status.as_u16() == 409),
            "{decision:?}"
        );
        assert_eq!(routes, ["history", "open"]);
    }
}
