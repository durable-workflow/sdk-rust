//! sdk-rust#587: a tracked refresh may add `workflow_sequence` to a retained
//! `SignalReceived` once the claim's view holds the signal's application
//! (Server #1878, `docs/contracts/signal-received-late-sequence.md`).

use super::*;
use std::io::{Read, Write};
use std::net::TcpListener;

const TASK: &str = "task-587";
const OWNER: &str = "worker-587";

fn event(sequence: u64, kind: &str, payload: Value) -> Value {
    json!({"event_type":kind,"sequence":sequence,"payload":payload})
}

fn received(workflow_sequence: Option<u64>) -> Value {
    let mut payload = json!({
        "signal_id":"signal-1","signal_name":"finish","signal_wait_id":"wait-1",
        "arguments":{"codec":"avro","blob":"AA=="},
    });
    if let Some(sequence) = workflow_sequence {
        payload["workflow_sequence"] = json!(sequence);
    }
    event(3, "SignalReceived", payload)
}

fn opening_events() -> Vec<Value> {
    vec![
        event(1, "WorkflowStarted", json!({})),
        event(
            2,
            "SignalWaitOpened",
            json!({"sequence":1,"signal_name":"finish","signal_wait_id":"wait-1"}),
        ),
    ]
}

fn applied() -> Value {
    event(
        4,
        "SignalApplied",
        json!({"sequence":1,"signal_id":"signal-1","signal_name":"finish","signal_wait_id":"wait-1"}),
    )
}

fn turns() -> Value {
    json!([
        {"turn_sequence":1,"history_start_sequence":1,"history_end_sequence":2},
        {"turn_sequence":2,"history_start_sequence":3,"history_end_sequence":null},
    ])
}

/// The claim: its inline page stops before the signal, which arrives on the
/// continuation page without `workflow_sequence` because the turn has not
/// applied it yet.
fn claim() -> Value {
    json!({
        "task_id":TASK,"lease_owner":OWNER,"workflow_task_attempt":1,
        "last_history_sequence":3,
        "workflow_task_turn":turns()[1],
        "workflow_task_pending_input":{"history_sequence":3,"turn_sequence":2},
        "staged_workflow_patch_state":{"turn_sequence":2,"states":{}},
        "history_events":opening_events(),
        "workflow_task_turns":[turns()[0]],
        "workflow_task_turn_inputs":[],
        "next_history_page_token":"claim-continuation",
    })
}

fn page(head: u64, events: Vec<Value>, turns: Value, inputs: Value) -> Value {
    json!({
        "task_id":TASK,"workflow_task_attempt":1,"last_history_sequence":head,
        "history_events":events,"workflow_task_turns":turns,
        "workflow_task_turn_inputs":inputs,"next_history_page_token":null,
    })
}

/// Native's pages: the claim's continuation, then the refresh after a
/// checkpoint that applied the signal in the open turn. The refresh shows the
/// same `SignalReceived` with the late member, as Native's
/// `tests/execution/scope_checkpoints.rs` pins.
fn native_page(token: &str) -> Option<Value> {
    match token {
        "claim-continuation" => Some(page(
            3,
            vec![received(None)],
            json!([turns()[1]]),
            json!([]),
        )),
        "refresh-after-apply" => {
            let mut events = opening_events();
            events.extend([received(Some(1)), applied()]);
            Some(page(
                4,
                events,
                turns(),
                json!([{"history_sequence":4,"turn_sequence":2}]),
            ))
        }
        _ => None,
    }
}

/// A minimal Native stand-in serving the tracked history route.
fn serve(requests: usize) -> (String, std::thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address");
    let server = std::thread::spawn(move || {
        let mut tokens = Vec::new();
        for _ in 0..requests {
            let (mut stream, _) = listener.accept().expect("accept");
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("timeout");
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            let body = loop {
                let read = stream.read(&mut buffer).expect("read");
                assert!(read > 0, "request ended early");
                request.extend_from_slice(&buffer[..read]);
                let text = String::from_utf8_lossy(&request).to_string();
                let Some((head, body)) = text.split_once("\r\n\r\n") else {
                    continue;
                };
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                if body.len() >= length {
                    assert!(
                        head.contains(&format!("/worker/workflow-tasks/{TASK}/history")),
                        "{head}"
                    );
                    break body.to_owned();
                }
            };
            let body: Value = serde_json::from_str(&body).expect("json body");
            assert_eq!(body["lease_owner"], OWNER);
            assert_eq!(body["workflow_task_attempt"], 1);
            let token = body["next_history_page_token"]
                .as_str()
                .expect("token")
                .to_owned();
            let response = native_page(&token).expect("known token").to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                response.len()
            )
            .expect("write");
            tokens.push(token);
        }
        tokens
    });
    (format!("http://{address}"), server)
}

/// The claim as the worker holds it, and the refresh Native returns after the
/// checkpoint, both read through the client's tracked history route.
async fn claim_and_refresh() -> (
    CooperativeTrackedClaim,
    tracked_history::TrackedWorkflowTaskHistory,
) {
    let (base, server) = serve(2);
    let client = Client::builder(base)
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client");
    let wire = claim();
    let history = client
        .tracked_workflow_task_history(&wire, &[], None)
        .await
        .expect("claim history");
    let snapshot = tracked_history::ClaimSnapshot::read(&wire).expect("claim snapshot");
    let refreshed = client
        .refresh_tracked_workflow_task_history(&snapshot, "refresh-after-apply")
        .await
        .expect("refreshed history");
    assert_eq!(
        server.join().expect("server"),
        ["claim-continuation", "refresh-after-apply"]
    );
    assert!(history.events[2].payload.get("workflow_sequence").is_none());
    assert_eq!(refreshed.events[2].payload["workflow_sequence"], 1);
    (CooperativeTrackedClaim { snapshot, history }, refreshed)
}

fn advance(
    tracked: &mut CooperativeTrackedClaim,
    refreshed: tracked_history::TrackedWorkflowTaskHistory,
) -> Result<()> {
    tracked
        .advance(refreshed, &BTreeSet::new(), false)
        .map(|_| ())
}

fn refused(result: Result<()>) {
    let error = result.expect_err("refresh must be refused");
    assert!(
        error
            .to_string()
            .contains("retained checkpoint changed the verified workflow history"),
        "{error}"
    );
}

#[tokio::test]
async fn a_refresh_may_add_the_late_workflow_sequence_to_a_retained_signal() {
    let (mut tracked, refreshed) = claim_and_refresh().await;
    advance(&mut tracked, refreshed).expect("the late member is the same event");
    // The claim keeps the refreshed copy.
    assert_eq!(tracked.history.events.len(), 4);
    assert_eq!(tracked.history.events[2].payload["workflow_sequence"], 1);
    assert_eq!(tracked.history.events[3].event_type, "SignalApplied");
}

#[tokio::test]
async fn every_other_change_to_a_retained_signal_is_still_refused() {
    let (tracked, refreshed) = claim_and_refresh().await;
    type Change = fn(&mut tracked_history::TrackedWorkflowTaskHistory);
    let changes: [(&str, Change); 9] = [
        ("another member changes with it", |history| {
            history.events[2].payload["signal_name"] = json!("other");
        }),
        ("another member is added with it", |history| {
            history.events[2].payload["extra"] = json!(true);
        }),
        ("another member is removed", |history| {
            history.events[2]
                .payload
                .as_object_mut()
                .unwrap()
                .remove("arguments");
        }),
        ("the value is not a sequence", |history| {
            history.events[2].payload["workflow_sequence"] = json!("1");
        }),
        ("the value is null", |history| {
            history.events[2].payload["workflow_sequence"] = Value::Null;
        }),
        ("the value is zero", |history| {
            history.events[2].payload["workflow_sequence"] = json!(0);
        }),
        ("the value differs from the applying event", |history| {
            history.events[2].payload["workflow_sequence"] = json!(2);
        }),
        ("the member lands outside the payload", |history| {
            let payload = history.events[2].payload.as_object_mut().unwrap();
            payload.remove("workflow_sequence");
            history.events[2]
                .raw
                .insert("workflow_sequence".into(), json!(1));
        }),
        ("another event kind gains it", |history| {
            history.events[2]
                .payload
                .as_object_mut()
                .unwrap()
                .remove("workflow_sequence");
            history.events[1].payload["workflow_sequence"] = json!(1);
        }),
    ];
    for (name, change) in changes {
        let mut candidate = refreshed.clone();
        change(&mut candidate);
        let mut claim = tracked.clone();
        let error = advance(&mut claim, candidate).expect_err(name);
        assert!(
            error
                .to_string()
                .contains("retained checkpoint changed the verified workflow history"),
            "{name}: {error}"
        );
        assert!(
            claim.history.events[2]
                .payload
                .get("workflow_sequence")
                .is_none(),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_present_workflow_sequence_never_changes_or_goes_away() {
    let (mut tracked, refreshed) = claim_and_refresh().await;
    advance(&mut tracked, refreshed.clone()).expect("first refresh");
    // Once held, the member is part of the retained event.
    let mut removed = refreshed.clone();
    removed.events[2]
        .payload
        .as_object_mut()
        .unwrap()
        .remove("workflow_sequence");
    refused(advance(&mut tracked.clone(), removed));
    let mut changed = refreshed.clone();
    changed.events[2].payload["workflow_sequence"] = json!(7);
    refused(advance(&mut tracked.clone(), changed));
    advance(&mut tracked, refreshed).expect("an identical refresh");
}
