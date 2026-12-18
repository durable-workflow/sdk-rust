//! sdk-rust#589: the tracked pages after a cached sticky prefix never resend
//! its `SignalReceived`, so a cached receipt keeps its pre-apply form unless
//! the worker fills in the late `workflow_sequence` (Server #1878,
//! `docs/contracts/signal-received-late-sequence.md`). The suffix route is
//! covered end to end by the `sticky-late-signal-sequence-*` replay fixtures.

use super::*;
use std::io::{Read, Write};
use std::net::TcpListener;

const TASK: &str = "task-589";
const OWNER: &str = "worker-589";

fn event(sequence: u64, kind: &str, payload: Value) -> Value {
    json!({"event_type":kind,"sequence":sequence,"payload":payload})
}

fn received(workflow_sequence: Option<u64>) -> Value {
    let mut payload = json!({"signal_id":"signal-1","workflow_command_id":"command-1",
        "signal_name":"finish","arguments":{"codec":"avro","blob":"AA=="}});
    if let Some(sequence) = workflow_sequence {
        payload["workflow_sequence"] = json!(sequence);
    }
    event(3, "SignalReceived", payload)
}

/// The history the worker cached through the signal task's claim.
fn cached() -> Vec<Value> {
    vec![
        event(1, "WorkflowStarted", json!({})),
        event(
            2,
            "SignalWaitOpened",
            json!({"sequence":1,"signal_name":"finish","signal_wait_id":"wait-1"}),
        ),
        received(None),
    ]
}

fn cursor() -> Value {
    event(
        4,
        "MessageCursorAdvanced",
        json!({"stream_key":"instance:workflow","previous_position":0,"new_position":1}),
    )
}

fn turns() -> Value {
    json!([
        {"turn_sequence":1,"history_start_sequence":1,"history_end_sequence":2},
        {"turn_sequence":2,"history_start_sequence":3,"history_end_sequence":null},
    ])
}

/// The next claim, continuing the cached prefix after sequence 3.
fn claim(events: Vec<Value>, inputs: Value) -> Value {
    json!({
        "task_id":TASK,"workflow_id":"workflow","run_id":"run","workflow_type":"Test",
        "lease_owner":OWNER,"workflow_task_attempt":1,"payload_codec":"avro",
        "last_history_sequence":3 + events.len() as u64,"history_after_sequence":3,
        "workflow_task_turn":turns()[1],
        "staged_workflow_patch_state":{"turn_sequence":2,"states":{}},
        "history_events":events,"workflow_task_turns":turns(),
        "workflow_task_turn_inputs":inputs,"next_history_page_token":null,
    })
}

/// A Native stand-in answering one authoritative tracked read from the start.
/// It reports the read's page token, or `None` when none arrives.
fn serve(page: Value) -> (String, std::thread::JoinHandle<Option<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let address = listener.local_addr().expect("address");
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => return None,
            }
        };
        stream.set_nonblocking(false).expect("blocking");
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
        let response = page.to_string();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
            response.len()
        )
        .expect("write");
        body["next_history_page_token"].as_str().map(str::to_owned)
    });
    (format!("http://{address}"), server)
}

/// A worker whose cache holds `cached()` from a task that delivered `signal-1`.
fn worker(base: &str) -> Worker {
    let worker = Worker::new(Client::new(base).expect("client"), "queue")
        .worker_id(OWNER)
        .sticky_cache(StickyCacheOptions::new(2))
        .expect("sticky cache");
    let key = sticky_workflow_cache::CacheKey {
        workflow_id: "workflow".into(),
        run_id: "run".into(),
        build_id: SDK_VERSION.into(),
    };
    let mut cache = worker.client.sticky_cache.as_ref().unwrap().lock().unwrap();
    assert!(cache.remember(key.clone(), &cached(), None, Instant::now()));
    cache.deliver(
        &key,
        vec!["signal:signal-1".into(), "command:command-1".into()],
    );
    drop(cache);
    worker
}

async fn load(worker: &Worker, wire: &Value) -> (Vec<HistoryEvent>, Vec<Value>) {
    let task: WorkflowTask = serde_json::from_value(wire.clone()).expect("task");
    let (history, snapshot) = worker
        .client
        .load_tracked_history(&task, wire, OWNER)
        .await
        .expect("tracked history");
    (history.events, snapshot.expect("sticky snapshot").history)
}

#[tokio::test]
async fn the_cached_receipt_is_filled_from_the_applying_event() {
    let worker = worker("http://127.0.0.1:9");
    let applied = event(
        5,
        "SignalApplied",
        json!({"sequence":1,"signal_id":"signal-1","workflow_command_id":"command-1",
            "signal_name":"finish","signal_wait_id":"wait-1"}),
    );
    let wire = claim(
        vec![cursor(), applied],
        json!([{"history_sequence":5,"turn_sequence":2}]),
    );
    let (events, retained) = load(&worker, &wire).await;
    assert_eq!(events[2].payload["workflow_sequence"], 1);
    assert_eq!(retained[2], received(Some(1)));
    // Nothing else in the cached prefix changes.
    assert_eq!(retained[..2], cached()[..2]);
    let metrics = worker.sticky_cache_metrics().unwrap();
    assert_eq!((metrics.hit, metrics.forced_cold_replay), (1, 0));
}

#[tokio::test]
async fn an_application_no_event_names_reads_authoritative_history() {
    // The delivered signal was applied without an event naming it: a full
    // read shows its receipt with the late member, which no event supplies.
    let mut full = cached();
    full[2] = received(Some(1));
    full.push(cursor());
    let page = json!({"task_id":TASK,"workflow_task_attempt":1,"last_history_sequence":4,
        "history_events":full,"workflow_task_turns":turns(),"workflow_task_turn_inputs":[],
        "next_history_page_token":null});
    let (base, server) = serve(page);
    let worker = worker(&base);
    let (events, retained) = load(&worker, &claim(vec![cursor()], json!([]))).await;
    assert_eq!(server.join().expect("server").as_deref(), Some("MA=="));
    assert_eq!(events[2].payload["workflow_sequence"], 1);
    assert_eq!(retained, full);
    let metrics = worker.sticky_cache_metrics().unwrap();
    assert_eq!((metrics.hit, metrics.forced_cold_replay), (0, 1));
}
