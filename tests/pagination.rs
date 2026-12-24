use durable_workflow::{
    json, testing::HistoryExportRevision, Client, Error, Value, WorkerListOptions,
    WorkflowHistoryOptions, WorkflowListOptions,
};
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[derive(Clone, Debug)]
struct Request {
    path: String,
    namespace: String,
    control_plane: bool,
    worker_protocol: Option<String>,
}
struct Server {
    url: String,
    requests: Arc<Mutex<Vec<Request>>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    async fn start(
        handler: impl Fn(usize, &Request) -> (u16, Value) + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed = requests.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                while !bytes.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                    let mut buffer = [0; 4096];
                    let n = stream.read(&mut buffer).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    bytes.extend_from_slice(&buffer[..n]);
                }
                let header = String::from_utf8_lossy(&bytes);
                let headers = header
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.trim().to_string()))
                    .collect::<std::collections::HashMap<_, _>>();
                let request = Request {
                    path: header.split_whitespace().nth(1).unwrap().into(),
                    namespace: headers.get("x-namespace").cloned().unwrap_or_default(),
                    control_plane: headers
                        .get("x-durable-workflow-control-plane-version")
                        .is_some_and(|v| v == "2"),
                    worker_protocol: headers.get("x-durable-workflow-protocol-version").cloned(),
                };
                let index = {
                    let mut requests = observed.lock().unwrap();
                    let index = requests.len();
                    requests.push(request.clone());
                    index
                };
                let (status, body) = handler(index, &request);
                let body = body.to_string();
                let response=format!("HTTP/1.1 {status} fixture\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",body.len());
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
        });
        Self {
            url,
            requests,
            task,
        }
    }
    fn client(&self) -> Client {
        Client::builder(&self.url)
            .namespace("orders")
            .build()
            .unwrap()
    }
    fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

fn summary(id: &str) -> Value {
    json!({"workflow_id":id,"run_id":format!("run-{id}"),"workflow_type":"payments","status":"running","search_attributes":{"OrderRef":"order-42"}})
}
fn list(items: Vec<Value>, token: Option<&str>) -> Value {
    json!({"workflow_count":items.len(),"workflows":items,"next_page_token":token})
}
fn event(sequence: u64) -> Value {
    json!({"sequence":sequence,"event_type":"WorkflowStarted","payload":{},"timestamp":"2026-10-23T00:00:00Z"})
}
fn history(events: Vec<Value>, token: Option<&str>) -> Value {
    json!({"workflow_id":"order/one","run_id":"run/one","events":events,"next_page_token":token})
}
fn query(request: &Request) -> std::collections::BTreeMap<String, String> {
    reqwest::Url::parse(&format!("http://capture.invalid{}", request.path))
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect()
}

#[tokio::test]
async fn history_export_revision_uses_control_plane_and_refuses_downgrade() {
    let server = Server::start(|index, _| {
        let version = if index == 1 { 3 } else { 2 };
        (
            200,
            json!({"schema_version":version,"workflow_task_turns":[]}),
        )
    })
    .await;
    let client = server.client();
    let export = client
        .export_workflow_history("order/one", "run/one")
        .await
        .unwrap();
    assert_eq!(export["schema_version"], 2);

    let tracked = HistoryExportRevision::WorkflowTurns;
    let export = client
        .export_workflow_history_with_revision("order/one", "run/one", tracked)
        .await
        .unwrap();
    assert_eq!(export["schema_version"], 3);
    assert!(matches!(
        client
            .export_workflow_history_with_revision("order/one", "run/one", tracked)
            .await,
        Err(Error::Codec(reason)) if reason.contains("export revision 3")
    ));
    client
        .export_workflow_history_with_revision(
            "order/one",
            "run/one",
            HistoryExportRevision::Legacy,
        )
        .await
        .unwrap();

    let observed = server.requests.lock().unwrap();
    let export_path = "/api/workflows/order%2Fone/runs/run%2Fone/history/export";
    assert_eq!(observed[0].path, export_path);
    assert_eq!(observed[1].path, format!("{export_path}?schema_version=3"));
    assert_eq!(observed[2].path, observed[1].path);
    assert_eq!(observed[3].path, format!("{export_path}?schema_version=2"));
    assert!(observed.iter().all(|request| request.control_plane
        && request.worker_protocol.is_none()
        && request.namespace == "orders"));
}

fn tracked_event(sequence: u64, kind: &str, payload: Value) -> Value {
    json!({"sequence":sequence,"event_type":kind,"payload":payload})
}

fn tracked_turn(ordinal: u64, start: u64, end: Option<u64>) -> Value {
    json!({"turn_sequence":ordinal,"history_start_sequence":start,"history_end_sequence":end})
}

fn tracked_page(
    head: u64,
    events: Vec<Value>,
    turns: Vec<Value>,
    inputs: Vec<Value>,
    token: Option<&str>,
) -> Value {
    json!({
        "task_id":"task-1", "workflow_task_attempt":2, "last_history_sequence":head,
        "history_events":events, "workflow_task_turns":turns, "workflow_task_turn_inputs":inputs,
        "next_history_page_token":token,
    })
}

fn tracked_claim() -> Value {
    let mut claim = tracked_page(
        4,
        vec![event(1), tracked_event(2, "TimerScheduled", json!({}))],
        vec![tracked_turn(1, 1, Some(2))],
        vec![],
        Some("opaque-events"),
    );
    claim["lease_owner"] = json!("worker-1");
    claim["workflow_task_turn"] = tracked_turn(2, 3, None);
    claim["workflow_task_pending_input"] = json!({"history_sequence":4,"turn_sequence":2});
    claim["staged_workflow_patch_state"] = json!({"turn_sequence":2,"states":{"rate":"inactive"}});
    claim
}

#[tokio::test]
async fn tracked_history_joins_independently_paged_streams_on_protocol_1_24() {
    let server = Server::start(|index, request| {
        assert_eq!(request.path, "/api/worker/workflow-tasks/task-1/history");
        assert_eq!(request.namespace, "orders");
        assert_eq!(request.worker_protocol.as_deref(), Some("1.24"));
        let page = match index {
            0 => tracked_page(
                4,
                vec![
                    tracked_event(3, "TimerFired", json!({})),
                    tracked_event(4, "SignalReceived", json!({"signal_id":"sig-1"})),
                ],
                vec![tracked_turn(2, 3, None)],
                vec![],
                Some("opaque-applications"),
            ),
            1 => tracked_page(
                4,
                vec![],
                vec![],
                vec![json!({"history_sequence":3,"turn_sequence":2})],
                None,
            ),
            _ => panic!("unexpected page request"),
        };
        (200, page)
    })
    .await;

    let history = server
        .client()
        .tracked_workflow_task_history(&tracked_claim(), &[], None)
        .await
        .unwrap();
    assert_eq!(server.count(), 2);
    assert_eq!(history.workflow_task_attempt, 2);
    assert_eq!(history.last_history_sequence, 4);
    assert_eq!(history.events.len(), 4);
    assert_eq!(history.turns.len(), 2);
    assert_eq!(history.applications[0].history_sequence, 3);
    assert_eq!(history.pending_input.unwrap().history_sequence, 4);
}

#[tokio::test]
async fn tracked_history_refresh_replaces_a_pending_signal_with_its_committed_application() {
    let server = Server::start(|_, _| {
        (
            200,
            tracked_page(
                5,
                vec![
                    event(1),
                    tracked_event(2, "TimerScheduled", json!({})),
                    tracked_event(3, "TimerFired", json!({})),
                    tracked_event(4, "SignalReceived", json!({"signal_id":"sig-1"})),
                    tracked_event(5, "SignalApplied", json!({"signal_id":"sig-1"})),
                ],
                vec![tracked_turn(1, 1, Some(2)), tracked_turn(2, 3, None)],
                vec![
                    json!({"history_sequence":3,"turn_sequence":2}),
                    json!({"history_sequence":5,"turn_sequence":2}),
                ],
                None,
            ),
        )
    })
    .await;
    let history = server
        .client()
        .tracked_workflow_task_history(&tracked_claim(), &[], Some("retained-cut"))
        .await
        .unwrap();
    assert_eq!(server.count(), 1);
    assert_eq!(history.last_history_sequence, 5);
    assert_eq!(history.applications.len(), 2);
    assert!(history.pending_input.is_none());
    assert_eq!(
        history.staged_patch_state.unwrap().states["rate"],
        durable_workflow::tracked_history::StagedPatchReadiness::Inactive,
    );
}

#[tokio::test]
async fn tracked_history_refresh_retains_unapplied_group_wakes() {
    let wake = |sequence, group, kind| {
        tracked_event(
            sequence,
            kind,
            json!({
                "parallel_group_path":[{"parallel_group_id":group,"parallel_group_kind":"activity"}],
            }),
        )
    };
    let events = vec![
        event(1),
        wake(2, "first", "ActivityCompleted"),
        wake(3, "second", "ActivityFailed"),
    ];
    let open = tracked_turn(2, 3, None);
    let turns = vec![tracked_turn(1, 1, Some(1)), open.clone()];
    let first = json!({"history_sequence":2, "turn_sequence":2});
    let second = json!({"history_sequence":3, "turn_sequence":2});
    let mut claim = tracked_page(3, events.clone(), turns.clone(), vec![], None);
    claim["lease_owner"] = json!("worker-1");
    claim["workflow_task_turn"] = open;
    claim["workflow_task_pending_group_inputs"] = json!([first, second]);

    let server = Server::start(move |_, _| {
        (
            200,
            tracked_page(3, events.clone(), turns.clone(), vec![first.clone()], None),
        )
    })
    .await;
    let initial = server
        .client()
        .tracked_workflow_task_history(&claim, &[], None)
        .await
        .unwrap();
    assert_eq!(initial.pending_group_inputs.len(), 2);
    let recovered = server
        .client()
        .tracked_workflow_task_history(&claim, &[], Some("retained"))
        .await
        .unwrap();
    assert_eq!(recovered.applications[0].history_sequence, 2);
    assert_eq!(recovered.pending_group_inputs[0].history_sequence, 3);
    assert_eq!(recovered.pending_group_inputs.len(), 1);

    for kind in ["ActivityRetryScheduled", "ActivityCancelled"] {
        let mut invalid = claim.clone();
        invalid["history_events"][2]["event_type"] = json!(kind);
        assert!(server
            .client()
            .tracked_workflow_task_history(&invalid, &[], None)
            .await
            .is_err());
    }

    claim["workflow_task_pending_group_inputs"][1]["history_sequence"] = json!(2);
    assert!(server
        .client()
        .tracked_workflow_task_history(&claim, &[], None)
        .await
        .is_err());
}

#[tokio::test]
async fn tracked_history_refuses_cross_attempt_pages_and_missing_sticky_prefixes() {
    let server = Server::start(|_, _| {
        let mut page = tracked_page(4, vec![], vec![], vec![], None);
        page["workflow_task_attempt"] = json!(3);
        (200, page)
    })
    .await;
    let client = server.client();
    let mut sticky = tracked_claim();
    sticky["history_after_sequence"] = json!(1);
    let missing_prefix = client
        .tracked_workflow_task_history(&sticky, &[], None)
        .await
        .unwrap_err();
    assert!(missing_prefix.to_string().contains("sticky event prefix"));
    assert_eq!(server.count(), 0);

    let error = client
        .tracked_workflow_task_history(&tracked_claim(), &[], None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("changed the claim snapshot"));
    assert_eq!(server.count(), 1);
}

#[tokio::test]
async fn tracked_history_rejects_missing_boundaries_and_wrong_patch_turn_before_transport() {
    let server = Server::start(|_, _| (500, Value::Null)).await;
    let client = server.client();
    let mut missing_end = tracked_claim();
    missing_end["workflow_task_turn"]
        .as_object_mut()
        .unwrap()
        .remove("history_end_sequence");
    assert!(client
        .tracked_workflow_task_history(&missing_end, &[], None)
        .await
        .is_err());

    let mut wrong_turn = tracked_claim();
    wrong_turn["staged_workflow_patch_state"]["turn_sequence"] = json!(1);
    let error = client
        .tracked_workflow_task_history(&wrong_turn, &[], None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("staged patch state"));
    assert_eq!(server.count(), 0);
}

#[tokio::test]
async fn list_iteration_is_lazy_and_pins_namespace_filters_and_opaque_tokens() {
    let server = Server::start(|index, _| {
        (
            200,
            match index {
                0 => list(vec![summary("one"), summary("two")], Some("next+ /%opaque")),
                1 => list(vec![summary("three")], None),
                _ => panic!("iterator must stop without another request"),
            },
        )
    })
    .await;
    let filter = "OrderRef = 'synthetic-secret&next_page_token=fake+100%雪'";
    let options = WorkflowListOptions::new()
        .workflow_type("payments & more")
        .status("running")
        .query(filter)
        .page_size(2)
        .next_page_token("initial+ /%opaque");
    let mut results = server.client().iter_workflows(options);
    assert_eq!(
        server.count(),
        0,
        "constructing the iterator must do no I/O"
    );
    assert_eq!(results.next().await.unwrap().unwrap().workflow_id, "one");
    assert_eq!(server.count(), 1);
    assert_eq!(results.next().await.unwrap().unwrap().workflow_id, "two");
    assert_eq!(
        server.count(),
        1,
        "do not prefetch while a page has buffered rows"
    );
    assert_eq!(results.next().await.unwrap().unwrap().workflow_id, "three");
    assert!(results.next().await.unwrap().is_none());
    assert!(results.next().await.unwrap().is_none());
    assert_eq!(server.count(), 2);
    for (index, request) in server.requests.lock().unwrap().iter().enumerate() {
        assert_eq!(request.namespace, "orders");
        assert!(request.control_plane);
        let pairs = query(request);
        assert_eq!(pairs.len(), 5);
        assert_eq!(pairs["workflow_type"], "payments & more");
        assert_eq!(pairs["status"], "running");
        assert_eq!(pairs["query"], filter);
        assert_eq!(pairs["page_size"], "2");
        assert_eq!(
            pairs["next_page_token"],
            if index == 0 {
                "initial+ /%opaque"
            } else {
                "next+ /%opaque"
            }
        );
    }
}

#[tokio::test]
async fn history_iteration_preserves_run_and_wait_options_across_empty_pages() {
    let server = Server::start(|index, request| {
        assert!(request
            .path
            .starts_with("/api/workflows/order%2Fone/runs/run%2Fone/history?"));
        (
            200,
            match index {
                0 => history(vec![event(1)], Some("a+token")),
                1 => history(vec![], Some("b/token")),
                2 => history(vec![event(2), event(3)], None),
                _ => panic!("unexpected history page"),
            },
        )
    })
    .await;
    let mut events = server.client().iter_workflow_history(
        "order/one",
        "run/one",
        WorkflowHistoryOptions::new()
            .page_size(2)
            .wait_new_event(true),
    );
    assert_eq!(server.count(), 0);
    let mut sequences = Vec::new();
    while let Some(event) = events.next().await.unwrap() {
        sequences.push(event.raw["sequence"].as_u64().unwrap());
    }
    assert_eq!(sequences, [1, 2, 3]);
    assert_eq!(server.count(), 3);
    for (index, request) in server.requests.lock().unwrap().iter().enumerate() {
        assert_eq!(request.namespace, "orders");
        assert!(request.control_plane);
        let pairs = query(request);
        assert_eq!(pairs["page_size"], "2");
        assert_eq!(pairs["wait_new_event"], "1");
        assert_eq!(
            pairs.get("next_page_token").map(String::as_str),
            match index {
                0 => None,
                1 => Some("a+token"),
                _ => Some("b/token"),
            }
        );
    }
}

#[tokio::test]
async fn middle_page_errors_remain_typed_and_are_never_a_successful_end() {
    let server = Server::start(|index, _| {
        if index == 0 {
            (200, list(vec![summary("one")], Some("a")))
        } else {
            (403, json!({"error":"synthetic middle-page refusal"}))
        }
    })
    .await;
    let mut results = server
        .client()
        .iter_workflows(WorkflowListOptions::default());
    assert_eq!(results.next().await.unwrap().unwrap().workflow_id, "one");
    assert!(matches!(results.next().await,Err(Error::Http {status,..}) if status.as_u16()==403));
    assert!(results.next().await.unwrap().is_none());
    assert_eq!(server.count(), 2);
}

#[tokio::test]
async fn repeated_tokens_and_longer_cycles_fail_without_growing_token_history() {
    for cycle in [vec!["a"], vec!["a", "b", "c"]] {
        let server =
            Server::start(move |index, _| (200, list(vec![], Some(cycle[index % cycle.len()]))))
                .await;
        let mut results = server
            .client()
            .iter_workflows(WorkflowListOptions::default());
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), results.next())
            .await
            .unwrap();
        assert!(
            matches!(result,Err(Error::Pagination(error)) if error.reason=="repeated_page_token")
        );
        assert!(server.count() <= 10);
        assert!(results.next().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn empty_token_ends_and_missing_token_refuses_partial_results() {
    let server = Server::start(|_, _| (200, list(vec![summary("one")], Some("")))).await;
    let mut results = server
        .client()
        .iter_workflows(WorkflowListOptions::default());
    assert_eq!(results.next().await.unwrap().unwrap().workflow_id, "one");
    assert!(results.next().await.unwrap().is_none());
    assert_eq!(server.count(), 1);
    let missing = Server::start(|_, _| (200, json!({"workflows":[summary("one")]}))).await;
    let mut results = missing
        .client()
        .iter_workflows(WorkflowListOptions::default());
    assert!(
        matches!(results.next().await,Err(Error::Pagination(error)) if error.reason=="missing_continuation")
    );
    assert!(results.next().await.unwrap().is_none());
}

#[tokio::test]
async fn history_response_identity_cannot_change_at_a_page_boundary() {
    let server = Server::start(|index, _| {
        let mut page = history(vec![event(index as u64 + 1)], Some("a"));
        if index > 0 {
            page["run_id"] = json!("different-run");
            page["next_page_token"] = Value::Null;
        }
        (200, page)
    })
    .await;
    let mut events = server.client().iter_workflow_history(
        "order/one",
        "run/one",
        WorkflowHistoryOptions::default(),
    );
    assert!(events.next().await.unwrap().is_some());
    assert!(
        matches!(events.next().await,Err(Error::Pagination(error)) if error.reason=="response_identity_mismatch")
    );
    assert!(events.next().await.unwrap().is_none());
    assert_eq!(server.count(), 2);
}

#[tokio::test]
async fn one_page_metadata_and_server_page_size_validation_are_preserved() {
    let server = Server::start(|index, request| {
        if index == 0 {
            assert_eq!(query(request)["page_size"], "0");
            return (422, json!({"message":"page size rejected by Server"}));
        }
        let mut row = summary("one");
        row["search_attributes"] = json!([]);
        row["history_event_count"] = json!(17);
        (200, list(vec![row], Some("a")))
    })
    .await;
    let client = server.client();
    assert!(
        matches!(client.list_workflows(WorkflowListOptions::new().page_size(0)).await,Err(Error::Http {status,..}) if status.as_u16()==422)
    );
    let page = client
        .list_workflows(WorkflowListOptions::default())
        .await
        .unwrap();
    assert_eq!(page.workflow_count, Some(1));
    assert_eq!(page.next_page_token.as_deref(), Some("a"));
    assert_eq!(page.workflows[0].run_id, "run-one");
    assert!(page.workflows[0].search_attributes.is_empty());
    assert_eq!(page.workflows[0].raw["history_event_count"], 17);
}

#[tokio::test]
async fn stream_adapter_is_lazy_and_propagates_a_middle_page_failure() {
    use futures_util::TryStreamExt;
    let server = Server::start(|index, _| {
        if index == 0 {
            (200, list(vec![summary("one")], Some("next")))
        } else {
            (403, json!({"error":"synthetic refusal"}))
        }
    })
    .await;
    let stream = server
        .client()
        .iter_workflows(WorkflowListOptions::default())
        .into_stream();
    assert_eq!(server.count(), 0);
    futures_util::pin_mut!(stream);
    assert_eq!(stream.try_next().await.unwrap().unwrap().workflow_id, "one");
    assert!(matches!(stream.try_next().await,Err(Error::Http {status,..}) if status.as_u16()==403));
    assert!(stream.try_next().await.unwrap().is_none());
    assert_eq!(server.count(), 2);
}

#[tokio::test]
async fn workers_and_task_queues_are_read_with_their_filters_and_unknown_fields() {
    let server = Server::start(|_, request| match request.path.as_str() {
        "/api/workers?task_queue=a%2Fb&status=stale&page_size=1&next_page_token=t" => (
            200,
            json!({"workers": [{"worker_id": "w 1", "namespace": "orders", "task_queue": "a/b",
                "runtime": "rust", "sdk_version": "6.15.0", "build_id": null, "status": "stale",
                "supported_workflow_types": ["order"], "supported_activity_types": [],
                "last_heartbeat_at": null, "registered_at": "2026-12-23T08:00:00.000000Z",
                "task_slots": {"workflow_available": 3}}],
                "stale_after_seconds": 60, "next_page_token": "more"}),
        ),
        "/api/workers/w%201" => (
            200,
            json!({"worker_id": "w 1", "task_queue": "a/b", "runtime": "php", "status": "active"}),
        ),
        "/api/task-queues?next_page_token=t" => (
            200,
            json!({"namespace": "orders", "task_queues": [{"name": "a/b",
                "stats": {"workflow_tasks": {"ready_count": 2}}}], "next_page_token": null}),
        ),
        "/api/task-queues/a%2Fb" => (
            200,
            json!({"name": "a/b", "stats": {}, "pollers": [{"worker_id": "w 1"}],
                "current_leases": []}),
        ),
        _ => (
            404,
            json!({"reason": "worker_not_found", "message": request.path}),
        ),
    })
    .await;
    let client = Client::builder(&server.url)
        .namespace("orders")
        .build()
        .unwrap();
    let page = client
        .list_workers(
            WorkerListOptions::new()
                .task_queue("a/b")
                .status("stale")
                .page_size(1)
                .next_page_token("t"),
        )
        .await
        .unwrap();
    assert_eq!(page.next_page_token.as_deref(), Some("more"));
    assert_eq!(page.raw["stale_after_seconds"], 60);
    let worker = &page.workers[0];
    assert_eq!(
        (worker.worker_id.as_str(), worker.status.as_str()),
        ("w 1", "stale")
    );
    assert_eq!(worker.supported_workflow_types, ["order"]);
    assert_eq!(worker.raw["task_slots"]["workflow_available"], 3);
    let worker = client.describe_worker("w 1").await.unwrap();
    assert_eq!(worker.runtime, "php");
    assert!(worker.supported_activity_types.is_empty());
    let queues = client.list_task_queues(Some("t")).await.unwrap();
    assert_eq!(
        queues.task_queues[0].stats["workflow_tasks"]["ready_count"],
        2
    );
    assert!(queues.task_queues[0].pollers.is_empty());
    let queue = client.describe_task_queue("a/b").await.unwrap();
    assert_eq!(queue.pollers[0]["worker_id"], "w 1");
    assert!(matches!(
        client.describe_worker("gone").await,
        Err(Error::Http { status, .. }) if status.as_u16() == 404
    ));
    assert!(server
        .requests
        .lock()
        .unwrap()
        .iter()
        .all(|request| request.control_plane && request.namespace == "orders"));
}
