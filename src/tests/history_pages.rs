//! Queries and update validations read their history by pages, and never answer from a part of it.

use super::*;
use std::sync::atomic::AtomicUsize;

/// A run that started with event 1 and received a signal with each event after it.
fn events(first: usize, last: usize) -> Vec<Value> {
    (first..=last)
        .map(|sequence| match sequence {
            1 => json!({"sequence":1, "event_type":"WorkflowStarted", "payload":{}}),
            _ => json!({"sequence":sequence, "event_type":"SignalReceived", "payload":{
                "signal_id":format!("signal-{sequence}"), "signal_name":"go",
                "payload_codec":"avro", "arguments":fixture_envelope(json!([]))}}),
        })
        .collect()
}

fn page(events: Vec<Value>, token: Option<&str>) -> Value {
    json!({"history_events":events, "next_history_page_token":token})
}

struct Case {
    name: &'static str,
    first: Value,
    pages: Vec<(&'static str, Value)>,
    after: usize,
    kept: usize,
    answers: bool,
}

/// The run has seven events. Each case is what the Server sends of them.
fn cases() -> Vec<Case> {
    let case = |name, first, pages| Case {
        name,
        first,
        pages,
        after: 0,
        kept: 0,
        answers: true,
    };
    let kept = |after, kept, case| Case {
        after,
        kept,
        ..case
    };
    let fails = |case| Case {
        answers: false,
        ..case
    };
    vec![
        case("one-page", page(events(1, 7), None), vec![]),
        case(
            "three-pages",
            page(events(1, 3), Some("p2")),
            vec![
                ("p2", page(events(4, 5), Some("p3"))),
                ("p3", page(events(6, 7), None)),
            ],
        ),
        case(
            "the-run-goes-on-meanwhile",
            page(events(1, 3), Some("p2")),
            vec![("p2", page(events(4, 9), None))],
        ),
        kept(
            4,
            4,
            case(
                "first-events-kept",
                page(events(5, 6), Some("p2")),
                vec![("p2", page(events(7, 7), None))],
            ),
        ),
        kept(7, 7, case("every-event-kept", page(vec![], None), vec![])),
        kept(
            4,
            2,
            case(
                "too-few-kept",
                page(events(5, 7), None),
                vec![
                    ("MA==", page(events(1, 4), Some("p2"))),
                    ("p2", page(events(5, 7), None)),
                ],
            ),
        ),
        kept(
            4,
            0,
            case(
                "none-kept-and-the-run-went-on",
                page(events(5, 7), None),
                vec![("MA==", page(events(1, 9), None))],
            ),
        ),
        fails(case(
            "last-page-missing",
            page(events(1, 3), Some("p2")),
            vec![("p2", page(events(4, 5), None))],
        )),
        fails(case(
            "middle-page-missing",
            page(events(1, 3), Some("p3")),
            vec![("p3", page(events(6, 7), None))],
        )),
        fails(case(
            "token-does-not-go-on",
            page(events(1, 3), Some("p2")),
            vec![("p2", page(events(4, 5), Some("p2")))],
        )),
        fails(case(
            "page-can-not-be-read",
            page(events(1, 3), Some("p2")),
            vec![],
        )),
    ]
}

fn task(case: &Case, validation: bool) -> Value {
    let mut task = case.first.clone();
    let more = json!({"workflow_id":"workflow", "run_id":"run", "workflow_type":"Test",
        "payload_codec":"avro", "lease_owner":"reader", "last_history_sequence":7,
        "workflow_arguments":fixture_envelope(json!([])),
        "query_arguments":fixture_envelope(json!([])), "update_arguments":fixture_envelope(json!([])),
        "query_name":"count", "update_name":"change"});
    for (name, value) in more.as_object().unwrap() {
        task[name] = value.clone();
    }
    if case.after > 0 {
        task["history_after_sequence"] = json!(case.after);
        task["history_last_sequence"] = json!(7);
        task["sticky_replay_mode"] = json!("sticky_hit_expected");
    }
    if validation {
        task["update_validation_task_id"] = json!(case.name);
        task["update_validation_attempt"] = json!(1);
    } else {
        task["query_task_id"] = json!(case.name);
        task["query_task_attempt"] = json!(1);
    }
    task
}

fn server(path: &str, body: &str, _: usize) -> Option<(&'static str, String)> {
    let body: Value = serde_json::from_str(body).unwrap_or_default();
    let parts: Vec<&str> = path.trim_start_matches("/api/worker/").split('/').collect();
    let case = |name: &str| cases().into_iter().find(|case| case.name == name);
    let answer = match parts.as_slice() {
        ["query-tasks", "poll"] => {
            json!({"task":task(&case(body["task_queue"].as_str()?)?, false)})
        }
        [kind, name, "history"] => {
            let case = case(name)?;
            let token = body["next_history_page_token"].as_str()?;
            let Some((_, page)) = case.pages.iter().find(|(page, _)| *page == token) else {
                return Some((
                    "404 Not Found",
                    json!({"reason":"task_not_found"}).to_string(),
                ));
            };
            let mut page = page.clone();
            if *kind == "workflow-tasks" {
                page["task_id"] = json!(name);
                page["workflow_task_attempt"] = json!(1);
            } else if *kind == "query-tasks" {
                page["query_task_id"] = json!(name);
                page["query_task_attempt"] = body["query_task_attempt"].clone();
            } else {
                page["update_validation_task_id"] = json!(name);
                page["update_validation_attempt"] = body["update_validation_attempt"].clone();
            }
            page
        }
        [_, _, "status"] => return None,
        ["query-tasks", name, outcome] => json!({"query_task_id":name, "query_task_attempt":1,
            "outcome":format!("{outcome}ed"), "recorded":true}),
        ["update-validation-tasks", name, outcome] => json!({"update_validation_task_id":name,
            "update_validation_attempt":1, "recorded":true,
            "outcome":if *outcome == "approve" { "approved" } else { "failed" }}),
        _ => return None,
    };
    Some(("200 OK", answer.to_string()))
}

fn reader(url: &str, case: &Case) -> (Worker, Arc<AtomicUsize>) {
    let mut worker = Worker::new(Client::new(url).unwrap(), case.name)
        .worker_id("reader")
        .sticky_cache(StickyCacheOptions::new(2))
        .unwrap();
    if case.kept > 0 {
        let key = worker.client.sticky_key(Some("workflow"), Some("run"));
        let cache = worker.client.sticky_cache.as_ref().unwrap();
        assert!(cache.lock().unwrap().remember(
            key.unwrap(),
            &events(1, case.kept),
            Instant::now()
        ));
    }
    let seen = Arc::new(AtomicUsize::new(0));
    worker.register_workflow("Test", |_, _| async { Ok(json!(null)) });
    let count = Arc::clone(&seen);
    worker.register_query("Test", "count", move |ctx, _| {
        count.store(ctx.signals("go").len(), Ordering::SeqCst);
        async { Ok(json!(null)) }
    });
    worker.register_update("Test", "change", |_, _| async { Ok(json!(null)) });
    let count = Arc::clone(&seen);
    worker.register_update_validator("Test", "change", move |ctx, _| {
        count.store(ctx.signals("go").len(), Ordering::SeqCst);
        Ok(())
    });
    (worker, seen)
}

#[tokio::test]
async fn a_query_and_a_validation_answer_only_with_every_event() {
    for case in cases() {
        for validation in [false, true] {
            let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
                request_override: Some(server),
                ..MockWorkerBehavior::default()
            });
            let (worker, seen) = reader(&server.base_url(), &case);
            let route = if validation {
                worker
                    .execute_update_validation_task(task(&case, true))
                    .await;
                "update-validation-tasks"
            } else {
                worker.poll_query_once().await.unwrap();
                "query-tasks"
            };
            let label = format!("{} {route}", case.name);
            let path = |step| format!("/api/worker/{route}/{}/{step}", case.name);
            let (good, bad) = if validation {
                ("approve", "reject")
            } else {
                ("complete", "fail")
            };
            let count = |step| server.request_count(&path(step));
            assert_eq!(count(good), usize::from(case.answers), "{label}");
            assert_eq!(count(bad), usize::from(!case.answers), "{label}");
            let events = if case.answers { 6 } else { 0 };
            assert_eq!(seen.load(Ordering::SeqCst), events, "{label}");
            if !case.answers {
                let failure = server.request_body(&path(bad));
                let reason = failure["reason"]
                    .as_str()
                    .or(failure["failure"]["reason"].as_str());
                let expected = if validation {
                    "update_validation_worker_failed"
                } else {
                    "query_workflow_state_unavailable"
                };
                assert_eq!(reason, Some(expected), "{label}: {failure}");
            }
        }
    }
}

#[tokio::test]
async fn a_workflow_task_starts_only_with_every_event() {
    for case in cases().into_iter().filter(|case| case.after == 0) {
        let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
            request_override: Some(server),
            ..MockWorkerBehavior::default()
        });
        let mut claim = case.first.clone();
        claim["task_id"] = json!(case.name);
        claim["workflow_type"] = json!("Test");
        claim["payload_codec"] = json!("avro");
        claim["total_history_events"] = json!(7);
        let mut task: WorkflowTask = serde_json::from_value(claim).unwrap();
        let client = Client::new(server.base_url()).unwrap();
        let read = client
            .fetch_remaining_workflow_history("reader", &mut task)
            .await;
        assert_eq!(read.is_ok(), case.answers, "{}: {read:?}", case.name);
        if case.answers {
            assert_eq!(task.history_events.len(), 7, "{}", case.name);
        }
    }
}

/// Its page has seven events, and says that the run has as many as the token.
fn fresh(_: &str, body: &str, _: usize) -> Option<(&'static str, String)> {
    let body: Value = serde_json::from_str(body).ok()?;
    let count: u64 = body["next_history_page_token"].as_str()?.parse().ok()?;
    let mut page = page(events(1, 7), None);
    page["task_id"] = json!("fresh");
    page["workflow_task_attempt"] = json!(1);
    page["total_history_events"] = json!(count);
    Some(("200 OK", page.to_string()))
}

/// After a checkpoint the run has more events than its task said. The first page says how many.
#[tokio::test]
async fn a_fresh_view_ends_where_its_first_page_says() {
    for (token, read) in [("7", Some(7)), ("9", None)] {
        let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
            request_override: Some(fresh),
            ..MockWorkerBehavior::default()
        });
        let mut task: WorkflowTask = serde_json::from_value(json!({
            "task_id":"fresh", "workflow_type":"Test", "payload_codec":"avro",
            "workflow_task_attempt":1, "history_events":[], "total_history_events":3,
        }))
        .unwrap();
        task.next_history_page_token = Some(token.into());
        let claim = history_loader::HistoryClaim::workflow_task(&task, "reader");
        let client = Client::new(server.base_url()).unwrap();
        let done = client.append_history_pages(&claim, &mut task, None).await;
        let count = done.ok().map(|()| task.history_events.len());
        assert_eq!(count, read, "{token}");
    }
}
