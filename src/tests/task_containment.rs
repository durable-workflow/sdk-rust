//! sdk-rust#643: a panic or an error in one task never stops a running worker.
//! Each case polls a faulty task first and an ordinary one after it.

use super::*;

const POLL: &str = "/api/worker/workflow-tasks/poll";
const FAULTY_COMPLETE: &str = "/api/worker/workflow-tasks/faulty/complete";
const FAULTY_FAIL: &str = "/api/worker/workflow-tasks/faulty/fail";
const NEXT_COMPLETE: &str = "/api/worker/workflow-tasks/next/complete";

fn recorded() -> Option<(&'static str, String)> {
    Some((
        "200 OK",
        json!({"outcome":"completed","recorded":true}).to_string(),
    ))
}

fn workflow_task(id: &str, history: Value) -> Option<(&'static str, String)> {
    let task = json!({"task_id":id, "workflow_id":format!("workflow-{id}"), "run_id":format!("run-{id}"),
        "workflow_type":id, "payload_codec":"avro", "arguments":fixture_envelope(json!([])),
        "history_events":history, "workflow_task_attempt":2, "lease_owner":"contained"});
    Some(("200 OK", json!({"task":task}).to_string()))
}

pub(super) fn faulty_then_next(
    path: &str,
    body: &str,
    number: usize,
) -> Option<(&'static str, String)> {
    if path == "/api/worker/register" {
        let request: Value = serde_json::from_str(body).unwrap();
        let reply = json!({"registered":true, "worker_id":request["worker_id"],
            "namespace":"default", "task_queue":request["task_queue"],
            "capabilities":request["capabilities"], "heartbeat_interval_seconds":3600,
            "protocol_version":"1.20", "server_capabilities":{"cooperative_cancellation":true}});
        return Some(("200 OK", reply.to_string()));
    }
    if path == "/api/cluster/info" {
        let info = json!({"worker_protocol":{"version":"1.20",
            "server_capabilities":{"cooperative_cancellation":true}}});
        return Some(("200 OK", info.to_string()));
    }
    match (path, number) {
        (POLL, 1) => workflow_task("faulty", json!([])),
        (POLL, 2) => workflow_task("next", json!([])),
        (NEXT_COMPLETE | FAULTY_FAIL, _) => recorded(),
        _ => None,
    }
}

fn refused(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == FAULTY_COMPLETE {
        return Some((
            "422 Unprocessable Entity",
            json!({"reason":"development_selection_shape_unqualified",
                "message":"InvalidArgument", "server_capabilities":{"noise":true}})
            .to_string(),
        ));
    }
    faulty_then_next(path, body, number)
}

/// The Server no longer accepts the report about the faulty task either.
fn report_refused(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == FAULTY_FAIL {
        return Some((
            "409 Conflict",
            json!({"reason":"lease_owner_mismatch"}).to_string(),
        ));
    }
    faulty_then_next(path, body, number)
}

fn credentials_refused(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == FAULTY_COMPLETE {
        return Some((
            "401 Unauthorized",
            json!({"reason":"unauthorized"}).to_string(),
        ));
    }
    faulty_then_next(path, body, number)
}

fn worker(server: &MockWorkerServer, panics: bool) -> Worker {
    let client = Client::builder(server.base_url())
        .timeout(Duration::from_secs(2))
        .build()
        .expect("client");
    let mut worker = Worker::new(client, "queue")
        .worker_id("contained")
        .max_concurrent_workflow_tasks(1)
        .poll_timeout(Duration::from_millis(10));
    worker.register_workflow("faulty", move |_, _| async move {
        assert!(!panics, "InvalidArgument: a panic in workflow code");
        Ok(Value::Null)
    });
    worker.register_workflow("next", |_, _| async move { Ok(Value::Null) });
    worker
}

async fn until_next_task(server: &MockWorkerServer, worker: &Worker) -> Result<()> {
    let next = async {
        while server.request_count(NEXT_COMPLETE) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), worker.run_until(next))
        .await
        .expect("the worker takes the next task")
}

#[tokio::test]
async fn a_panic_or_a_refused_command_fails_only_its_own_task() {
    for (panics, answers, reason, text) in [
        (
            true,
            faulty_then_next as RequestOverride,
            "workflow_task_panicked",
            "a panic in workflow code",
        ),
        (
            false,
            refused as RequestOverride,
            "workflow_task_refused",
            "Two activities or two timers",
        ),
    ] {
        let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
            request_override: Some(answers),
            ..MockWorkerBehavior::default()
        });
        let log = Arc::new(WorkerLogCapture::new(tracing::Level::ERROR));
        let worker = worker(&server, panics);
        let _log = tracing::subscriber::set_default(log.clone());
        until_next_task(&server, &worker)
            .await
            .expect("the fault stays in its task");

        let reports = server.request_bodies(FAULTY_FAIL);
        assert_eq!(reports.len(), 1, "{reason}");
        assert_eq!(reports[0]["workflow_task_attempt"], 2);
        assert_eq!(reports[0]["failure"]["reason"], reason);
        let message = reports[0]["failure"]["message"].as_str().unwrap();
        assert!(message.contains(text), "{message}");
        assert!(!message.contains("server_capabilities"), "{message}");
        let fields = log.fields();
        for expected in ["workflow-faulty", "run-faulty", text] {
            assert!(fields.contains(expected), "{expected} in {fields}");
        }
    }
}

/// Refusals whose reason starts with `worker_`, but which are about one task.
#[tokio::test]
async fn a_refusal_that_names_the_worker_fails_only_the_task() {
    fn refused(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == FAULTY_COMPLETE {
            let refusal = json!({"reason":"worker_capability_not_supported", "recorded":false,
                "capability":"worker_sessions", "outcome":"rejected"});
            return Some(("409 Conflict", refusal.to_string()));
        }
        faulty_then_next(path, body, number)
    }
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(refused),
        ..MockWorkerBehavior::default()
    });
    until_next_task(&server, &worker(&server, false))
        .await
        .expect("the refusal stays in its task");
    let report = server.request_body(FAULTY_FAIL);
    assert!(
        report["failure"]["message"]
            .as_str()
            .unwrap()
            .contains("worker_capability_not_supported"),
        "{report}"
    );
}

/// The first answers to a poll or a heartbeat are no use, and the worker takes
/// the task that comes after them.
#[tokio::test]
async fn an_answer_that_is_not_about_the_worker_does_not_stop_it() {
    fn then_a_task(
        path: &str,
        body: &str,
        number: usize,
        first: (&'static str, Value),
    ) -> Option<(&'static str, String)> {
        match (path, number) {
            (POLL, 1..=2) => Some((first.0, first.1.to_string())),
            (POLL, 3) => workflow_task("next", json!([])),
            (POLL, _) => None,
            _ => faulty_then_next(path, body, number),
        }
    }
    let answers: [(&str, RequestOverride); 5] = [
        ("a refused poll", |path, body, number| {
            let refusal = json!({"reason":"poll_request_task_kinds_conflict"});
            then_a_task(path, body, number, ("409 Conflict", refusal))
        }),
        ("a failure that says not to retry", |path, body, number| {
            let refusal = json!({"reason":"storage_unavailable", "retryable":false});
            then_a_task(path, body, number, ("503 Service Unavailable", refusal))
        }),
        ("a task without an ID", |path, body, number| {
            let task = json!({"task":{"workflow_type":"next"}});
            then_a_task(path, body, number, ("200 OK", task))
        }),
        ("a task that isn't an object", |path, body, number| {
            then_a_task(path, body, number, ("200 OK", json!({"task":[7]})))
        }),
        ("a refused heartbeat", |path, body, number| {
            if path == "/api/worker/heartbeat" {
                let refusal = json!({"reason":"validation_failed"});
                return Some(("422 Unprocessable Entity", refusal.to_string()));
            }
            then_a_task(path, body, number, ("200 OK", json!({"task":null})))
        }),
    ];
    for (name, answers) in answers {
        let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
            request_override: Some(answers),
            ..MockWorkerBehavior::default()
        });
        let log = Arc::new(WorkerLogCapture::new(tracing::Level::ERROR));
        let worker = worker(&server, false);
        let _log = tracing::subscriber::set_default(log.clone());
        until_next_task(&server, &worker)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert!(
            log.fields().contains("the worker keeps running"),
            "{name}: {}",
            log.fields()
        );
    }
}

#[test]
fn only_what_every_request_would_meet_ends_the_worker() {
    let refusal = |status: u16, reason: &str| Error::Http {
        status: reqwest::StatusCode::from_u16(status).unwrap(),
        body: json!({"reason":reason}).to_string(),
    };
    for (status, reason) in [
        (401, "unauthorized"),
        (403, "forbidden"),
        (409, "worker_registration_superseded"),
        (409, "stale_worker_registration"),
        (409, "lease_credential_mismatch"),
        (409, "worker_sdk_too_old"),
    ] {
        assert!(
            crate::task_containment::ends_worker(&refusal(status, reason)),
            "{reason}"
        );
    }
    for (status, reason) in [
        (409, "worker_capability_not_supported"),
        (409, "worker_session_unavailable"),
        (409, "worker_session_limit_exceeded"),
        (404, "worker_session_not_found"),
        (422, "validation_failed"),
        (500, "internal_error"),
    ] {
        assert!(
            !crate::task_containment::ends_worker(&refusal(status, reason)),
            "{reason}"
        );
    }
}

#[tokio::test]
async fn a_refused_failure_report_leaves_the_claim_to_expire() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(report_refused),
        ..MockWorkerBehavior::default()
    });
    let worker = worker(&server, true);
    until_next_task(&server, &worker)
        .await
        .expect("a refused report doesn't stop the worker");
    assert_eq!(server.request_count(FAULTY_FAIL), 1);
}

#[tokio::test]
async fn a_token_that_stays_refused_stops_the_worker() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(credentials_refused),
        ..MockWorkerBehavior::default()
    });
    let worker = worker(&server, false).refused_token_timeout(Duration::from_millis(600));
    let started = std::time::Instant::now();
    let error = tokio::time::timeout(
        Duration::from_secs(20),
        worker.run_until(std::future::pending()),
    )
    .await
    .expect("the worker stops")
    .expect_err("refused credentials concern the worker");
    assert!(started.elapsed() >= Duration::from_millis(600));
    assert!(
        matches!(&error, Error::WorkerTokenRefused { status: 401, route, .. }
                if route.starts_with("/worker/workflow-tasks/")),
        "{error:?}"
    );
    assert_eq!(server.request_count(FAULTY_FAIL), 0);
}

#[tokio::test]
async fn a_refused_token_at_startup_stops_the_worker_at_once() {
    fn refused(path: &str, _: &str, _: usize) -> Option<(&'static str, String)> {
        (path == "/api/worker/register").then(|| {
            (
                "401 Unauthorized",
                json!({"reason":"unauthorized"}).to_string(),
            )
        })
    }
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(refused),
        ..MockWorkerBehavior::default()
    });
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        worker(&server, false).run_until(std::future::pending()),
    )
    .await
    .expect("the worker stops")
    .expect_err("a refused registration");
    assert_eq!(authentication_status(&error), Some(401), "{error:?}");
    assert_eq!(server.request_count("/api/worker/register"), 1);
}

/// A short refusal costs neither the worker nor the outcome of finished work.
#[tokio::test]
async fn a_worker_outlasts_a_short_refusal() {
    fn refused(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        let short = path.ends_with("/heartbeat") && number == 1
            || path == "/api/worker/activity-tasks/poll" && number == 2
            || path.ends_with("/works/complete") && number <= 2;
        if short {
            return Some(("403 Forbidden", json!({"reason":"forbidden"}).to_string()));
        }
        match path {
            "/api/worker/activity-tasks/poll" if number == 1 => panicking_activity(path, body, 2),
            _ if path.ends_with("/complete") => recorded(),
            _ => None,
        }
    }
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(refused),
        ..MockWorkerBehavior::default()
    });
    let mut worker = worker(&server, false).max_concurrent_activity_tasks(1);
    worker.register_activity("works", |_, _| async move { Ok(Value::Null) });
    worker
        .run_until(tokio::time::sleep(Duration::from_secs(4)))
        .await
        .expect("the worker keeps running");
    assert_eq!(
        server.request_count("/api/worker/activity-tasks/works/complete"),
        3
    );
    assert!(server.request_count("/api/worker/activity-tasks/poll") > 2);
}

/// Each kind of request counts by itself, and only its own success resets it.
#[test]
fn each_kind_of_request_is_refused_for_itself() {
    let refused = refused_token::RefusedToken::new(Duration::from_secs(300));
    let (heartbeat, poll) = ("/worker/heartbeat", "/worker/workflow-tasks/poll");
    let start = tokio::time::Instant::now();
    let answer = |route, status, second| {
        refused.answered_at(route, status, start + Duration::from_secs(second));
        futures_util::FutureExt::now_or_never(refused.expired())
    };
    assert!(answer(heartbeat, 401, 0).is_none());
    assert!(answer(heartbeat, 401, 400).is_none(), "not registered yet");
    refused.accept_registration();
    for second in (400..700).step_by(10) {
        assert!(answer(heartbeat, 401, second).is_none());
        assert!(answer(poll, 403, second).is_none());
        assert!(answer(poll, 200, second + 5).is_none());
        assert!(answer(heartbeat, 503, second + 5).is_none());
    }
    assert!(matches!(
        answer(heartbeat, 401, 700),
        Some(Error::WorkerTokenRefused { route, status: 401, refused_for })
            if route == heartbeat && refused_for == Duration::from_secs(300)
    ));
}

fn panicking_activity(path: &str, _body: &str, number: usize) -> Option<(&'static str, String)> {
    let task = |id: &str| {
        json!({"task":{"task_id":id, "workflow_id":"workflow", "run_id":"run",
            "activity_attempt_id":format!("attempt-{id}"), "attempt_number":1,
            "activity_type":id, "payload_codec":"avro", "arguments":fixture_envelope(json!([])),
            "lease_owner":"contained"}})
        .to_string()
    };
    match (path, number) {
        ("/api/worker/activity-tasks/poll", 1) => Some(("200 OK", task("panics"))),
        ("/api/worker/activity-tasks/poll", 2) => Some(("200 OK", task("works"))),
        _ if path.ends_with("/fail") || path.ends_with("/complete") => recorded(),
        _ => None,
    }
}

#[tokio::test]
async fn a_panicking_activity_fails_only_its_own_attempt() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(panicking_activity),
        ..MockWorkerBehavior::default()
    });
    let mut worker = worker(&server, false).max_concurrent_activity_tasks(1);
    worker.register_activity("panics", |_, _| async move {
        assert!(std::hint::black_box(false), "a panic in activity code");
        Ok(Value::Null)
    });
    worker.register_activity("works", |_, _| async move { Ok(Value::Null) });
    let log = Arc::new(WorkerLogCapture::new(tracing::Level::ERROR));
    let _log = tracing::subscriber::set_default(log.clone());
    let next = async {
        while server.request_count("/api/worker/activity-tasks/works/complete") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), worker.run_until(next))
        .await
        .expect("the worker takes the next activity")
        .expect("the panic stays in its attempt");
    let report = server.request_body("/api/worker/activity-tasks/panics/fail");
    assert_eq!(report["activity_attempt_id"], "attempt-panics");
    assert!(report.to_string().contains("a panic in activity code"));
    assert!(
        log.fields().contains("activity_type=panics"),
        "{}",
        log.fields()
    );
}

fn panicking_query(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    match (path, number) {
        ("/api/worker/query-tasks/poll", 1) => {
            let task = json!({"task":{"query_task_id":"panics", "query_task_attempt":3,
                "workflow_id":"workflow", "run_id":"run", "workflow_type":"next",
                "query_name":"panics", "payload_codec":"avro", "lease_owner":"contained",
                "workflow_arguments":fixture_envelope(json!([])),
                "query_arguments":fixture_envelope(json!([])), "history_events":[]}});
            Some(("200 OK", task.to_string()))
        }
        (POLL, _) => None,
        ("/api/worker/query-tasks/panics/fail", _) => recorded(),
        _ => faulty_then_next(path, body, number),
    }
}

#[tokio::test]
async fn a_panicking_query_is_refused_at_once() {
    const FAIL: &str = "/api/worker/query-tasks/panics/fail";
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(panicking_query),
        ..MockWorkerBehavior::default()
    });
    let mut worker = worker(&server, false);
    worker.register_query("next", "panics", |_, _| async move {
        assert!(std::hint::black_box(false), "a panic in query code");
        Ok(Value::Null)
    });
    let answered = async {
        while server.request_count(FAIL) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), worker.run_until(answered))
        .await
        .expect("the worker answers the query")
        .expect("the panic stays in its query");
    let report = server.request_body(FAIL);
    assert_eq!(report["query_task_attempt"], 3);
    assert_eq!(report["failure"]["reason"], "query_rejected");
    assert!(report.to_string().contains("a panic in query code"));
}
