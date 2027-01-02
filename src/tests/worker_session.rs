use super::*;

fn options() -> WorkerSessionOptions {
    WorkerSessionOptions::new("render-1")
        .queue("gpu-workers")
        .requirements(["gpu:l4"])
}

fn affinity() -> Value {
    let mut value = options().to_wire().unwrap();
    value["namespace"] = json!("default");
    value["status"] = json!("active");
    value["lease_owner"] = json!("session-worker");
    value["lease_expires_at"] = json!("2099-01-01T00:00:00.000000Z");
    value["ttl_expires_at"] = json!("2099-01-02T00:00:00.000000Z");
    value
}

/// A session that ends soon, at the same time in every answer.
fn expiring_affinity() -> Value {
    static SESSION: OnceLock<Value> = OnceLock::new();
    SESSION.get_or_init(near_expiry_affinity).clone()
}

fn near_expiry_affinity() -> Value {
    let deadline = (SystemTime::now() + Duration::from_millis(250))
        .duration_since(UNIX_EPOCH)
        .unwrap();
    let mut value = affinity();
    value["lease_expires_at"] = json!(crate::wire_time::format_micros(
        jiff::Timestamp::new(deadline.as_secs() as i64, deadline.subsec_nanos() as i32).unwrap()
    ));
    value
}

fn responses(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let request: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    if path.ends_with("/worker/register") {
        let mut response = json!({"registered":true,"worker_id":request["worker_id"],
            "namespace":"default","task_queue":request["task_queue"],
            "protocol_version":"1.20","capability_manifest":request["capability_manifest"],
            "capabilities":request["capabilities"]});
        if path.starts_with("/bad-ack/") {
            response["capability_manifest"]["worker_sessions"]["supported"] = json!(false);
        }
        if path.starts_with("/wrong-namespace/") {
            response["namespace"] = json!("other");
        }
        return Some(("201 Created", response.to_string()));
    }
    if path.contains("/worker/registrations/") {
        return Some(("200 OK", json!({"worker_id":"session-worker","outcome":"deregistered","recovered_workflow_task_count":0}).to_string()));
    }
    if path.ends_with("/worker/sessions") || path.contains("/worker/sessions/render-") {
        let mut session = affinity();
        let named = path.split('/').find(|part| part.starts_with("render-"));
        if let Some(id) = named.or(request["session_id"].as_str()) {
            session["session_id"] = json!(id);
        }
        let mut outcome = if path.ends_with("/worker/sessions") {
            "created"
        } else {
            "heartbeat_recorded"
        };
        if request.get("reason").is_some() {
            // The sessions of a stopping worker stay open for the next one.
            session["status"] = json!(if request["reason"] == "worker_shutdown" {
                "orphaned"
            } else {
                "closed"
            });
            if path.starts_with("/lease-over/") {
                session["status"] = json!("expired");
            }
            outcome = "closed";
        }
        if path.starts_with("/other-clock/") {
            session["lease_expires_at"] = json!("2001-01-01T00:02:00Z");
            session["ttl_expires_at"] = json!("2001-01-01T00:30:00Z");
        }
        if path.starts_with("/away/") && path.ends_with("/heartbeat") {
            return Some(("503 Service Unavailable", "{}".into()));
        }
        if path.starts_with("/taken/") && path.ends_with("/heartbeat") {
            return Some((
                "409 Conflict",
                json!({"reason":"session_owner_mismatch"}).to_string(),
            ));
        }
        if path.starts_with("/not-its-own/") && request.get("reason").is_some() {
            let refusal = match named {
                Some("render-1") => Some(("409 Conflict", "session_owner_mismatch")),
                Some("render-2") => Some(("404 Not Found", "session_not_found")),
                _ => None,
            };
            if let Some((status, reason)) = refusal {
                return Some((
                    status,
                    json!({"admitted":false,"reason":reason}).to_string(),
                ));
            }
        }
        if path.starts_with("/wrong-holder/") {
            session["lease_owner"] = json!("other-worker");
        }
        if path.starts_with("/ambiguous-renew/") && path.ends_with("/heartbeat") {
            return Some((
                "200 OK",
                json!({"admitted":true,"outcome":"heartbeat_recorded"}).to_string(),
            ));
        }
        return Some((
            "200 OK",
            json!({"admitted":true,"outcome":outcome,"session":session}).to_string(),
        ));
    }
    if path.ends_with("/worker/workflow-tasks/poll") {
        return Some((
            "200 OK",
            if path.starts_with("/shutdown/") {
                json!({"task":null,"poll_status":"draining"})
            } else {
                json!({"task":null})
            }
            .to_string(),
        ));
    }
    if path.ends_with("/worker/activity-tasks/poll") {
        return Some((
            "200 OK",
            if (path.starts_with("/task/") || path.starts_with("/too-large/") || path.starts_with("/heartbeat-renew/") || path.starts_with("/expire/")) && number == 1 {
                json!({"task":{"task_id":"session-task","activity_attempt_id":"session-attempt",
                "activity_type":"render","payload_codec":"avro","attempt_number":1,
                    "lease_owner":"session-worker","worker_session":if path.starts_with("/task/") || path.starts_with("/too-large/") {affinity()} else if path.starts_with("/expire/") {expiring_affinity()} else {near_expiry_affinity()}}})
            } else {
                json!({"task":null})
            }
            .to_string(),
        ));
    }
    if path.ends_with("/status") {
        let task = path.rsplit('/').nth(1).unwrap();
        let (closed_at, closed_reason) = match task {
            "ended" => (json!("2027-01-01T00:00:00.000000Z"), json!("completed")),
            "continued" => (json!("2027-01-01T00:00:00.000000Z"), json!("continued")),
            "unknown" => {
                return Some((
                    "404 Not Found",
                    json!({"reason":"task_not_found"}).to_string(),
                ))
            }
            "refused" => {
                return Some((
                    "409 Conflict",
                    json!({"reason":"task_not_leased"}).to_string(),
                ))
            }
            _ => (Value::Null, Value::Null),
        };
        // The attempt has ended, and the activity may wait for its retry.
        return Some((
            "200 OK",
            json!({"task_id":task,"activity_attempt_id":"attempt",
            "lease_owner":"session-worker","heartbeat_recorded":false,"can_continue":false,
            "cancel_requested":false,"reason":"attempt_closed","run_closed_at":closed_at,
            "run_closed_reason":closed_reason})
            .to_string(),
        ));
    }
    if path.ends_with("/worker/activity-tasks/session-task/heartbeat") {
        if path.starts_with("/too-large/") && request["details"] == "large" {
            return Some((
                "413 Payload Too Large",
                json!({"reason":"payload_too_large","limit":1}).to_string(),
            ));
        }
        return Some(("200 OK", json!({"task_id":"session-task","activity_attempt_id":"session-attempt",
            "lease_owner":"session-worker","heartbeat_recorded":true,"can_continue":true,"cancel_requested":false,
            "worker_session":affinity()}).to_string()));
    }
    if path.ends_with("/worker/activity-tasks/session-task/renew-lease") {
        let session = if path.starts_with("/expire/") {
            expiring_affinity()
        } else {
            affinity()
        };
        return Some(("200 OK", json!({"worker_session":session}).to_string()));
    }
    if path.ends_with("/worker/activity-tasks/session-task/fail") {
        return Some(("200 OK", json!({"failed":true}).to_string()));
    }
    if path.ends_with("/worker/activity-tasks/session-task/complete") {
        return Some(("200 OK", json!({"completed":true}).to_string()));
    }
    if path.ends_with("/worker/heartbeat") {
        return Some(("200 OK", json!({"heartbeat_recorded":true}).to_string()));
    }
    if path.ends_with("/cluster/info") {
        return Some((
            "200 OK",
            json!({"limits":{"max_payload_bytes":1048576}}).to_string(),
        ));
    }
    None
}

fn setup(case: &str) -> (MockWorkerServer, Worker) {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(responses),
        ..MockWorkerBehavior::default()
    });
    let client = Client::new(format!("{}/{case}", server.base_url())).unwrap();
    let worker = Worker::new(client, "gpu-workers")
        .worker_id("session-worker")
        .capabilities(["gpu:l4"])
        .poll_timeout(Duration::from_millis(10));
    (server, worker)
}

#[tokio::test]
async fn worker_session_lifecycle_preserves_ttl_and_duplicate_close_receipt() {
    let (server, worker) = setup("lifecycle");
    assert!(worker.worker_session(options()).is_err());
    worker.register().await.unwrap();
    let session = worker.worker_session(options()).unwrap();
    assert!(!session.active());
    assert!(session.renew().await.is_err());
    let created = session.create().await.unwrap();
    assert!(session.active());
    let renewed = session.renew().await.unwrap();
    assert_eq!(
        created["session"]["ttl_expires_at"],
        renewed["session"]["ttl_expires_at"]
    );
    assert_eq!(
        session.clone().close("test_completed").await.unwrap(),
        session.close("test_completed").await.unwrap()
    );
    assert!(!session.active());
    assert!(session.create().await.is_err());
    assert_eq!(
        server.request_count("/lifecycle/api/worker/sessions/render-1"),
        1
    );
    assert_eq!(
        server.request_body("/lifecycle/api/worker/register")["capability_manifest"]
            ["sticky_execution"]["supported"],
        false
    );
}

#[tokio::test]
async fn worker_session_uncertain_receipts_never_restore_local_authority() {
    for case in ["wrong-holder", "ambiguous-renew"] {
        let (_server, worker) = setup(case);
        worker.register().await.unwrap();
        let session = worker.worker_session(options()).unwrap();
        if case == "wrong-holder" {
            assert!(session.create().await.is_err());
        } else {
            session.create().await.unwrap();
            assert!(session.renew().await.is_err());
        }
        assert!(!session.active());
    }
}

#[tokio::test]
async fn worker_session_registry_bounds_handles_and_refuses_identity_changes() {
    let (_server, worker) = setup("capacity");
    let worker = worker.max_concurrent_worker_sessions(1);
    worker.register().await.unwrap();
    let first = worker.worker_session(options()).unwrap();
    assert!(worker.worker_session(options().ttl_seconds(60)).is_err());
    assert!(worker
        .worker_session(WorkerSessionOptions::new("other"))
        .is_err());
    assert_eq!(
        first.options(),
        worker.worker_session(options()).unwrap().options()
    );
}

#[tokio::test]
async fn worker_session_failed_or_uncreated_dropped_handles_release_capacity() {
    for case in ["capacity", "wrong-holder"] {
        let (_server, worker) = setup(case);
        let worker = worker.max_concurrent_worker_sessions(1);
        worker.register().await.unwrap();
        let first = worker.worker_session(options()).unwrap();
        if case == "wrong-holder" {
            assert!(first.create().await.is_err());
        }
        assert!(worker
            .worker_session(WorkerSessionOptions::new("replacement"))
            .is_err());
        drop(first);
        assert!(worker
            .worker_session(WorkerSessionOptions::new("replacement"))
            .is_ok());
    }
}

#[tokio::test]
async fn worker_session_admitted_dropped_handle_keeps_capacity_until_authority_ends() {
    let (_server, worker) = setup("lifecycle");
    let worker = worker.max_concurrent_worker_sessions(1);
    worker.register().await.unwrap();
    let first = worker.worker_session(options()).unwrap();
    first.create().await.unwrap();
    drop(first);
    assert!(worker
        .worker_session(WorkerSessionOptions::new("replacement"))
        .is_err());
    worker
        .worker_session(options())
        .unwrap()
        .close("done")
        .await
        .unwrap();
    assert!(worker
        .worker_session(WorkerSessionOptions::new("replacement"))
        .is_ok());
}

#[tokio::test]
async fn worker_session_task_affinity_reaches_activity_without_extra_create() {
    let (server, mut worker) = setup("task");
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    worker.register_activity("render", move |ctx, _args| {
        observed.fetch_add(1, Ordering::SeqCst);
        async move {
            let session = ctx.worker_session().expect("typed activity affinity");
            assert!(session.active());
            assert_eq!(session.options().session_id(), "render-1");
            Ok(json!(42))
        }
    });
    worker.register().await.unwrap();
    assert_eq!(
        worker.poll_activity_once().await.unwrap(),
        ManagedPollOutcome::Handled
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(server.request_count("/task/api/worker/sessions"), 0);
    assert_eq!(
        server.request_count("/task/api/worker/activity-tasks/session-task/complete"),
        1
    );
    assert_eq!(worker.session_available(), 9);
}

#[tokio::test]
async fn worker_session_whose_lease_ran_out_lets_the_worker_stop() {
    let (server, worker) = setup("lease-over");
    worker.register().await.unwrap();
    let session = worker.worker_session(options()).unwrap();
    session.create().await.unwrap();
    worker.run_until(async {}).await.unwrap();
    assert!(!session.active());
    let left = "/lease-over/api/worker/registrations/session-worker/deregister";
    assert_eq!(server.request_count(left), 1);
}

/// Another worker has the first session, the second doesn't exist any more, and
/// only the third is still this worker's. It asks to close all of them.
#[tokio::test]
async fn a_worker_stops_without_an_error_when_sessions_are_no_longer_its_own() {
    let (server, worker) = setup("not-its-own");
    worker.register().await.unwrap();
    let ids = ["render-1", "render-2", "render-3"];
    for id in ids {
        let options = WorkerSessionOptions::new(id).queue("gpu-workers");
        let session = worker.worker_session(options).unwrap();
        session.create().await.unwrap();
    }
    worker.run_until(async {}).await.unwrap();
    for id in ids {
        let closed = format!("/not-its-own/api/worker/sessions/{id}");
        assert_eq!(server.request_count(&closed), 1, "{id}");
    }
    let left = "/not-its-own/api/worker/registrations/session-worker/deregister";
    assert_eq!(server.request_count(left), 1);

    // The workflow's own code still learns that the session wasn't its own.
    let (_server, worker) = setup("not-its-own");
    worker.register().await.unwrap();
    let session = worker.worker_session(options()).unwrap();
    session.create().await.unwrap();
    let refused = session.close("done").await.unwrap_err().to_string();
    assert!(refused.contains("session_owner_mismatch"), "{refused}");
    worker.run_until(async {}).await.unwrap();
}

#[tokio::test]
async fn worker_session_shutdown_closes_owned_sessions_before_deregistration() {
    let (server, worker) = setup("shutdown");
    worker.register().await.unwrap();
    let session = worker.worker_session(options()).unwrap();
    session.create().await.unwrap();
    worker.run_until(async {}).await.unwrap();
    assert!(!session.active());
    let requests = server.requests.lock().unwrap();
    let close = requests
        .iter()
        .position(|request| {
            request.method == "DELETE" && request.path.ends_with("/sessions/render-1")
        })
        .unwrap();
    let deregister = requests
        .iter()
        .position(|request| {
            request
                .path
                .ends_with("/registrations/session-worker/deregister")
        })
        .unwrap();
    assert!(close < deregister);
}

#[test]
fn worker_session_parallel_routing_covers_every_activity_leaf() {
    let ctx = workflow_context(Vec::new());
    let mut group = Box::pin(
        ctx.parallel(nested_parallel_operations())
            .in_worker_session(options()),
    );
    let mut cx = TaskContext::from_waker(noop_waker_ref());
    assert!(group.as_mut().poll(&mut cx).is_pending());
    let commands = ctx.take_commands().unwrap();
    let activities: Vec<_> = commands
        .iter()
        .filter(|command| command["type"] == "schedule_activity")
        .collect();
    assert_eq!(activities.len(), 2);
    for activity in activities {
        assert_eq!(activity["worker_session"], options().to_wire().unwrap());
    }
}

#[tokio::test]
async fn worker_session_activity_heartbeat_updates_local_session_lease() {
    let (server, mut worker) = setup("heartbeat-renew");
    worker.register_activity("render", |ctx, _| async move {
        ctx.heartbeat(json!({"phase":"running"})).await?;
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(ctx.worker_session().unwrap().active());
        Ok(json!(42))
    });
    worker.register().await.unwrap();
    assert_eq!(
        worker.poll_activity_once().await.unwrap(),
        ManagedPollOutcome::Handled
    );
    assert_eq!(
        server.request_count("/heartbeat-renew/api/worker/activity-tasks/session-task/complete"),
        1
    );
}

/// No other attempt would do better, and the claim and the session still hold.
#[tokio::test]
async fn a_heartbeat_that_is_not_recorded_fails_the_activity_for_good_unless_it_handles_the_error()
{
    for (large, handles) in [(true, true), (true, false), (false, true), (false, false)] {
        let (server, mut worker) = setup("too-large");
        worker.register_activity("render", move |ctx, _| async move {
            let refused = if large {
                ctx.heartbeat("large").await
            } else {
                ctx.heartbeat(f64::NAN).await
            };
            // A list with 17 levels, one more than a heartbeat may have.
            let deep = (0..17).fold(json!(1), |inner, _| json!([inner]));
            assert!(matches!(ctx.heartbeat(&deep).await, Err(Error::Codec(_))));
            ctx.heartbeat(&deep[0]).await?;
            assert!(ctx.worker_session().unwrap().active());
            if !handles {
                refused?;
            }
            ctx.heartbeat("small").await?;
            Ok(json!(42))
        });
        worker.register().await.unwrap();
        worker.poll_activity_once().await.unwrap();
        let task = "/too-large/api/worker/activity-tasks/session-task";
        if handles {
            assert_eq!(server.request_count(&format!("{task}/complete")), 1);
        } else {
            let failure = &server.request_body(&format!("{task}/fail"))["failure"];
            assert_eq!(failure["type"], "ActivityCodecError");
            assert_eq!(failure["non_retryable"], true);
        }
    }
}

#[tokio::test]
async fn worker_session_expiry_drops_callback_without_application_heartbeats() {
    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let (server, mut worker) = setup("expire");
    let stopped = Arc::new(AtomicBool::new(false));
    let observed = stopped.clone();
    worker.register_activity("render", move |_ctx, _| {
        let guard = Dropped(observed.clone());
        async move {
            let _guard = guard;
            std::future::pending::<Result<Value>>().await
        }
    });
    worker.register().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), worker.poll_activity_once())
        .await
        .unwrap()
        .unwrap();
    assert!(stopped.load(Ordering::SeqCst));
    assert_eq!(
        server.request_count("/expire/api/worker/activity-tasks/session-task/complete"),
        0
    );
    assert_eq!(
        server.request_count("/expire/api/worker/activity-tasks/session-task/heartbeat"),
        0
    );
}

/// Looks at the session as a running worker does when half of the lease is over,
/// and returns how often the Server was asked to renew it until then.
async fn keep_when_due(server: &MockWorkerServer, case: &str, session: &WorkerSession) -> usize {
    session.state.lock().unwrap().renew_at = Some(Instant::now());
    session.keep().await;
    server.request_count(&format!("/{case}/api/worker/sessions/render-1/heartbeat"))
}

async fn held(case: &str) -> (MockWorkerServer, Worker, WorkerSession) {
    let (server, worker) = setup(case);
    worker.register().await.unwrap();
    let session = worker.worker_session(options()).unwrap();
    session.create().await.unwrap();
    (server, worker, session)
}

#[tokio::test]
async fn an_idle_session_is_renewed_when_half_of_its_lease_is_over() {
    let (server, _worker, session) = held("idle").await;
    let path = "/idle/api/worker/sessions/render-1/heartbeat";
    session.keep().await;
    assert_eq!(server.request_count(path), 0);
    assert_eq!(keep_when_due(&server, "idle", &session).await, 1);
    session.keep().await;
    assert_eq!(server.request_count(path), 1);
    session.close("done").await.unwrap();
    assert_eq!(keep_when_due(&server, "idle", &session).await, 1);
}

#[tokio::test]
async fn a_session_is_lost_only_when_the_server_refuses_its_renewal() {
    let (server, _worker, session) = held("away").await;
    assert_eq!(keep_when_due(&server, "away", &session).await, 1);
    assert!(session.active());
    let (renew_at, _) = session.renewal().unwrap();
    assert!(renew_at <= Instant::now() + crate::worker_session::KEEP_INTERVAL);
    let (server, _worker, session) = held("taken").await;
    assert_eq!(keep_when_due(&server, "taken", &session).await, 1);
    assert!(!session.active());
}

fn start_activity(worker: &Worker, task: &str) {
    start_activity_in(worker, task, affinity());
}

fn start_activity_in(worker: &Worker, task: &str, session: Value) -> WorkerSession {
    let task = serde_json::from_value(json!({"task_id":task,"workflow_id":task,
        "activity_attempt_id":"attempt","activity_type":"render","payload_codec":"avro",
        "attempt_number":1,"lease_owner":"session-worker","worker_session":session}));
    worker.track_session_task(&task.unwrap()).unwrap().unwrap()
}

/// The Server ended the session of this ID and gave the next activity a new one.
#[tokio::test]
async fn an_activity_gets_the_session_that_the_server_gave_it() {
    let (_server, worker) = setup("given");
    let worker = worker.max_concurrent_worker_sessions(1);
    worker.register().await.unwrap();
    let first = start_activity_in(&worker, "first", affinity());
    let mut later = affinity();
    later["ttl_expires_at"] = json!("2099-01-03T00:00:00.000000Z");
    let later = start_activity_in(&worker, "later", later);
    assert!(Arc::ptr_eq(&first.state, &later.state));

    let mut shorter = affinity();
    shorter["lease_seconds"] = json!(60);
    let shorter = start_activity_in(&worker, "shorter", shorter.clone());
    assert_eq!(shorter.options().lease_duration(), Duration::from_secs(60));
    // The first activity still runs, and its answers name the new options.
    first
        .track_from(&shorter.snapshot().unwrap().unwrap(), Instant::now())
        .unwrap();
    assert!(first.active());

    // The Server counts the slots. It has freed that of the session before.
    let mut other = affinity();
    other["session_id"] = json!("render-2");
    assert!(start_activity_in(&worker, "other", other).active());
}

/// An activity with the policy "abandon" goes on when its workflow has ended.
#[tokio::test]
async fn an_activity_that_outlives_its_workflow_does_not_keep_the_session() {
    let (server, worker, session) = held("outlived").await;
    start_activity(&worker, "ended");
    assert_eq!(keep_when_due(&server, "outlived", &session).await, 0);
    // The activity renews its own lease, and the Server the session's with it.
    session.track_from(&affinity(), Instant::now()).unwrap();
    assert!(session.renewal().is_some());
    assert_eq!(keep_when_due(&server, "outlived", &session).await, 0);
    assert!(session.renewal().is_none());
    start_activity(&worker, "open");
    assert_eq!(keep_when_due(&server, "outlived", &session).await, 1);
}

#[tokio::test]
async fn a_session_is_renewed_until_every_workflow_that_used_it_has_ended() {
    for (tasks, renewed) in [
        (&["ended"][..], false),
        (&["unknown"], false),
        (&["ended", "unknown"], false),
        (&["waits-for-its-retry"], true),
        (&["continued"], true),
        (&["refused"], true),
        (&["ended", "open"], true),
    ] {
        let (server, worker, session) = held("used").await;
        for task in tasks {
            start_activity(&worker, task);
        }
        for round in 1..=2 {
            let asked = keep_when_due(&server, "used", &session).await;
            if round == 1 || renewed {
                assert_eq!(asked, if renewed { round } else { 0 }, "{tasks:?}");
            }
        }
        assert!(session.active());
    }
}

/// The Server's clock is many years behind the worker's.
#[tokio::test]
async fn a_session_lasts_as_long_on_a_worker_with_another_clock() {
    let asked = Instant::now();
    let (_server, _worker, session) = held("other-clock").await;
    let (_, expires) = session.renewal().unwrap();
    let lease = Duration::from_secs(120);
    assert!((asked + lease..=Instant::now() + lease).contains(&expires));
}
