use super::*;

const POLL: &str = "/api/worker/activity-tasks/poll";
const RENEW: &str = "/api/worker/activity-tasks/lease-task/renew-lease";
const COMPLETE: &str = "/api/worker/activity-tasks/lease-task/complete";
const FAIL: &str = "/api/worker/activity-tasks/lease-task/fail";
const HEARTBEAT: &str = "/api/worker/activity-tasks/lease-task/heartbeat";
const ADMIT: &str = "/api/worker/activity-tasks/lease-task/admit";
const RELEASE: &str = "/api/worker/activity-tasks/lease-task/release";
const REGISTRATION: &str = "fedcba9876543210fedcba9876543210";

fn timestamp(after: Duration) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap() + after;
    crate::wire_time::format_micros(
        crate::wire_time::Timestamp::new(now.as_secs() as i64, now.subsec_nanos() as i32).unwrap(),
    )
}

fn delivery() -> Value {
    json!({
        "server_capabilities":{"activity_lease_renewal":true},
        "server_time":timestamp(Duration::ZERO),
        "task":{
            "task_id":"lease-task","workflow_id":"lease-workflow","run_id":"lease-run",
            "activity_execution_id":"lease-execution","activity_attempt_id":"lease-attempt",
            "activity_type":"LeaseActivity","attempt_number":1,"lease_owner":"lease-worker",
            "namespace":"named-test","task_queue":"lease-queue","payload_codec":"avro",
            "lease_expires_at":timestamp(Duration::from_millis(450)),"deadlines":{},
            "arguments":encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap(),
        }
    })
}

fn renewal() -> Value {
    json!({
        "workflow_task_id":"lease-task","workflow_instance_id":"lease-workflow",
        "workflow_run_id":"lease-run","activity_execution_id":"lease-execution",
        "activity_attempt_id":"lease-attempt","attempt_number":1,"lease_owner":"lease-worker",
        "lease_renewed":true,"can_continue":true,"cancel_requested":false,
        "heartbeat_recorded":false,"reason":null,"server_time":timestamp(Duration::ZERO),
        "lease_expires_at":timestamp(Duration::from_millis(450)),
    })
}

fn replies(path: &str, _: &str, _: usize) -> Option<(&'static str, String)> {
    let value = match path {
        POLL => delivery(),
        RENEW => renewal(),
        COMPLETE | FAIL => json!({"completed":true,"recorded":true}),
        _ => return None,
    };
    Some(("200 OK", value.to_string()))
}

fn worker(server: &MockWorkerServer) -> Worker {
    Worker::new(
        Client::builder(server.base_url())
            .namespace("named-test")
            .worker_token(Some("worker-test-token".into()))
            .build()
            .unwrap(),
        "lease-queue",
    )
    .worker_id("lease-worker")
}

fn server(overrides: RequestOverride) -> MockWorkerServer {
    MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(overrides),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    })
}

fn provisional_replies(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let value = match path {
        "/api/worker/register" => {
            let request: Value = serde_json::from_str(body).unwrap();
            assert!(request["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .any(|flag| { flag == crate::activity_delivery::CAPABILITY }));
            json!({"registered":true,"worker_id":"lease-worker","task_queue":"lease-queue",
                "namespace":"named-test","registration_token":REGISTRATION,
                "server_capabilities":{"activity_delivery_release_v1":{"supported":true,"version":1}}})
        }
        POLL => {
            let mut wire = delivery();
            wire["task"]["admission_required"] = json!(true);
            wire["task"]["lease_expires_at"] = json!(timestamp(Duration::from_secs(10)));
            wire
        }
        ADMIT | RELEASE => {
            let request: Value = serde_json::from_str(body).unwrap();
            assert_eq!(
                request,
                json!({"activity_attempt_id":"lease-attempt",
                "lease_owner":"lease-worker","registration_token":REGISTRATION})
            );
            json!({"task_id":"lease-task","activity_attempt_id":"lease-attempt",
                "lease_owner":"lease-worker","outcome":if path == ADMIT {"admitted"} else {"released"},
                "attempt_number":1,"lease_expires_at":timestamp(Duration::from_secs(10)),"deadlines":{}})
        }
        RENEW => {
            let mut wire = renewal();
            wire["lease_expires_at"] = json!(timestamp(Duration::from_secs(15)));
            wire
        }
        _ => return replies(path, body, number),
    };
    Some(("200 OK", value.to_string()))
}

#[tokio::test]
async fn provisional_activity_retries_the_same_admission_before_running_once() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(provisional_replies),
        drop_request: Some(|path, number| path == ADMIT && number == 1),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let mut worker = worker(&server);
    let ran = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&ran);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        calls.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!(true)) }
    });

    worker.register().await.unwrap();
    worker.poll_activity_once().await.unwrap();

    assert_eq!(ran.load(Ordering::SeqCst), 1);
    assert_identical_requests(&server, ADMIT, 2);
    let paths = server.captured_paths();
    let order = |path| paths.iter().position(|value| value == path).unwrap();
    assert!(order(POLL) < order(ADMIT));
    assert!(order(ADMIT) < order(RENEW));
    assert!(order(RENEW) < order(COMPLETE));
    assert_eq!(server.request_count(RELEASE), 0);
}

fn slow_admission(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    match path {
        POLL => {
            let mut wire = delivery();
            wire["task"]["admission_required"] = json!(true);
            wire["task"]["lease_expires_at"] = json!(timestamp(Duration::from_secs(10)));
            wire["task"]["retry_policy"] = json!({"heartbeat_timeout": 2});
            Some(("200 OK", wire.to_string()))
        }
        ADMIT => {
            // Admission takes real time, then starts a full heartbeat interval.
            std::thread::sleep(Duration::from_millis(400));
            let receipt = json!({"task_id":"lease-task","activity_attempt_id":"lease-attempt",
                "lease_owner":"lease-worker","outcome":"admitted","attempt_number":1,
                "lease_expires_at":timestamp(Duration::from_secs(10)),
                "deadlines":{"heartbeat":timestamp(Duration::from_secs(2))}});
            Some(("200 OK", receipt.to_string()))
        }
        _ => provisional_replies(path, body, number),
    }
}

/// The Server that admits the activity has a clock of its own, `AHEAD` seconds
/// before or after that of the Server that answered the poll.
fn admitted_elsewhere<const AHEAD: i64>(
    path: &str,
    body: &str,
    number: usize,
) -> Option<(&'static str, String)> {
    let elsewhere = |after: i64| {
        let now = crate::wire_time::parse_instant(&timestamp(Duration::ZERO)).unwrap();
        let time = now + jiff::SignedDuration::from_secs(AHEAD + after);
        json!(crate::wire_time::format_micros(time))
    };
    match path {
        ADMIT => {
            let receipt = json!({"task_id":"lease-task","activity_attempt_id":"lease-attempt",
                "lease_owner":"lease-worker","outcome":"admitted","attempt_number":1,
                "lease_expires_at":elsewhere(10),
                "deadlines":{"heartbeat":elsewhere(1),"start_to_close":elsewhere(3)}});
            Some(("200 OK", receipt.to_string()))
        }
        POLL => {
            let mut wire = delivery();
            wire["task"]["admission_required"] = json!(true);
            wire["task"]["lease_expires_at"] = json!(timestamp(Duration::from_secs(10)));
            wire["task"]["retry_policy"] =
                json!({"heartbeat_timeout": 1, "start_to_close_timeout": 3});
            Some(("200 OK", wire.to_string()))
        }
        RENEW => {
            let mut wire = renewal();
            wire["server_time"] = elsewhere(0);
            wire["lease_expires_at"] = elsewhere(10);
            Some(("200 OK", wire.to_string()))
        }
        _ => provisional_replies(path, body, number),
    }
}

#[tokio::test]
async fn an_admission_by_a_server_with_another_clock_gives_the_whole_limits() {
    for elsewhere in [admitted_elsewhere::<-5>, admitted_elsewhere::<5>] {
        for (runs, completed) in [(700, 1), (1_300, 0)] {
            let server = server(elsewhere);
            let mut worker = worker(&server);
            worker.register_activity("LeaseActivity", move |_ctx, _args| async move {
                tokio::time::sleep(Duration::from_millis(runs)).await;
                Ok(json!(true))
            });
            worker.register().await.unwrap();
            worker.poll_activity_once().await.unwrap();
            assert_eq!(server.request_count(COMPLETE), completed, "{runs} ms");
        }
    }
}

/// The poll waited longer than a lease, and the admission's answer takes most of
/// one. No renewal gets through.
fn late_admission(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let lease = Duration::from_millis(1_500);
    match path {
        POLL => {
            std::thread::sleep(Duration::from_millis(1_600));
            let mut wire = delivery();
            wire["task"]["admission_required"] = json!(true);
            wire["task"]["lease_expires_at"] = json!(timestamp(Duration::from_secs(10)));
            wire["task"]["retry_policy"] = json!({"start_to_close_timeout": 10});
            Some(("200 OK", wire.to_string()))
        }
        ADMIT => {
            let receipt = json!({"task_id":"lease-task","activity_attempt_id":"lease-attempt",
                "lease_owner":"lease-worker","outcome":"admitted","attempt_number":1,
                "lease_expires_at":timestamp(lease),
                "deadlines":{"start_to_close":timestamp(Duration::from_secs(10))}});
            std::thread::sleep(Duration::from_millis(900));
            Some(("200 OK", receipt.to_string()))
        }
        RENEW => Some(("503 Service Unavailable", json!({}).to_string())),
        _ => provisional_replies(path, body, number),
    }
}

#[tokio::test]
async fn a_slow_admission_does_not_make_the_lease_longer() {
    let server = server(late_admission);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(900)).await;
        Ok(json!(true))
    });
    worker.register().await.unwrap();
    worker.poll_activity_once().await.unwrap();
    assert_eq!(server.request_count(COMPLETE), 0);
}

#[tokio::test]
async fn admission_latency_does_not_overstate_the_admitted_heartbeat_interval() {
    let server = server(slow_admission);
    let mut worker = worker(&server);
    let ran = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&ran);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        calls.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!(true)) }
    });

    worker.register().await.unwrap();
    worker.poll_activity_once().await.unwrap();

    assert_eq!(ran.load(Ordering::SeqCst), 1);
    assert_eq!(server.request_count(ADMIT), 1);
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(RELEASE), 0);
}

/// The Server had no task for longer than the activity's own timeouts. It
/// stamps `server_time` and the deadlines when it answers.
fn long_wait(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let deadlines = || {
        json!({"start_to_close":timestamp(Duration::from_secs(1)),
            "heartbeat":timestamp(Duration::from_millis(900))})
    };
    match path {
        POLL => {
            std::thread::sleep(Duration::from_millis(1_500));
            let mut wire = delivery();
            wire["task"]["lease_expires_at"] = json!(timestamp(Duration::from_secs(1)));
            wire["task"]["retry_policy"] = json!({"heartbeat_timeout": 1});
            wire["task"]["deadlines"] = deadlines();
            Some(("200 OK", wire.to_string()))
        }
        ADMIT => {
            let (status, receipt) = provisional_replies(path, body, number)?;
            let mut receipt: Value = serde_json::from_str(&receipt).unwrap();
            receipt["deadlines"] = deadlines();
            Some((status, receipt.to_string()))
        }
        _ => provisional_replies(path, body, number),
    }
}

#[tokio::test]
async fn a_poll_that_waited_longer_than_the_timeouts_still_runs_the_activity() {
    /// The first renewal fails, so only the poll shows how long the lease is.
    fn unconfirmed(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW && number == 1 {
            return Some((
                "503 Service Unavailable",
                json!({"reason":"backend_lock_pressure"}).to_string(),
            ));
        }
        long_wait(path, body, number)
    }
    for replies in [long_wait as RequestOverride, unconfirmed] {
        let server = server(replies);
        let mut worker = worker(&server);
        let ran = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&ran);
        worker.register_activity("LeaseActivity", move |_ctx, _args| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok(json!(true)) }
        });

        worker.register().await.unwrap();
        worker.poll_activity_once().await.unwrap();

        assert_eq!(ran.load(Ordering::SeqCst), 1);
        assert_eq!(server.request_count(ADMIT), 1);
        assert_eq!(server.request_count(COMPLETE), 1);
        assert_eq!(server.request_count(RELEASE), 0);
    }
}

#[tokio::test]
async fn draining_worker_releases_a_provisional_delivery_without_starting_it() {
    static HOLD: std::sync::LazyLock<(Mutex<bool>, std::sync::Condvar)> =
        std::sync::LazyLock::new(|| (Mutex::new(true), std::sync::Condvar::new()));
    let server = server(|path, body, number| {
        if path == POLL {
            let (guard, timeout) = HOLD
                .1
                .wait_timeout_while(HOLD.0.lock().unwrap(), Duration::from_secs(4), |held| *held)
                .unwrap();
            assert!(!timeout.timed_out() && !*guard);
        }
        provisional_replies(path, body, number)
    });
    let mut worker = worker(&server);
    let ran = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&ran);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        calls.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!(true)) }
    });
    let stop = Arc::new(AtomicBool::new(false));
    worker.run_stop = Some(Arc::clone(&stop));
    worker.register().await.unwrap();
    let poll = tokio::spawn(async move { worker.poll_activity_once().await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while server.request_count(POLL) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    stop.store(true, Ordering::SeqCst);
    *HOLD.0.lock().unwrap() = false;
    HOLD.1.notify_one();

    poll.await.unwrap().unwrap();
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    assert_eq!(server.request_count(RELEASE), 1);
    assert_eq!(server.request_count(ADMIT), 0);
    assert_eq!(server.request_count(RENEW), 0);
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn acknowledged_admission_drains_when_shutdown_begins_in_flight() {
    static HOLD: std::sync::LazyLock<(Mutex<bool>, std::sync::Condvar)> =
        std::sync::LazyLock::new(|| (Mutex::new(true), std::sync::Condvar::new()));
    let server = server(|path, body, number| {
        if path == ADMIT {
            let (guard, timeout) = HOLD
                .1
                .wait_timeout_while(HOLD.0.lock().unwrap(), Duration::from_secs(4), |held| *held)
                .unwrap();
            assert!(!timeout.timed_out() && !*guard);
        }
        provisional_replies(path, body, number)
    });
    let mut worker = worker(&server);
    let ran = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&ran);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        calls.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!(true)) }
    });
    let stop = Arc::new(AtomicBool::new(false));
    worker.run_stop = Some(Arc::clone(&stop));
    let worker = worker.with_storage_admission(Arc::clone(&stop));
    worker.register().await.unwrap();
    let poll = tokio::spawn(async move { worker.poll_activity_once().await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while server.request_count(ADMIT) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    stop.store(true, Ordering::SeqCst);
    *HOLD.0.lock().unwrap() = false;
    HOLD.1.notify_one();

    poll.await.unwrap().unwrap();
    assert_eq!(ran.load(Ordering::SeqCst), 1);
    assert_eq!(server.request_count(RELEASE), 0);
    assert_eq!(server.request_count(COMPLETE), 1);
}

#[tokio::test]
async fn advertised_activity_renewal_does_not_discover_on_the_hot_path() {
    let server = server(replies);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async { Ok(json!(true)) });
    for _ in 0..3 {
        worker.poll_activity_once().await.unwrap();
        // The first completion discovers the separate inline-payload policy.
        // Subsequent activities must not add lease capability discoveries.
        assert_eq!(server.request_count("/api/cluster/info"), 1);
    }
    assert_eq!(server.request_count(RENEW), 3);
    assert_eq!(server.request_count(COMPLETE), 3);
}

#[tokio::test]
async fn automatic_renewal_keeps_a_callback_past_its_original_lease() {
    let server = server(replies);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(850)).await;
        Ok(json!({"value":9_223_372_036_854_775_000_i64,"optional":null,"text":"継続"}))
    });
    worker.poll_activity_once().await.unwrap();
    assert!(
        server.request_count(RENEW) >= 2,
        "original claim must be maintained"
    );
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(HEARTBEAT), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

fn missing_identity(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == POLL {
        let mut wire = delivery();
        wire["task"].as_object_mut().unwrap().remove("run_id");
        return Some(("200 OK", wire.to_string()));
    }
    replies(path, body, number)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawned_activity_poll_maintains_a_cooperative_callback() {
    let server = server(replies);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(850)).await;
        Ok(json!(true))
    });
    tokio::spawn(async move { worker.poll_activity_once().await })
        .await
        .unwrap()
        .unwrap();
    assert!(server.request_count(RENEW) >= 2);
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(FAIL), 0);
    assert_eq!(server.request_count(HEARTBEAT), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawned_activity_poll_maintains_a_blocking_callback_with_a_spare_thread() {
    let server = server(replies);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        std::thread::sleep(Duration::from_millis(850));
        Ok(json!(true))
    });
    tokio::spawn(async move { worker.poll_activity_once().await })
        .await
        .unwrap()
        .unwrap();
    assert!(
        server.request_count(RENEW) >= 2,
        "maintenance must run on the available executor thread during the callback"
    );
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(FAIL), 0);
    assert_eq!(server.request_count(HEARTBEAT), 0);
}

#[tokio::test]
async fn affirmative_capability_requires_original_identity_before_callback() {
    let server = server(missing_identity);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        seen.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!(true)) }
    });
    worker.poll_activity_once().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

struct Dropped(Arc<AtomicBool>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn revoked(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == RENEW && number > 1 {
        return Some((
            "409 Conflict",
            json!({"reason":"stale_attempt","can_continue":false}).to_string(),
        ));
    }
    replies(path, body, number)
}

#[tokio::test]
async fn lost_renewal_drops_callback_and_sends_no_terminal_result() {
    let server = server(revoked);
    let dropped = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicBool::new(false));
    let (drop_seen, completed_seen) = (Arc::clone(&dropped), Arc::clone(&completed));
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        let (drop_seen, completed_seen) = (Arc::clone(&drop_seen), Arc::clone(&completed_seen));
        async move {
            let _drop = Dropped(drop_seen);
            tokio::time::sleep(Duration::from_millis(700)).await;
            completed_seen.store(true, Ordering::SeqCst);
            Ok(json!(true))
        }
    });
    worker.poll_activity_once().await.unwrap();
    assert!(!completed.load(Ordering::SeqCst));
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

fn business_deadline(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == POLL {
        let mut wire = delivery();
        wire["task"]["deadlines"] = json!({"run":timestamp(Duration::from_millis(180))});
        return Some(("200 OK", wire.to_string()));
    }
    replies(path, body, number)
}

#[tokio::test]
async fn renewals_do_not_extend_original_run_deadline() {
    let server = server(business_deadline);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn retained_callback_client_cannot_publish_after_worker_settlement() {
    let server = server(replies);
    let retained = Arc::new(Mutex::new(None::<Client>));
    let seen = Arc::clone(&retained);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", move |ctx, _args| {
        *seen.lock().unwrap() = Some(ctx.client.clone());
        async { Ok(json!(true)) }
    });
    worker.poll_activity_once().await.unwrap();
    let client = retained.lock().unwrap().take().unwrap();
    let result = client
        .complete_activity_task("lease-task", "lease-attempt", "lease-worker", true, "avro")
        .await;
    assert!(matches!(result, Err(Error::ActivityExecutionAbandoned(_))));
    assert_eq!(server.request_count(COMPLETE), 1);
}

#[tokio::test]
async fn canonical_client_discovery_cannot_be_bypassed_by_missing_poll_capabilities() {
    fn cached(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == POLL {
            let mut wire = delivery();
            wire.as_object_mut().unwrap().remove("server_capabilities");
            wire["task"].as_object_mut().unwrap().remove("run_id");
            return Some(("200 OK", wire.to_string()));
        }
        replies(path, body, number)
    }
    let server = server(cached);
    let mut worker = worker(&server);
    worker.client.control_token = Some("control-test-token".to_owned());
    worker.client.cluster_info().await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        seen.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!(true)) }
    });
    worker.poll_activity_once().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(server.request_count(COMPLETE), 0);
}

fn heartbeat_budget(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == POLL {
        let mut wire = delivery();
        wire["task"]["retry_policy"] = json!({"heartbeat_timeout":1});
        let delivered =
            crate::wire_time::parse_instant(wire["server_time"].as_str().unwrap()).unwrap();
        wire["task"]["deadlines"]["heartbeat"] = json!(crate::wire_time::format_micros(
            delivered
                .checked_add(jiff::SignedDuration::from_secs(1))
                .unwrap()
        ));
        return Some(("200 OK", wire.to_string()));
    }
    if path == HEARTBEAT {
        let mut value = renewal();
        value["task_id"] = json!("lease-task");
        value["heartbeat_recorded"] = json!(true);
        value["last_heartbeat_at"] = json!(timestamp(Duration::ZERO));
        return Some(("200 OK", value.to_string()));
    }
    replies(path, body, number)
}

#[tokio::test]
async fn runtime_renewals_do_not_fabricate_application_progress() {
    let server = server(heartbeat_budget);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(1400)).await;
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert!(server.request_count(RENEW) >= 2);
    assert_eq!(server.request_count(HEARTBEAT), 0);
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn real_acknowledged_progress_extends_only_its_recorded_heartbeat_interval() {
    let server = server(heartbeat_budget);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |ctx, _args| async move {
        tokio::time::sleep(Duration::from_millis(600)).await;
        ctx.heartbeat(json!({"processed":1})).await?;
        tokio::time::sleep(Duration::from_millis(600)).await;
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert_eq!(server.request_count(HEARTBEAT), 1);
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn repeated_transient_renewal_failures_grant_no_additional_execution_time() {
    fn unavailable(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW && number > 1 {
            return Some((
                "503 Service Unavailable",
                json!({"reason":"backend_lock_pressure"}).to_string(),
            ));
        }
        replies(path, body, number)
    }
    let server = server(unavailable);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(850)).await;
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert!(server.request_count(RENEW) >= 2);
    // Still no execution past the acknowledged grant, but the claim is now
    // released explicitly instead of held silently until the lease expires.
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_worker_lost_release(&server);
}

/// The single release report a Worker sends for a claim it could not keep.
fn assert_worker_lost_release(server: &MockWorkerServer) {
    let bodies = server.request_bodies(FAIL);
    assert_eq!(bodies.len(), 1, "exactly one release report");
    let body = &bodies[0];
    assert_eq!(body["activity_attempt_id"], "lease-attempt");
    assert_eq!(body["lease_owner"], "lease-worker");
    let failure = &body["failure"];
    assert_eq!(failure["type"], "worker_lost");
    assert_eq!(failure["class"], "ActivityWorkerLost");
    assert_eq!(failure["non_retryable"], false);
    let message = failure["message"].as_str().unwrap();
    assert!(
        message.contains("renew-lease"),
        "names the local cause: {message}"
    );
}

#[tokio::test]
async fn wrong_renewal_run_identity_is_rejected_before_callback() {
    fn wrong_run(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW {
            let mut reply = renewal();
            reply["workflow_run_id"] = json!("replacement-run");
            return Some(("200 OK", reply.to_string()));
        }
        replies(path, body, number)
    }
    let server = server(wrong_run);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        panic!("unacknowledged callback must not start");
        #[allow(unreachable_code)]
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

fn required_session() -> Value {
    let mut session = WorkerSessionOptions::new("original-session")
        .queue("lease-queue")
        .to_wire()
        .unwrap();
    session["status"] = json!("active");
    session["lease_owner"] = json!("lease-worker");
    session["lease_expires_at"] = json!(timestamp(Duration::from_millis(450)));
    session["ttl_expires_at"] = json!("2099-01-01T00:00:00.000000Z");
    session
}

fn session_replies(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let value = match path {
        POLL => {
            let mut wire = delivery();
            wire["task"]["worker_session"] = required_session();
            wire
        }
        RENEW => {
            let mut reply = renewal();
            reply["worker_session"] = required_session();
            reply
        }
        _ => return replies(path, body, number),
    };
    Some(("200 OK", value.to_string()))
}

#[tokio::test]
async fn acknowledged_same_session_renewal_keeps_the_callback_session_live() {
    let server = server(session_replies);
    let mut worker = worker(&server);
    worker.registered.store(true, Ordering::SeqCst);
    worker.register_activity("LeaseActivity", |ctx, _args| async move {
        tokio::time::sleep(Duration::from_millis(850)).await;
        assert!(ctx.worker_session().unwrap().active());
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert_eq!(server.request_count(COMPLETE), 1);
}

/// The Server renews no activity of a closed session, and takes its result.
#[tokio::test]
async fn an_activity_that_closes_its_session_reports_its_end() {
    fn closed(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        static CLOSED: AtomicBool = AtomicBool::new(false);
        match path {
            "/api/worker/sessions/original-session" => {
                CLOSED.store(true, Ordering::SeqCst);
                let mut session = required_session();
                session["status"] = json!("closed");
                session["namespace"] = json!("named-test");
                let reply = json!({"admitted":true,"outcome":"closed","session":session});
                Some(("200 OK", reply.to_string()))
            }
            RENEW | HEARTBEAT if CLOSED.load(Ordering::SeqCst) => Some((
                "409 Conflict",
                json!({"task_id":"lease-task","activity_attempt_id":"lease-attempt",
                    "lease_owner":"lease-worker","lease_renewed":false,"can_continue":false,
                    "cancel_requested":false,"heartbeat_recorded":false,
                    "reason":"session_not_active"})
                .to_string(),
            )),
            _ => session_replies(path, body, number),
        }
    }
    let server = server(closed);
    let mut worker = worker(&server);
    worker.registered.store(true, Ordering::SeqCst);
    worker.register_activity("LeaseActivity", |ctx, _args| async move {
        ctx.worker_session().unwrap().close("done").await?;
        assert!(!ctx.worker_session().unwrap().active());
        // Long enough for a refused renewal.
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(!ctx.heartbeat(json!("still here")).await?.should_stop());
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn missing_required_session_renewal_abandons_without_running_user_code() {
    fn missing(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW {
            return replies(path, body, number);
        }
        session_replies(path, body, number)
    }
    let server = server(missing);
    let mut worker = worker(&server);
    worker.registered.store(true, Ordering::SeqCst);
    let called = Arc::new(AtomicBool::new(false));
    let seen = called.clone();
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        seen.store(true, Ordering::SeqCst);
        async { Ok(json!(true)) }
    });
    worker.poll_activity_once().await.unwrap();
    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(server.request_count(COMPLETE), 0);
}

#[tokio::test]
async fn graceful_shutdown_keeps_an_admitted_activity_lease_until_completion() {
    let server = server(replies);
    let mut worker = worker(&server).max_concurrent_activity_tasks(1);
    let started = Arc::new(tokio::sync::Notify::new());
    let callback_started = started.clone();
    worker.register_activity("LeaseActivity", move |_context, _args| {
        let callback_started = callback_started.clone();
        async move {
            callback_started.notify_one();
            // Run past the initial 450 ms grant, so this completion requires
            // the lease to remain renewable after shutdown begins.
            tokio::time::sleep(Duration::from_millis(550)).await;
            Ok(json!("finished while draining"))
        }
    });
    tokio::time::timeout(
        Duration::from_secs(5),
        Box::pin(worker.run_until(started.notified())),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(server.request_count(POLL), 1);
    assert!(server.request_count(RENEW) >= 2);
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(FAIL), 0);
    let report = server.request_body(COMPLETE);
    assert_eq!(report["lease_owner"], "lease-worker");
    assert_eq!(report["activity_attempt_id"], "lease-attempt");
    let paths = server.captured_paths();
    assert!(paths
        .last()
        .unwrap()
        .starts_with("/api/worker/registrations/"));
}

#[tokio::test]
async fn graceful_shutdown_retries_the_same_activity_completion() {
    fn unavailable_once(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == COMPLETE && number == 1 {
            return Some((
                "503 Service Unavailable",
                json!({"reason":"backend_unavailable"}).to_string(),
            ));
        }
        replies(path, body, number)
    }

    let server = server(unavailable_once);
    let mut worker = worker(&server).max_concurrent_activity_tasks(1);
    let started = Arc::new(tokio::sync::Notify::new());
    let report = Arc::new(tokio::sync::Notify::new());
    let callback_started = started.clone();
    let callback_report = report.clone();
    worker.register_activity("LeaseActivity", move |_context, _args| {
        let callback_started = callback_started.clone();
        let callback_report = callback_report.clone();
        async move {
            callback_started.notify_one();
            callback_report.notified().await;
            Ok(json!("finished while draining"))
        }
    });
    let shutdown = async {
        started.notified().await;
        report.notify_one();
    };
    tokio::time::timeout(Duration::from_secs(5), Box::pin(worker.run_until(shutdown)))
        .await
        .unwrap()
        .unwrap();

    let reports = server.request_bodies(COMPLETE);
    assert_eq!(
        reports.len(),
        2,
        "retry the original completion after the 503"
    );
    assert_eq!(reports[0], reports[1]);
    assert_eq!(reports[1]["activity_attempt_id"], "lease-attempt");
    assert_eq!(reports[1]["lease_owner"], "lease-worker");
    assert_eq!(server.request_count(POLL), 1);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn graceful_shutdown_does_not_retry_past_its_deadline() {
    let server = server(replies);
    let mut worker = worker(&server);
    let now = tokio::time::Instant::now();
    worker.run_stop = Some(Arc::new(AtomicBool::new(true)));
    worker.drain_deadline = Some(Arc::new(OnceLock::from(now + Duration::from_millis(50))));
    let mut requests = 0;
    let result = worker
        .settle_activity_report(
            ActivityReport::Completed,
            "lease-task",
            "lease-attempt",
            "lease-worker",
            Some(now + Duration::from_secs(5)),
            || {
                requests += 1;
                let status = reqwest::StatusCode::SERVICE_UNAVAILABLE;
                let retry_after = reqwest::header::HeaderValue::from_static("1");
                worker
                    .client
                    .retry_after
                    .observe(status, Some(&retry_after));
                std::future::ready(Err(Error::Http {
                    status,
                    body: "{}".into(),
                }))
            },
        )
        .await;
    assert_eq!(requests, 1);
    assert!(matches!(result, Ok(ActivitySettlement::LeaseEnded)));
}

#[tokio::test]
async fn graceful_shutdown_drops_a_stuck_leased_activity_at_the_drain_deadline() {
    let server = server(replies);
    let mut worker = worker(&server).max_concurrent_activity_tasks(1);
    let started = Arc::new(tokio::sync::Notify::new());
    let callback_started = started.clone();
    let dropped = Arc::new(AtomicBool::new(false));
    let callback_dropped = dropped.clone();
    worker.register_activity("LeaseActivity", move |_context, _args| {
        let callback_started = callback_started.clone();
        let callback_dropped = callback_dropped.clone();
        async move {
            let _guard = Dropped(callback_dropped);
            callback_started.notify_one();
            std::future::pending::<Result<Value>>().await
        }
    });
    let shutdown_at = OnceLock::new();
    let grace = Duration::from_millis(450);
    let shutdown = async {
        started.notified().await;
        shutdown_at.set(tokio::time::Instant::now()).unwrap();
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        Box::pin(worker.run_until_with_drain(shutdown, grace, |_| {})),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(shutdown_at.get().unwrap().elapsed() >= grace);
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(server.request_count(POLL), 1);
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
    let renewals = server.request_count(RENEW);
    assert!(
        renewals >= 2,
        "the admitted callback kept its lease until the drain deadline"
    );
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(server.request_count(RENEW), renewals);
}

#[tokio::test]
async fn required_session_original_ttl_cannot_be_extended_by_an_activity_renewal() {
    fn changed_ttl(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW {
            let mut value = renewal();
            value["worker_session"] = required_session();
            if number > 1 {
                value["worker_session"]["ttl_expires_at"] = json!("2100-01-01T00:00:00.000000Z");
            }
            return Some(("200 OK", value.to_string()));
        }
        session_replies(path, body, number)
    }
    let server = server(changed_ttl);
    let mut worker = worker(&server);
    worker.registered.store(true, Ordering::SeqCst);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(850)).await;
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert!(server.request_count(RENEW) >= 2);
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn payload_loading_is_maintained_before_user_callback_entry() {
    const FETCH: &str = "/api/external-payloads/v1/ep_00000000000000000000000001";
    fn blob() -> String {
        encode_value_envelope(
            &json!([9_223_372_036_854_775_000_i64, null, "継続"]),
            DEFAULT_CODEC,
        )
        .unwrap()["blob"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    fn external(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == POLL {
            let mut wire = delivery();
            let blob = blob();
            wire["task"]["arguments"] = json!({"codec":"avro","external_payload":{
                "schema":"durable-workflow.v2.runtime-external-payload-reference.v1","codec":"avro",
                "reference_id":"ep_00000000000000000000000001","size_bytes":blob.len(),
                "sha256":format!("{:x}",Sha256::digest(blob.as_bytes()))
            }});
            return Some(("200 OK", wire.to_string()));
        }
        if path == FETCH {
            std::thread::sleep(Duration::from_millis(650));
            return Some(("200 OK", blob()));
        }
        replies(path, body, number)
    }
    let server = server(external);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, args| async move {
        assert_eq!(args, json!([9_223_372_036_854_775_000_i64, null, "継続"]));
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert!(server.request_count(RENEW) >= 2);
    assert_eq!(server.request_count(FETCH), 1);
    assert_eq!(server.request_count(COMPLETE), 1);
}

#[tokio::test]
async fn cooperative_worker_uses_the_same_renewal_and_callback_scope() {
    fn cooperative(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path.ends_with("/activity-tasks/lease-task/status") {
            return Some(("200 OK",json!({
                "task_id":"lease-task","activity_attempt_id":"lease-attempt","lease_owner":"lease-worker",
                "can_continue":true,"cancel_requested":false,"reason":null,"heartbeat_recorded":false,
                "lease_expires_at":timestamp(Duration::from_millis(450)),"deadlines":{},"worker_session":null,
                "task_status":"leased","attempt_status":"running","activity_status":"running"
            }).to_string()));
        }
        replies(path, body, number)
    }
    let server = server(cooperative);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(850)).await;
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert!(server.request_count(RENEW) >= 2);
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(FAIL), 0);
}

// sdk-php#445: a slow or flaky link at activity start must not drop the claim.
// Lease grants are long enough here that one stalled renewal (at most half of
// the remaining grant) still leaves room to retry inside the original lease.
fn long_lease(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let grant = Duration::from_secs(4);
    match path {
        POLL => {
            let mut wire = delivery();
            wire["task"]["lease_expires_at"] = json!(timestamp(grant));
            Some(("200 OK", wire.to_string()))
        }
        RENEW => {
            let mut reply = renewal();
            reply["lease_expires_at"] = json!(timestamp(grant));
            Some(("200 OK", reply.to_string()))
        }
        _ => replies(path, body, number),
    }
}

fn flaky_start(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path == RENEW && number == 1 {
        // Stalls past the whole original grant: the attempt times out.
        std::thread::sleep(Duration::from_millis(4_500));
    }
    long_lease(path, body, number)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_and_flaky_initial_renewal_keeps_the_claim_and_completes() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(flaky_start),
        // The second renewal loses its connection without a reply.
        drop_request: Some(|path, number| path == RENEW && number == 2),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let entered = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&entered);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        seen.store(true, Ordering::SeqCst);
        // Outlives the poll's original 4 s grant; only a later renewal keeps it.
        async {
            tokio::time::sleep(Duration::from_millis(2_500)).await;
            Ok(json!(true))
        }
    });
    worker.poll_activity_once().await.unwrap();
    assert!(
        entered.load(Ordering::SeqCst),
        "the claim must not be dropped"
    );
    assert!(server.request_count(RENEW) >= 3, "renewal must be retried");
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn unavailable_initial_renewal_runs_under_the_original_grant() {
    fn first_unavailable(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW && number == 1 {
            return Some((
                "503 Service Unavailable",
                json!({"reason":"backend_lock_pressure"}).to_string(),
            ));
        }
        long_lease(path, body, number)
    }
    let server = server(first_unavailable);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async { Ok(json!(true)) });
    worker.poll_activity_once().await.unwrap();
    // A fully jittered retry can fire before the callback settles.
    assert!(server.request_count(RENEW) >= 1);
    assert_eq!(server.request_count(COMPLETE), 1);
    assert_eq!(server.request_count(FAIL), 0);
}

#[tokio::test]
async fn initial_renewal_that_never_recovers_retries_until_the_grant_is_gone() {
    fn always_unavailable(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW {
            return Some((
                "503 Service Unavailable",
                json!({"reason":"backend_lock_pressure"}).to_string(),
            ));
        }
        replies(path, body, number)
    }
    let server = server(always_unavailable);
    let entered = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicBool::new(false));
    let (entered_seen, completed_seen) = (Arc::clone(&entered), Arc::clone(&completed));
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", move |_ctx, _args| {
        entered_seen.store(true, Ordering::SeqCst);
        let completed_seen = Arc::clone(&completed_seen);
        async move {
            tokio::time::sleep(Duration::from_millis(850)).await;
            completed_seen.store(true, Ordering::SeqCst);
            Ok(json!(true))
        }
    });
    worker.poll_activity_once().await.unwrap();
    assert!(entered.load(Ordering::SeqCst));
    assert!(!completed.load(Ordering::SeqCst));
    assert!(server.request_count(RENEW) >= 2, "renewal must be retried");
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_worker_lost_release(&server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_that_stops_after_the_lease_is_not_released() {
    fn always_unavailable(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW {
            return Some((
                "503 Service Unavailable",
                json!({"reason":"backend_lock_pressure"}).to_string(),
            ));
        }
        replies(path, body, number)
    }
    let server = server(always_unavailable);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        // Holds its task without yielding past the 450 ms lease, so the
        // callback can be dropped (confirmed stopped) only after the deadline.
        tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(700)));
        Ok(json!(true))
    });
    tokio::spawn(async move { worker.poll_activity_once().await })
        .await
        .unwrap()
        .unwrap();
    assert!(server.request_count(RENEW) >= 2);
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(
        server.request_count(FAIL),
        0,
        "a late release must not be sent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unconfirmed_lease_is_measured_from_the_poll_start() {
    fn slow_poll(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        match path {
            POLL => {
                // The Server stamps the 450 ms grant, then the reply takes
                // 350 ms to arrive.
                let wire = delivery().to_string();
                std::thread::sleep(Duration::from_millis(350));
                Some(("200 OK", wire))
            }
            RENEW => Some((
                "503 Service Unavailable",
                json!({"reason":"backend_lock_pressure"}).to_string(),
            )),
            _ => replies(path, body, number),
        }
    }
    let server = server(slow_poll);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(600)).await;
        Ok(json!(true))
    });
    let started = std::time::Instant::now();
    worker.poll_activity_once().await.unwrap();
    // Measured from the reply, the grant would seem to last until ~800 ms and
    // the claim would be held past the Server's real deadline (~450 ms).
    assert!(
        started.elapsed() < Duration::from_millis(600),
        "claim held for {:?}",
        started.elapsed()
    );
    assert_eq!(server.request_count(COMPLETE), 0);
}

#[tokio::test]
async fn refused_renewal_ends_the_claim_without_a_release() {
    fn refused(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
        if path == RENEW && number > 1 {
            return Some((
                "409 Conflict",
                json!({"reason":"lease_expired","can_continue":false}).to_string(),
            ));
        }
        replies(path, body, number)
    }
    let server = server(refused);
    let mut worker = worker(&server);
    worker.register_activity("LeaseActivity", |_ctx, _args| async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        Ok(json!(true))
    });
    worker.poll_activity_once().await.unwrap();
    assert!(server.request_count(RENEW) >= 2);
    assert_eq!(server.request_count(COMPLETE), 0);
    assert_eq!(server.request_count(FAIL), 0);
}

fn failure_from(payload: Value) -> ActivityFailure {
    let event = HistoryEvent {
        event_type: "ActivityFailed".into(),
        payload,
        raw: HashMap::new(),
    };
    *activity_failure(&event, None)
}

#[test]
fn lease_loss_reason_names_released_and_server_settled_attempts() {
    let released = failure_from(json!({"exception_type":"worker_lost",
        "exception_class":"ActivityWorkerLost","non_retryable":false,"message":"released"}));
    assert_eq!(
        released.lease_loss_reason(),
        Some(LeaseLossReason::WorkerLost)
    );
    assert_eq!(LeaseLossReason::WorkerLost.as_str(), "worker_lost");

    let expired = failure_from(
        json!({"exception_type":"activity_lease_expired","failure_reason":"lease_expired"}),
    );
    assert_eq!(
        expired.lease_loss_reason(),
        Some(LeaseLossReason::LeaseExpired)
    );
    assert_eq!(LeaseLossReason::LeaseExpired.as_str(), "lease_expired");

    let revoked = failure_from(json!({"exception_type":"activity_lease_expired",
        "failure_category":"internal","failure_reason":"worker_deregistered"}));
    assert_eq!(
        revoked.lease_loss_reason(),
        Some(LeaseLossReason::WorkerDeregistered)
    );
    assert_eq!(
        revoked.lease_loss_reason().unwrap().to_string(),
        "worker_deregistered"
    );
}

#[test]
fn other_activity_failures_have_no_lease_loss_reason() {
    let application = failure_from(json!({"exception_type":"PaymentDeclined",
        "exception_class":"payments.PaymentDeclined","message":"declined"}));
    assert_eq!(application.lease_loss_reason(), None);
    // An activity can choose its exception, but not the event's failure_reason.
    let lease_class = "Workflow\\V2\\Exceptions\\ActivityLeaseExpiredException";
    for payload in [
        json!({"exception_type":"activity_lease_expired"}),
        json!({"exception_type":"Custom","exception":{"failure_reason":"lease_expired"}}),
        json!({"exception_type":"Custom",
            "exception":{"properties":{"failure_reason":"lease_expired"}}}),
        json!({"exception":{"class":lease_class}}),
        json!({"exception_class":lease_class,"failure_reason":"something_else"}),
    ] {
        assert_eq!(
            failure_from(payload.clone()).lease_loss_reason(),
            None,
            "{payload}"
        );
    }
    let event = HistoryEvent {
        event_type: "ActivityTimedOut".into(),
        payload: json!({"timeout_kind":"start_to_close","failure_reason":"lease_expired"}),
        raw: HashMap::new(),
    };
    let timed_out = activity_failure(&event, None);
    assert_eq!(timed_out.lease_loss_reason(), None);
}

/// The first activity can't be accepted; the poll after it brings a usable one.
fn unaccepted(
    path: &str,
    body: &str,
    number: usize,
    (status, answer): (&'static str, Value),
) -> Option<(&'static str, String)> {
    match (path, number) {
        ("/api/worker/register", _) => {
            let (status, reply) = provisional_replies(path, body, number)?;
            let mut reply: Value = serde_json::from_str(&reply).unwrap();
            reply["registered"] = json!(true);
            Some((status, reply.to_string()))
        }
        ("/api/worker/activity-tasks/lease-task/admit", 1) => Some((status, answer.to_string())),
        (POLL, 3..) => Some(("200 OK", json!({"task": null}).to_string())),
        _ => provisional_replies(path, body, number),
    }
}

async fn run_after(overrides: RequestOverride) -> (Result<()>, usize, String) {
    run_logged(
        overrides,
        Arc::new(WorkerLogCapture::new(tracing::Level::ERROR)),
    )
    .await
}

async fn run_logged(
    overrides: RequestOverride,
    log: Arc<WorkerLogCapture>,
) -> (Result<()>, usize, String) {
    let server = server(overrides);
    let mut worker = worker(&server)
        .max_concurrent_activity_tasks(1)
        .refused_token_timeout(Duration::ZERO)
        .poll_timeout(Duration::from_millis(10));
    worker.register_activity("LeaseActivity", |_, _| async { Ok(json!(true)) });
    let _log = tracing::subscriber::set_default(log.clone());
    let done = async {
        while server.request_count(COMPLETE) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(10), worker.run_until(done))
        .await
        .expect("the worker completes the next activity or stops");
    (result, server.request_count(COMPLETE), log.fields())
}

/// Such an attempt never runs. Its cancellation is the usual reason.
#[tokio::test]
async fn a_refused_start_is_logged_with_the_reason_of_the_server() {
    let (result, completions, log) = run_logged(
        |path, body, number| {
            let refusal = json!({"reason":"activity_delivery_cancelled"});
            unaccepted(path, body, number, ("409 Conflict", refusal))
        },
        Arc::new(WorkerLogCapture::new(tracing::Level::WARN)),
    )
    .await;
    result.unwrap();
    assert_eq!(completions, 1);
    for part in ["LeaseActivity", "lease-task", "activity_delivery_cancelled"] {
        assert!(log.contains(part), "{part}: {log}");
    }
}

#[tokio::test]
async fn an_activity_that_cannot_be_accepted_does_not_stop_the_worker() {
    let cases: [(RequestOverride, &str); 3] = [
        (
            |path, body, number| {
                let refusal = json!({"reason":"activity_not_admissible","message":"refused"});
                unaccepted(path, body, number, ("422 Unprocessable Entity", refusal))
            },
            "activity_not_admissible",
        ),
        (
            |path, body, number| {
                unaccepted(
                    path,
                    body,
                    number,
                    ("404 Not Found", json!({"reason":"task_not_found"})),
                )
            },
            "task_not_found",
        ),
        (
            |path, body, number| {
                let grant = json!({"task_id":"lease-task","activity_attempt_id":"lease-attempt",
                    "lease_owner":"lease-worker","outcome":"admitted","attempt_number":7,
                    "lease_expires_at":timestamp(Duration::from_secs(10)),"deadlines":{}});
                unaccepted(path, body, number, ("200 OK", grant))
            },
            "invalid activity admission grant",
        ),
    ];
    for (overrides, reason) in cases {
        let (result, completions, log) = run_after(overrides).await;
        result.expect(reason);
        assert_eq!(completions, 1, "{reason}");
        for expected in ["lease-task", reason] {
            assert!(log.contains(expected), "{expected} in {log}");
        }
    }
}

#[tokio::test]
async fn an_admission_refused_for_the_credentials_or_the_protocol_stops_the_worker() {
    let cases: [RequestOverride; 2] = [
        |path, body, number| {
            let refusal = json!({"reason":"unauthorized"});
            unaccepted(path, body, number, ("401 Unauthorized", refusal))
        },
        |path, body, number| {
            let refusal = json!({"reason":"unsupported_protocol_version",
                "message":"unsupported","supported_version":"1.30","requested_version":"1.20"});
            unaccepted(path, body, number, ("400 Bad Request", refusal))
        },
    ];
    for overrides in cases {
        let (result, completions, _) = run_after(overrides).await;
        assert!(result.is_err());
        assert_eq!(completions, 0);
    }
}

/// The Server cancels the activity after its start. The worker learns that from
/// its next renewal, also while the Server still works on a report.
fn cancelled_meanwhile(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let refusal = json!({"reason":"attempt_closed","task_id":"lease-task",
        "activity_attempt_id":"lease-attempt","can_continue":false,"cancel_requested":true});
    match path {
        POLL if number > 1 => None,
        POLL => {
            let mut wire = delivery();
            wire["task"]["lease_expires_at"] = json!(timestamp(Duration::from_millis(1_500)));
            Some(("200 OK", wire.to_string()))
        }
        RENEW if number == 1 => {
            let mut renewed = renewal();
            renewed["lease_expires_at"] = json!(timestamp(Duration::from_millis(1_500)));
            Some(("200 OK", renewed.to_string()))
        }
        COMPLETE | FAIL => {
            std::thread::sleep(Duration::from_millis(1_500));
            Some(("409 Conflict", refusal.to_string()))
        }
        RENEW => Some(("409 Conflict", refusal.to_string())),
        _ => replies(path, body, number),
    }
}

#[tokio::test]
async fn a_cancelled_activity_that_ends_in_a_stop_is_no_error() {
    // The worker learns of the cancellation before the function returns, or after.
    for (work, stop) in [(1000, 800), (300, 100)] {
        for fails in [false, true] {
            let server = server(cancelled_meanwhile);
            let mut worker = worker(&server);
            worker.register_activity("LeaseActivity", move |_, _| async move {
                tokio::time::sleep(Duration::from_millis(work)).await;
                if fails {
                    return Err(Error::activity_handler("stopped"));
                }
                Ok(json!("done"))
            });
            let stop = tokio::time::sleep(Duration::from_millis(stop));
            let drain = Duration::from_secs(3);
            let ended = worker.run_until_with_drain(stop, drain, |_| {}).await;
            let asked = server.captured_paths();
            let reported = asked.iter().any(|path| path == COMPLETE || path == FAIL);
            assert_eq!(reported, work == 300, "{asked:?}");
            assert!(ended.is_ok(), "{work} {fails}: {ended:?}");
        }
    }
}
