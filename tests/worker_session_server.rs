//! Real worker-session scenarios. Ordinary cargo tests leave these ignored.
//! Require one isolated disposable Server and retain its exact artifact identity.

use durable_workflow::{
    json,
    testing::{WorkflowEnvironment, WorkflowHistory},
    ActivityOptions, ActivityRetryPolicy, Client, Error, ParallelOperation, StickyCacheOptions,
    Value, Worker, WorkerSessionOptions, WorkflowContext, WorkflowHandle, WorkflowResultOptions,
};
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

fn client() -> Client {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_SESSION_ISOLATED").as_deref(),
        Ok("1")
    );
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

fn identity() -> String {
    format!("rust-session-{}", durable_workflow::Uuid::new_v4())
}
fn options(queue: &str) -> WorkerSessionOptions {
    WorkerSessionOptions::new(queue)
        .queue(queue)
        .requirements(["cache:local"])
        .lease_seconds(3)
        .ttl_seconds(45)
}
fn worker(client: &Client, queue: &str, holder: &str) -> Worker {
    let worker = Worker::new(client.clone(), queue)
        .worker_id(format!("{queue}-{holder}"))
        .capabilities(["cache:local"])
        .poll_timeout(Duration::from_millis(10));
    if std::env::var("DURABLE_WORKFLOW_STICKY_CACHE_QUALIFICATION").as_deref() == Ok("1") {
        worker.sticky_cache(StickyCacheOptions::new(2)).unwrap()
    } else {
        worker
    }
}
fn refusal(error: Error, expected: &str) {
    match error {
        Error::Http { status, body } => {
            assert_eq!(status, reqwest::StatusCode::CONFLICT, "{body}");
            assert_eq!(
                serde_json::from_str::<Value>(&body).unwrap()["reason"],
                expected
            );
        }
        other => panic!("expected durable Server refusal {expected}: {other:?}"),
    }
}
async fn stop(worker: &Worker) {
    worker.run_until(async {}).await.unwrap();
}
async fn history(handle: &WorkflowHandle) -> Value {
    let response = reqwest::Client::new()
        .get(format!(
            "{}/api/workflows/{}/runs/{}/history",
            std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap(),
            handle.workflow_id,
            handle.run_id.as_deref().unwrap()
        ))
        .query(&[("page_size", "1000")])
        .bearer_auth(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap())
        .header("X-Namespace", "default")
        .header("X-Durable-Workflow-Control-Plane-Version", "2")
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body = response.json::<Value>().await.unwrap();
    assert!(status.is_success(), "history {status}: {body}");
    assert!(body["next_page_token"].is_null());
    body
}
fn count(history: &Value, kind: &str) -> usize {
    history["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["event_type"] == kind)
        .count()
}
async fn finish(worker: &Worker, handle: &WorkflowHandle) {
    tokio::time::timeout(Duration::from_secs(35), async {
        while !handle.describe().await.unwrap().is_terminal() {
            worker.run_once().await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("real lease and recovery must converge within the bounded scenario");
}

#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_lifecycle_requirements_capacity_and_holder_fences() {
    let client = client();
    let queue = identity();
    let first = worker(&client, &queue, "first").max_concurrent_worker_sessions(1);
    let other = worker(&client, &queue, "other");
    first.register().await.unwrap();
    other.register().await.unwrap();
    let session = first.worker_session(options(&queue)).unwrap();
    let created = session.create().await.unwrap();
    assert_eq!(created["outcome"], "created");
    let original_ttl = created["session"]["ttl_expires_at"].clone();
    assert_eq!(session.create().await.unwrap()["outcome"], "reused");
    assert_eq!(
        session.renew().await.unwrap()["session"]["ttl_expires_at"],
        original_ttl
    );
    refusal(
        other
            .worker_session(options(&queue))
            .unwrap()
            .create()
            .await
            .unwrap_err(),
        "session_owned_by_another_worker",
    );
    refusal(
        client
            .create_worker_session(
                &format!("{queue}-first"),
                &WorkerSessionOptions::new(format!("{queue}-over-capacity")).queue(&queue),
            )
            .await
            .unwrap_err(),
        "worker_session_limit_exceeded",
    );
    refusal(
        client
            .create_worker_session(
                &format!("{queue}-other"),
                &WorkerSessionOptions::new(format!("{queue}-missing-resource"))
                    .queue(&queue)
                    .requirements(["gpu:absent"]),
            )
            .await
            .unwrap_err(),
        "session_requirements_not_met",
    );
    refusal(
        client
            .renew_worker_session(&format!("{queue}-other"), &queue, 3)
            .await
            .unwrap_err(),
        "session_owner_mismatch",
    );
    let closed = session.close("scenario_completed").await.unwrap();
    assert_eq!(closed["outcome"], "closed");
    assert_eq!(session.close("duplicate").await.unwrap(), closed);
    refusal(
        client
            .create_worker_session(&format!("{queue}-other"), &options(&queue))
            .await
            .unwrap_err(),
        "session_closed",
    );
    stop(&first).await;
    stop(&other).await;
    println!("session lifecycle, requirements, capacity, holder and close fences passed: {queue}");
}

#[tokio::test]
#[ignore = "requires isolated Server and real elapsed time"]
async fn server_session_lease_reacquisition_preserves_original_ttl() {
    let client = client();
    let queue = identity();
    let first = worker(&client, &queue, "first");
    let replacement = worker(&client, &queue, "replacement");
    first.register().await.unwrap();
    replacement.register().await.unwrap();
    let options = options(&queue).lease_seconds(3).ttl_seconds(8);
    let original = first
        .worker_session(options.clone())
        .unwrap()
        .create()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(3250)).await;
    let successor = replacement.worker_session(options.clone()).unwrap();
    let admitted = successor.create().await.unwrap();
    assert_eq!(admitted["outcome"], "reacquired");
    assert_eq!(
        admitted["session"]["ttl_expires_at"],
        original["session"]["ttl_expires_at"]
    );
    refusal(
        client
            .renew_worker_session(&format!("{queue}-first"), &queue, 3)
            .await
            .unwrap_err(),
        "session_owner_mismatch",
    );
    tokio::time::sleep(Duration::from_millis(5000)).await;
    // The TTL is over. From Server 3.86.0 on, the ID gets a new session.
    match successor.create().await {
        Ok(next) => {
            assert_eq!(next["outcome"], "created");
            assert_ne!(
                next["session"]["ttl_expires_at"],
                original["session"]["ttl_expires_at"]
            );
        }
        Err(error) => refusal(error, "session_reacquire_disallowed"),
    }
    client
        .deregister_worker_registration(&format!("{queue}-first"))
        .await
        .unwrap();
    stop(&replacement).await;
    println!("real lease reacquisition and original TTL expiry passed: {queue}");
}

fn workflow_worker(client: &Client, queue: &str, holder: &str) -> Worker {
    let mut worker = worker(client, queue, holder);
    let options = options(queue);
    worker.register_workflow("tests.rust-session-replay", move |ctx, _| {
        let options = options.clone();
        async move {
            let value: i64 = ctx
                .activity_with_options(
                    "session-echo",
                    ActivityOptions::new()
                        .retry_policy(
                            ActivityRetryPolicy::new(2).backoff_intervals([Duration::ZERO]),
                        )
                        .start_to_close_timeout(Duration::from_secs(10)),
                    json!([42]),
                )
                .in_worker_session(options)
                .typed()
                .await?;
            ctx.wait_signal("finish").await?;
            Ok(json!(value))
        }
    });
    worker
        .declare_workflow_signal::<Vec<Value>>("tests.rust-session-replay", "finish")
        .unwrap();
    worker
}

#[tokio::test]
#[ignore = "requires isolated Server with immutable session history"]
async fn server_session_auto_creation_and_cold_replay_are_read_only() {
    let client = client();
    let queue = identity();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let mut first = workflow_worker(&client, &queue, "first");
    first.register_activity("session-echo", move |ctx, args| {
        observed.fetch_add(1, Ordering::SeqCst);
        async move {
            assert!(ctx.worker_session().unwrap().active());
            ctx.heartbeat(json!({"resource":"rebuilt in this process"}))
                .await?;
            Ok(args[0].clone())
        }
    });
    first.register().await.unwrap();
    let handle = client
        .start_workflow("tests.rust-session-replay", &queue, &queue, json!([]))
        .await
        .unwrap();
    for _ in 0..10 {
        first.run_once().await.unwrap();
        if count(&history(&handle).await, "ActivityCompleted") == 1 {
            break;
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let recorded = history(&handle).await;
    let scheduled = recorded["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["event_type"] == "ActivityScheduled")
        .unwrap();
    assert_eq!(
        scheduled["payload"]["activity"]["worker_session"]["session_id"],
        queue
    );
    let mut replacement = workflow_worker(&client, &queue, "replacement");
    replacement.register_activity("session-echo", |_, _| async {
        panic!("committed activity must not run during cold replay")
    });
    replacement.register().await.unwrap();
    handle.signal("finish", json!([])).await.unwrap();
    finish(&replacement, &handle).await;
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!(42)
    );
    assert_eq!(count(&history(&handle).await, "ActivityCompleted"), 1);
    assert!(!replacement
        .worker_session(options(&queue))
        .unwrap()
        .active());
    stop(&first).await;
    stop(&replacement).await;
    println!("auto creation, activity heartbeat and read-only cold replay passed: {queue}");
}

#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_of_a_stopping_worker_goes_to_the_next_one() {
    let client = client();
    let queue = identity();
    let first = worker(&client, &queue, "first");
    first.register().await.unwrap();
    let session = first.worker_session(options(&queue)).unwrap();
    session.create().await.unwrap();
    stop(&first).await;
    assert!(!session.active());
    assert_eq!(
        session.close("duplicate").await.unwrap()["outcome"],
        "closed"
    );
    let replacement = worker(&client, &queue, "replacement");
    replacement.register().await.unwrap();
    let successor = replacement.worker_session(options(&queue)).unwrap();
    assert_eq!(successor.create().await.unwrap()["outcome"], "reacquired");
    // A session that the code closes stays closed.
    successor.close("done").await.unwrap();
    let third = worker(&client, &queue, "third");
    third.register().await.unwrap();
    let late = third.worker_session(options(&queue)).unwrap();
    refusal(late.create().await.unwrap_err(), "session_closed");
    stop(&replacement).await;
    stop(&third).await;
    println!("graceful holder shutdown, takeover and terminal close passed: {queue}");
}

struct Process(std::process::Child);
impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn child_file(child: &mut Process, path: &Path) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !path.is_file() {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "child exited before {}",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("actual worker must reach its session activity");
}

#[tokio::test]
async fn session_process_worker_child() {
    let Ok(queue) = std::env::var("DURABLE_WORKFLOW_SESSION_CHILD_QUEUE") else {
        return;
    };
    let ready = std::env::var("DURABLE_WORKFLOW_SESSION_CHILD_READY").unwrap();
    let grant = std::env::var("DURABLE_WORKFLOW_SESSION_CHILD_GRANT").unwrap();
    let mut worker = workflow_worker(&client(), &queue, "killed");
    worker.register_activity("session-echo",move |ctx,_| {
        let grant = grant.clone();
        async move {
            let pending = format!("{grant}.pending");
            std::fs::write(&pending,serde_json::to_vec(&json!({"task_id":ctx.task_id,
                "owner":ctx.lease_owner,"attempt_id":ctx.activity_attempt_id,"worker_id":ctx.worker_id,
                "resource_generation":"killed-process-memory","session":ctx.worker_session().unwrap().snapshot()?})).unwrap()).unwrap();
            std::fs::rename(pending,grant).unwrap();
            std::future::pending::<durable_workflow::Result<Value>>().await
        }
    });
    worker.register().await.unwrap();
    std::fs::write(ready, b"registered").unwrap();
    loop {
        worker.run_once().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires isolated Server, actual SIGKILL and real attempt recovery"]
async fn server_session_sigkill_rebuilds_resources_and_fences_the_stale_attempt() {
    use std::os::unix::process::ExitStatusExt;
    let client = client();
    let queue = identity();
    let scratch = Scratch(std::env::temp_dir().join(format!("{queue}-holder")));
    std::fs::create_dir(&scratch.0).unwrap();
    let ready = scratch.0.join("ready");
    let grant = scratch.0.join("grant.json");
    let mut child = Process(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "session_process_worker_child", "--nocapture"])
            .env("DURABLE_WORKFLOW_SESSION_CHILD_QUEUE", &queue)
            .env("DURABLE_WORKFLOW_SESSION_CHILD_READY", &ready)
            .env("DURABLE_WORKFLOW_SESSION_CHILD_GRANT", &grant)
            .spawn()
            .unwrap(),
    );
    child_file(&mut child, &ready).await;
    let handle = client
        .start_workflow("tests.rust-session-replay", &queue, &queue, json!([]))
        .await
        .unwrap();
    child_file(&mut child, &grant).await;
    let original: Value = serde_json::from_slice(&std::fs::read(&grant).unwrap()).unwrap();
    assert_eq!(count(&history(&handle).await, "ActivityCompleted"), 0);
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));
    let resource = Arc::new(Mutex::new(None));
    let observed = resource.clone();
    let mut replacement = workflow_worker(&client, &queue, "replacement");
    replacement.register_activity("session-echo", move |ctx, args| {
        let session = ctx.worker_session().unwrap().snapshot().unwrap().unwrap();
        let generation = json!({"resource_generation":"replacement-process-memory",
            "attempt_id":ctx.activity_attempt_id,"session":session});
        assert!(
            observed.lock().unwrap().replace(generation).is_none(),
            "replacement must build its local resource once"
        );
        async move { Ok(args[0].clone()) }
    });
    replacement.register().await.unwrap();
    tokio::time::sleep(Duration::from_millis(3250)).await;
    let session = replacement.worker_session(options(&queue)).unwrap();
    let reacquired = session.create().await.unwrap();
    assert_eq!(reacquired["outcome"], "reacquired");
    assert_eq!(
        reacquired["session"]["ttl_expires_at"],
        original["session"]["ttl_expires_at"]
    );
    handle.signal("finish", json!([])).await.unwrap();
    finish(&replacement, &handle).await;
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!(42)
    );
    let rebuilt = resource.lock().unwrap().clone().unwrap();
    assert_ne!(
        rebuilt["resource_generation"],
        original["resource_generation"]
    );
    assert_ne!(rebuilt["attempt_id"], original["attempt_id"]);
    assert_eq!(
        rebuilt["session"]["session_id"],
        original["session"]["session_id"]
    );
    assert_eq!(
        rebuilt["session"]["ttl_expires_at"],
        original["session"]["ttl_expires_at"]
    );
    let stale = client
        .complete_activity_task(
            original["task_id"].as_str().unwrap(),
            original["attempt_id"].as_str().unwrap(),
            original["owner"].as_str().unwrap(),
            json!("stale"),
            "avro",
        )
        .await
        .unwrap_err();
    assert!(
        matches!(stale,Error::ActivityTaskRejected(ref rejection) if rejection.status == 409),
        "stale receipt must be fenced: {stale:?}"
    );
    let recorded = history(&handle).await;
    assert_eq!(count(&recorded, "ActivityCompleted"), 1);
    assert_eq!(count(&recorded, "WorkflowCompleted"), 1);
    assert_eq!(count(&recorded, "ActivityHeartbeatRecorded"), 0);
    stop(&replacement).await;
    println!("actual SIGKILL, real attempt recovery, resource rebuilding, original TTL and stale-attempt fence passed: {queue}");
}

#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_activity_capacity_bounds_parallel_callbacks() {
    let client = client();
    let queue = identity();
    let options = options(&queue).max_concurrent_activities(1);
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut worker = worker(&client, &queue, "parallel").max_concurrent_activity_tasks(2);
    worker.register_workflow("tests.rust-session-parallel", move |ctx, _| {
        let options = options.clone();
        async move {
            let results = ctx
                .parallel(vec![
                    durable_workflow::ParallelOperation::activity("session-echo", json!([1])),
                    durable_workflow::ParallelOperation::activity("session-echo", json!([2])),
                ])
                .in_worker_session(options)
                .await?;
            let values: Vec<_> = results
                .into_iter()
                .map(|result| match result {
                    durable_workflow::ParallelResult::Activity(value) => value,
                    other => panic!("expected activity result: {other:?}"),
                })
                .collect();
            Ok(json!(values))
        }
    });
    let observed_active = active.clone();
    let observed_peak = peak.clone();
    worker.register_activity("session-echo", move |ctx, args| {
        let active = observed_active.clone();
        let peak = observed_peak.clone();
        async move {
            assert!(ctx.worker_session().unwrap().active());
            peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(300)).await;
            active.fetch_sub(1, Ordering::SeqCst);
            Ok(args[0].clone())
        }
    });
    let handle = client
        .start_workflow("tests.rust-session-parallel", &queue, &queue, json!([]))
        .await
        .unwrap();
    let watch = handle.clone();
    tokio::time::timeout(
        Duration::from_secs(20),
        worker.run_until(async move {
            while !watch.describe().await.unwrap().is_terminal() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!([1, 2])
    );
    assert_eq!(count(&history(&handle).await, "ActivityCompleted"), 2);
    println!("two poll lanes obey one session activity slot and converge without backlog: {queue}");
}

/// The worker was frozen for longer than the lease, and another one took the
/// session over. When it goes on, it still knows the session, but gets none of its
/// activities.
#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_that_moved_on_stays_with_its_new_worker() {
    let client = client();
    let queue = identity();
    let runs = Arc::new(AtomicUsize::new(0));
    let [frozen, next] = [0, 1].map(|holder| {
        let options = options(&queue);
        let mut worker = worker(&client, &queue, &holder.to_string());
        worker.register_workflow("tests.rust-session-moves", move |ctx, _| {
            let options = options.clone();
            async move {
                let mut holders = Vec::new();
                for _ in 0..4 {
                    let step = ctx.activity("holder", json!([]));
                    let holder: usize = step.in_worker_session(options.clone()).typed().await?;
                    holders.push(holder);
                }
                Ok(json!(holders))
            }
        });
        let runs = runs.clone();
        worker.register_activity("holder", move |_, _| {
            runs.fetch_add(1, Ordering::SeqCst);
            async move { Ok(json!(holder)) }
        });
        worker
    });
    frozen.register().await.unwrap();
    next.register().await.unwrap();
    let handle = client
        .start_workflow("tests.rust-session-moves", &queue, &queue, json!([]))
        .await
        .unwrap();
    let until = async |worker: &Worker, count| {
        let end = Instant::now() + Duration::from_secs(20);
        while runs.load(Ordering::SeqCst) < count {
            assert!(Instant::now() < end, "activity {count} didn't run");
            worker.run_once().await.unwrap();
        }
    };
    until(&frozen, 1).await;
    tokio::time::sleep(Duration::from_millis(3250)).await;
    until(&next, 2).await;
    tokio::join!(finish(&frozen, &handle), finish(&next, &handle));
    let result = handle.result(WorkflowResultOptions::default()).await;
    assert_eq!(result.unwrap(), json!([0, 1, 1, 1]));
    assert_eq!(runs.load(Ordering::SeqCst), 4);
    // It wants to close the session, which is no longer its own.
    let stopped = frozen.run_until(async {}).await;
    refusal(stopped.unwrap_err(), "session_owner_mismatch");
    stop(&next).await;
}

/// The pause between two activities of a session is longer than its lease.
async fn session_with_a_pause(workers: usize, reacquire: bool) {
    let client = client();
    let queue = identity();
    let options = WorkerSessionOptions::new(&queue)
        .lease_seconds(5)
        .allow_reacquire_after_failure(reacquire);
    let held: Vec<_> = (0..workers)
        .map(|holder| {
            let options = options.clone();
            let mut worker =
                Worker::new(client.clone(), &queue).worker_id(format!("{queue}-{holder}"));
            worker.register_workflow("tests.rust-session-pause", move |ctx, _| {
                let options = options.clone();
                async move {
                    let mut holders = Vec::new();
                    for pause in [14, 0] {
                        let limits = ActivityOptions::new()
                            .schedule_to_close_timeout(Duration::from_secs(20));
                        let holder: usize = ctx
                            .activity_with_options("holder", limits, json!([]))
                            .in_worker_session(options.clone())
                            .typed()
                            .await?;
                        holders.push(holder);
                        ctx.sleep(Duration::from_secs(pause)).await?;
                    }
                    Ok(json!(holders))
                }
            });
            worker.register_activity("holder", move |_, _| async move { Ok(json!(holder)) });
            worker
        })
        .collect();
    let handle = client
        .start_workflow("tests.rust-session-pause", &queue, &queue, json!([]))
        .await
        .unwrap();
    let over = tokio::sync::watch::channel(false).0;
    let running = futures_util::future::join_all(held.iter().map(|worker| {
        let mut over = over.subscribe();
        worker.run_until(async move {
            over.wait_for(|over| *over).await.unwrap();
        })
    }));
    let result = async {
        let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(60));
        let result = handle.result(limit).await;
        over.send_replace(true);
        result
    };
    let (result, ended) = tokio::join!(result, running);
    println!("session with a pause, {workers} workers, reacquire {reacquire}: {result:?}");
    for end in ended {
        end.unwrap();
    }
    let holders: Vec<usize> = serde_json::from_value(result.unwrap()).unwrap();
    assert_eq!(holders[0], holders[1]);
}

#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_outlasts_a_pause_that_is_longer_than_its_lease() {
    let both = [(1, false), (1, true), (2, true), (2, true), (2, true)];
    let runs =
        both.map(|(workers, reacquire)| tokio::spawn(session_with_a_pause(workers, reacquire)));
    let mut lost = 0;
    for run in runs {
        lost += usize::from(run.await.is_err());
    }
    assert_eq!(lost, 0);
}

/// A worker with a workflow that runs an activity in a session of its own, which no
/// other worker may take over, and leaves it open. If it `continues`, its next run
/// uses the session again after a pause that's longer than the lease.
fn with_open_sessions(continues: bool) -> (Client, String, Worker) {
    let client = client();
    let queue = identity();
    let mut worker = Worker::new(client.clone(), &queue);
    worker.register_workflow("tests.rust-session-slot", move |ctx, input| async move {
        let (name, again): (String, bool) = serde_json::from_value(input.clone())?;
        if again {
            ctx.sleep(Duration::from_secs(9)).await?;
        }
        let options = WorkerSessionOptions::new(name.clone())
            .lease_seconds(3)
            .ttl_seconds(60)
            .allow_reacquire_after_failure(false);
        let limits = ActivityOptions::new().schedule_to_close_timeout(Duration::from_secs(30));
        ctx.activity_with_options("step", limits, json!([]))
            .in_worker_session(options)
            .await?;
        if continues && !again {
            return ctx.continue_as_new(json!([name, true]));
        }
        Ok(json!("done"))
    });
    worker.register_activity("step", |_, _| async { Ok(json!(null)) });
    (client, queue, worker)
}

#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_of_an_ended_workflow_frees_its_slot() {
    let (client, queue, worker) = with_open_sessions(false);
    worker
        .run_until(async {
            let began = std::time::Instant::now();
            // A worker holds ten sessions.
            for number in 0..11 {
                let id = format!("{queue}-{number}");
                let handle = client
                    .start_workflow("tests.rust-session-slot", &queue, &id, json!([id, false]))
                    .await
                    .unwrap();
                let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(40));
                assert_eq!(handle.result(limit).await.unwrap(), json!("done"));
            }
            println!(
                "eleven workflows with a session each: {:?}",
                began.elapsed()
            );
            assert!(began.elapsed() < Duration::from_secs(20));
        })
        .await
        .unwrap();
}

/// The Server takes the options of each activity that it gives to the session's holder.
#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_can_be_used_again_with_other_options() {
    let client = client();
    let queue = identity();
    let mut worker = Worker::new(client.clone(), &queue);
    worker.register_workflow("tests.rust-session-options", |ctx, input| async move {
        let (name, lease): (String, u64) = serde_json::from_value(input.clone())?;
        let options = WorkerSessionOptions::new(name).lease_seconds(lease);
        ctx.activity("step", json!([]))
            .in_worker_session(options)
            .await
    });
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = runs.clone();
    worker.register_activity("step", move |_, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!("done")) }
    });
    worker
        .run_until(async {
            for lease in [3, 5] {
                let id = format!("{queue}-{lease}");
                let handle = client
                    .start_workflow(
                        "tests.rust-session-options",
                        &queue,
                        &id,
                        json!([queue, lease]),
                    )
                    .await
                    .unwrap();
                let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(40));
                assert_eq!(handle.result(limit).await.unwrap(), json!("done"));
            }
        })
        .await
        .unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}

/// Uses a session that has ended for good: alone, in a scope and in a group.
async fn uses_an_ended_session(ctx: WorkflowContext, input: Value) -> Result<Value, Error> {
    let options = || {
        WorkerSessionOptions::new(input[0].as_str().unwrap())
            .lease_seconds(3)
            .allow_reacquire_after_failure(false)
    };
    let close = input[1].as_bool().unwrap();
    ctx.activity("step", json!([close]))
        .in_worker_session(options())
        .await?;
    if !close {
        ctx.wait_signal("go").await?;
    }
    let mut errors = Vec::new();
    let alone = ctx.activity("step", json!([false]));
    errors.push(alone.in_worker_session(options()).await.unwrap_err());
    let in_scope = ctx.cancellation_scope(false, |scope| {
        let activity = scope.activity("step", json!([false]));
        activity.in_worker_session(options())
    });
    errors.push(in_scope.await.unwrap_err());
    let group = ctx.parallel(vec![
        ParallelOperation::activity("step", json!([false])),
        ParallelOperation::timer(Duration::from_secs(1)),
    ]);
    match group.in_worker_session(options()).await.unwrap_err() {
        Error::ParallelFailed(group) => errors.push(*group.cause),
        other => panic!("the group ended with {other}"),
    }
    let reasons = errors.into_iter().map(|error| match error {
        Error::ActivityFailed(failed) => {
            assert_eq!(failed.activity_attempt_id, None);
            assert!(failed.non_retryable);
            failed.exception_type.unwrap()
        }
        other => panic!("the activity ended with {other}"),
    });
    Ok(json!(reasons.collect::<Vec<_>>()))
}

/// The Server fails such an activity before any attempt.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires isolated Server"]
async fn server_session_that_ended_for_good_fails_its_activities() {
    let client = client();
    if client.cluster_info().await.unwrap()["version"] == "3.85.0" {
        return; // There, the activities wait.
    }
    for close in [true, false] {
        let queue = identity();
        let worker = || {
            let mut worker = Worker::new(client.clone(), &queue);
            worker.register_workflow("tests.rust-ended-session", uses_an_ended_session);
            worker
                .declare_workflow_signal::<Vec<Value>>("tests.rust-ended-session", "go")
                .unwrap();
            worker.register_activity("step", |ctx, input| async move {
                if input[0] == true {
                    ctx.worker_session().unwrap().close("done").await?;
                }
                Ok(Value::Null)
            });
            worker
        };
        let input = json!([queue, close]);
        let handle = client.start_workflow("tests.rust-ended-session", &queue, &queue, input);
        let handle = handle.await.unwrap();
        if !close {
            // The first worker runs in a runtime of its own, which ends without
            // a word to the Server.
            let lost = tokio::runtime::Runtime::new().unwrap();
            let first = worker();
            lost.spawn(async move { first.run_until(std::future::pending::<()>()).await });
            while !history(&handle)
                .await
                .to_string()
                .contains("ActivityCompleted")
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            lost.shutdown_background();
            tokio::time::sleep(Duration::from_secs(4)).await;
            handle.signal("go", json!([])).await.unwrap();
        }
        let second = worker();
        let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(60));
        let ends = async {
            let result = handle.result(limit).await.unwrap();
            assert_eq!(result, json!(vec!["worker_session_ended"; 3]));
        };
        second.run_until(ends).await.unwrap();
        let run_id = handle.run_id.as_deref().unwrap();
        let export = client.export_workflow_history(&queue, run_id).await;
        let history = WorkflowHistory::from_export(export.unwrap()).unwrap();
        let replay = WorkflowEnvironment::from_worker(worker()).replay(&history);
        assert!(replay.unwrap().completed);
    }
}

#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_goes_on_when_its_workflow_continues_as_new() {
    let (client, queue, worker) = with_open_sessions(true);
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    "tests.rust-session-slot",
                    &queue,
                    &queue,
                    json!([queue, false]),
                )
                .await
                .unwrap();
            let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(50));
            assert_eq!(handle.result(limit).await.unwrap(), json!("done"));
        })
        .await
        .unwrap();
}

/// An attempt fails and the next one starts after more than the session's lease. Only
/// the worker that holds the session may run it.
#[tokio::test]
#[ignore = "requires isolated Server"]
async fn server_session_outlasts_the_wait_for_a_retry() {
    let client = client();
    let queue = identity();
    let ran_on = Arc::new(Mutex::new(Vec::new()));
    let workers: Vec<_> = (0..2)
        .map(|holder| {
            let mut worker =
                Worker::new(client.clone(), &queue).worker_id(format!("{queue}-{holder}"));
            worker.register_workflow("tests.rust-session-retry", |ctx, name| async move {
                let options = WorkerSessionOptions::new(name[0].as_str().unwrap())
                    .lease_seconds(3)
                    .allow_reacquire_after_failure(false);
                let retry = ActivityRetryPolicy::new(2).backoff_intervals([Duration::from_secs(9)]);
                let limits = ActivityOptions::new()
                    .retry_policy(retry)
                    .schedule_to_close_timeout(Duration::from_secs(30));
                ctx.activity_with_options("second-time", limits, json!([]))
                    .in_worker_session(options)
                    .await
            });
            let ran_on = ran_on.clone();
            worker.register_activity("second-time", move |_, _| {
                let first = {
                    let mut ran_on = ran_on.lock().unwrap();
                    ran_on.push(holder);
                    ran_on.len() == 1
                };
                async move {
                    if first {
                        return Err(Error::activity_handler(std::io::Error::other("first time")));
                    }
                    Ok(json!(null))
                }
            });
            worker
        })
        .collect();
    let over = tokio::sync::Notify::new();
    let result = async {
        let handle = client
            .start_workflow("tests.rust-session-retry", &queue, &queue, json!([queue]))
            .await
            .unwrap();
        let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(50));
        let result = handle.result(limit).await;
        over.notify_waiters();
        result
    };
    let (result, first, second) = tokio::join!(
        result,
        workers[0].run_until(over.notified()),
        workers[1].run_until(over.notified())
    );
    first.unwrap();
    second.unwrap();
    result.unwrap();
    let ran_on = ran_on.lock().unwrap();
    assert_eq!(ran_on.len(), 2);
    assert_eq!(ran_on[0], ran_on[1]);
}
