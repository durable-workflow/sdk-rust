//! Cancellation against a live Server, with a worker as it is: nothing turns the
//! cleanup on. Each run is then replayed from its history.
use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, ActivityError, ActivityOptions, ActivityRetryPolicy, CancelOptions, CancellationPolicy,
    ChildWorkflowOptions, Client, ConditionWaitOptions, Error, LocalActivityOptions,
    ParallelFailurePolicy, ParallelOperation, StickyCacheOptions, Value, Worker, WorkflowContext,
    WorkflowResultOptions,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::{sync::oneshot, time::sleep};

const WORKFLOW: &str = "cancelled-order";
const DAY: Duration = Duration::from_secs(86_400);

#[path = "continued_runs/mod.rs"]
mod workflows;

fn client() -> Client {
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

fn policy(name: &str) -> CancellationPolicy {
    match name.ends_with("-wait") {
        true => CancellationPolicy::WaitCancellationCompleted,
        false => CancellationPolicy::TryCancel,
    }
}

/// The first race's loser has its result before the cancellation arrives: at a
/// timer, or at the loser of a second race.
async fn losers(ctx: WorkflowContext, races: usize) -> durable_workflow::Result<()> {
    let mut handles = Vec::new();
    for last in [Duration::from_secs(1), DAY].into_iter().take(races) {
        let quick = ParallelOperation::activity("release", json!([]));
        let race = vec![quick, ParallelOperation::timer(last)];
        handles.push(ctx.select(race).await?.handles.remove(1));
    }
    ctx.sleep(Duration::from_secs(1)).await?;
    for loser in handles {
        loser.await_result().await?;
    }
    ctx.sleep(DAY).await
}

/// The step during which the cancellation arrives.
async fn work(ctx: &WorkflowContext, case: &str, queue: &str) -> durable_workflow::Result<Value> {
    let never =
        || ParallelOperation::condition(ConditionWaitOptions::new("never", "v1"), || Ok(false));
    let members = || vec![never(), ParallelOperation::timer(DAY)];
    let local = |name: &str, attempts| {
        let policy = ActivityRetryPolicy::new(attempts).exponential_backoff(
            Duration::from_secs(60),
            1,
            None,
        );
        let options = LocalActivityOptions::new().retry_policy(policy);
        ctx.local_activity_with_options(name, options, json!([case]))
    };
    match case {
        "timer" => ctx.sleep(DAY).await?,
        "condition" => {
            let options = ConditionWaitOptions::new("never", "v1");
            ctx.wait_condition(options, || Ok(false)).await?;
        }
        "race" => drop(ctx.select(members()).await?),
        "group" => drop(ctx.parallel(members()).await?),
        "scope" => {
            ctx.cancellation_scope(false, |scope| async move { scope.sleep(DAY).await })
                .await?
        }
        "loser" => losers(ctx.clone(), 1).await?,
        "losers" => losers(ctx.clone(), 2).await?,
        "loser-scoped" => ctx.cancellation_scope(false, |ctx| losers(ctx, 1)).await?,
        "losers-scoped" => ctx.cancellation_scope(false, |ctx| losers(ctx, 2)).await?,
        "child-try" | "child-wait" => {
            let options = ChildWorkflowOptions::new(queue).cancellation_policy(policy(case));
            ctx.start_child_workflow("cancelled-child", options, json!([]))
                .await?;
        }
        "local-shielded" => {
            let shield = ctx.cancellation_shield()?;
            local("local", 1).await?;
            drop(shield);
            ctx.sleep(DAY).await?;
        }
        "local-before-another" => {
            local("local", 1).await?;
            local("another", 1).await?;
        }
        "local-fails" => {
            let failed = local("local", 1).await;
            assert!(matches!(failed, Err(ref error) if !error.is_cancellation()));
            ctx.sleep(DAY).await?;
        }
        "local-retries" => drop(local("local", 5).await?),
        local_case if local_case.starts_with("local-") => {
            local("local", 1).await?;
            ctx.sleep(DAY).await?;
        }
        _ => {
            let options = ActivityOptions::new().cancellation_policy(policy(case));
            ctx.activity_with_options("remote", options, json!([case]))
                .await?;
        }
    }
    Ok(Value::Null)
}

/// How often an activity ran.
type Count = Arc<AtomicUsize>;

fn worker(client: Client, queue: &str, case: &'static str) -> (Worker, Count, Count) {
    let control = client.clone();
    let mut worker = Worker::new(client, queue).poll_timeout(Duration::from_millis(500));
    if case.starts_with("dropped") {
        worker = worker.drop_cancelled_activities(true);
    }
    worker.register_workflow(WORKFLOW, |ctx, input| async move {
        let case = input[0].as_str().unwrap();
        let result = work(&ctx, case, input[1].as_str().unwrap()).await;
        assert!(
            matches!(&result, Err(error) if error.is_cancellation()),
            "{result:?}"
        );
        let _shield = ctx.cancellation_shield()?;
        // Once the run has closed, the worker confirms no stop. Here the workflow
        // doesn't wait for the activity, so its cleanup takes much longer.
        let cleanup = if case == "activity-try" { 5 } else { 1 };
        ctx.sleep(Duration::from_secs(cleanup)).await?;
        ctx.activity("release", json!([])).await?;
        result
    });
    worker.register_workflow("cancelled-child", |ctx, _| async move {
        let result = ctx.sleep(DAY).await;
        let _shield = ctx.cancellation_shield()?;
        ctx.sleep(Duration::from_secs(2)).await?;
        result.map(|()| Value::Null)
    });
    worker.register_activity("release", |_, _| async { Ok(Value::Null) });
    let (ran, another) = (Count::default(), Count::default());
    let count = Arc::clone(&ran);
    worker.register_activity("remote", move |ctx, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async move {
            match case {
                // It never looks.
                "silent-wait" => sleep(Duration::from_secs(6)).await,
                "dropped-wait" => std::future::pending().await,
                _ => {
                    while ctx.heartbeat(json!({})).await.is_ok() {
                        sleep(Duration::from_millis(200)).await;
                    }
                    // Its own cleanup.
                    sleep(Duration::from_millis(200)).await;
                }
            }
            Ok(json!("too late"))
        }
    });
    let count = Arc::clone(&ran);
    worker.register_activity("local", move |ctx, _| {
        count.fetch_add(1, Ordering::SeqCst);
        let control = control.clone();
        async move {
            let run = ctx.workflow_id().unwrap().to_owned();
            control.cancel_workflow(&run, CancelOptions::new()).await?;
            match case {
                "local-fails" | "local-retries" => Err(Error::activity_handler("no")),
                "local-heeds" => loop {
                    ctx.heartbeat(json!({})).await?;
                    sleep(Duration::from_millis(100)).await;
                },
                "local-ignores" => {
                    while ctx.heartbeat(json!({})).await.is_ok() {
                        sleep(Duration::from_millis(100)).await;
                    }
                    Ok(json!("done"))
                }
                "local-before-another" => {
                    // The worker asks the Server at most once a second whether the run goes on.
                    sleep(Duration::from_millis(1100)).await;
                    Ok(json!("done"))
                }
                _ => Ok(json!("done")),
            }
        }
    });
    let count = Arc::clone(&another);
    worker.register_activity("another", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(Value::Null) }
    });
    (worker, ran, another)
}

/// Runs `case`, cancels it, and returns its history export.
async fn cancel(client: Client, case: &'static str) -> Value {
    let queue = format!("cancel-{case}-{}", durable_workflow::Uuid::new_v4());
    let (running, ran, another) = worker(client.clone(), &queue, case);
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        let stopped = async { drop(stopped.await) };
        running.run_until(stopped).await
    });
    let handle = client
        .start_workflow(WORKFLOW, &queue, &queue, json!([case, queue]))
        .await
        .unwrap();
    let is_activity = |kind: &str| case.starts_with(kind);
    let remote = is_activity("activity") || is_activity("silent") || is_activity("dropped");
    if !is_activity("local-") {
        if remote {
            // One that hasn't started has nobody to confirm its stop.
            let started = async {
                while ran.load(Ordering::SeqCst) == 0 {
                    sleep(Duration::from_millis(20)).await;
                }
            };
            let started = tokio::time::timeout(Duration::from_secs(45), started).await;
            started.unwrap_or_else(|_| panic!("{case}: the activity didn't start"));
        } else {
            sleep(Duration::from_millis(2500)).await;
        }
        client
            .cancel_workflow(&queue, CancelOptions::new())
            .await
            .unwrap();
    }
    let ended = handle.result(WorkflowResultOptions::default());
    let ended = tokio::time::timeout(Duration::from_secs(45), ended).await;
    stop.send(()).unwrap();
    running.await.unwrap().unwrap();
    let run = handle.describe().await.unwrap().run_id.unwrap();
    let export = client.export_workflow_history(&queue, &run).await.unwrap();
    let events = export["history_events"].as_array().unwrap().clone();
    let kinds: Vec<_> = events.iter().map(|event| event["type"].clone()).collect();
    println!("{case}: {}", json!(kinds));
    assert!(
        matches!(ended, Ok(Err(Error::WorkflowCancelled(_)))),
        "{case}: {ended:?}"
    );
    let expected = usize::from(remote || is_activity("local"));
    assert_eq!(ran.load(Ordering::SeqCst), expected, "{case}");
    assert_eq!(another.load(Ordering::SeqCst), 0, "{case}");
    assert!(
        done(&events, "ActivityCompleted", "release").is_some(),
        "{case}"
    );
    export
}

/// Runs `case`, cancels it, replays it without the Server, and returns its events.
async fn cancel_and_replay(case: &'static str) -> Vec<Value> {
    let export = cancel(client(), case).await;
    let events = export["history_events"].as_array().unwrap().clone();
    let (worker, ..) = worker(Client::new("http://127.0.0.1:9").unwrap(), "queue", case);
    let report = WorkflowEnvironment::from_worker(worker)
        .replay(&WorkflowHistory::from_export(export).unwrap())
        .unwrap_or_else(|error| panic!("{case}: {error}"));
    assert!(report.completed, "{case}: {report:?}");
    events
}

/// Where the event of this activity is in the history.
fn done(events: &[Value], kind: &str, activity: &str) -> Option<usize> {
    events
        .iter()
        .position(|event| event["type"] == kind && event["payload"]["activity_type"] == activity)
}

fn first(events: &[Value], kind: &str) -> Option<usize> {
    events.iter().position(|event| event["type"] == kind)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cancelled_run_cleans_up_at_every_kind_of_step() {
    for case in [
        "timer",
        "condition",
        "race",
        "group",
        "scope",
        "child-try",
        "child-wait",
        "loser",
        "losers",
        "loser-scoped",
        "losers-scoped",
    ] {
        let events = cancel_and_replay(case).await;
        let delivered = match case {
            "scope" | "loser-scoped" | "losers-scoped" => "CancellationScopeDelivered",
            _ => "CooperativeCancellationDelivered",
        };
        assert!(first(&events, delivered).is_some(), "{case}");
    }
}

/// The workflow doesn't wait for the activity, unless its policy says so. Either
/// way the worker confirms that the activity's code has ended.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn an_activity_runs_on_until_it_looks_at_its_heartbeat() {
    for case in [
        "activity-try",
        "activity-wait",
        "silent-wait",
        "dropped-wait",
    ] {
        let events = cancel_and_replay(case).await;
        let stopped = first(&events, "ActivityCancellationAcknowledged")
            .unwrap_or_else(|| panic!("{case}: nobody confirmed the stop"));
        let delivered = first(&events, "CooperativeCancellationDelivered").unwrap();
        assert_eq!(stopped < delivered, case.ends_with("-wait"), "{case}");
    }
}

struct ScopeCallbackDrop(Count);

impl Drop for ScopeCallbackDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn scoped_drop_worker(
    client: Client,
    queue: &str,
    label: &'static str,
    grouped: bool,
    policy: CancellationPolicy,
    entered: Count,
    dropped: Count,
    check_dropped: bool,
) -> Worker {
    const NAME: &str = "scoped-dropped-remote";
    let cleanup_dropped = Arc::clone(&dropped);
    let mut worker = Worker::new(client, queue)
        .drop_cancelled_activities(true)
        .poll_timeout(Duration::from_millis(500));
    worker.register_workflow(NAME, move |root, _| {
        let dropped = Arc::clone(&cleanup_dropped);
        async move {
            let result = root
                .cancellation_scope(false, move |scope| async move {
                    let options = ActivityOptions::new().cancellation_policy(policy);
                    let pending = if grouped {
                        scope
                            .parallel(vec![
                                ParallelOperation::activity_with_options(
                                    "blocked",
                                    options,
                                    json!([]),
                                ),
                                ParallelOperation::group(vec![ParallelOperation::timer(DAY)]),
                            ])
                            .await
                            .map(|_| ())
                    } else {
                        scope
                            .activity_with_options("blocked", options, json!([]))
                            .await
                            .map(|_| ())
                    };
                    let cancelled = match pending {
                        Err(Error::CancellationScopeRequested(cancelled)) => cancelled,
                        Err(error) => return Err(error),
                        Ok(()) => panic!("{label}: blocked remote callback completed"),
                    };
                    if check_dropped && policy == CancellationPolicy::WaitCancellationCompleted {
                        assert_eq!(
                            dropped.load(Ordering::SeqCst),
                            1,
                            "{label}: cleanup ran before callback drop"
                        );
                    }
                    let _shield = scope.cancellation_shield()?;
                    let cleanup = if policy == CancellationPolicy::TryCancel {
                        5
                    } else {
                        1
                    };
                    scope.sleep(Duration::from_secs(cleanup)).await?;
                    Ok(cancelled.context.to_value())
                })
                .await?;
            assert!(!root.is_cancellation_requested()?, "{label}");
            root.sleep(Duration::from_secs(1)).await?;
            Ok(result)
        }
    });
    worker.register_update(NAME, "stop", |ctx, _| async move {
        let opened = ctx
            .history_events()
            .iter()
            .find(|event| event.event_type == "CancellationScopeOpened")
            .expect("CancellationScopeOpened");
        let scope = opened.payload["scope_id"].as_str().unwrap();
        ctx.request_scope_cancellation(scope, Some("stop scope"))?;
        Ok(Value::Null)
    });
    worker.register_activity("blocked", move |_, _| {
        let entered = Arc::clone(&entered);
        let dropped = Arc::clone(&dropped);
        async move {
            let _drop = ScopeCallbackDrop(dropped);
            entered.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<durable_workflow::Result<Value>>().await
        }
    });
    worker
}

/// A cancelled scope drops an activity callback with `drop_cancelled_activities(true)`
/// while the run itself stays uncancelled: before cleanup for `WaitCancellationCompleted`
/// (single or grouped), and without user heartbeats for `TryCancel` (sdk-rust#714).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cancelled_scope_drops_a_remote_callback_before_cleanup() {
    const NAME: &str = "scoped-dropped-remote";
    for (label, grouped, policy) in [
        ("try", false, CancellationPolicy::TryCancel),
        ("wait", false, CancellationPolicy::WaitCancellationCompleted),
        (
            "group-wait",
            true,
            CancellationPolicy::WaitCancellationCompleted,
        ),
    ] {
        let client = client();
        let queue = format!("scope-drop-{label}-{}", durable_workflow::Uuid::new_v4());
        let dropped = Count::default();
        let entered = Count::default();
        let worker = scoped_drop_worker(
            client.clone(),
            &queue,
            label,
            grouped,
            policy,
            Arc::clone(&entered),
            Arc::clone(&dropped),
            true,
        );
        let (stop, stopped) = oneshot::channel::<()>();
        let running =
            tokio::spawn(async move { worker.run_until(async { drop(stopped.await) }).await });
        sleep(Duration::from_secs(1)).await;
        let handle = client
            .start_workflow(NAME, &queue, &queue, json!([]))
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while entered.load(Ordering::SeqCst) == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{label}: blocked callback never started"
            );
            sleep(Duration::from_millis(50)).await;
        }
        handle.update("stop", json!([]), None).await.unwrap();
        handle
            .result_selected_run(
                WorkflowResultOptions::new()
                    .timeout(Duration::from_secs(30))
                    .poll_interval(Duration::from_millis(50)),
            )
            .await
            .unwrap();
        assert_eq!(dropped.load(Ordering::SeqCst), 1, "{label}");
        let _ = stop.send(());
        running.await.unwrap().unwrap();
        let run = handle.describe().await.unwrap().run_id.unwrap();
        let export = client.export_workflow_history(&queue, &run).await.unwrap();
        let events = export["history_events"].as_array().unwrap().clone();
        let stopped_at = first(&events, "ActivityCancellationAcknowledged")
            .unwrap_or_else(|| panic!("{label}: missing ActivityCancellationAcknowledged"));
        let delivered_at = first(&events, "CancellationScopeDelivered")
            .unwrap_or_else(|| panic!("{label}: missing CancellationScopeDelivered"));
        if policy == CancellationPolicy::WaitCancellationCompleted {
            assert!(
                stopped_at < delivered_at,
                "{label}: stop ack {stopped_at} must precede scope delivery {delivered_at}"
            );
        }
        assert!(
            first(&events, "WorkflowCompleted").is_some(),
            "{label}: run must complete"
        );
        for unexpected in [
            "CooperativeCancellationRequested",
            "CooperativeCancellationDelivered",
            "WorkflowCancelled",
            "WorkflowFailed",
            "ActivityHeartbeatRecorded",
            "ActivityCompleted",
        ] {
            assert!(
                first(&events, unexpected).is_none(),
                "{label}: unexpected {unexpected}"
            );
        }
        let replay_worker = scoped_drop_worker(
            Client::new("http://127.0.0.1:9").unwrap(),
            "queue",
            label,
            grouped,
            policy,
            Count::default(),
            Count::default(),
            false,
        );
        let report = WorkflowEnvironment::from_worker(replay_worker)
            .replay(&WorkflowHistory::from_export(export).unwrap())
            .unwrap_or_else(|error| panic!("{label}: {error}"));
        assert!(report.completed, "{label}: {report:?}");
    }
}

/// What a local activity did stays in the history, and the next step gets the
/// cancellation. One that stops for the cancellation records nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cancellation_during_a_local_activity_keeps_its_outcome() {
    for (case, outcome) in [
        ("local-ends", Some("ActivityCompleted")),
        ("local-ignores", Some("ActivityCompleted")),
        ("local-shielded", Some("ActivityCompleted")),
        ("local-before-another", Some("ActivityCompleted")),
        ("local-fails", Some("ActivityFailed")),
        ("local-heeds", None),
        ("local-retries", None),
    ] {
        let events = cancel_and_replay(case).await;
        let requested = first(&events, "CooperativeCancellationRequested").unwrap();
        let delivered = first(&events, "CooperativeCancellationDelivered").unwrap();
        for kind in ["ActivityCompleted", "ActivityFailed"] {
            let recorded = done(&events, kind, "local");
            assert_eq!(recorded.is_some(), outcome == Some(kind), "{case}: {kind}");
            assert!(
                recorded.is_none_or(|at| requested < at && at < delivered),
                "{case}"
            );
        }
    }
}

#[cfg(feature = "payload-protection")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cancelled_run_with_protected_payloads_cleans_up() {
    use durable_workflow::payload_protection::PayloadProtection;
    let keys = [("v1".to_owned(), [7; 32])];
    let protection = PayloadProtection::new(keys, Some("v1".into())).unwrap();
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .payload_protection(Arc::new(protection))
        .build()
        .unwrap();
    for case in ["timer", "activity-wait", "child-wait", "scope"] {
        cancel(client.clone(), case).await;
    }
}

/// The run whose condition waits until its scope is cancelled.
static HELD: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
static RELEASED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn late_scope_worker(client: Client, queue: &str) -> Worker {
    const NAME: &str = "late-scope";
    let mut worker = Worker::new(client, queue).poll_timeout(Duration::from_millis(500));
    worker.register_workflow(NAME, |ctx, input| async move {
        let case = input[0].as_str().unwrap().to_owned();
        let outer = ctx.cancellation_scope(false, kept).await?;
        if case != "during" {
            let signals = ctx.clone();
            ctx.wait_condition(ConditionWaitOptions::new("go", "v1"), move || {
                Ok(!signals.signals("go")?.is_empty())
            })
            .await?;
        }
        if case == "signal" {
            outer.cancel(Some("customer withdrew"))?;
        }
        let work = async {
            let inner = outer.context().cancellation_scope(false, kept).await?;
            let inner = inner.context();
            let run = input[1].as_str().unwrap().to_owned();
            inner
                .wait_condition(ConditionWaitOptions::new("true", "v1"), move || {
                    if case == "during" && !RELEASED.load(Ordering::SeqCst) {
                        *HELD.lock().unwrap() = Some(run.clone());
                        tokio::task::block_in_place(|| {
                            while !RELEASED.load(Ordering::SeqCst) {
                                std::thread::sleep(Duration::from_millis(20));
                            }
                        });
                    }
                    Ok(true)
                })
                .await?;
            inner.activity("charge", json!([])).await
        };
        let result = work.await;
        assert!(
            matches!(&result, Err(error) if error.is_cancellation()),
            "{result:?}"
        );
        ctx.activity("release", json!([])).await?;
        Ok(json!("released"))
    });
    worker
        .declare_workflow_signal::<Vec<Value>>(NAME, "go")
        .unwrap();
    worker.register_update(NAME, "stop", |ctx, _| async move {
        let mut events = ctx.history_events().iter();
        let opened = events.find(|event| event.event_type == "CancellationScopeOpened");
        let scope = opened.unwrap().payload["scope_id"].as_str().unwrap();
        ctx.request_scope_cancellation(scope, Some("customer withdrew"))?;
        Ok(Value::Null)
    });
    worker.register_activity("charge", |ctx, _| async move {
        while ctx.heartbeat(json!({})).await.is_ok() {
            sleep(Duration::from_millis(200)).await;
        }
        Ok(Value::Null)
    });
    worker.register_activity("release", |_, _| async { Ok(Value::Null) });
    worker
}

/// An outer scope is cancelled before the workflow opens a scope in it, whose
/// first step is a condition that is already true. The next step takes the
/// cancellation.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_scope_opened_in_a_cancelled_one_is_cancelled_after_a_true_condition() {
    for case in ["update", "signal", "during"] {
        let client = client();
        let queue = format!("late-scope-{case}-{}", durable_workflow::Uuid::new_v4());
        let running = late_scope_worker(client.clone(), &queue);
        let (stop, stopped) = oneshot::channel::<()>();
        let running =
            tokio::spawn(async move { running.run_until(async { drop(stopped.await) }).await });
        // A run that starts before the worker has registered takes no update
        // until its first task is done, and here that task waits for one.
        sleep(Duration::from_secs(1)).await;
        let handle = client
            .start_workflow("late-scope", &queue, &queue, json!([case, queue]))
            .await
            .unwrap();
        match case {
            "during" => {
                while HELD.lock().unwrap().as_deref() != Some(queue.as_str()) {
                    sleep(Duration::from_millis(20)).await;
                }
                let updating = handle.clone();
                let update =
                    tokio::spawn(async move { updating.update("stop", json!([]), None).await });
                sleep(Duration::from_secs(1)).await;
                RELEASED.store(true, Ordering::SeqCst);
                update.await.unwrap().unwrap();
            }
            _ => {
                sleep(Duration::from_secs(1)).await;
                if case == "update" {
                    handle.update("stop", json!([]), None).await.unwrap();
                }
                handle.signal("go", json!([])).await.unwrap();
            }
        }
        let ended = handle.result(WorkflowResultOptions::default());
        let ended = tokio::time::timeout(Duration::from_secs(45), ended).await;
        stop.send(()).unwrap();
        running.await.unwrap().unwrap();
        let run = handle.describe().await.unwrap().run_id.unwrap();
        let export = client.export_workflow_history(&queue, &run).await.unwrap();
        let events = export["history_events"].as_array().unwrap().clone();
        let kinds: Vec<_> = events.iter().map(|event| event["type"].clone()).collect();
        println!("{case}: {}", json!(kinds));
        assert_eq!(ended.unwrap().unwrap(), json!("released"), "{case}");
        assert!(first(&events, "ConditionWaitSatisfied").is_some(), "{case}");
        assert!(
            first(&events, "CancellationScopeDelivered").is_some(),
            "{case}"
        );
        // An update that comes while a task runs takes effect in the next one.
        let charged = done(&events, "ActivityScheduled", "charge").is_some();
        assert_eq!(charged, case == "during", "{case}");
        let offline = late_scope_worker(Client::new("http://127.0.0.1:9").unwrap(), "queue");
        let report = WorkflowEnvironment::from_worker(offline)
            .replay(&WorkflowHistory::from_export(export).unwrap())
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        assert!(report.completed, "{case}: {report:?}");
    }
}

fn true_next_worker(client: Client, queue: &str) -> Worker {
    let worker = Worker::new(client, queue).poll_timeout(Duration::from_millis(500));
    let mut worker = workflows::register(worker, false);
    worker.register_activity("release", |_, _| async { Ok(Value::Null) });
    worker
}

/// See `true_next` in `continued_runs/mod.rs`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_true_condition_takes_a_cancellation_that_came_before_it() {
    let mut wrong = Vec::new();
    for (whole, shape) in [
        ("scope", "wait"),
        ("scope", "race"),
        ("scope", "group"),
        ("run", "wait"),
        ("run", "race"),
        ("run", "group"),
    ] {
        let client = client();
        let case = format!("{whole}-{shape}");
        let queue = format!("true-next-{case}-{}", durable_workflow::Uuid::new_v4());
        let run = |client: Client, seconds: u64| {
            let queue = queue.clone();
            async move {
                true_next_worker(client, &queue)
                    .run_until(sleep(Duration::from_secs(seconds)))
                    .await
            }
        };
        let first = tokio::spawn(run(client.clone(), if whole == "run" { 2 } else { 6 }));
        sleep(Duration::from_millis(500)).await;
        let handle = client
            .start_workflow("true-next", &queue, &queue, json!([whole, shape]))
            .await
            .unwrap();
        first.await.unwrap().unwrap();
        if whole == "run" {
            // The timer fires while no worker runs, and then the request comes.
            sleep(Duration::from_secs(3)).await;
            handle.cancel(CancelOptions::new()).await.unwrap();
            run(client.clone(), 5).await.unwrap();
        }
        let described = handle.describe().await.unwrap();
        let export = client
            .export_workflow_history(&queue, &described.run_id.unwrap())
            .await
            .unwrap();
        let events = export["history_events"].as_array().unwrap();
        let kinds: Vec<_> = events.iter().map(|event| event["type"].clone()).collect();
        println!("{case}: {}", json!(kinds));
        let release = events
            .iter()
            .any(|event| event["type"] == "ActivityCompleted");
        let last = kinds.last().unwrap().as_str().unwrap().to_owned();
        let closed = matches!(last.as_str(), "WorkflowCompleted" | "WorkflowCancelled");
        let offline = true_next_worker(Client::new("http://127.0.0.1:9").unwrap(), "queue");
        let report = WorkflowEnvironment::from_worker(offline)
            .replay(&WorkflowHistory::from_export(export).unwrap());
        println!("{case}: replay {report:?}");
        if !release || !closed || !report.is_ok_and(|report| report.completed) {
            wrong.push(case);
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

/// A cleanup may take these steps. The signal and the Nexus operation have no
/// target here, so the workflow gets that as the answer.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cleanup_reaches_other_workflows_and_services() {
    let client = client();
    let queue = format!("cleanup-steps-{}", durable_workflow::Uuid::new_v4());
    let worker = |client: Client, queue: &str| {
        let mut worker = Worker::new(client, queue).poll_timeout(Duration::from_millis(500));
        worker.register_workflow(
            "cleanup-steps",
            |ctx: WorkflowContext, input: Value| async move {
                let stopped = ctx.sleep(DAY).await.unwrap_err();
                assert!(stopped.is_cancellation(), "{stopped}");
                let part = || async {
                    let scope = ctx.cancellation_scope(false, kept).await?;
                    Ok::<_, Error>(scope.context().clone())
                };
                fn done(value: impl std::fmt::Debug) -> String {
                    format!("{value:?}")
                }
                let answer = match input[0].as_str().unwrap() {
                    "signal" => ctx
                        .signal_external_workflow("nobody", "stop", json!([]))
                        .await
                        .map(|sent| sent.outcome.as_str().to_owned()),
                    "nexus" => ctx
                        .call_nexus_service("nowhere", "service", "stop", json!([]))
                        .await
                        .map(done),
                    "scoped-activity" => {
                        part().await?.activity("release", json!([])).await.map(done)
                    }
                    "scoped-child" => {
                        let options = ChildWorkflowOptions::new(input[1].as_str().unwrap());
                        let child = part().await?;
                        child
                            .start_child_workflow("released", options, json!([]))
                            .await
                            .map(done)
                    }
                    _ => ctx
                        .select(vec![
                            ParallelOperation::activity("release", json!([])),
                            ParallelOperation::timer(DAY),
                        ])
                        .await
                        .map(|won| format!("member {}", won.index)),
                };
                match answer {
                    Err(error) if error.is_cancellation() => Err(error),
                    answer => Ok(json!([format!("{answer:?}")])),
                }
            },
        );
        worker.register_workflow("released", |_, _| async { Ok(json!("released")) });
        worker.register_activity("release", |_, _| async { Ok(json!("released")) });
        worker
    };
    let mut wrong = Vec::new();
    for (step, wanted) in [
        ("signal", "ExternalSignalRequested"),
        ("nexus", "ServiceCallFailed"),
        ("scoped-activity", "ActivityCompleted"),
        ("scoped-child", "ChildRunCompleted"),
        ("race", "SelectionResolved"),
    ] {
        let id = format!("{step}-{queue}");
        let handle = client
            .start_workflow("cleanup-steps", &queue, &id, json!([step, queue]))
            .await
            .unwrap();
        let first = worker(client.clone(), &queue);
        let stop = async {
            // The cancellation belongs to the workflow once it waits.
            let run_id = handle.describe().await.unwrap().run_id.unwrap();
            loop {
                let history = client.export_workflow_history(&id, &run_id).await.unwrap();
                let mut events = history["history_events"].as_array().unwrap().iter();
                if events.any(|event| event["type"] == "TimerScheduled") {
                    break;
                }
                sleep(Duration::from_millis(100)).await;
            }
            handle.cancel(CancelOptions::new()).await.unwrap();
            sleep(Duration::from_secs(5)).await;
        };
        first.run_until(stop).await.unwrap();
        let described = handle.describe().await.unwrap();
        let export = client
            .export_workflow_history(&id, &described.run_id.unwrap())
            .await
            .unwrap();
        let events = export["history_events"].as_array().unwrap();
        let kinds: Vec<_> = events.iter().map(|event| event["type"].clone()).collect();
        println!("{step}: {}", json!(kinds));
        let offline = worker(Client::new("http://127.0.0.1:9").unwrap(), "queue");
        let report = WorkflowEnvironment::from_worker(offline)
            .replay(&WorkflowHistory::from_export(export).unwrap());
        println!("{step}: replay {report:?}");
        if !kinds.contains(&json!(wanted)) || !report.is_ok_and(|report| report.completed) {
            wrong.push(step);
        }
    }
    assert_eq!(wrong, Vec::<&str>::new());
}

/// Waits for children in one of the shapes below. Only the policy `abandon` is set.
async fn waits_for_children(ctx: WorkflowContext, input: Value) -> durable_workflow::Result<Value> {
    let child = |kind: &str| {
        let mut options = ChildWorkflowOptions::new(input[2].as_str().unwrap());
        if input[1] == "abandon" {
            options = options.cancellation_policy(CancellationPolicy::Abandon);
        }
        ParallelOperation::child_workflow(kind, options, json!([]))
    };
    let long = || ParallelOperation::timer(DAY);
    let pair = || ParallelOperation::group(vec![child("kid"), child("kid")]);
    let ended = match input[0].as_str().unwrap() {
        "children" => ctx.parallel(vec![child("kid"), child("kid")]).await.err(),
        "others" => ctx.parallel(vec![long(), child("kid")]).await.err(),
        "nested" => {
            let inner = ParallelOperation::group(vec![child("kid"), long()]);
            ctx.parallel(vec![child("kid"), inner]).await.err()
        }
        "race" => ctx.select(vec![child("kid"), long()]).await.err(),
        "race of a group" => ctx.select(vec![pair(), long()]).await.err(),
        _ => {
            let children = vec![child("fails"), child("kid"), child("kid")];
            let failed = ctx.parallel_cancel_remaining(children).await.err();
            ctx.activity("release", json!([])).await?;
            return Ok(json!(matches!(failed, Some(Error::ParallelFailed(_)))));
        }
    };
    let _shield = ctx.cancellation_shield()?;
    ctx.activity("release", json!([])).await?;
    Err(ended.expect("nothing here ends by itself"))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn children_are_cancelled_with_the_step_that_waits_for_them() {
    let client = client();
    let queue = format!("children-{}", durable_workflow::Uuid::new_v4());
    let worker = |client: Client| {
        let mut worker = Worker::new(client, &queue).poll_timeout(Duration::from_millis(500));
        worker.register_workflow("waits-for-children", waits_for_children);
        worker.register_workflow("kid", |ctx, _| async move {
            ctx.sleep(DAY).await?;
            Ok(Value::Null)
        });
        worker.register_workflow("fails", |ctx, _| async move {
            ctx.sleep(Duration::from_secs(1)).await?;
            Err::<Value, _>(ActivityError::new("SoldOut", "sold out").into())
        });
        worker.register_activity("release", |_, _| async { Ok(Value::Null) });
        worker
    };
    let mut runs = Vec::new();
    for (shape, open) in [
        ("children", 2),
        ("others", 1),
        ("nested", 2),
        ("race", 1),
        ("race of a group", 2),
        ("one fails", 2),
    ] {
        for (policy, status) in [("default", "cancelled"), ("abandon", "waiting")] {
            let id = format!("{}-{policy}-{queue}", shape.replace(' ', "-"));
            let input = json!([shape, policy, queue]);
            let started = client.start_workflow("waits-for-children", &queue, &id, input);
            runs.push((shape, open, policy, status, started.await.unwrap()));
        }
    }
    let first = worker(client.clone());
    let checks = async {
        sleep(Duration::from_secs(5)).await;
        let mut wrong = Vec::new();
        for (shape, .., handle) in &runs {
            if *shape != "one fails" {
                handle.cancel(CancelOptions::new()).await.unwrap();
            }
        }
        sleep(Duration::from_secs(8)).await;
        for (shape, open, policy, status, handle) in &runs {
            let run = handle.describe().await.unwrap().run_id.unwrap();
            let export = client.export_workflow_history(&handle.workflow_id, &run);
            let export = export.await.unwrap();
            let mut found = Vec::new();
            for event in export["history_events"].as_array().unwrap() {
                if event["type"] == "ChildWorkflowScheduled" {
                    let id = event["payload"]["child_workflow_instance_id"].as_str();
                    let child = client.workflow_handle(id.unwrap(), None);
                    let status = child.describe().await.unwrap().status.unwrap();
                    if status == "waiting" {
                        child.cancel(CancelOptions::new()).await.unwrap();
                    }
                    found.push(status);
                }
            }
            let offline = worker(Client::new("http://127.0.0.1:9").unwrap());
            let replayed = WorkflowEnvironment::from_worker(offline)
                .replay(&WorkflowHistory::from_export(export).unwrap());
            println!("{shape}, {policy}: {found:?}, {replayed:?}");
            if found.iter().filter(|found| found == status).count() != *open
                || !replayed.is_ok_and(|replayed| replayed.completed)
            {
                wrong.push((*shape, *policy));
            }
        }
        assert_eq!(wrong, Vec::new());
    };
    first.run_until(checks).await.unwrap();
}

/// sdk-rust#746: starts a step, doesn't await it, and waits for another one.
async fn starts_a_step(ctx: WorkflowContext, input: Value) -> durable_workflow::Result<Value> {
    let scope = match input[1] == "scope" {
        true => Some(ctx.cancellation_scope(false, kept).await?),
        false => None,
    };
    let at = scope.as_ref().map_or(&ctx, |scope| scope.context());
    let nowhere = || ActivityOptions::new().task_queue("no-worker");
    let charge = || ParallelOperation::activity_with_options("charge", nowhere(), json!([]));
    let kid = ChildWorkflowOptions::new(input[2].as_str().unwrap());
    // The started calls stay alive, as in a workflow that awaits them later.
    let (mut child, mut group) = (None, None);
    match input[0].as_str().unwrap() {
        "child" => child = Some(ctx.start(at.start_child_workflow("kid", kid, json!([])))),
        _ => group = Some(ctx.start(at.parallel(vec![charge(), charge()]))),
    }
    let ended = at.sleep(DAY).await;
    drop((child.take(), group.take()));
    let _shield = ctx.cancellation_shield()?;
    ctx.activity("release", json!([])).await?;
    ended.map(|()| Value::Null)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cancellation_reaches_a_workflow_that_only_started_a_step() {
    let client = client();
    let queue = format!("started-{}", durable_workflow::Uuid::new_v4());
    let worker = |client: Client| {
        let mut worker = Worker::new(client, &queue).poll_timeout(Duration::from_millis(500));
        worker.register_workflow("starts-a-step", starts_a_step);
        worker.register_workflow("kid", |ctx, _| async move {
            ctx.sleep(DAY).await?;
            Ok(Value::Null)
        });
        worker.register_activity("release", |_, _| async { Ok(Value::Null) });
        worker
    };
    let mut runs = Vec::new();
    for step in ["child", "group"] {
        for place in ["root", "scope"] {
            let id = format!("{step}-{place}-{queue}");
            let input = json!([step, place, queue]);
            let started = client.start_workflow("starts-a-step", &queue, &id, input);
            runs.push((step, place, started.await.unwrap()));
        }
    }
    let checks = async {
        sleep(Duration::from_secs(4)).await;
        for (.., handle) in &runs {
            handle.cancel(CancelOptions::new()).await.unwrap();
        }
        sleep(Duration::from_secs(8)).await;
        for (step, place, handle) in &runs {
            let run = handle.describe().await.unwrap();
            assert_eq!(run.status.as_deref(), Some("cancelled"), "{step}, {place}");
            let run = run.run_id.unwrap();
            let export = client.export_workflow_history(&handle.workflow_id, &run);
            let export = export.await.unwrap();
            for event in export["history_events"].as_array().unwrap() {
                if event["type"] == "ChildWorkflowScheduled" {
                    let id = event["payload"]["child_workflow_instance_id"].as_str();
                    let child = client.workflow_handle(id.unwrap(), None);
                    let status = child.describe().await.unwrap().status.unwrap();
                    // Nobody cancelled the child outside the scope.
                    let expected = if *place == "root" {
                        "waiting"
                    } else {
                        "cancelled"
                    };
                    assert_eq!(status, expected, "{place}");
                    if status == "waiting" {
                        child.cancel(CancelOptions::new()).await.unwrap();
                    }
                }
            }
            let offline = worker(Client::new("http://127.0.0.1:9").unwrap());
            let replayed = WorkflowEnvironment::from_worker(offline)
                .replay(&WorkflowHistory::from_export(export).unwrap())
                .unwrap();
            assert!(replayed.completed, "{step}, {place}: {replayed:?}");
        }
    };
    worker(client.clone()).run_until(checks).await.unwrap();
}

/// The run is cancelled while no worker runs, right before one of `BEFORE`. Its
/// cleanup begins with one of `CLEANUPS`.
async fn met_at_once(ctx: WorkflowContext, input: Value) -> durable_workflow::Result<Value> {
    let is = |index: usize, wanted: &str| input[index] == wanted;
    let is_true = |key: &str| {
        let options = ConditionWaitOptions::new(key, "v1");
        ParallelOperation::condition(options, || Ok(true))
    };
    let nowhere = || ActivityOptions::new().task_queue("no-worker");
    let charge = || ctx.start(ctx.activity_with_options("charge", nowhere(), json!([])));
    let early = is(0, "started before").then(charge);
    ctx.sleep(Duration::from_secs(8)).await?;
    let result = async {
        if is(0, "group") {
            return ctx.parallel(vec![is_true("only")]).await.map(|_| ());
        }
        if is(0, "race") {
            return ctx.select(vec![is_true("only")]).await.map(|_| ());
        }
        let started = early.unwrap_or_else(charge);
        ctx.wait_condition(ConditionWaitOptions::new("true", "v1"), || Ok(true))
            .await?;
        started.await.map(|_| ())
    };
    let cancelled = matches!(result.await, Err(error) if error.is_cancellation());
    match input[1].as_str().unwrap() {
        "condition" => {
            ctx.wait_condition(ConditionWaitOptions::new("tidy", "v1"), || Ok(true))
                .await?;
        }
        "conditions" => {
            ctx.parallel(vec![is_true("left"), is_true("right")])
                .await?;
        }
        "group" => {
            let release = ParallelOperation::activity("release", json!([]));
            ctx.parallel(vec![is_true("left"), release]).await?;
        }
        _ => {
            let long = ParallelOperation::timer(Duration::from_secs(600));
            ctx.select(vec![is_true("left"), long]).await?;
        }
    }
    ctx.activity("release", json!([])).await?;
    Ok(json!(cancelled))
}

/// The task that gets the cancellation finds steps that end at once, so it may
/// send nothing before the cleanup. A replay has to number them the same way.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn steps_that_end_at_once_keep_their_place_in_a_cancelled_run() {
    let mut wrong = Vec::new();
    for cached in [false, true] {
        let client = client();
        let queue = format!("at-once-{cached}-{}", durable_workflow::Uuid::new_v4());
        let worker = |client: Client| {
            let mut worker = Worker::new(client, &queue).poll_timeout(Duration::from_millis(500));
            if cached {
                worker = worker.sticky_cache(StickyCacheOptions::new(50)).unwrap();
            }
            worker.register_workflow("met-at-once", met_at_once);
            worker.register_activity("release", |_, _| async { Ok(Value::Null) });
            worker
        };
        let mut runs = Vec::new();
        for before in ["started", "started before", "group", "race"] {
            for cleanup in ["condition", "conditions", "group", "race"] {
                let id = format!("{before}-{cleanup}-{queue}").replace(' ', "-");
                let handle = client
                    .start_workflow("met-at-once", &queue, &id, json!([before, cleanup]))
                    .await
                    .unwrap();
                runs.push((id, handle));
            }
        }
        let first = worker(client.clone());
        first
            .run_until(sleep(Duration::from_secs(4)))
            .await
            .unwrap();
        // The timers fire while no worker runs.
        sleep(Duration::from_secs(8)).await;
        for (_, handle) in &runs {
            handle.cancel(CancelOptions::new()).await.unwrap();
        }
        let second = worker(client.clone());
        second
            .run_until(sleep(Duration::from_secs(15)))
            .await
            .unwrap();
        for (id, handle) in &runs {
            let run = handle.describe().await.unwrap().run_id.unwrap();
            let export = client.export_workflow_history(id, &run).await.unwrap();
            let events = export["history_events"].as_array().unwrap();
            let kinds: Vec<_> = events.iter().map(|event| event["type"].clone()).collect();
            println!("{id}: {}", json!(kinds));
            let delivered = kinds.contains(&json!("CooperativeCancellationDelivered"));
            let released = kinds.contains(&json!("ActivityCompleted"));
            let closed = *kinds.last().unwrap() == "WorkflowCancelled";
            let history = WorkflowHistory::from_export(export).unwrap();
            let offline = worker(Client::new("http://127.0.0.1:9").unwrap());
            let report = WorkflowEnvironment::from_worker(offline).replay(&history);
            let replayed = report.as_ref().is_ok_and(|report| report.completed);
            if !(delivered && released && closed && replayed) {
                println!("{id}: {report:?}");
                wrong.push(id.clone());
            }
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

/// The cleanup of the run or of a scope takes a local activity, and then waits
/// for a signal.
async fn lost_in_cleanup(ctx: WorkflowContext, input: Value) -> durable_workflow::Result<Value> {
    let place = if input[0] == "scope" {
        let scope = ctx.cancellation_scope(false, kept).await?;
        scope.cancel(Some("too slow"))?;
        scope.context().clone()
    } else {
        ctx.clone()
    };
    let stopped = place.sleep(DAY).await;
    assert!(
        matches!(&stopped, Err(error) if error.is_cancellation()),
        "{stopped:?}"
    );
    ctx.local_activity("tidy", json!([input[0]])).await?;
    let before = ctx.signals("go")?.len();
    if input[1] == "condition" {
        let signals = ctx.clone();
        ctx.wait_condition(ConditionWaitOptions::new("go", "v1"), move || {
            Ok(!signals.signals("go")?.is_empty())
        })
        .await?;
    } else {
        ctx.wait_signal("go").await?;
    }
    ctx.activity("release", json!([before])).await?;
    Ok(json!(before))
}

/// A worker is lost during the cleanup's local activity. The signal comes
/// before the next worker takes the task, so it stands between the
/// cancellation and the activity.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_signal_that_comes_while_a_worker_is_lost_in_the_cleanup_is_seen() {
    let mut wrong = Vec::new();
    for (place, wait) in [
        ("run", "condition"),
        ("run", "signal"),
        ("scope", "condition"),
        ("scope", "signal"),
    ] {
        let client = client();
        let case = format!("{place}-{wait}");
        let queue = format!("lost-{case}-{}", durable_workflow::Uuid::new_v4());
        let (begun, began) = std::sync::mpsc::channel::<()>();
        let worker = |client: Client, begun: Option<std::sync::mpsc::Sender<()>>| {
            let mut worker = Worker::new(client, &queue).poll_timeout(Duration::from_millis(500));
            worker.register_workflow("lost-in-cleanup", lost_in_cleanup);
            worker
                .declare_workflow_signal::<Vec<Value>>("lost-in-cleanup", "go")
                .unwrap();
            worker.register_activity("tidy", move |_, _| {
                let begun = begun.clone();
                async move {
                    if let Some(begun) = begun {
                        begun.send(()).unwrap();
                        std::future::pending::<()>().await;
                    }
                    Ok(Value::Null)
                }
            });
            worker.register_activity("release", |_, _| async { Ok(Value::Null) });
            worker
        };
        // The first worker runs in a runtime of its own, which ends without a
        // word to the Server.
        let lost = tokio::runtime::Runtime::new().unwrap();
        let first = worker(client.clone(), Some(begun));
        lost.spawn(async move { first.run_until(std::future::pending::<()>()).await });
        sleep(Duration::from_secs(1)).await;
        let handle = client
            .start_workflow("lost-in-cleanup", &queue, &queue, json!([place, wait]))
            .await
            .unwrap();
        if place == "run" {
            sleep(Duration::from_secs(2)).await;
            handle.cancel(CancelOptions::new()).await.unwrap();
        }
        tokio::task::block_in_place(|| began.recv_timeout(Duration::from_secs(20))).unwrap();
        lost.shutdown_background();
        handle.signal("go", json!([])).await.unwrap();
        let second = worker(client.clone(), None);
        let (stop, stopped) = oneshot::channel::<()>();
        let second =
            tokio::spawn(async move { second.run_until(async { drop(stopped.await) }).await });
        let ended = handle.result(WorkflowResultOptions::new().timeout(Duration::from_secs(120)));
        println!("{case}: {:?}", ended.await);
        stop.send(()).unwrap();
        second.await.unwrap().unwrap();
        let run = handle.describe().await.unwrap().run_id.unwrap();
        let export = client.export_workflow_history(&queue, &run).await.unwrap();
        let events = export["history_events"].as_array().unwrap();
        let kinds: Vec<_> = events.iter().map(|event| event["type"].clone()).collect();
        println!("{case}: {}", json!(kinds));
        let at = |kind: &str| kinds.iter().rposition(|name| name == kind);
        let released = done(events, "ActivityCompleted", "release").is_some();
        let delivered = at("CooperativeCancellationDelivered").or(at("CancellationScopeDelivered"));
        let between = delivered < at("SignalReceived");
        let offline = worker(Client::new("http://127.0.0.1:9").unwrap(), None);
        let report = WorkflowEnvironment::from_worker(offline)
            .replay(&WorkflowHistory::from_export(export).unwrap());
        println!("{case}: replay {report:?}");
        if !released || !between || !report.is_ok_and(|report| report.completed) {
            wrong.push(case);
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

/// Cancels a scope while its step runs, goes on in a shield, and then writes
/// commands in the task that delivers the scope's cancellation to that step.
async fn goes_on_after_scope_cancel(
    ctx: WorkflowContext,
    input: Value,
) -> durable_workflow::Result<Value> {
    let scope = ctx
        .cancellation_scope(false, |ctx| async move {
            Ok(ctx.current_cancellation_scope().unwrap())
        })
        .await?;
    let at = scope.context();
    let open = at.start(at.sleep(DAY));
    ctx.sleep(Duration::from_secs(1)).await?;
    scope.cancel(Some("stop"))?;
    {
        let _shield = ctx.cancellation_shield()?;
        ctx.sleep(Duration::from_secs(1)).await?;
    }
    if input[0] == "local" {
        ctx.local_activity("tidy", json!([input[1]])).await?;
    }
    let _other = ctx.start(ctx.sleep(Duration::from_secs(1)));
    if input[1] == "await" {
        assert!(open.await.is_err());
    }
    ctx.activity("release", json!([])).await
}

/// The Server refused that task again and again (sdk-rust#747). A local
/// activity that ran in it must not run again after the delivery.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn commands_after_a_scope_cancel_neither_block_the_run_nor_run_twice() {
    let mut wrong = Vec::new();
    for case in [
        ["plain", "wait"],
        ["plain", "await"],
        ["local", "wait"],
        ["local", "await"],
    ] {
        let client = client();
        let queue = format!(
            "after-{}-{}",
            case.concat(),
            durable_workflow::Uuid::new_v4()
        );
        let ran = Count::default();
        let worker = |client: Client| {
            let ran = ran.clone();
            let mut worker = Worker::new(client, &queue).poll_timeout(Duration::from_millis(500));
            worker.register_workflow("after-scope-cancel", goes_on_after_scope_cancel);
            worker.register_activity("tidy", move |_, _| {
                ran.fetch_add(1, Ordering::SeqCst);
                async { Ok(Value::Null) }
            });
            worker.register_activity("release", |_, _| async { Ok(Value::Null) });
            worker
        };
        let running = worker(client.clone());
        let (stop, stopped) = oneshot::channel::<()>();
        let running =
            tokio::spawn(async move { running.run_until(async { drop(stopped.await) }).await });
        let handle = client
            .start_workflow("after-scope-cancel", &queue, &queue, json!(case))
            .await
            .unwrap();
        let options = WorkflowResultOptions::new().timeout(Duration::from_secs(30));
        let ended = handle.result(options).await;
        stop.send(()).unwrap();
        running.await.unwrap().unwrap();
        let run = handle.describe().await.unwrap().run_id.unwrap();
        let export = client.export_workflow_history(&queue, &run).await.unwrap();
        let ran = ran.load(Ordering::SeqCst);
        let offline = worker(Client::new("http://127.0.0.1:9").unwrap());
        let report = WorkflowEnvironment::from_worker(offline)
            .replay(&WorkflowHistory::from_export(export).unwrap());
        println!("{case:?}: {ended:?}, tidy ran {ran} times, replay {report:?}");
        let replays = report.is_ok_and(|report| report.completed);
        if ended.is_err() || !replays || ran != usize::from(case[0] == "local") {
            wrong.push(case);
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// See `shielded` in `continued_runs/mod.rs`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_shield_keeps_out_only_what_comes_from_outside() {
    let mut runs = Vec::new();
    for (place, expected) in [
        ("body", json!([true, false, true])),
        ("cleanup", json!([true, true, false])),
        ("around", json!([false, true, true])),
    ] {
        for step in [
            "timer",
            "activity",
            "child",
            "condition",
            "signal",
            "race",
            "group",
        ] {
            runs.push((place, step, expected.clone()));
        }
    }
    let client = client();
    let queue = format!("shielded-{}", durable_workflow::Uuid::new_v4());
    let worker = {
        let (client, queue) = (client.clone(), queue.clone());
        tokio::spawn(async move {
            true_next_worker(client, &queue)
                .run_until(sleep(Duration::from_secs(40)))
                .await
        })
    };
    let id = |place: &str, step: &str| format!("shielded-{place}-{step}-{}", &queue[9..]);
    let mut handles = Vec::new();
    for (place, step, _) in &runs {
        let handle = client
            .start_workflow("shielded", &queue, &id(place, step), json!([place, step]))
            .await
            .unwrap();
        handles.push(handle);
    }
    sleep(Duration::from_secs(4)).await;
    for handle in &handles {
        handle.cancel(CancelOptions::new()).await.unwrap();
    }
    worker.await.unwrap().unwrap();
    let mut wrong = Vec::new();
    for ((place, step, expected), handle) in runs.iter().zip(&handles) {
        let described = handle.describe().await.unwrap();
        let export = client
            .export_workflow_history(&id(place, step), &described.run_id.unwrap())
            .await
            .unwrap();
        let events = export["history_events"].as_array().unwrap();
        let kinds: Vec<_> = events.iter().map(|event| event["type"].clone()).collect();
        println!("{place} {step}: {}", json!(kinds));
        let offline = true_next_worker(Client::new("http://127.0.0.1:9").unwrap(), "queue");
        let report = WorkflowEnvironment::from_worker(offline)
            .replay(&WorkflowHistory::from_export(export).unwrap());
        println!("{place} {step}: replay {report:?}");
        let right = report.is_ok_and(|report| {
            let result = &report.commands.last().unwrap()["result"];
            let codec = result["codec"].as_str().unwrap_or_default();
            durable_workflow::encode_payload(expected, codec)
                .is_ok_and(|wanted| result["blob"] == json!(wanted.blob))
        });
        if !right {
            wrong.push(format!("{place} {step}"));
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

/// What the Server answers when no worker has picked up the run, when the
/// workflow has gone on in a later run, and when the cleanup takes too long or
/// fails.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cancellation_can_end_in_four_other_ways() {
    let client = client();
    let queue = format!("cancel-answers-{}", durable_workflow::Uuid::new_v4());
    let id = |name: &str| format!("{queue}-{name}");
    let ended = |handle: durable_workflow::WorkflowHandle| async move {
        match handle.result(WorkflowResultOptions::default()).await {
            Err(Error::WorkflowCancelled(outcome)) => outcome.raw["closed_reason"].clone(),
            other => panic!("{other:?}"),
        }
    };

    let untaken = client
        .start_workflow("later-run", &queue, &id("untaken"), json!([false]))
        .await
        .unwrap();
    let answer = untaken.cancel(CancelOptions::new()).await.unwrap();
    assert_eq!(answer.cancellation_request, None);
    assert_eq!(ended(untaken).await, "cancelled");

    let worker =
        other_ends(Worker::new(client.clone(), &queue)).poll_timeout(Duration::from_millis(500));
    let (stop, stopped) = oneshot::channel::<()>();
    let running =
        tokio::spawn(async move { worker.run_until(async { drop(stopped.await) }).await });

    let continued = client
        .start_workflow("later-run", &queue, &id("continued"), json!([true]))
        .await
        .unwrap();
    let slow = client
        .start_workflow("slow-cleanup", &queue, &id("slow"), json!([]))
        .await
        .unwrap();
    sleep(Duration::from_secs(3)).await;
    match continued.cancel(CancelOptions::new()).await {
        Err(Error::WorkflowCommandRejected(refusal)) => assert_eq!(
            (refusal.status, refusal.reason.as_str()),
            (409, "selected_run_not_current")
        ),
        other => panic!("{other:?}"),
    }
    client
        .cancel_workflow(&id("continued"), CancelOptions::new())
        .await
        .unwrap();
    let current = client.workflow_handle(id("continued"), None);
    assert_eq!(ended(current).await, "cancelled");

    let timeout = Duration::from_secs(2);
    let answer = slow
        .cancel(CancelOptions::new().reason("stop").cleanup_timeout(timeout))
        .await
        .unwrap();
    assert!(answer.cancellation_request.is_some());
    let run = slow.run_id.clone().unwrap();
    assert_eq!(ended(slow).await, "cleanup_timed_out");
    let mut export = client
        .export_workflow_history(&id("slow"), &run)
        .await
        .unwrap();
    replay_end(&export).unwrap();
    // An outcome that is new says as little about the steps.
    let events = export["history_events"].as_array_mut().unwrap();
    let end = events.last_mut().unwrap();
    assert_eq!(
        end["payload"]["cancellation_cleanup"]["outcome"],
        "deadline_expired"
    );
    end["payload"]["cancellation_cleanup"]["outcome"] = json!("moonlit");
    replay_end(&export).unwrap();

    let failed = client
        .start_workflow("failed-cleanup", &queue, &id("failed"), json!([]))
        .await
        .unwrap();
    sleep(Duration::from_secs(2)).await;
    failed
        .cancel(CancelOptions::new().reason("wrong address"))
        .await
        .unwrap();
    let run = failed.run_id.clone().unwrap();
    let outcome = match failed.result(WorkflowResultOptions::default()).await {
        Err(Error::WorkflowCancelled(outcome)) => outcome,
        other => panic!("{other:?}"),
    };
    println!("{outcome}");
    assert_eq!(outcome.reason, "cleanup_failed");
    assert!(outcome.to_string().contains("no account"), "{outcome}");
    assert_eq!(outcome.raw["stop_reason"], "wrong address");
    let export = client
        .export_workflow_history(&id("failed"), &run)
        .await
        .unwrap();
    replay_end(&export).unwrap();

    // Nobody is there to clean up.
    let unserved = client
        .start_workflow("later-run", &queue, &id("unserved"), json!([false]))
        .await
        .unwrap();
    sleep(Duration::from_secs(3)).await;
    stop.send(()).unwrap();
    running.await.unwrap().unwrap();
    unserved
        .cancel(CancelOptions::new().cleanup_timeout(timeout))
        .await
        .unwrap();
    let run = unserved.run_id.clone().unwrap();
    assert_eq!(ended(unserved).await, "cleanup_timed_out");
    let export = client
        .export_workflow_history(&id("unserved"), &run)
        .await
        .unwrap();
    let events = export["history_events"].as_array().unwrap();
    assert!(first(events, "TimerScheduled").is_some(), "{events:?}");
    replay_end(&export).unwrap();

    // A new worker has to replay each closed run to answer a query.
    let worker =
        other_ends(Worker::new(client.clone(), &queue)).poll_timeout(Duration::from_millis(500));
    let (stop, stopped) = oneshot::channel::<()>();
    let running =
        tokio::spawn(async move { worker.run_until(async { drop(stopped.await) }).await });
    sleep(Duration::from_secs(2)).await;
    let mut answers = Vec::new();
    for name in ["slow", "unserved", "failed", "continued"] {
        let answer = client.query_workflow(&id(name), "state", json!([])).await;
        println!("query of {name}: {answer:?}");
        answers.push(answer.ok());
    }
    stop.send(()).unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(answers, vec![Some(json!("closed")); 4]);
}

/// Wherever the cancellation reaches a workflow, a run that ends with it ended
/// cleanly. Only another error is a failed cleanup. Each way to end is tried in
/// a run of its own and in a child that is cancelled with its parent.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn only_another_error_is_a_failed_cleanup() {
    let client = client();
    let queue = format!("cancel-ends-{}", durable_workflow::Uuid::new_v4());
    let build = |client: &Client| {
        let children = queue.clone();
        let mut worker = other_ends(Worker::new(client.clone(), &queue));
        worker.register_query("ends", "state", |_, _| async { Ok(json!("closed")) });
        worker.register_activity("ok", |_, _| async { Ok(json!(1)) });
        worker.register_workflow("refund-child", |ctx, _| async move {
            ctx.activity("refund", json!([])).await
        });
        let parents = queue.clone();
        worker.register_workflow("parent", move |ctx, input| {
            let options = ChildWorkflowOptions::new(&parents)
                .workflow_id(input[1].as_str().unwrap())
                .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
            async move {
                ctx.start_child_workflow("ends", options, json!([input[0]]))
                    .await?;
                Ok(Value::Null)
            }
        });
        worker.register_workflow("ends", move |ctx, input| {
            let children = children.clone();
            async move {
                let day = || ParallelOperation::timer(DAY);
                let form = input[0].as_str().unwrap().to_string();
                let stopped = match form.as_str() {
                    "group" => ctx.parallel(vec![day(), day()]).await.map(drop),
                    "race" => {
                        let options = ConditionWaitOptions::new("never", "v1");
                        let never = ParallelOperation::condition(options, || Ok(false));
                        ctx.select(vec![never, day()]).await.map(drop)
                    }
                    "scope" | "failed refund after a scope" => {
                        ctx.cancellation_scope(false, |scope| async move { scope.sleep(DAY).await })
                            .await
                    }
                    "group in a scope" => {
                        let scope = ctx.cancellation_scope(false, kept).await?;
                        let group = scope.context().parallel(vec![day(), day()]);
                        group.await.map(drop)
                    }
                    "saga" | "failed saga" => {
                        let undo = if form == "saga" { "ok" } else { "refund" };
                        let mut saga = ctx.saga();
                        saga.add_compensation(undo, json!([]))?;
                        let stopped = ctx.sleep(DAY).await;
                        saga.finish(stopped).await
                    }
                    _ => ctx.sleep(DAY).await,
                };
                let _shield = ctx.cancellation_shield()?;
                match form.as_str() {
                    "result" => return Ok(json!("cleaned up")),
                    "failed child" => drop(
                        ctx.start_child_workflow(
                            "refund-child",
                            ChildWorkflowOptions::new(&children),
                            json!([]),
                        )
                        .await?,
                    ),
                    "failed refund" | "failed refund after a scope" => {
                        ctx.activity("refund", json!([])).await?;
                    }
                    "own error" => {
                        let error = stopped.unwrap_err();
                        return Err(Error::Codec(format!("no refund: {error}")));
                    }
                    _ => {}
                }
                stopped.map(|()| Value::Null)
            }
        });
        worker
    };
    let worker = build(&client).poll_timeout(Duration::from_millis(500));
    let (stop, stopped) = oneshot::channel::<()>();
    let running =
        tokio::spawn(async move { worker.run_until(async { drop(stopped.await) }).await });
    let (mut runs, mut parents) = (Vec::new(), Vec::new());
    for (form, end) in [
        ("sleep", "completed"),
        ("group", "completed"),
        ("race", "completed"),
        ("scope", "completed"),
        ("group in a scope", "completed"),
        ("saga", "completed"),
        ("result", "completed"),
        ("failed refund", "failed"),
        ("failed refund after a scope", "failed"),
        ("failed saga", "failed"),
        ("failed child", "failed"),
        ("own error", "failed"),
    ] {
        let id = format!("{queue}-{}", form.replace(' ', "-"));
        let run = client.start_workflow("ends", &queue, &id, json!([form]));
        runs.push((form, end, run.await.unwrap()));
        let (parent, child) = (format!("{id}-parent"), format!("{id}-child"));
        let run = client.start_workflow("parent", &queue, &parent, json!([form, child]));
        parents.push((form, end, run.await.unwrap(), child));
    }
    sleep(Duration::from_secs(6)).await;
    for run in runs
        .iter()
        .map(|it| &it.2)
        .chain(parents.iter().map(|it| &it.2))
    {
        run.cancel(CancelOptions::new()).await.unwrap();
    }
    let mut wrong = Vec::new();
    for (form, end, run, child) in parents {
        let (id, run_id) = (run.workflow_id.clone(), run.run_id.clone().unwrap());
        let ended = run.result(WorkflowResultOptions::default()).await;
        let export = client.export_workflow_history(&id, &run_id).await.unwrap();
        let events = export["history_events"].as_array().unwrap();
        let of_child = |event: &&Value| event["type"] == "ChildRunCancelled";
        let kinds: Vec<_> = events.iter().map(|event| event["type"].as_str()).collect();
        let reason = events.iter().find(of_child);
        let reason = reason.map_or(json!(kinds), |it| it["payload"]["closed_reason"].clone());
        let expected = ["cancelled", "cleanup_failed"][usize::from(end == "failed")];
        let own = &events.last().unwrap()["payload"]["cancellation_cleanup"]["outcome"];
        let history = WorkflowHistory::from_export(export.clone()).unwrap();
        let replayed = WorkflowEnvironment::from_worker(build(&client)).replay(&history);
        println!("parent of {form}: child {reason}, parent {own}, {ended:?}");
        if reason != expected || own != "completed" || replayed.is_err() {
            wrong.push(format!(
                "parent of {form}: {reason}, {own}, {:?}",
                replayed.err()
            ));
        }
        runs.push((form, end, client.workflow_handle(child, None)));
    }
    let mut closed = Vec::new();
    for (_, end, run) in runs {
        let id = run.workflow_id.clone();
        let run_id = run.describe().await.unwrap().run_id.unwrap();
        let error = match run.result(WorkflowResultOptions::default()).await {
            Err(Error::WorkflowCancelled(outcome)) => outcome.to_string(),
            other => format!("{other:?}"),
        };
        let export = client.export_workflow_history(&id, &run_id).await.unwrap();
        let events = export["history_events"].as_array().unwrap();
        let kinds: Vec<_> = events.iter().map(|event| event["type"].as_str()).collect();
        let cleanup = &events.last().unwrap()["payload"]["cancellation_cleanup"];
        let history = WorkflowHistory::from_export(export.clone()).unwrap();
        let replayed = WorkflowEnvironment::from_worker(build(&client)).replay(&history);
        println!("{id}: {error} | {cleanup} | {}", json!(kinds));
        let named = error.contains("the cleanup failed");
        if cleanup["outcome"] != end || named != (end == "failed") || replayed.is_err() {
            wrong.push(format!("{id}: {error}, {cleanup}, {:?}", replayed.err()));
        }
        closed.push(run);
    }
    stop.send(()).unwrap();
    running.await.unwrap().unwrap();

    // A new worker has to replay each closed run to answer a query.
    let worker = build(&client).poll_timeout(Duration::from_millis(500));
    let (stop, stopped) = oneshot::channel::<()>();
    let running =
        tokio::spawn(async move { worker.run_until(async { drop(stopped.await) }).await });
    sleep(Duration::from_secs(2)).await;
    for run in closed {
        let answer = run.query("state", json!([])).await;
        println!("query of {}: {answer:?}", run.workflow_id);
        if !matches!(&answer, Ok(value) if value == "closed") {
            wrong.push(format!("query of {}: {answer:?}", run.workflow_id));
        }
    }
    stop.send(()).unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(wrong, Vec::<String>::new());
}

fn other_ends(mut worker: Worker) -> Worker {
    for name in ["later-run", "slow-cleanup", "failed-cleanup"] {
        worker.register_query(name, "state", |_, _| async { Ok(json!("closed")) });
    }
    worker.register_workflow("later-run", |ctx, input| async move {
        if input[0] == true {
            return ctx.continue_as_new(json!([false]));
        }
        ctx.sleep(DAY).await?;
        Ok(Value::Null)
    });
    worker.register_workflow("slow-cleanup", |ctx, _| async move {
        let stopped = ctx.sleep(DAY).await;
        let _shield = ctx.cancellation_shield()?;
        ctx.sleep(DAY).await?;
        stopped.map(|()| Value::Null)
    });
    worker.register_activity("refund", |_, _| async {
        let error = durable_workflow::ActivityError::new("RefundFailed", "no account");
        Err::<Value, _>(error.non_retryable(true).into())
    });
    worker.register_workflow("failed-cleanup", |ctx, _| async move {
        let stopped = ctx.sleep(DAY).await;
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("refund", json!([])).await?;
        stopped.map(|()| Value::Null)
    });
    worker
}

fn replay_end(export: &Value) -> durable_workflow::Result<()> {
    let worker = other_ends(Worker::new(client(), "replay"));
    let history = WorkflowHistory::from_export(export.clone())?;
    WorkflowEnvironment::from_worker(worker)
        .replay(&history)
        .map(drop)
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
