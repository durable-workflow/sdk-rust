//! What `WorkflowEnvironment` does with each kind of step.

use durable_workflow::{
    json,
    testing::{TestingError, WorkflowEnvironment},
    ActivityError, ActivityOptions, ActivityRetryPolicy, CancellationPolicy, ChildWorkflowOptions,
    Client, ConditionWaitOptions, ConditionWaitResult, Error, ExternalSignalOutcome, FailureCause,
    ParallelFailurePolicy, ParallelOperation, ParallelResult, ParallelSettledResult,
    ParentClosePolicy, Result, SelectionKey, Value, Worker, WorkflowContext,
};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

const HOUR: Duration = Duration::from_secs(3600);
const MINUTE: Duration = Duration::from_secs(60);

fn env<F, Fut>(body: F) -> WorkflowEnvironment
where
    F: Fn(WorkflowContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value>> + Send + 'static,
{
    let client = Client::new("http://127.0.0.1:9").unwrap();
    let mut env = WorkflowEnvironment::from_worker(
        Worker::new(client, "test").cooperative_cancellation(true),
    );
    env.register_workflow("steps", move |ctx, _| body(ctx));
    for name in ["charge", "ship", "refund"] {
        env.register_activity(name, move |_, _| async move {
            Ok(json!(format!("{name} done")))
        });
    }
    env
}

/// Run the workflow, and replay its history as a later deployment would.
async fn run(env: &mut WorkflowEnvironment) -> Result<Value> {
    let result = env.run_workflow("steps", ()).await?;
    let history = env.last_history().unwrap();
    assert!(env.replay(history)?.completed);
    Ok(result)
}

fn seconds(ctx: &WorkflowContext, start: durable_workflow::jiff::Timestamp) -> Result<i64> {
    Ok(ctx.replay_now()?.as_second() - start.as_second())
}

fn start() -> durable_workflow::jiff::Timestamp {
    "2026-12-01T09:30:00Z".parse().unwrap()
}

fn race(ctx: &WorkflowContext) -> impl Future<Output = Result<durable_workflow::SelectionResult>> {
    let signals = ctx.clone();
    let approved =
        ParallelOperation::condition(ConditionWaitOptions::new("approved", "v1"), move || {
            Ok(!signals.signals("approve")?.is_empty())
        });
    ctx.select_keyed(vec![
        ("late", ParallelOperation::timer(HOUR)),
        ("approved", approved),
    ])
}

#[tokio::test]
async fn the_clock_moves_with_the_timers_only() {
    let mut env = env(|ctx| async move {
        let mut times = vec![seconds(&ctx, start())?];
        ctx.activity("charge", json!([])).await?;
        times.push(seconds(&ctx, start())?);
        ctx.sleep(HOUR).await?;
        times.push(seconds(&ctx, start())?);
        ctx.parallel(vec![
            ParallelOperation::timer(Duration::from_secs(20)),
            ParallelOperation::activity("ship", json!([])),
            ParallelOperation::timer(Duration::from_secs(10)),
        ])
        .await?;
        times.push(seconds(&ctx, start())?);
        Ok(json!(times))
    });
    env.start_time(start());
    assert_eq!(run(&mut env).await.unwrap(), json!([0, 0, 3600, 3620]));
}

#[tokio::test]
async fn a_signal_comes_before_or_after_a_timer() {
    for (after, winner) in [(MINUTE, "approved"), (HOUR * 2, "late")] {
        let mut env = env(|ctx| async move { Ok(json!(race(&ctx).await?.key)) });
        env.signal_after(after, "approve", json!(["yes"])).unwrap();
        assert_eq!(run(&mut env).await.unwrap(), json!(winner));
    }
}

#[tokio::test]
async fn a_signal_that_is_already_there_is_taken() {
    for before in [true, false] {
        let mut env = env(|ctx| async move {
            ctx.activity("charge", json!([])).await?;
            Ok(json!(ctx.wait_signal("approve").await?))
        });
        let after = if before { Duration::ZERO } else { MINUTE };
        env.signal_after(after, "approve", json!(["yes"])).unwrap();
        assert_eq!(run(&mut env).await.unwrap(), json!(["yes"]));
    }
}

#[tokio::test]
async fn a_decided_race_starts_nothing() {
    let mut env = env(|ctx| async move { Ok(json!(race(&ctx).await?.key)) });
    env.signal("approve", ()).unwrap();
    assert_eq!(run(&mut env).await.unwrap(), json!("approved"));
    let history = env.last_history().unwrap();
    assert!(history
        .events()
        .iter()
        .all(|event| event.event_type != "TimerScheduled"));
}

#[tokio::test]
async fn conditions_read_the_signals() {
    for (after, expected) in [
        (Duration::ZERO, "satisfied"),
        (MINUTE, "satisfied"),
        (HOUR * 2, "timed out"),
    ] {
        let mut env = env(|ctx| async move {
            let signals = ctx.clone();
            let result = ctx
                .wait_condition(
                    ConditionWaitOptions::new("approved", "v1").timeout(HOUR),
                    move || Ok(!signals.signals("approve")?.is_empty()),
                )
                .await?;
            ctx.activity("ship", json!([])).await?;
            Ok(json!(match result {
                ConditionWaitResult::Satisfied => "satisfied",
                _ => "timed out",
            }))
        });
        env.signal_after(after, "approve", ()).unwrap();
        assert_eq!(run(&mut env).await.unwrap(), json!(expected), "{after:?}");
    }
}

#[tokio::test]
async fn a_condition_wins_a_race() {
    let mut env = env(|ctx| async move {
        let signals = ctx.clone();
        let won = ctx
            .select_keyed(vec![
                ("late", ParallelOperation::timer(HOUR)),
                (
                    "approved",
                    ParallelOperation::condition(
                        ConditionWaitOptions::new("approved", "v1"),
                        move || Ok(!signals.signals("approve")?.is_empty()),
                    ),
                ),
            ])
            .await?;
        won.handle(&SelectionKey::Name("late".into()))
            .unwrap()
            .cancel()
            .await?;
        ctx.sleep(MINUTE).await?;
        Ok(json!(won.key))
    });
    env.signal_after(MINUTE, "approve", ()).unwrap();
    assert_eq!(run(&mut env).await.unwrap(), json!("approved"));
}

#[tokio::test]
async fn an_activity_that_never_finishes_loses_the_race() {
    let mut env = env(|ctx| async move {
        let won = ctx
            .select_keyed(vec![
                ("paid", ParallelOperation::activity("charge", json!([]))),
                ("late", ParallelOperation::timer(HOUR)),
            ])
            .await?;
        Ok(json!(won.key))
    });
    assert_eq!(run(&mut env).await.unwrap(), json!("paid"));
    env.activity_never_finishes("charge");
    assert_eq!(run(&mut env).await.unwrap(), json!("late"));
}

#[tokio::test]
async fn the_loser_of_a_race_can_be_awaited() {
    let mut env = env(|ctx| async move {
        let won = ctx
            .select_keyed(vec![
                ("paid", ParallelOperation::activity("charge", json!([]))),
                ("late", ParallelOperation::timer(MINUTE)),
            ])
            .await?;
        let other = won
            .handle(&SelectionKey::Name("late".into()))
            .unwrap()
            .await_result()
            .await?;
        assert_eq!(other, ParallelResult::Timer);
        Ok(json!(won.key))
    });
    assert_eq!(run(&mut env).await.unwrap(), json!("paid"));
}

#[tokio::test]
async fn child_workflows_are_mocked() {
    let mut env = env(|ctx| async move {
        match ctx
            .start_child_workflow("invoice", ChildWorkflowOptions::new("test"), json!([42]))
            .await
        {
            Ok(child) => Ok(child.result),
            Err(Error::ChildWorkflowFailed(failure)) => Ok(json!(failure.message)),
            Err(error) => Err(error),
        }
    });
    assert!(matches!(
        env.run_workflow("steps", ()).await,
        Err(Error::Testing(TestingError::MissingChildMock(name))) if name == "invoice"
    ));
    env.mock_child_workflow(
        "invoice",
        |input| async move { Ok(json!({"order": input[0]})) },
    );
    assert_eq!(run(&mut env).await.unwrap(), json!({"order": 42}));
    env.mock_child_workflow("invoice", |_| async {
        Err(ActivityError::new("NoInvoice", "no invoice").into())
    });
    let message = run(&mut env).await.unwrap();
    assert!(
        message.as_str().unwrap().contains("no invoice"),
        "{message}"
    );
}

#[tokio::test]
async fn the_clock_works_after_a_child_workflow() {
    let client = Client::new("http://127.0.0.1:9").unwrap();
    let mut env = WorkflowEnvironment::from_worker(Worker::new(client, "test"));
    env.register_workflow("parent", |ctx, _| async move {
        ctx.sleep(Duration::from_secs(60)).await?;
        let child = ctx
            .start_child_workflow("invoice", ChildWorkflowOptions::new("test"), json!([]))
            .await;
        Ok(json!([child.is_ok(), seconds(&ctx, start())?]))
    });
    env.start_time(start());
    env.mock_child_workflow("invoice", |_| async { Ok(json!("sent")) });
    assert_eq!(
        env.run_workflow("parent", ()).await.unwrap(),
        json!([true, 60])
    );
    env.mock_child_workflow("invoice", |_| async {
        Err(ActivityError::new("NoInvoice", "no invoice").into())
    });
    assert_eq!(
        env.run_workflow("parent", ()).await.unwrap(),
        json!([false, 60])
    );
}

#[tokio::test]
async fn a_workflow_continues_as_new_and_a_late_signal_reaches_the_next_run() {
    let client = Client::new("http://127.0.0.1:9").unwrap();
    let mut env = WorkflowEnvironment::from_worker(Worker::new(client, "test"));
    env.register_workflow("chain", |ctx, input| async move {
        if input[0] == 1 {
            ctx.sleep(Duration::from_secs(100)).await?;
            return ctx.continue_as_new(json!([2]));
        }
        Ok(json!([
            ctx.wait_signal("go").await?,
            seconds(&ctx, start())?
        ]))
    });
    env.start_time(start());
    env.signal_after(Duration::from_secs(130), "go", json!(["now"]))
        .unwrap();
    assert_eq!(
        env.run_workflow("chain", json!([1])).await.unwrap(),
        json!([["now"], 130])
    );
}

#[tokio::test]
async fn activity_options_are_recorded_and_failures_keep_their_type() {
    let mut env = env(|ctx| async move {
        let options = ActivityOptions::new()
            .start_to_close_timeout(MINUTE)
            .schedule_to_close_timeout(HOUR)
            .heartbeat_timeout(MINUTE)
            .retry_policy(ActivityRetryPolicy::new(3));
        match ctx
            .activity_with_options("charge", options, json!([]))
            .await
        {
            Err(Error::ActivityFailed(failure)) => Ok(json!(failure.exception_type)),
            other => other,
        }
    });
    assert_eq!(run(&mut env).await.unwrap(), json!("charge done"));
    let calls = Arc::new(Mutex::new(0));
    let counted = calls.clone();
    env.mock_activity("charge", move |_, _| {
        *counted.lock().unwrap() += 1;
        async {
            Err(ActivityError::new("CardRefused", "no funds")
                .non_retryable(true)
                .into())
        }
    });
    assert_eq!(run(&mut env).await.unwrap(), json!("CardRefused"));
    assert_eq!(*calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn signals_to_other_workflows_are_listed() {
    let mut env = env(|ctx| async move {
        let sent = ctx
            .signal_external_workflow("order-7", "paid", json!([1]))
            .await?;
        Ok(json!(sent.outcome.as_str()))
    });
    assert_eq!(run(&mut env).await.unwrap(), json!("delivered"));
    assert_eq!(env.sent_signals()[0].workflow_id, "order-7");
    assert_eq!(env.sent_signals()[0].arguments, json!([1]));
    env.external_signal_outcome("order-7", ExternalSignalOutcome::TargetNotFound);
    assert_eq!(run(&mut env).await.unwrap(), json!("target_not_found"));
}

#[tokio::test]
async fn a_cancelled_run_cleans_up() {
    for after in [Duration::ZERO, MINUTE] {
        for kind in [
            "timer",
            "activity",
            "child",
            "signal",
            "condition",
            "race",
            "group",
        ] {
            let cleaned = Arc::new(AtomicBool::new(false));
            let seen = cleaned.clone();
            let mut env = env(move |ctx| {
                let seen = seen.clone();
                async move {
                    let result = match kind {
                        "timer" => ctx.sleep(HOUR).await,
                        "activity" => ctx.activity("open", json!([])).await.map(|_| ()),
                        "child" => ctx
                            .start_child_workflow("open", ChildWorkflowOptions::new("test"), ())
                            .await
                            .map(|_| ()),
                        "signal" => ctx.wait_signal("approve").await.map(|_| ()),
                        "condition" => ctx
                            .wait_condition(ConditionWaitOptions::new("never", "v1"), || Ok(false))
                            .await
                            .map(|_| ()),
                        "race" => race(&ctx).await.map(|_| ()),
                        _ => ctx
                            .parallel(vec![
                                ParallelOperation::timer(HOUR),
                                ParallelOperation::activity("ship", json!([])),
                            ])
                            .await
                            .map(|_| ()),
                    };
                    if let Err(error) = result {
                        assert!(error.is_cancellation(), "{error}");
                        let _shield = ctx.cancellation_shield()?;
                        ctx.activity("refund", json!([])).await?;
                        ctx.sleep(Duration::from_secs(5)).await?;
                        seen.store(true, Ordering::SeqCst);
                        return Err(error);
                    }
                    Ok(json!("not cancelled"))
                }
            });
            env.activity_never_finishes("open");
            env.child_workflow_never_finishes("open");
            env.cancel_after(after, "order withdrawn");
            let error = env.run_workflow("steps", ()).await.unwrap_err();
            assert!(error.is_cancellation(), "{kind} {after:?}: {error}");
            assert!(cleaned.load(Ordering::SeqCst), "{kind} {after:?}");
        }
    }
}

#[tokio::test]
async fn a_cleanup_has_a_deadline() {
    let mut env = env(|ctx| async move {
        if ctx.sleep(HOUR).await.is_err() {
            let _shield = ctx.cancellation_shield()?;
            ctx.sleep(Duration::from_secs(601)).await?;
        }
        Ok(json!("cleaned"))
    });
    env.cancel("stop");
    assert!(matches!(
        env.run_workflow("steps", ()).await,
        Err(Error::Testing(TestingError::CleanupTimedOut(waits))) if waits.contains("601")
    ));
}

#[tokio::test]
async fn a_scope_runs_its_steps_and_needs_a_server_for_its_cancellation() {
    let mut env = env(|ctx| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let work = scope.context();
        let shipped = work.activity("ship", json!([])).await?;
        work.sleep(MINUTE).await?;
        Ok(shipped)
    });
    assert_eq!(
        env.run_workflow("steps", ()).await.unwrap(),
        json!("ship done")
    );
    env.cancel_after(Duration::from_secs(5), "stop");
    assert!(matches!(
        env.run_workflow("steps", ()).await,
        Err(Error::Testing(TestingError::ScopeCancellation))
    ));
}

#[tokio::test]
async fn a_test_that_cannot_go_on_says_what_the_workflow_waits_for() {
    let mut env = env(|ctx| async move { Ok(json!(ctx.wait_signal("approve").await?)) });
    let error = env.run_workflow("steps", ()).await.unwrap_err();
    assert!(
        error.to_string().contains("the signal \"approve\""),
        "{error}"
    );
}

#[tokio::test]
async fn cancelling_needs_a_cooperative_worker() {
    let mut env = WorkflowEnvironment::new().unwrap();
    env.register_workflow("wait", |ctx, _| async move {
        ctx.sleep(HOUR).await?;
        Ok(json!(null))
    });
    env.cancel("stop");
    assert!(matches!(
        env.run_workflow("wait", ()).await,
        Err(Error::Testing(
            TestingError::CooperativeCancellationRequired
        ))
    ));
}

#[tokio::test]
async fn a_group_follows_its_failure_policy() {
    let worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "test")
        .parallel_group_policies([
            ParallelFailurePolicy::Settle,
            ParallelFailurePolicy::CancelRemaining,
        ]);
    let mut env = WorkflowEnvironment::from_worker(worker);
    env.register_activity("ship", |_, _| async { Ok(json!("ship done")) });
    env.register_activity("charge", |_, _| async {
        Err(ActivityError::new("declined", "no money")
            .non_retryable(true)
            .into())
    });
    env.register_workflow("steps", |ctx, args| async move {
        let steps = vec![
            ParallelOperation::activity("ship", json!([])),
            ParallelOperation::activity("charge", json!([])),
            ParallelOperation::timer(HOUR),
        ];
        if args[0] == json!("settle") {
            let results = ctx.parallel_settled(steps).await?;
            let succeeded = |member| matches!(member, &ParallelSettledResult::Succeeded(_));
            return Ok(json!(results.iter().map(succeeded).collect::<Vec<_>>()));
        }
        match ctx.parallel_cancel_remaining(steps).await {
            Err(Error::ParallelFailed(failure)) => Ok(json!(failure.member_path)),
            other => panic!("{other:?}"),
        }
    });
    let settled = env.run_workflow("steps", ["settle"]).await.unwrap();
    assert_eq!(settled, json!([true, false, true]));
    let failed = env.run_workflow("steps", ["cancel"]).await.unwrap();
    assert_eq!(failed, json!([1]));
    // The timer is given up, so the run doesn't wait an hour for it.
    let history = env.last_history().unwrap();
    assert!(!history
        .events()
        .iter()
        .any(|e| e.event_type == "TimerFired"));
}

#[tokio::test]
async fn a_failure_keeps_its_causes_and_a_child_its_id() {
    let mut env = env(|ctx| async move {
        let failure = match ctx.activity("post", json!([])).await {
            Err(Error::ActivityFailed(failure)) => failure,
            other => panic!("{other:?}"),
        };
        let causes: Vec<_> = failure
            .causes()
            .iter()
            .map(|c| c.message.to_string())
            .collect();
        let options = ChildWorkflowOptions::new("shipping").workflow_id("order-42-shipment");
        let child = ctx.start_child_workflow("kid", options, json!([])).await?;
        Ok(json!([causes, child.child.workflow_id]))
    });
    env.register_activity("post", |_, _| async {
        Err(ActivityError::new("ledger", "not posted")
            .non_retryable(true)
            .with_source(FailureCause::new("busy", "storage busy"))
            .into())
    });
    env.mock_child_workflow("kid", |_| async { Ok(Value::Null) });
    assert_eq!(
        run(&mut env).await.unwrap(),
        json!([["storage busy"], "order-42-shipment"])
    );
}

#[tokio::test]
async fn steps_keep_their_cancellation_policies() {
    let mut env = env(|ctx| async move {
        for policy in [
            CancellationPolicy::TryCancel,
            CancellationPolicy::WaitCancellationCompleted,
            CancellationPolicy::Abandon,
        ] {
            let options = ActivityOptions::new()
                .schedule_to_close_timeout(MINUTE)
                .cancellation_policy(policy);
            ctx.activity_with_options("charge", options, json!([]))
                .await?;
            let mut options = ChildWorkflowOptions::new("test").cancellation_policy(policy);
            options.parent_close_policy = ParentClosePolicy::Terminate;
            ctx.start_child_workflow("kid", options, json!([])).await?;
        }
        Ok(Value::Null)
    });
    env.mock_child_workflow("kid", |_| async { Ok(Value::Null) });
    assert_eq!(run(&mut env).await.unwrap(), Value::Null);
}

/// An activity that fails `failures` times, and then the run's time in seconds.
async fn retried(
    failures: usize,
    options: ActivityOptions,
    race: Option<Duration>,
) -> durable_workflow::Result<Value> {
    let mut env = env(move |ctx| {
        let options = options.clone();
        async move {
            let started = ctx.replay_now()?;
            let key = match race {
                Some(limit) => {
                    let charge =
                        ParallelOperation::activity_with_options("charge", options, json!([]));
                    let limit = ParallelOperation::timer(limit);
                    let won = ctx.select_keyed(vec![("charge", charge), ("limit", limit)]);
                    json!(won.await?.key)
                }
                None => {
                    ctx.activity_with_options("charge", options, json!([]))
                        .await?;
                    json!("charge")
                }
            };
            Ok(json!([key, seconds(&ctx, started)?]))
        }
    });
    let calls = Arc::new(Mutex::new(0));
    env.mock_activity("charge", move |_, _| {
        let mut calls = calls.lock().unwrap();
        *calls += 1;
        let fails = *calls <= failures;
        async move {
            if fails {
                return Err(ActivityError::new("Busy", "try later").into());
            }
            Ok(json!("done"))
        }
    });
    run(&mut env).await
}

#[tokio::test]
async fn an_activity_without_a_policy_is_retried_like_on_a_server() {
    let plain = ActivityOptions::new;
    let policy = |policy| plain().retry_policy(policy);
    for (failures, options, race, expected) in [
        (2, plain(), None, json!(["charge", 3])),
        (
            9,
            plain(),
            None,
            json!(["charge", 1 + 2 + 4 + 8 + 16 + 32 + 64 + 100 + 100]),
        ),
        (200, plain(), Some(HOUR), json!(["limit", 3600])),
        (
            2,
            policy(ActivityRetryPolicy::new(3)),
            None,
            json!(["charge", 3]),
        ),
        (
            3,
            policy(ActivityRetryPolicy::unlimited().backoff_intervals([MINUTE])),
            None,
            json!(["charge", 180]),
        ),
        (
            3,
            policy(ActivityRetryPolicy::new(4).backoff_intervals([])),
            None,
            json!(["charge", 0]),
        ),
    ] {
        assert_eq!(retried(failures, options, race).await.unwrap(), expected);
    }
}

#[tokio::test]
async fn an_activity_that_only_fails_ends_the_test() {
    let error = retried(usize::MAX, ActivityOptions::new(), None)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Testing(TestingError::ActivityKeepsFailing { activity, failures: 100, message })
            if activity == "charge" && message.contains("try later")),
        "{error}"
    );
}

#[tokio::test]
async fn a_race_that_the_server_refuses_fails_the_test() {
    type Member = fn() -> ParallelOperation;
    let timer: Member = || ParallelOperation::timer(HOUR);
    let signal: Member = || ParallelOperation::signal("approve");
    let charge: Member = || ParallelOperation::activity("charge", json!([]));
    let child: Member = || {
        ParallelOperation::child_workflow("invoice", ChildWorkflowOptions::new("test"), json!([]))
    };
    let children: Member = || {
        ParallelOperation::group(vec![ParallelOperation::child_workflow(
            "invoice",
            ChildWorkflowOptions::new("test"),
            json!([]),
        )])
    };
    let charges: Member =
        || ParallelOperation::group(vec![ParallelOperation::activity("charge", json!([]))]);
    for (members, refused) in [
        (
            [signal, timer],
            Some("the signal \"approve\" and a timer of 3600 s"),
        ),
        (
            [charge, charge],
            Some("the activity \"charge\" and the activity \"charge\""),
        ),
        (
            [timer, charges],
            Some("a timer of 3600 s and a group with the activity \"charge\""),
        ),
        ([timer, charge], None),
        ([child, signal], None),
        ([children, timer], None),
    ] {
        let mut env = env(move |ctx| async move {
            ctx.select(members.map(|member| member()).into()).await?;
            Ok(Value::Null)
        });
        env.mock_child_workflow("invoice", |_| async { Ok(json!("sent")) });
        match (run(&mut env).await, refused) {
            (Ok(_), None) => {}
            (Err(Error::Testing(TestingError::UnsupportedRace(names))), Some(expected)) => {
                assert_eq!(names, expected);
            }
            (other, _) => panic!("{refused:?}: {other:?}"),
        }
    }
}
