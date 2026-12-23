//! The code of the recorded runs in `tests/fixtures/continued-runs`: with the
//! options that they were recorded with, and with others.
use durable_workflow::{
    json, ActivityOptions, ActivityRetryPolicy, CancellationPolicy, ChildWorkflowOptions,
    ConditionWaitOptions, Error, ParallelFailurePolicy, ParallelOperation, ParentClosePolicy,
    Result, Value, Worker, WorkflowContext,
};
use std::time::Duration;

const fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

async fn scope_after_signal(ctx: WorkflowContext, _: Value) -> Result<Value> {
    ctx.wait_signal("go").await?;
    let scope = ctx.open_cancellation_scope(false).await?;
    scope.context().sleep(seconds(5)).await?;
    Ok(json!("done"))
}

/// The options of a recorded step apply, whatever the code says now.
async fn changed_options(ctx: WorkflowContext, changed: bool) -> Result<Value> {
    let hour_or = |recorded| seconds(if changed { 3600 } else { recorded });
    let queue = if changed {
        "another-queue"
    } else {
        "shared-options"
    };
    let attempts = ActivityRetryPolicy::new(if changed { 5 } else { 2 });
    let options = ActivityOptions::new()
        .task_queue(queue)
        .start_to_close_timeout(seconds(if changed { 31 } else { 30 }))
        .schedule_to_close_timeout(seconds(if changed { 120 } else { 60 }))
        .retry_policy(attempts.backoff_intervals([seconds(1)]))
        .cancellation_policy(if changed {
            CancellationPolicy::Abandon
        } else {
            CancellationPolicy::WaitCancellationCompleted
        });
    ctx.activity_with_options(
        "shared.changed-options-activity",
        options,
        json!([{"n": 1}]),
    )
    .await?;
    let mut options = ChildWorkflowOptions::new(queue);
    options.run_timeout_seconds = Some(if changed { 300 } else { 200 });
    if !changed {
        options.parent_close_policy = ParentClosePolicy::Terminate;
        options.cancellation_policy = CancellationPolicy::TryCancel;
    }
    ctx.start_child_workflow("shared.changed-options-child", options, json!([{"n": 2}]))
        .await?;
    ctx.sleep(hour_or(2)).await?;
    let scope = ctx.open_cancellation_scope(!changed).await?;
    scope.context().sleep(hour_or(2)).await?;
    Ok(json!("done"))
}

/// The same for conditions, races and groups.
async fn changed_waits(ctx: WorkflowContext, changed: bool) -> Result<Value> {
    let hour_or = |recorded| seconds(if changed { 3600 } else { recorded });
    let activity = |name: &str| {
        let options = ActivityOptions::new()
            .task_queue(if changed {
                "another-queue"
            } else {
                "changed-waits"
            })
            .retry_policy(ActivityRetryPolicy::new(if changed { 5 } else { 1 }));
        ParallelOperation::activity_with_options(name, options, json!([]))
    };
    let limit = ConditionWaitOptions::new("never", "v1").timeout(hour_or(2));
    ctx.wait_condition(limit, || Ok(false)).await?;
    let race = vec![activity("slow"), ParallelOperation::timer(hour_or(2))];
    ctx.select(race).await?;
    for cancel in [true, false] {
        let group = vec![activity("fails"), ParallelOperation::timer(hour_or(3))];
        let ended = if cancel != changed {
            ctx.parallel_cancel_remaining(group).await
        } else {
            ctx.parallel_propagate(group).await
        };
        let Err(Error::ParallelFailed(_)) = ended else {
            ended?;
            return Ok(json!("the group didn't fail"));
        };
    }
    let signal = ctx.next_signal("go").timeout(hour_or(2)).await?;
    Ok(signal.map_or(json!("done"), |signal| json!(signal)))
}

/// A cancellation that arrives while a worker holds the task in which a
/// condition becomes true ("held"), while a race or a group is open in a
/// shielded scope, or while one is open that Server 3.76.0 opened again. In
/// `reopened-scope-race-update` an update cancels only the scope.
async fn cancelled(ctx: WorkflowContext, input: Value, reopened: bool) -> Result<Value> {
    let recorded = |index: usize| input[index].as_u64().unwrap_or_default();
    let (shape, held, key, last) = if reopened {
        let shape = ["race", "group", "race", "race"][recorded(0) as usize / 2];
        (shape, recorded(1) == 1, "two", 900)
    } else {
        let kind = input[0].as_str().unwrap();
        let shape = kind.rsplit('-').next().unwrap();
        let last = if kind.starts_with("held") { 86_400 } else { 5 };
        (shape, kind.starts_with("held"), "voted", last)
    };
    let name = input[0].as_str().unwrap_or_default();
    let shielded = name.starts_with("shielded");
    let scoped = shielded || name.contains("scope") || reopened && recorded(0) % 2 == 1;
    let scope = match scoped {
        true => ctx
            .open_cancellation_scope(shielded)
            .await?
            .context()
            .clone(),
        false => ctx.clone(),
    };
    // Two votes, if the input names no other number.
    let votes = if reopened {
        recorded(2).max(2) as usize
    } else {
        1
    };
    let reads = ctx.clone();
    let voted = move || Ok(reads.signals("vote")?.len() >= votes);
    let version = if reopened { "sha256:two" } else { "v1" };
    let mut options = ConditionWaitOptions::new(key, version);
    if reopened {
        options = options.timeout(seconds(3600));
    }
    let ended = match shape {
        "race" => {
            let mut members = vec![
                ParallelOperation::condition(options, voted),
                ParallelOperation::timer(seconds(last)),
            ];
            if reopened && recorded(0) / 2 == 0 {
                members.reverse();
            }
            scope.select(members).await.map(|_| ())
        }
        "group" => {
            let condition = ParallelOperation::condition(options, voted);
            let timer = |length| ParallelOperation::timer(seconds(length));
            let members = match reopened {
                true => vec![timer(1), condition],
                false => vec![timer(1), timer(5)],
            };
            scope.parallel(members).await.map(|_| ())
        }
        _ => scope.wait_condition(options, voted).await.map(|_| ()),
    };
    let stopped = if held {
        ended?;
        scope.sleep(seconds(last)).await
    } else if shielded {
        ended?;
        scope.activity("slow", json!([])).await?;
        ctx.sleep(seconds(86_400)).await
    } else {
        ended
    };
    match stopped {
        Err(error) if error.is_cancellation() => {}
        stopped => return stopped.map(|()| json!("not cancelled")),
    }
    let _shield = ctx.cancellation_shield()?;
    let version = if reopened { "sha256:held" } else { "v1" };
    ctx.wait_condition(ConditionWaitOptions::new("held", version), || Ok(true))
        .await?;
    let clean = if reopened { "clean" } else { "release" };
    ctx.activity("echo", json!([clean])).await?;
    Ok(json!(clean))
}

/// The next call after a cancellation waits for a condition that is already
/// true, alone, in a race or in a group. In a cancelled scope, a second one
/// then only returns that it's true.
async fn true_next(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let (whole, shape) = (input[0] == "run", input[1].as_str().unwrap().to_owned());
    let scope = if whole {
        ctx.sleep(Duration::from_secs(3)).await?;
        ctx.clone()
    } else {
        let outer = ctx.open_cancellation_scope(false).await?;
        outer.cancel(Some("customer withdrew"))?;
        let inner = outer.context().open_cancellation_scope(false).await?;
        inner.context().clone()
    };
    let is_true = || ConditionWaitOptions::new("true", "v1");
    let members = || {
        vec![
            ParallelOperation::condition(is_true(), || Ok(true)),
            ParallelOperation::timer(Duration::from_secs(600)),
        ]
    };
    let first = match shape.as_str() {
        "race" => scope.select(members()).await.map(|_| ()),
        "group" => scope.parallel(members()).await.map(|_| ()),
        _ => scope
            .wait_condition(is_true(), || Ok(true))
            .await
            .map(|_| ()),
    };
    let mut seen = vec![matches!(&first, Err(error) if error.is_cancellation())];
    if !whole {
        let again = scope.wait_condition(is_true(), || Ok(true)).await;
        seen.push(matches!(&again, Err(error) if error.is_cancellation()));
    }
    let _shield = ctx.cancellation_shield()?;
    ctx.wait_condition(is_true(), || Ok(true)).await?;
    ctx.activity("release", json!([seen])).await?;
    Ok(json!(seen))
}

async fn long_step(ctx: &WorkflowContext, step: &str) -> Result<()> {
    let long = seconds(600);
    let nowhere = || ActivityOptions::new().task_queue("no-worker");
    let race = || {
        vec![
            ParallelOperation::activity_with_options("release", nowhere(), json!([])),
            ParallelOperation::timer(long),
        ]
    };
    match step {
        "timer" => ctx.sleep(long).await,
        "activity" => ctx
            .activity_with_options("release", nowhere(), json!([]))
            .await
            .map(|_| ()),
        "child" => ctx
            .start_child_workflow(
                "true-next",
                ChildWorkflowOptions::new("no-worker"),
                json!([]),
            )
            .await
            .map(|_| ()),
        "condition" => ctx
            .wait_condition(ConditionWaitOptions::new("never", "v1"), || Ok(false))
            .await
            .map(|_| ()),
        "signal" => ctx.wait_signal("never").await.map(|_| ()),
        "race" => ctx.select(race()).await.map(|_| ()),
        "group" => ctx.parallel(race()).await.map(|_| ()),
        other => panic!("{other}"),
    }
}

/// A shield keeps out a cancellation that comes from outside it. In `body` and
/// `cleanup`, the workflow cancels a scope that it opened in the shield. In
/// `around`, the shield stands in a scope. The run is cancelled from outside
/// meanwhile, or, for `cleanup`, before.
async fn shielded(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let (place, step) = (
        input[0].as_str().unwrap().to_owned(),
        input[1].as_str().unwrap().to_owned(),
    );
    let cancelled = |result: Result<()>| match result {
        Err(error) if error.is_cancellation() => Ok(true),
        other => other.map(|()| false),
    };
    let mut seen = Vec::new();
    let mut around = ctx.clone();
    match place.as_str() {
        "cleanup" => seen.push(cancelled(ctx.sleep(seconds(600)).await)?),
        "around" => {
            around = ctx.open_cancellation_scope(false).await?.context().clone();
        }
        _ => {}
    }
    {
        let _shield = around.cancellation_shield()?;
        if place != "around" {
            let scope = around.open_cancellation_scope(false).await?;
            scope.cancel(Some("too slow"))?;
            seen.push(cancelled(long_step(scope.context(), &step).await)?);
        }
        seen.push(cancelled(around.sleep(seconds(5)).await)?);
        around.activity("release", json!(["held"])).await?;
    }
    if place == "around" {
        seen.push(cancelled(long_step(&around, &step).await)?);
    }
    if place != "cleanup" {
        seen.push(cancelled(long_step(&ctx, &step).await)?);
    }
    let _shield = ctx.cancellation_shield()?;
    ctx.activity("release", json!([seen])).await?;
    Ok(json!(seen))
}

/// With SDK 6.16.0, a shield also held back the cancellation of a scope that
/// was opened in it. Such a run keeps what it did.
async fn went_on(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let mut seen = Vec::new();
    {
        let _shield = ctx.cancellation_shield()?;
        let scope = ctx.open_cancellation_scope(input[0] == true).await?;
        scope.cancel(Some("too slow"))?;
        let first = scope
            .context()
            .sleep(Duration::from_secs(input[1].as_u64().unwrap_or(4)))
            .await;
        seen.push(first.is_err());
        let race = vec![
            ParallelOperation::condition(ConditionWaitOptions::new("never", "v1"), || Ok(false)),
            ParallelOperation::timer(Duration::from_secs(4)),
        ];
        seen.push(scope.context().select(race).await.is_err());
        ctx.activity("release", json!([seen])).await?;
    }
    ctx.activity("release", json!(["after"])).await?;
    Ok(json!(seen))
}

pub fn register(worker: Worker, changed: bool) -> Worker {
    let mut worker = worker.parallel_group_policies([
        ParallelFailurePolicy::Propagate,
        ParallelFailurePolicy::CancelRemaining,
    ]);
    worker.register_workflow("shared.scope-after-signal", scope_after_signal);
    worker.register_workflow("shared.changed-options", move |ctx, _| {
        changed_options(ctx, changed)
    });
    worker.register_workflow("rust.changed-waits", move |ctx, _| {
        changed_waits(ctx, changed)
    });
    worker.register_workflow("corpus.condition-cleanup", |ctx, input| {
        cancelled(ctx, input, false)
    });
    worker.register_workflow("reopened", |ctx, input| cancelled(ctx, input, true));
    worker.register_workflow("true-next", true_next);
    worker.register_workflow("shielded", shielded);
    worker.register_workflow("went-on-in-a-shield", went_on);
    worker
}
