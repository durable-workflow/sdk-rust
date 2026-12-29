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
    let scope = ctx.cancellation_scope(!changed, kept).await?;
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
/// condition becomes true ("held"), or while a race or a group is open in a
/// shielded scope.
async fn cancelled(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let name = input[0].as_str().unwrap();
    let (held, shielded) = (name.starts_with("held"), name.starts_with("shielded"));
    let in_scope = |at| until_cancelled(at, name, held);
    let stopped = match shielded || name.contains("scope") {
        true => ctx.cancellation_scope(shielded, in_scope).await?,
        false => in_scope(ctx.clone()).await?,
    };
    let stopped = match held {
        true => stopped,
        false => ctx.sleep(seconds(86_400)).await,
    };
    match stopped {
        Err(error) if error.is_cancellation() => {}
        stopped => return stopped.map(|()| json!("not cancelled")),
    }
    let _shield = ctx.cancellation_shield()?;
    ctx.wait_condition(ConditionWaitOptions::new("held", "v1"), || Ok(true))
        .await?;
    ctx.activity("echo", json!(["release"])).await?;
    Ok(json!("release"))
}

/// Returns how the last wait ended, so that a scope around it ends without an error.
async fn until_cancelled(at: WorkflowContext, name: &str, held: bool) -> Result<Result<()>> {
    let last = if held { 86_400 } else { 5 };
    let reads = at.clone();
    let voted = move || Ok(!reads.signals("vote")?.is_empty());
    let options = ConditionWaitOptions::new("voted", "v1");
    let timer = |length| ParallelOperation::timer(seconds(length));
    match name.rsplit('-').next().unwrap() {
        "race" => {
            let condition = ParallelOperation::condition(options, voted);
            at.select(vec![condition, timer(last)]).await.map(drop)
        }
        "group" => at.parallel(vec![timer(1), timer(5)]).await.map(drop),
        _ => at.wait_condition(options, voted).await.map(drop),
    }?;
    if held {
        return Ok(at.sleep(seconds(last)).await);
    }
    at.activity("slow", json!([])).await?;
    Ok(Ok(()))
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
        let outer = ctx.cancellation_scope(false, kept).await?;
        outer.cancel(Some("customer withdrew"))?;
        let inner = outer.context().cancellation_scope(false, kept).await?;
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
    let (place, step) = (&place, &step);
    let within = |around: WorkflowContext| async move {
        let mut seen = Vec::new();
        {
            let _shield = around.cancellation_shield()?;
            if place != "around" {
                let scope = around.cancellation_scope(false, kept).await?;
                scope.cancel(Some("too slow"))?;
                seen.push(cancelled(long_step(scope.context(), step).await)?);
            }
            seen.push(cancelled(around.sleep(seconds(5)).await)?);
            around.activity("release", json!(["held"])).await?;
        }
        if place == "around" {
            seen.push(cancelled(long_step(&around, step).await)?);
        }
        Ok(seen)
    };
    let mut seen = Vec::new();
    if place == "cleanup" {
        seen.push(cancelled(ctx.sleep(seconds(600)).await)?);
    }
    seen.extend(match place.as_str() {
        "around" => ctx.cancellation_scope(false, within).await?,
        _ => within(ctx.clone()).await?,
    });
    if place != "cleanup" {
        seen.push(cancelled(long_step(&ctx, step).await)?);
    }
    let _shield = ctx.cancellation_shield()?;
    ctx.activity("release", json!([seen])).await?;
    Ok(json!(seen))
}

/// A message comes for a receive that the workflow only started, while it waits
/// for a timer (sdk-rust#752).
async fn started_receive(ctx: WorkflowContext, _: Value) -> Result<Value> {
    let orders = ctx.message_stream("orders")?;
    let message = ctx.start(Box::pin(async move { orders.receive_one().await }));
    ctx.sleep(seconds(4)).await?;
    let first = message.await?.position;
    let second = ctx.message_stream("orders")?.receive_one().await?.position;
    assert_eq!((first, second), (1, 2));
    Ok(json!("done"))
}

/// Starts a step in a scope whose outer scope is cancelled, goes on, and then
/// awaits the step or `leaves` it (sdk-rust#754).
async fn started_in_a_cancelled_scope(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let outer = ctx.cancellation_scope(false, kept).await?;
    outer.cancel(Some("stop"))?;
    {
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("release", json!(["first"])).await?;
    }
    let inner = outer.context().cancellation_scope(false, kept).await?;
    let at = inner.context();
    let step = at.start(at.activity("release", json!(["never"])));
    inner.cancel(Some("stop"))?;
    ctx.side_effect(|| 1)?;
    if input[0] != "leaves" {
        assert!(step.await.is_err_and(|error| error.is_cancellation()));
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("release", json!(["last"])).await?;
    }
    Ok(json!("done"))
}

pub fn register(worker: Worker, changed: bool) -> Worker {
    let mut worker = worker.parallel_group_policies([
        ParallelFailurePolicy::Propagate,
        ParallelFailurePolicy::CancelRemaining,
    ]);
    worker.register_workflow("shared.changed-options", move |ctx, _| {
        changed_options(ctx, changed)
    });
    worker.register_workflow("rust.changed-waits", move |ctx, _| {
        changed_waits(ctx, changed)
    });
    worker
        .declare_workflow_signals("rust.changed-waits", &["go"])
        .unwrap();
    worker.register_workflow("corpus.condition-cleanup", cancelled);
    worker
        .declare_workflow_signals("corpus.condition-cleanup", &["vote"])
        .unwrap();
    worker.register_workflow("true-next", true_next);
    worker.register_workflow("shielded", shielded);
    worker
        .declare_workflow_signals("shielded", &["never"])
        .unwrap();
    worker.register_workflow("started-receive", started_receive);
    worker.register_workflow("started-in-a-cancelled-scope", started_in_a_cancelled_scope);
    worker
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
