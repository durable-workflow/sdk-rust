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

pub fn register(worker: Worker, changed: bool) -> Worker {
    let mut worker = worker
        .cooperative_cancellation(true)
        .parallel_group_policies([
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
    worker
}
