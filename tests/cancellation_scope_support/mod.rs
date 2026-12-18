//! The cancellation scope workflows that `tests/cancellation_scope_server.rs`
//! runs live and the replay corpus replays from their recorded histories.

#![allow(dead_code)]

use durable_workflow::{
    json, ActivityOptions, CancellationPolicy, ChildWorkflowOptions, Client, ConditionWaitOptions,
    Error, ParallelOperation, Value, Worker,
};
use std::time::Duration;

pub const PARENT: &str = "tests.rust-scope-parent";
pub const CHILD: &str = "tests.rust-scope-child";
pub const NESTED: &str = "tests.rust-scope-nested";
pub const REFUSED: &str = "tests.rust-scope-refused";
pub const STALLED: &str = "tests.rust-scope-unpolled-activity";
pub const SIGNALLED: &str = "tests.rust-scope-signalled";
pub const CONTINUED: &str = "tests.rust-scope-continued";
pub const PREFIXED: &str = "tests.rust-scope-after-side-effect";
pub const RUN_CONFLICT: &str = "tests.rust-scope-then-run-cancelled";
pub const NESTED_CONFLICT: &str = "tests.rust-scope-inner-then-outer";
pub const UPDATED: &str = "tests.rust-scope-update-cancelled";
pub const WAIT_SIGNAL: &str = "tests.rust-scope-wait-signal";
pub const WAIT_CONDITION: &str = "tests.rust-scope-wait-condition";
pub const WAIT_RESOLVED: &str = "tests.rust-scope-wait-resolved";
pub const WAIT_KEPT: &str = "tests.rust-scope-wait-kept";
pub const WAIT_SELECTED: &str = "tests.rust-scope-wait-selected";
pub const WAIT_GROUP: &str = "tests.rust-scope-wait-group";
pub const ABANDON: &str = "tests.rust-scope-abandon";
pub const ABANDON_UPDATED: &str = "tests.rust-scope-abandon-update-cancelled";
pub const ABANDON_ELSEWHERE: &str = "tests.rust-scope-abandon-delivered-elsewhere";
pub const ABANDONED_ACTIVITY: &str = "tests.rust-scope-abandoned-activity";

/// The task queue of the scoped abandon activities. Only the test's own
/// activity worker polls it, so the test decides when each one runs.
pub fn abandoned_queue(queue: &str) -> String {
    format!("{queue}-abandoned")
}

fn abandoned_activity(queue: &str) -> ActivityOptions {
    ActivityOptions::new()
        .task_queue(abandoned_queue(queue))
        .schedule_to_close_timeout(Duration::from_secs(60))
        .cancellation_policy(CancellationPolicy::Abandon)
}

/// The worker that runs the scoped abandon activities.
pub fn abandoned_activity_worker(client: &Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client.clone(), abandoned_queue(queue))
        .worker_id(format!("{queue}-activities"))
        .poll_timeout(Duration::from_millis(200));
    worker.register_activity(ABANDONED_ACTIVITY, |_, _| async {
        Ok(json!("abandoned work done"))
    });
    worker
}

/// The workflow's outcome for one awaited scope member, as a short label.
pub fn outcome(result: durable_workflow::Result<Value>) -> Value {
    match result {
        Ok(value) => json!({"ok": value}),
        Err(Error::CancellationScopeRequested(cancelled)) => json!({
            "scope_cancelled": cancelled.context.scope_id(),
            "reason": cancelled.context.root_context().reason(),
        }),
        Err(error) => json!({"error": error.to_string()}),
    }
}

pub fn scope_worker(client: &Client, queue: &str, policy: CancellationPolicy) -> Worker {
    let mut worker = Worker::new(client.clone(), queue)
        .cooperative_cancellation(true)
        .poll_timeout(Duration::from_millis(200));
    let child_queue = queue.to_owned();
    worker.register_workflow(PARENT, move |ctx, _| {
        let child_queue = child_queue.clone();
        async move {
            let scope = ctx.open_cancellation_scope(false).await?;
            let scoped = scope.context();
            // No worker polls this queue, so the activity is still open
            // when the scope's cancellation fences it.
            let activity = ctx.start(
                scoped.activity_with_options(
                    STALLED,
                    ActivityOptions::new()
                        .task_queue(format!("{child_queue}-unpolled"))
                        .start_to_close_timeout(Duration::from_secs(300)),
                    json!([]),
                ),
            );
            let timer = ctx.start(scoped.sleep(Duration::from_secs(3600)));
            let child = ctx.start(scoped.start_child_workflow(
                CHILD,
                ChildWorkflowOptions::new(child_queue.clone()).cancellation_policy(policy),
                json!([]),
            ));
            scope.cancel(Some("customer withdrew"))?;
            // The cancellation reaches the call the workflow awaits.
            let child = outcome(child.await.map(|child| child.result));
            let timer = outcome(timer.await.map(|()| Value::Null));
            let activity = outcome(activity.await);
            // The parent keeps running after its scope was cancelled.
            let after: u64 = ctx.side_effect(|| 7)?;
            ctx.sleep(Duration::from_secs(1)).await?;
            Ok(json!({"child": child, "timer": timer, "activity": activity, "after": after}))
        }
    });
    worker.register_workflow(CHILD, |ctx, _| async move {
        // Cooperative: the scope's cancellation reaches the child here.
        ctx.sleep(Duration::from_secs(3600)).await?;
        Ok(json!("child finished"))
    });
    worker.register_workflow(NESTED, |ctx, _| async move {
        let outer = ctx.open_cancellation_scope(false).await?;
        let inner = outer.context().open_cancellation_scope(false).await?;
        let shielded = outer.context().open_cancellation_scope(true).await?;
        let inner_timer = ctx.start(inner.context().sleep(Duration::from_secs(3600)));
        let shielded_timer = ctx.start(shielded.context().sleep(Duration::from_secs(2)));
        outer.cancel(None)?;
        let inner_outcome = outcome(inner_timer.await.map(|()| Value::Null));
        let shielded_outcome = outcome(shielded_timer.await.map(|()| Value::Null));
        Ok(json!({"inner": inner_outcome, "shielded": shielded_outcome,
            "inner_scope": inner.id(), "outer_scope": outer.id()}))
    });
    // The scope is cancelled from the root after a signal, while an update
    // handler reads the run between the turns.
    worker.register_workflow(SIGNALLED, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let hold = ctx.start(scope.context().sleep(Duration::from_secs(3600)));
        ctx.wait_signal("withdraw").await?;
        scope.cancel_with_cleanup_timeout(Some("withdrawn"), Duration::from_secs(120))?;
        Ok(json!({"hold": outcome(hold.await.map(|()| Value::Null)), "scope": scope.id()}))
    });
    worker
        .declare_workflow_signals(SIGNALLED, &["withdraw"])
        .expect("declared signal");
    worker.register_update(SIGNALLED, "status", |_, _| async { Ok(json!("open")) });
    // The first run requests its scope's cancellation in the batch that
    // continues as new. The successor starts with no scopes.
    worker.register_workflow(CONTINUED, |ctx, input| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        if input == json!([]) {
            let _hold = ctx.start(scope.context().sleep(Duration::from_secs(3600)));
            scope.cancel(None)?;
            return ctx.continue_as_new(json!(["successor"]));
        }
        scope.context().sleep(Duration::from_secs(1)).await?;
        Ok(json!({"successor_scope": scope.id()}))
    });
    // A side effect earlier in the turn is checkpointed before the opening.
    worker.register_workflow(PREFIXED, |ctx, _| async move {
        let before: u64 = ctx.side_effect(|| 5)?;
        let scope = ctx.open_cancellation_scope(false).await?;
        scope.context().sleep(Duration::from_secs(1)).await?;
        Ok(json!({"before": before, "scope": scope.id()}))
    });
    // Workflow code cancels a scope, then the run is cancelled while the
    // workflow waits outside it: the scope keeps its own request, and Native
    // records the competing root as a conflict.
    worker.register_workflow(RUN_CONFLICT, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let _held = ctx.start(scope.context().sleep(Duration::from_secs(3600)));
        scope.cancel(Some("scope first"))?;
        match ctx.sleep(Duration::from_secs(3600)).await {
            Err(Error::CooperativeCancellationRequested(cancelled)) => {
                Err(Error::CooperativeCancellationRequested(cancelled))
            }
            other => Ok(json!({"unexpected": format!("{other:?}")})),
        }
    });
    // An inner scope is cancelled directly, then its outer scope.
    worker.register_workflow(NESTED_CONFLICT, |ctx, _| async move {
        let outer = ctx.open_cancellation_scope(false).await?;
        let inner = outer.context().open_cancellation_scope(false).await?;
        let inner_timer = ctx.start(inner.context().sleep(Duration::from_secs(3600)));
        let outer_timer = ctx.start(outer.context().sleep(Duration::from_secs(3600)));
        inner.cancel(Some("inner first"))?;
        outer.cancel(Some("outer second"))?;
        let inner_outcome = outcome(inner_timer.await.map(|()| Value::Null));
        let outer_outcome = outcome(outer_timer.await.map(|()| Value::Null));
        Ok(json!({"inner": inner_outcome, "outer": outer_outcome,
            "inner_scope": inner.id(), "outer_scope": outer.id()}))
    });
    // sdk-rust#551: an update handler cancels the scope the run waits in.
    // The cancellation reaches the scope's timer on a later workflow task,
    // and the run keeps going outside the scope.
    worker.register_workflow(UPDATED, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let held = outcome(
            scope
                .context()
                .sleep(Duration::from_secs(3600))
                .await
                .map(|()| Value::Null),
        );
        let after: u64 = ctx.side_effect(|| 9)?;
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(json!({"held": held, "after": after, "scope": scope.id()}))
    });
    worker.register_update(UPDATED, "stop", |ctx, _| async move {
        let scope = ctx.cancellation_scope_id();
        if let Some(scope) = scope.as_deref() {
            ctx.request_scope_cancellation_with_cleanup_timeout(
                scope,
                Some("the stop update arrived"),
                Duration::from_secs(30),
            )?;
        }
        Ok(json!(scope))
    });
    // Server #1808: a scoped signal wait, started and then awaited after its
    // scope's cancellation, returns the scope's cancellation. A signal sent
    // after the fence is not applied to the cancelled wait: it stays
    // buffered for the run, and the next read of its name takes it.
    worker.register_workflow(WAIT_SIGNAL, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let wait = ctx.start(scope.context().wait_signal("approve"));
        scope.cancel(Some("approval withdrawn"))?;
        let cancelled = outcome(wait.await.map(|values| json!(values)));
        // No wait is open while this timer runs, so the test's signal is
        // buffered for the run.
        ctx.sleep(Duration::from_secs(3)).await?;
        let late = ctx.next_signal("approve").await?;
        Ok(json!({"wait": cancelled, "late": late, "scope": scope.id()}))
    });
    worker
        .declare_workflow_signals(WAIT_SIGNAL, &["approve"])
        .expect("declared signal");
    // A scoped condition wait with a timeout: the scope's cancellation
    // cancels the wait and fences its timeout timer in the same transaction.
    worker.register_workflow(WAIT_CONDITION, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let wait = ctx.start(
            scope.context().wait_condition(
                ConditionWaitOptions::new("ready", "sha256:never-ready")
                    .timeout(Duration::from_secs(3600)),
                || Ok(false),
            ),
        );
        scope.cancel(Some("no longer needed"))?;
        let cancelled = outcome(wait.await.map(|result| json!(format!("{result:?}"))));
        let after: u64 = ctx.side_effect(|| 11)?;
        Ok(json!({"wait": cancelled, "after": after, "scope": scope.id()}))
    });
    // Waits that resolved before the cancellation keep their results; the
    // cancellation reaches the scope's timer.
    worker.register_workflow(WAIT_RESOLVED, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let scoped = scope.context().clone();
        let signal = scoped.wait_signal("approve").await?;
        let reads = scoped.clone();
        let condition = scoped
            .wait_condition(
                ConditionWaitOptions::new("go", "sha256:go-received")
                    .timeout(Duration::from_secs(3600)),
                move || Ok(!reads.signals("go")?.is_empty()),
            )
            .await?;
        let timer = ctx.start(scoped.sleep(Duration::from_secs(3600)));
        scope.cancel(None)?;
        let timer = outcome(timer.await.map(|()| Value::Null));
        Ok(
            json!({"signal": signal, "condition": format!("{condition:?}"), "timer": timer,
            "scope": scope.id()}),
        )
    });
    worker
        .declare_workflow_signals(WAIT_RESOLVED, &["approve", "go"])
        .expect("declared signals");
    // Server #1882: an update cancels the scope while a signal for its open
    // wait is received. The scope's fence keeps the signal as the wait's
    // outcome, the wait returns the cancellation, and a later workflow task
    // applies the signal.
    worker.register_workflow(WAIT_KEPT, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let wait = outcome(
            scope
                .context()
                .wait_signal("approve")
                .await
                .map(|values| json!(values)),
        );
        ctx.sleep(Duration::from_secs(2)).await?;
        let received = ctx.signals("approve")?;
        Ok(json!({"wait": wait, "received": received, "scope": scope.id()}))
    });
    worker
        .declare_workflow_signals(WAIT_KEPT, &["approve"])
        .expect("declared signal");
    worker.register_update(WAIT_KEPT, "stop", |ctx, _| async move {
        let scope = ctx.cancellation_scope_id();
        if let Some(scope) = scope.as_deref() {
            ctx.request_scope_cancellation(scope, Some("stopped while approving"))?;
        }
        Ok(json!(scope))
    });
    // Server #1808: a scoped selection over two signal waits resolves with
    // one; the other stays open. Awaiting its handle after the scope's
    // cancellation is a selection-handle delivery, which fences the open
    // wait and returns the scope's cancellation.
    worker.register_workflow(WAIT_SELECTED, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let selected = scope
            .context()
            .select_keyed(vec![
                ("approve", ParallelOperation::signal("approve")),
                ("reject", ParallelOperation::signal("reject")),
            ])
            .await?;
        let loser = selected
            .handles
            .iter()
            .find(|handle| handle.key != selected.key)
            .cloned()
            .expect("the other member's handle");
        scope.cancel(Some("decided"))?;
        let other = outcome(
            loser
                .await_result()
                .await
                .map(|result| json!(format!("{result:?}"))),
        );
        Ok(
            json!({"winner": format!("{:?}", selected.key), "other": other,
            "scope": scope.id()}),
        )
    });
    worker
        .declare_workflow_signals(WAIT_SELECTED, &["approve", "reject"])
        .expect("declared signals");
    // A scoped group holds a timed condition wait and a timer. An update
    // cancels the scope while the workflow awaits the group: its delivery at
    // the group fences the wait, its timeout and the timer.
    worker.register_workflow(WAIT_GROUP, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let group = scope
            .context()
            .parallel(vec![
                ParallelOperation::condition(
                    ConditionWaitOptions::new("ready", "sha256:never-ready")
                        .timeout(Duration::from_secs(3600)),
                    || Ok(false),
                ),
                ParallelOperation::timer(Duration::from_secs(3600)),
            ])
            .await;
        let group = outcome(group.map(|results| json!(format!("{results:?}"))));
        Ok(json!({"group": group, "scope": scope.id()}))
    });
    worker.register_update(WAIT_GROUP, "stop", |ctx, _| async move {
        let scope = ctx.cancellation_scope_id();
        if let Some(scope) = scope.as_deref() {
            ctx.request_scope_cancellation(scope, Some("group no longer needed"))?;
        }
        Ok(json!(scope))
    });
    // Server #1808: a scoped activity under Abandon, started and then
    // awaited after its scope's cancellation. Native's delivery leaves it
    // running. The await returns its outcome when history records it before
    // the delivery, and the scope's cancellation otherwise. With input
    // ["finish"] the run then waits for a `finish` signal outside the scope.
    let abandon_queue = queue.to_owned();
    worker.register_workflow(ABANDON, move |ctx, input| {
        let options = abandoned_activity(&abandon_queue);
        async move {
            let scope = ctx.open_cancellation_scope(false).await?;
            let activity = ctx.start(scope.context().activity_with_options(
                ABANDONED_ACTIVITY,
                options,
                json!([]),
            ));
            scope.cancel(Some("no longer needed"))?;
            let activity = outcome(activity.await);
            let finish = if input == json!(["finish"]) {
                Some(ctx.wait_signal("finish").await?)
            } else {
                None
            };
            let after: u64 = ctx.side_effect(|| 13)?;
            Ok(json!({"activity": activity, "finish": finish, "after": after, "scope": scope.id()}))
        }
    });
    worker
        .declare_workflow_signals(ABANDON, &["finish"])
        .expect("declared signal");
    // The scope's cancellation is delivered at its timer, the first call
    // awaited, while the Abandon activity runs. Awaiting the activity then
    // returns the scope's cancellation, and its result, recorded while the
    // run waits for `finish`, never changes that.
    let abandon_queue = queue.to_owned();
    worker.register_workflow(ABANDON_ELSEWHERE, move |ctx, _| {
        let options = abandoned_activity(&abandon_queue);
        async move {
            let scope = ctx.open_cancellation_scope(false).await?;
            let activity = ctx.start(scope.context().activity_with_options(
                ABANDONED_ACTIVITY,
                options,
                json!([]),
            ));
            let timer = ctx.start(scope.context().sleep(Duration::from_secs(3600)));
            scope.cancel(Some("no longer needed"))?;
            let timer = outcome(timer.await.map(|()| Value::Null));
            let activity = outcome(activity.await);
            let finish = ctx.wait_signal("finish").await?;
            Ok(json!({"timer": timer, "activity": activity, "finish": finish, "scope": scope.id()}))
        }
    });
    worker
        .declare_workflow_signals(ABANDON_ELSEWHERE, &["finish"])
        .expect("declared signal");
    // An update cancels the scope while the run awaits a scoped Abandon
    // activity (sdk-go#424's replay fix: the activity's outcome may land
    // between the update's request and the delivery).
    let abandon_queue = queue.to_owned();
    worker.register_workflow(ABANDON_UPDATED, move |ctx, _| {
        let options = abandoned_activity(&abandon_queue);
        async move {
            let scope = ctx.open_cancellation_scope(false).await?;
            let activity = outcome(
                scope
                    .context()
                    .activity_with_options(ABANDONED_ACTIVITY, options, json!([]))
                    .await,
            );
            let after: u64 = ctx.side_effect(|| 17)?;
            Ok(json!({"activity": activity, "after": after, "scope": scope.id()}))
        }
    });
    worker.register_update(ABANDON_UPDATED, "stop", |ctx, _| async move {
        let scope = ctx.cancellation_scope_id();
        if let Some(scope) = scope.as_deref() {
            ctx.request_scope_cancellation(scope, Some("stopped while abandoned work ran"))?;
        }
        Ok(json!(scope))
    });
    worker.register_workflow(REFUSED, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let scoped = scope.context();
        let abandon = scoped
            .activity_with_options(
                STALLED,
                ActivityOptions::new()
                    .schedule_to_close_timeout(Duration::from_secs(60))
                    .cancellation_policy(CancellationPolicy::Abandon),
                json!([]),
            )
            .await;
        Ok(json!({"abandon": outcome(abandon)}))
    });
    worker
}
