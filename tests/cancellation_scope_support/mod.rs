//! The cancellation scope workflows that `tests/cancellation_scope_server.rs`
//! runs live and the replay corpus replays from their recorded histories.

#![allow(dead_code)]

use durable_workflow::{
    json, ActivityOptions, CancellationPolicy, ChildWorkflowOptions, Client, Error, Value, Worker,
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
    worker.register_workflow(REFUSED, |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let scoped = scope.context();
        let signal = scoped.wait_signal("go").await.map(|_| Value::Null);
        let abandon = scoped
            .activity_with_options(
                STALLED,
                ActivityOptions::new()
                    .schedule_to_close_timeout(Duration::from_secs(60))
                    .cancellation_policy(CancellationPolicy::Abandon),
                json!([]),
            )
            .await;
        Ok(json!({"signal": outcome(signal), "abandon": outcome(abandon)}))
    });
    worker
}
