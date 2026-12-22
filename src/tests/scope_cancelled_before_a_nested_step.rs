//! sdk-rust#662: a scope is cancelled before the next step in a scope inside it.
//! The Server delivers the cancellation in place of a step that was never sent,
//! so history names only the cancelled scope. The history was recorded live.

use super::*;

const DELIVERED: usize = 11;

fn recorded(events: usize) -> WorkflowTask {
    let text = include_str!("fixtures/scope-cancelled-before-a-nested-step.json");
    let mut task: Value = serde_json::from_str(text).unwrap();
    task["history_events"]
        .as_array_mut()
        .unwrap()
        .truncate(events);
    serde_json::from_value(task).expect("workflow task")
}

/// The wait that the cancellation replaces is in the innermost scope, or in
/// the run itself after a change of the workflow.
fn worker(wait_in_the_run: bool) -> Worker {
    let client = Client::new("http://unused.invalid").unwrap();
    let mut worker = Worker::new(client, "rust-workers").cooperative_cancellation(true);
    worker.cooperative_registration_confirmed = Arc::new(AtomicBool::new(true));
    *worker.cancellation_scopes.lock().unwrap() =
        Some(cancellation_scope_capability::ScopeCapability::native_v1());
    worker.register_workflow("ne", move |ctx, _| async move {
        let outer = ctx.open_cancellation_scope(false).await?;
        outer.cancel_with_cleanup_timeout(Some("stop"), Duration::from_secs(600))?;
        let middle = outer.context().open_cancellation_scope(false).await?;
        let inner = middle.context().open_cancellation_scope(false).await?;
        let waiting = if wait_in_the_run {
            ctx.clone()
        } else {
            inner.context().clone()
        };
        match waiting.wait_signal("go").await {
            Err(Error::CancellationScopeRequested(_)) => {}
            Err(error) => return Err(error),
            Ok(_) => return Ok(json!("no cancellation")),
        }
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("step", json!([{"x": 0}])).await?;
        Ok(json!("cleaned"))
    });
    worker
}

#[test]
fn a_step_in_a_nested_scope_takes_the_delivery_to_an_enclosing_scope() {
    let task = recorded(DELIVERED);
    assert_eq!(
        task.history_events.last().unwrap().event_type,
        "CancellationScopeDelivered"
    );
    let cleanup = worker(false).execute_workflow_task(task).unwrap();
    assert_eq!(cleanup.len(), 1);
    assert_eq!(cleanup[0]["type"], "schedule_activity");

    let end = worker(false)
        .execute_workflow_task(recorded(usize::MAX))
        .unwrap();
    assert_eq!(end.last().unwrap()["type"], "complete_workflow");
}

#[test]
fn a_step_outside_the_cancelled_scope_does_not_take_the_delivery() {
    let error = worker(true)
        .execute_workflow_task(recorded(DELIVERED))
        .unwrap_err();
    assert!(
        matches!(&error, Error::NonDeterministicReplay(failure)
            if failure.reason == "cancellation_scope_membership_changed"),
        "{error}"
    );
}
