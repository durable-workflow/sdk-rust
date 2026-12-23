//! sdk-rust#600: replay of the Native 3.67.0 exports in which a scoped
//! activity uses the `abandon` cancellation policy (Server #1808), and the
//! refusals of a changed workflow or an edited history.
//!
//! Awaiting the abandoned activity returns its outcome when history records
//! it before the scope's `CancellationScopeDelivered`, and the scope's
//! cancellation otherwise. An outcome recorded later never changes that.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    decode_payload, json, ActivityOptions, CancellationPolicy, Client, PayloadEnvelope, Value,
    Worker,
};
use std::time::Duration;

#[path = "cancellation_scope_support/mod.rs"]
mod support;

fn fixture(name: &str) -> Value {
    let path = format!(
        "{}/tests/fixtures/replay-regressions/cancellation-scope-abandon-{name}-native-v1.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn export(fixture: &Value) -> Value {
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    export
}

fn queue(fixture: &Value) -> &str {
    fixture["workflow"]["task_queue"].as_str().unwrap()
}

fn worker(fixture: &Value) -> Worker {
    support::scope_worker(
        &Client::new("http://127.0.0.1:9").unwrap(),
        queue(fixture),
        CancellationPolicy::TryCancel,
    )
}

/// The workflow's result, from its replayed `complete_workflow`.
fn replay(worker: Worker, export: Value) -> durable_workflow::Result<Value> {
    let history = WorkflowHistory::from_export(export)?;
    let report = WorkflowEnvironment::from_worker(worker).replay(&history)?;
    assert!(report.completed, "{report:?}");
    let command = report.commands.last().unwrap();
    assert_eq!(command["type"], "complete_workflow", "{command}");
    let envelope: PayloadEnvelope = serde_json::from_value(command["result"].clone())?;
    decode_payload(&envelope)
}

fn events(export: &mut Value) -> &mut Vec<Value> {
    export["history_events"].as_array_mut().unwrap()
}

fn position(export: &mut Value, kind: &str) -> usize {
    events(export)
        .iter()
        .position(|event| event["type"] == kind)
        .unwrap_or_else(|| panic!("{kind}"))
}

/// Move the first `kind` event to just before (or after) the scope's
/// `CancellationScopeDelivered`, keeping the events' recorded order fields.
fn move_across_delivery(export: &mut Value, kind: &str, before: bool) {
    let from = position(export, kind);
    let moved = events(export).remove(from);
    let delivered = position(export, "CancellationScopeDelivered");
    let to = if before { delivered } else { delivered + 1 };
    events(export).insert(to, moved);
    renumber(export);
}

/// Give the edited events increasing history sequences again.
fn renumber(export: &mut Value) {
    let first = events(export)[0]["sequence"].as_u64().unwrap_or(1);
    for (offset, event) in events(export).iter_mut().enumerate() {
        if event.get("sequence").is_some() {
            event["sequence"] = json!(first + offset as u64);
        }
    }
}

fn refused(name: &str, worker: Worker, edit: impl FnOnce(&mut Value)) -> String {
    let fixture = fixture(name);
    let mut export = export(&fixture);
    edit(&mut export);
    match replay(worker, export) {
        Ok(result) => panic!("an edited {name} history replayed: {result}"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn native_scoped_abandon_exports_replay() {
    for name in ["held", "update", "after", "elsewhere", "open"] {
        let fixture = fixture(name);
        let result = replay(worker(&fixture), export(&fixture))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let expected = &fixture["expected"]["replay"]["commands"][0]["result"];
        assert_eq!(&result, expected, "{name}");
    }
}

#[test]
fn an_outcome_before_the_delivery_is_returned_and_a_later_one_is_not() {
    // The outcome lies before CancellationScopeDelivered in `held` and
    // `update`: the await returns the activity's result.
    for name in ["held", "update"] {
        let fixture = fixture(name);
        let result = replay(worker(&fixture), export(&fixture)).unwrap();
        assert_eq!(
            result["activity"],
            json!({"ok": "abandoned work done"}),
            "{name}"
        );
    }
    // It lies after the delivery in `after` and `elsewhere` (a delivery at
    // the scope's timer), and never in `open`: the await returns the scope's
    // cancellation.
    for name in ["after", "elsewhere", "open"] {
        let fixture = fixture(name);
        let result = replay(worker(&fixture), export(&fixture)).unwrap();
        assert_eq!(
            result["activity"]["scope_cancelled"], result["scope"],
            "{name}"
        );
        assert_eq!(result["activity"]["reason"], "no longer needed", "{name}");
    }
}

#[test]
fn an_outcome_moved_across_the_delivery_changes_the_await() {
    // After the delivery, the await returns the cancellation, not the
    // recorded result.
    let held = fixture("held");
    let mut moved = export(&held);
    move_across_delivery(&mut moved, "ActivityCompleted", false);
    let result = replay(worker(&held), moved).unwrap_err().to_string();
    assert!(result.contains("workflow_result_mismatch"), "{result}");
    // Before the delivery, the await returns the result, not the recorded
    // cancellation.
    let after = fixture("after");
    let mut moved = export(&after);
    move_across_delivery(&mut moved, "ActivityStarted", true);
    move_across_delivery(&mut moved, "ActivityCompleted", true);
    let result = replay(worker(&after), moved).unwrap_err().to_string();
    assert!(result.contains("workflow_result_mismatch"), "{result}");
    // The same when the delivery landed at the scope's timer.
    let elsewhere = fixture("elsewhere");
    let mut moved = export(&elsewhere);
    move_across_delivery(&mut moved, "ActivityStarted", true);
    move_across_delivery(&mut moved, "ActivityCompleted", true);
    let result = replay(worker(&elsewhere), moved).unwrap_err().to_string();
    assert!(result.contains("workflow_result_mismatch"), "{result}");
}

#[test]
fn a_scope_fence_on_an_abandoned_activity_is_refused() {
    // The activity's outcome becomes a scope fence.
    let fixture = fixture("held");
    let error = refused("held", worker(&fixture), |export| {
        let completed = position(export, "ActivityCompleted");
        let event = &mut events(export)[completed];
        event["type"] = json!("ActivityCancelled");
        event["payload"]["cancellation_scope"] = json!({
            "schema": "durable-workflow.activity-scope-cancellation/v1",
        });
    });
    assert!(
        error.contains("a scope fenced an abandon activity"),
        "{error}"
    );
}

#[test]
fn replay_refuses_the_activity_under_another_policy() {
    for name in ["held", "after"] {
        let fixture = fixture(name);
        let activity_queue = support::abandoned_queue(queue(&fixture));
        let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), queue(&fixture))
            .cooperative_cancellation(true);
        // The same workflow, with the scoped activity under TryCancel.
        worker.register_workflow(support::ABANDON, move |ctx, _| {
            let options = ActivityOptions::new()
                .task_queue(activity_queue.clone())
                .schedule_to_close_timeout(Duration::from_secs(60))
                .cancellation_policy(CancellationPolicy::TryCancel);
            async move {
                let scope = ctx.open_cancellation_scope(false).await?;
                let activity = ctx.start(scope.context().activity_with_options(
                    support::ABANDONED_ACTIVITY,
                    options,
                    json!([]),
                ));
                scope.cancel(Some("no longer needed"))?;
                Ok(support::outcome(activity.await))
            }
        });
        worker
            .declare_workflow_signals(support::ABANDON, &["finish"])
            .unwrap();
        let error = replay(worker, export(&fixture)).unwrap_err().to_string();
        assert!(
            error.contains("non-deterministic workflow replay"),
            "{name}: {error}"
        );
    }
}

#[test]
fn without_scopes_the_exports_are_refused_before_workflow_code_runs() {
    for name in ["held", "update", "after", "elsewhere", "open"] {
        let fixture = fixture(name);
        let history = WorkflowHistory::from_export(export(&fixture)).unwrap();
        let error =
            WorkflowEnvironment::from_worker(worker(&fixture).cooperative_cancellation(false))
                .replay(&history)
                .unwrap_err()
                .to_string();
        assert!(
            error.starts_with("cancellation_scope_execution_not_supported:"),
            "{name}: {error}"
        );
    }
}
