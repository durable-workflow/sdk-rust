//! sdk-rust#600: replay of recorded runs in which a scoped
//! activity uses the `abandon` cancellation policy (Server #1808), and the
//! refusals of a changed workflow or an edited history.
//!
//! Awaiting the abandoned activity returns the scope's cancellation if that is
//! delivered at it, or finds it running. It returns its outcome only if that
//! came before a delivery at another call.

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
        "{}/tests/fixtures/recorded-runs/cancellation-scope-abandon-{name}.json",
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
fn recorded_scoped_abandons_replay() {
    for name in ["held", "update", "after", "elsewhere", "open"] {
        let fixture = fixture(name);
        let result = replay(worker(&fixture), export(&fixture))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let expected = &fixture["expected"]["replay"]["commands"][0]["result"];
        assert_eq!(&result, expected, "{name}");
    }
}

#[test]
fn awaiting_the_activity_returns_the_scopes_cancellation() {
    // The outcome lies before CancellationScopeDelivered in `held` and
    // `update`, where the delivery is at the activity. It lies after the
    // delivery in `after` and `elsewhere` (a delivery at the scope's timer),
    // and history has none in `open`.
    for name in ["held", "update", "after", "elsewhere", "open"] {
        let fixture = fixture(name);
        let result = replay(worker(&fixture), export(&fixture)).unwrap();
        assert_eq!(
            result["activity"]["scope_cancelled"], result["scope"],
            "{name}"
        );
        let reason = match name {
            "update" => "stopped while abandoned work ran",
            _ => "no longer needed",
        };
        assert_eq!(result["activity"]["reason"], reason, "{name}");
    }
}

#[test]
fn an_outcome_moved_across_the_delivery_changes_the_await_elsewhere_only() {
    // The delivery is at the activity: its outcome never counts.
    let held = fixture("held");
    let mut moved = export(&held);
    move_across_delivery(&mut moved, "ActivityCompleted", false);
    replay(worker(&held), moved).unwrap();
    let after = fixture("after");
    let mut moved = export(&after);
    move_across_delivery(&mut moved, "ActivityStarted", true);
    move_across_delivery(&mut moved, "ActivityCompleted", true);
    replay(worker(&after), moved).unwrap();
    // The delivery is at the scope's timer: an activity that ended before it
    // keeps its result, and that isn't the recorded cancellation.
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
        let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), queue(&fixture));
        // The same workflow, with the scoped activity under TryCancel.
        worker.register_workflow(support::ABANDON, move |ctx, _| {
            let options = ActivityOptions::new()
                .task_queue(activity_queue.clone())
                .schedule_to_close_timeout(Duration::from_secs(60))
                .cancellation_policy(CancellationPolicy::TryCancel);
            async move {
                let scope = ctx.cancellation_scope(false, kept).await?;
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
            .declare_workflow_signal::<Vec<Value>>(support::ABANDON, "finish")
            .unwrap();
        let error = replay(worker, export(&fixture)).unwrap_err().to_string();
        assert!(
            error.contains("non-deterministic workflow replay"),
            "{name}: {error}"
        );
    }
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
