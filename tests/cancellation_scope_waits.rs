//! sdk-rust#572: replay of recorded runs in which signal and
//! condition waits join a cancellation scope (Server #1808), and the
//! refusals of a changed workflow or an edited history.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{json, CancellationPolicy, Client, Value, Worker};

#[path = "cancellation_scope_support/mod.rs"]
mod support;

fn fixture(name: &str) -> Value {
    let path = format!(
        "{}/tests/fixtures/recorded-runs/cancellation-scope-wait-{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn export(fixture: &Value) -> Value {
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    export
}

fn worker(fixture: &Value) -> Worker {
    support::scope_worker(
        &Client::new("http://127.0.0.1:9").unwrap(),
        fixture["workflow"]["task_queue"].as_str().unwrap(),
        CancellationPolicy::TryCancel,
    )
}

fn replay(worker: Worker, export: Value) -> durable_workflow::Result<Value> {
    let history = WorkflowHistory::from_export(export)?;
    let report = WorkflowEnvironment::from_worker(worker).replay(&history)?;
    assert!(report.completed, "{report:?}");
    Ok(json!(report.commands.len()))
}

/// The first event of `kind`, mutably.
fn event<'a>(export: &'a mut Value, kind: &str) -> &'a mut Value {
    export["history_events"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|event| event["type"] == kind)
        .unwrap_or_else(|| panic!("{kind}"))
}

fn refused(name: &str, edit: impl FnOnce(&mut Value)) -> String {
    let fixture = fixture(name);
    let mut export = export(&fixture);
    edit(&mut export);
    match replay(worker(&fixture), export) {
        Ok(_) => panic!("an edited {name} history replayed"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn recorded_scoped_waits_replay() {
    for name in [
        "signal",
        "condition",
        "resolved",
        "kept",
        "selected",
        "group",
    ] {
        let fixture = fixture(name);
        replay(worker(&fixture), export(&fixture))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
    }
}

#[test]
fn a_scoped_wait_cancellation_must_name_its_preparation_and_schema() {
    let error = refused("signal", |export| {
        event(export, "SignalWaitCancelled")["payload"]["cancellation_scope"]
            ["preparation_history_event_id"] = json!("01OTHERPREPARATION");
    });
    assert!(error.contains("earlier preparation"), "{error}");
    let error = refused("signal", |export| {
        event(export, "SignalWaitCancelled")["payload"]["cancellation_scope"]["schema"] =
            json!("durable-workflow.scoped-timer-cancellation/v1");
    });
    assert!(error.contains("scoped wait cancellation"), "{error}");
    let error = refused("condition", |export| {
        event(export, "ConditionWaitCancelled")["payload"]["timer_id"] = Value::Null;
    });
    assert!(error.contains("scoped wait cancellation"), "{error}");
    let error = refused("condition", |export| {
        event(export, "ConditionWaitCancelled")["payload"]["condition_key"] = json!("other");
    });
    assert!(error.contains("scoped wait cancellation"), "{error}");
}

#[test]
fn a_scoped_wait_cancellation_cannot_join_another_outcome() {
    // A received signal named the wait after its scope cancelled it.
    let error = refused("signal", |export| {
        let opened = event(export, "SignalWaitOpened")["payload"]["signal_wait_id"].clone();
        event(export, "SignalReceived")["payload"]["signal_wait_id"] = opened;
    });
    assert!(error.contains("contradicts another outcome"), "{error}");
}

#[test]
fn a_preparation_must_freeze_the_waits_its_history_opened() {
    let error = refused("signal", |export| {
        event(export, "CancellationScopeDeliveryPrepared")["payload"]["wait_members"][0]
            ["descriptor_hash"] = json!("0".repeat(64));
    });
    assert!(error.contains("member projection"), "{error}");
    let error = refused("resolved", |export| {
        let members =
            &mut event(export, "CancellationScopeDeliveryPrepared")["payload"]["wait_members"];
        members.as_array_mut().unwrap().pop();
    });
    assert!(error.contains("member projection"), "{error}");
    // The condition's timeout moved to another scope than its wait.
    let error = refused("condition", |export| {
        event(export, "TimerScheduled")["payload"]
            .as_object_mut()
            .unwrap()
            .remove("cancellation_scope_id");
    });
    assert!(error.contains("scope"), "{error}");
}

#[test]
fn replay_refuses_a_wait_moved_out_of_its_scope() {
    let fixture = fixture("signal");
    let mut worker = Worker::new(
        Client::new("http://127.0.0.1:9").unwrap(),
        fixture["workflow"]["task_queue"].as_str().unwrap(),
    );
    // The same workflow, with the signal wait outside the recorded scope.
    worker.register_workflow(support::WAIT_SIGNAL, |ctx, _| async move {
        let scope = ctx.cancellation_scope(false, kept).await?;
        ctx.wait_signal("approve").await?;
        Ok(json!({"scope": scope.id()}))
    });
    let error = replay(worker, export(&fixture)).unwrap_err().to_string();
    assert!(
        error.contains("cancellation_scope_membership_changed"),
        "{error}"
    );
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
