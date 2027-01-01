//! How a recorded run ended. `conformance/recorded-ends` in
//! `durable-workflow/.github` holds the rule and the files for all SDKs.
use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, Client, ConditionWaitOptions, Error, Result, SearchAttributeUpdate, Value, Worker,
    WorkflowContext,
};
use std::time::Duration;

fn recorded(file: &str) -> WorkflowHistory {
    let path = format!("{}/tests/fixtures/{file}.json", env!("CARGO_MANIFEST_DIR"));
    let export = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    WorkflowHistory::from_export(export).unwrap()
}

fn replay(history: &WorkflowHistory, workflow_type: &str, now: &'static str) -> Result<()> {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "ends");
    worker.register_workflow(workflow_type, move |ctx, _| ends(ctx, now));
    let report = WorkflowEnvironment::from_worker(worker).replay(history)?;
    assert!(report.completed);
    Ok(())
}

async fn ends(ctx: WorkflowContext, now: &str) -> Result<Value> {
    match now {
        "continues" => ctx.continue_as_new(json!("complete")),
        "waits" => {
            ctx.sleep(Duration::from_secs(1)).await?;
            Ok(json!("done"))
        }
        "has a true condition" => {
            let options = ConditionWaitOptions::new("true", "v1");
            ctx.wait_condition(options, || Ok(true)).await?;
            Ok(json!("done"))
        }
        "records a value" => ctx.side_effect(|| json!("done")),
        "sets an attribute" => {
            ctx.upsert_search_attributes(SearchAttributeUpdate::new().int("Stage", 1)?)?;
            Ok(json!("done"))
        }
        "is patched" if ctx.patched("later")? => Ok(json!("the new code")),
        "is patched" => Ok(json!("done")),
        "is patched and fails" if ctx.patched("later")? => Ok(json!("the new code")),
        "fails" | "is patched and fails" => Err(Error::Codec("not on day 12".into())),
        result => Ok(json!(result)),
    }
}

/// A Rust workflow can't choose the type of its failure, so none of them fails
/// like `fail.json`. This is a failure that the Rust SDK reports.
fn failed_in_rust() -> WorkflowHistory {
    let events = json!([
        {"sequence": 1, "event_type": "WorkflowStarted", "payload": {}},
        {"sequence": 2, "event_type": "WorkflowFailed",
            "payload": {"exception_type": "RustWorkflowError", "message": "not today"}},
    ]);
    WorkflowHistory::from_history("ends", json!([]), json!({"events": events})).unwrap()
}

fn assert_differs(name: &str, outcome: Result<()>) {
    assert!(
        matches!(outcome, Err(Error::NonDeterministicReplay(_))),
        "{name}: {outcome:?}"
    );
}

#[test]
fn a_run_replays_if_it_still_ends_as_recorded() {
    replay(&recorded("recorded-ends/complete"), "ends", "done").unwrap();
    replay(&recorded("recorded-ends/continue"), "ends", "continues").unwrap();
    replay(&failed_in_rust(), "ends", "fails").unwrap();
    // A patch takes the old code in a run that has ended without it.
    replay(&recorded("recorded-ends/complete"), "ends", "is patched").unwrap();
    replay(&failed_in_rust(), "ends", "is patched and fails").unwrap();
}

#[test]
fn a_run_that_ends_in_another_way_is_reported() {
    for (file, now) in [
        ("complete", "changed"),
        ("complete", "waits"),
        ("complete", "fails"),
        ("complete", "continues"),
        ("complete", "records a value"),
        ("complete", "sets an attribute"),
        ("fail", "fails"),
        ("fail", "done"),
        ("fail", "waits"),
        ("continue", "done"),
        ("continue", "fails"),
        ("continue", "waits"),
    ] {
        let history = recorded(&format!("recorded-ends/{file}"));
        assert_differs(&format!("{file}, now {now}"), replay(&history, "ends", now));
    }
    assert_differs("failed", replay(&failed_in_rust(), "ends", "done"));
}

/// The condition holds from the start, so nothing waits for it. The run has
/// never had it.
#[test]
fn a_new_condition_is_reported_even_if_it_already_holds() {
    let now = "has a true condition";
    assert_differs(
        "no step",
        replay(&recorded("recorded-ends/complete"), "ends", now),
    );
    let steps = recorded("continued-runs/changed-options");
    assert_differs("an activity", replay(&steps, "shared.changed-options", now));
}
