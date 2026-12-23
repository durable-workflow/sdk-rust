//! Conditions and messages, recorded live by `tests/condition_waits_server.rs`
//! and, for the runs that crossed the upgrade, with the same workflows.
//!
//! Delete the `condition-3-76-*` cases with `src/earlier_histories.rs`.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;

#[path = "../condition_waits/mod.rs"]
mod workflow;

pub(super) use workflow::{THEN_SCOPE, WORKFLOW_TYPE};

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let queue = fixture["workflow"]["task_queue"]
        .as_str()
        .ok_or("the fixture names no recorded task queue")?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let history = WorkflowHistory::from_export(export).map_err(|error| error.to_string())?;
    let client = Client::new("http://127.0.0.1:9").expect("offline client");
    let mut worker = Worker::new(client, queue).cooperative_cancellation(true);
    let differences = workflow::register(&mut worker);
    let replay = WorkflowEnvironment::from_worker(worker)
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let differences = differences.lock().unwrap();
    if !differences.is_empty() {
        return Err(format!("replay saw something else: {differences:#?}"));
    }
    let mut commands: Vec<Value> = Vec::new();
    for command in &replay.commands {
        commands.push(json!({"type": normalize_command(command)?["type"]}));
    }
    let actual = json!({"completed": replay.completed, "commands": commands});
    fixture_matches(&fixture["expected"], &actual, "condition waits")?;
    Ok(actual)
}
