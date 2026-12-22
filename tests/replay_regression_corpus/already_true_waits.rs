//! sdk-rust#636 and sdk-rust#640: condition waits that already hold record
//! nothing. The runs were recorded live and are replayed offline with the same
//! workflow code (`tests/already_true_wait_support`).

use super::*;
use durable_workflow::testing::WorkflowEnvironment;

#[path = "../already_true_wait_support/mod.rs"]
mod support;

pub(super) use support::WORKFLOW_TYPE;

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let queue = fixture["workflow"]["task_queue"]
        .as_str()
        .ok_or("the fixture names no recorded task queue")?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let history = WorkflowHistory::from_export(export).map_err(|error| error.to_string())?;
    let client = Client::new("http://127.0.0.1:9").expect("offline client");
    let replay = WorkflowEnvironment::from_worker(support::worker(client, queue))
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let mut commands: Vec<Value> = Vec::new();
    for command in &replay.commands {
        let command = normalize_command(command)?;
        commands.push(json!({"type": command["type"], "result": command["result"]}));
    }
    let actual = json!({"completed": replay.completed, "commands": commands});
    fixture_matches(&fixture["expected"], &actual, "already-true wait history")?;
    Ok(actual)
}
