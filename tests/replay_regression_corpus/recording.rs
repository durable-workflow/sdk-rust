//! The replay of a run that was recorded live.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;

/// Replay an exported run, and compare the commands and the result.
pub(super) fn replay_recording(
    fixture: &Value,
    worker: fn(Client, &str) -> Worker,
) -> Result<Value, String> {
    let queue = fixture["workflow"]["task_queue"]
        .as_str()
        .ok_or("the fixture names no recorded task queue")?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let history = if export.get("workflow_task_turns").is_some() {
        WorkflowHistory::from_tracked_export(export, &["pricing"])
    } else {
        WorkflowHistory::from_export(export)
    };
    let history = history.map_err(|error| error.to_string())?;
    let client = Client::new("http://127.0.0.1:9").expect("offline client");
    let replay = WorkflowEnvironment::from_worker(worker(client, queue))
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let mut commands: Vec<Value> = Vec::new();
    for command in &replay.commands {
        let command = normalize_command(command)?;
        commands.push(json!({"type": command["type"], "result": command["result"]}));
    }
    let actual = json!({"completed": replay.completed, "commands": commands});
    fixture_matches(&fixture["expected"], &actual, "recorded clock")?;
    Ok(actual)
}
