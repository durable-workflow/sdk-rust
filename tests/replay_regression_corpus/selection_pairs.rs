//! sdk-rust#600: selections over the pairs Native 3.67.0 added (Server
//! #1808, `server_capabilities.selection_member_pairs`), a timer racing a
//! child, a group of children or a condition wait, recorded live and replayed
//! offline with the same workflow code (`tests/selection_pair_support`).

use super::*;
use durable_workflow::testing::WorkflowEnvironment;

#[path = "../selection_pair_support/mod.rs"]
mod support;

pub(super) const WORKFLOW_TYPE: &str = "corpus.selection-pair";

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let queue = fixture["workflow"]["task_queue"]
        .as_str()
        .ok_or("the selection fixture names no recorded task queue")?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let worker = support::pair_worker(
        &Client::new("http://127.0.0.1:9").expect("offline client"),
        queue,
    );
    let history = WorkflowHistory::from_export(export).map_err(|error| error.to_string())?;
    let replay = WorkflowEnvironment::from_worker(worker)
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let mut commands = Vec::new();
    for command in &replay.commands {
        let command = normalize_command(command)?;
        commands.push(json!({"type": command["type"], "result": command["result"]}));
    }
    let actual = json!({"replay": {"completed": replay.completed, "commands": commands}});
    fixture_matches(&fixture["expected"], &actual, "selection pair history")?;
    Ok(actual)
}
