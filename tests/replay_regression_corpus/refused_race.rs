//! Races and a join that a signal left open before their scope was cancelled
//! (sdk-rust#701), and a race that ended with its condition's time limit
//! (sdk-rust#702). The runs were recorded live.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;

#[path = "../refused_race/mod.rs"]
mod workflow;

pub(super) use workflow::WORKFLOW_TYPE;

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let queue = fixture["workflow"]["task_queue"]
        .as_str()
        .ok_or("the fixture names no recorded task queue")?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let history = WorkflowHistory::from_export(export).map_err(|error| error.to_string())?;
    let client = Client::new("http://127.0.0.1:9").expect("offline client");
    let mut worker = Worker::new(client, queue).cooperative_cancellation(true);
    workflow::register(&mut worker);
    let replay = WorkflowEnvironment::from_worker(worker)
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let mut commands: Vec<Value> = Vec::new();
    for command in &replay.commands {
        commands.push(json!({"type": normalize_command(command)?["type"]}));
    }
    let actual = json!({"completed": replay.completed, "commands": commands});
    fixture_matches(&fixture["expected"], &actual, "refused race")?;
    Ok(actual)
}
