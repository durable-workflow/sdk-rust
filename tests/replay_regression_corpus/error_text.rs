//! A run whose next step carries the text of a failed one. The run was recorded
//! live. Replay compares a step's input, so `{:?}` and `{}` of such an error
//! must stay as they are.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;

pub(super) const WORKFLOW_TYPE: &str = "corpus.debug-text";

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _| async move {
        let error = match ctx.activity("reserve", json!(["A-17"])).await {
            Err(error @ Error::ActivityFailed(_)) => error,
            other => return other,
        };
        ctx.activity("report", json!([format!("{error:?}"), error.to_string()]))
            .await
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let queue = fixture["workflow"]["task_queue"]
        .as_str()
        .ok_or("the fixture names no recorded task queue")?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let history = WorkflowHistory::from_export(export).map_err(|error| error.to_string())?;
    let client = Client::new("http://127.0.0.1:9").expect("offline client");
    let replay = WorkflowEnvironment::from_worker(worker(client, queue))
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let mut commands: Vec<Value> = Vec::new();
    for command in &replay.commands {
        commands.push(json!({"type": normalize_command(command)?["type"]}));
    }
    let actual = json!({"completed": replay.completed, "commands": commands});
    fixture_matches(&fixture["expected"], &actual, "error text")?;
    Ok(actual)
}
