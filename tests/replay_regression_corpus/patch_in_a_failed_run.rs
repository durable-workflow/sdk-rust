//! A run that failed before its code got a patch.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;

pub(super) const WORKFLOW_TYPE: &str = "corpus.patch-in-a-failed-run";

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let history = WorkflowHistory::from_history(
        WORKFLOW_TYPE,
        fixture["workflow"]["input"].clone(),
        json!({"events": fixture["history"]}),
    )
    .map_err(|error| error.to_string())?;
    let mut worker = Worker::new(
        Client::new("http://127.0.0.1:9").expect("offline client"),
        "offline",
    );
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        if ctx.patched("accept-late-orders")? {
            return Ok(json!("accepted"));
        }
        Err(Error::WorkerLoop("the order is late".into()))
    });
    let replay = WorkflowEnvironment::from_worker(worker)
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let commands: Vec<Value> = replay
        .commands
        .iter()
        .map(|command| json!({"type": command["type"]}))
        .collect();
    let actual = json!({"completed": replay.completed, "commands": commands});
    fixture_matches(&fixture["expected"], &actual, "patch in a failed run")?;
    Ok(actual)
}
