//! A condition that the workflow makes true after its wait has opened,
//! recorded live by `tests/started_conditions_server.rs`.

use super::*;

#[allow(dead_code)] // The corpus needs only the workflow.
#[path = "../started_conditions_support/mod.rs"]
mod workflow;

pub(super) use workflow::WORKFLOW_TYPE;

/// The commands with which the worker ends the next task of the run.
pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let export = &fixture["history_export"];
    let task = json!({
        "task_id": "the-task",
        "workflow_id": export["workflow"]["instance_id"],
        "run_id": export["workflow"]["run_id"],
        "workflow_type": WORKFLOW_TYPE,
        "arguments": {"codec": DEFAULT_CODEC, "blob": export["payloads"]["arguments"]["data"]},
        "payload_codec": DEFAULT_CODEC,
        "history_events": fixture["history"],
        "workflow_task_attempt": 1,
        "lease_owner": "regression-corpus-worker",
    });
    let server = FixtureServer::start(task, 0, None);
    let client = Client::new(server.base_url()).expect("fixture client");
    let mut worker =
        Worker::new(client, "started-conditions").worker_id("regression-corpus-worker");
    workflow::register(&mut worker);
    let outcome = worker.run_once().await;
    let sent = server
        .request_body("/api/worker/workflow-tasks/the-task/complete")
        .ok_or_else(|| format!("the task doesn't complete: {outcome:?}"))?;
    let commands = sent["commands"].as_array().cloned().unwrap_or_default();
    let commands: Result<Vec<Value>, String> = commands.iter().map(normalize_command).collect();
    let actual = json!({ "commands": commands? });
    fixture_matches(&fixture["expected"], &actual, "started condition")?;
    Ok(actual)
}
