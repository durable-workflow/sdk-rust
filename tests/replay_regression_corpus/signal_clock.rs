//! A run whose clock follows its signals, because it carries the marker of a
//! later release (.github#957). The run was recorded live. Each timer's length
//! depends on the clock, so a replay that reads another time fails.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;
use std::time::Duration;

pub(super) const WORKFLOW_TYPE: &str = "corpus.signal-clock";

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _| async move {
        ctx.sleep(Duration::from_secs(1)).await?;
        let start = ctx.replay_now()?;
        let mut reads = Vec::new();
        for _ in 0..3 {
            ctx.wait_signal("go").await?;
            let passed = ctx.replay_now()?.duration_since(start).as_millis() as u64;
            reads.push(passed);
            ctx.sleep(Duration::from_secs(1 + passed / 1000 % 3))
                .await?;
        }
        Ok(json!(reads))
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    replay_recording(fixture, worker)
}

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
