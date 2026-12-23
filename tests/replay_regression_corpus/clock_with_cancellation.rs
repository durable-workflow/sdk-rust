//! `replay_now` on a worker that accepts cancellations. The run was recorded
//! live and is replayed offline with the same workflow code.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;
use std::time::Duration;

pub(super) const WORKFLOW_TYPE: &str = "corpus.clock-with-cancellation";

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue).cooperative_cancellation(true);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _| async move {
        ctx.sleep(Duration::from_secs(1)).await?;
        let mut times = vec![ctx.replay_now()?.to_string()];
        match ctx.sleep(Duration::from_secs(600)).await {
            Err(error) if error.is_cancellation() => {}
            other => return other.map(|()| json!("not cancelled")),
        }
        times.push(
            ctx.replay_now()
                .map_or("unavailable".into(), |time| time.to_string()),
        );
        let _shield = ctx.cancellation_shield()?;
        ctx.sleep(Duration::from_secs(1)).await?;
        times.push(ctx.replay_now()?.to_string());
        Ok(json!(times))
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
        let command = normalize_command(command)?;
        commands.push(json!({"type": command["type"], "result": command["result"]}));
    }
    let actual = json!({"completed": replay.completed, "commands": commands});
    fixture_matches(&fixture["expected"], &actual, "clock with cancellation")?;
    Ok(actual)
}
