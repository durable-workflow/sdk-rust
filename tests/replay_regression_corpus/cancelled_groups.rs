//! sdk-rust#643: a scope is cancelled at a `select()` or a group, or right
//! after one that still has open members. The runs were recorded live, with
//! the worker replaced during the cleanup, and are replayed offline with the
//! same workflow code.

use super::*;
use durable_workflow::{testing::WorkflowEnvironment, ParallelOperation};
use std::time::Duration;

pub(super) const WORKFLOW_TYPE: &str = "fixture.scoped-select";

fn activity(seconds: u64) -> ParallelOperation {
    ParallelOperation::activity("fixture.step", vec![json!(seconds)])
}

fn timer(seconds: u64) -> ParallelOperation {
    ParallelOperation::timer(Duration::from_secs(seconds))
}

async fn wait(ctx: &WorkflowContext, form: &str) -> durable_workflow::Result<()> {
    match form {
        "open" => ctx.select(vec![activity(30), timer(600)]).await.map(drop),
        "finishing" => ctx.select(vec![activity(5), timer(600)]).await.map(drop),
        "won" => {
            ctx.select(vec![activity(1), timer(600)]).await?;
            ctx.sleep(Duration::from_secs(300)).await
        }
        "group-failed" => {
            let failing = ParallelOperation::activity("fixture.failing", vec![json!(0)]);
            match ctx.parallel(vec![failing, timer(600)]).await {
                Err(Error::CancellationScopeRequested(scope)) => {
                    Err(Error::CancellationScopeRequested(scope))
                }
                _ => ctx.sleep(Duration::from_secs(300)).await,
            }
        }
        _ => {
            // The request arrives during the shielded wait, so the next call
            // is cancelled before it starts.
            let shielded = ctx.cancellation_scope(true, kept).await?;
            shielded.context().sleep(Duration::from_secs(6)).await?;
            let members = vec![activity(30), timer(600)];
            if form == "next-select" {
                ctx.select(members).await.map(drop)
            } else {
                ctx.parallel(members).await.map(drop)
            }
        }
    }
}

fn worker(queue: &str) -> Worker {
    let client = Client::new("http://127.0.0.1:9").expect("offline client");
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, args| async move {
        let scope = ctx.cancellation_scope(false, kept).await?;
        let form = args[0]["form"].as_str().unwrap_or_default();
        match wait(scope.context(), form).await {
            Err(Error::CancellationScopeRequested(_)) => {
                let first = ctx.select(vec![activity(30), timer(8)]).await?;
                let _shield = ctx.cancellation_shield()?;
                ctx.sleep(Duration::from_secs(1)).await?;
                Ok(json!(format!("saw the cancellation, then {:?}", first.key)))
            }
            Err(error) => Err(error),
            Ok(()) => Ok(json!("not cancelled")),
        }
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
    let replay = WorkflowEnvironment::from_worker(worker(queue))
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let mut commands: Vec<Value> = Vec::new();
    for command in &replay.commands {
        let command = normalize_command(command)?;
        commands.push(json!({"type": command["type"], "result": command["result"]}));
    }
    let actual = json!({"completed": replay.completed, "commands": commands});
    fixture_matches(&fixture["expected"], &actual, "cancelled group history")?;
    Ok(actual)
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
