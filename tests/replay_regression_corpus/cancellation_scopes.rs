//! sdk-rust#546: cancellation scope runs recorded live on a Native build that
//! advertises `server_capabilities.cancellation_scopes` version 1
//! (durable-workflow/server#1800), replayed offline with the same workflow
//! code (`tests/cancellation_scope_support`).
//!
//! Each fixture holds the run's history export bundle. Replay must reach the
//! recorded scope request step before it delivers, raise the scoped
//! cancellation at the recorded delivery, and finish with the recorded
//! result. As on a Server without scopes, the same history is refused with
//! `cancellation_scope_execution_not_supported` before any workflow code runs.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;
use durable_workflow::CancellationPolicy;

#[path = "../cancellation_scope_support/mod.rs"]
mod support;

pub(super) const WORKFLOW_TYPE: &str = "corpus.cancellation-scope";

fn policy(name: &str) -> Result<CancellationPolicy, String> {
    match name {
        "try_cancel" => Ok(CancellationPolicy::TryCancel),
        "wait_cancellation_completed" => Ok(CancellationPolicy::WaitCancellationCompleted),
        "abandon" => Ok(CancellationPolicy::Abandon),
        other => Err(format!("unknown child cancellation policy {other}")),
    }
}

fn replay(environment: WorkflowEnvironment, export: Value) -> Result<Value, String> {
    let history = WorkflowHistory::from_export(export).map_err(|error| error.to_string())?;
    let replay = environment
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let mut commands: Vec<Value> = Vec::new();
    for command in &replay.commands {
        let command = normalize_command(command)?;
        commands.push(json!({"type": command["type"], "result": command["result"]}));
    }
    Ok(json!({"completed": replay.completed, "commands": commands}))
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let queue = fixture["workflow"]["task_queue"]
        .as_str()
        .ok_or("the scope fixture names no recorded task queue")?;
    let policy = policy(
        fixture["workflow"]["child_cancellation_policy"]
            .as_str()
            .unwrap_or("try_cancel"),
    )?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let worker = || {
        support::scope_worker(
            &Client::new("http://127.0.0.1:9").expect("offline client"),
            queue,
            policy,
        )
    };
    let actual = json!({
        "replay": replay(WorkflowEnvironment::from_worker(worker()), export)?,
    });
    let mut expected = fixture["expected"].clone();
    // Recorded when a worker could still refuse scopes.
    if let Some(expected) = expected.as_object_mut() {
        expected.remove("without_scopes");
    }
    fixture_matches(&expected, &actual, "cancellation scope history")?;
    Ok(actual)
}

pub(super) const AFTER_DELIVERY_WORKFLOW_TYPE: &str = "corpus.step-after-scope-delivery";

/// .github#916: a workflow that goes on in a scope after its cancellation
/// arrived. Each new step returns the cancellation, and nothing is sent.
pub(super) fn execute_after_delivery(fixture: &Value) -> Result<Value, String> {
    use std::sync::atomic::{AtomicU64, Ordering};
    let queue = fixture["workflow"]["task_queue"]
        .as_str()
        .ok_or("the scope fixture names no recorded task queue")?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let cancelled = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&cancelled);
    let mut worker = Worker::new(
        Client::new("http://127.0.0.1:9").expect("offline client"),
        queue,
    );
    worker.register_workflow("late", move |ctx, _| {
        let counted = Arc::clone(&counted);
        async move {
            let scope = ctx.cancellation_scope(false, kept).await?;
            for step in [22, 23] {
                let options = ActivityOptions::default()
                    .task_queue("late-7957201-work")
                    .start_to_close_timeout(Duration::from_secs(180))
                    .schedule_to_close_timeout(Duration::from_secs(300))
                    .cancellation_policy(CancellationPolicy::TryCancel);
                match scope
                    .context()
                    .activity_with_options("step", options, json!([{"x": step, "fail": false}]))
                    .await
                {
                    Err(Error::CancellationScopeRequested(_)) => {
                        counted.fetch_add(1, Ordering::SeqCst);
                    }
                    other => return other,
                }
            }
            ctx.sleep(Duration::from_secs(4)).await?;
            Ok(json!("done"))
        }
    });
    // The recorded history ends in the scope, and offline replay refuses the
    // first step after it: the timer outside the scope.
    let next = replay(WorkflowEnvironment::from_worker(worker), export).err();
    let actual = json!({
        "next_step_outside_the_scope": next,
        "cancelled_steps": cancelled.load(Ordering::SeqCst),
    });
    fixture_matches(&fixture["expected"], &actual, "step after a scope delivery")?;
    Ok(actual)
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
