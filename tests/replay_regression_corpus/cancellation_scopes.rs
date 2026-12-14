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
        "replay": replay(WorkflowEnvironment::from_worker(worker()), export.clone())?,
        "without_scopes": replay(
            WorkflowEnvironment::from_worker(worker()).cancellation_scopes_supported(false),
            export,
        )
        .err(),
    });
    fixture_matches(&fixture["expected"], &actual, "cancellation scope history")?;
    Ok(actual)
}
