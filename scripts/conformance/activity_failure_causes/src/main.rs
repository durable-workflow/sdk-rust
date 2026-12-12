//! Rust roles for the cross-SDK activity failure cause qualification in
//! durable-workflow/server#1477. Build from this checkout with
//! `cargo build --locked --manifest-path scripts/conformance/activity_failure_causes/Cargo.toml`.
//!
//! Commands (set DW_REPLAY_ENDPOINT and DW_REPLAY_TOKEN_FILE):
//! `worker activity QUEUE`, `worker workflow QUEUE`,
//! `run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID`,
//! `export WORKFLOW_ID RUN_ID OUT_FILE`, `replay ENVELOPE_FILE` and the live
//! 422 control `fail-invalid ACTIVITY_QUEUE`.
//! The activity reports `ledger.limit_exceeded` with Avro details 7 and the
//! two portable causes from the shared fixture. Its first attempt is
//! retryable and later attempts are not. Workers stop on SIGTERM.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    decode_payload, json, ActivityContext, ActivityError, ActivityOptions, ActivityRetryPolicy,
    AvroValue, Client, Error, FailureCause, PayloadEnvelope, Result, Worker, WorkflowContext,
    WorkflowResultOptions,
};
use serde_json::Value;
use std::env;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};

const WORKFLOW: &str = "conformance.failure.causes.workflow";
const ACTIVITY: &str = "conformance.failure.causes.activity";

fn activity_failure(attempt: u64) -> Error {
    ActivityError::new("ledger.limit_exceeded", "The ledger limit was exceeded")
        .non_retryable(attempt >= 2)
        .with_details(AvroValue::Long(7))
        .with_source(
            FailureCause::new("ledger.storage_busy", "Storage busy at \"café/账本\".").with_source(
                FailureCause::new(
                    "ledger.connection_reset",
                    "Connection reset at worker\\pool.\nRetry later.",
                ),
            ),
        )
        .into()
}

async fn workflow(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let queue = input["activity_queue"]
        .as_str()
        .or_else(|| input[0]["activity_queue"].as_str())
        .ok_or_else(|| Error::Codec("missing activity_queue".into()))?
        .to_owned();
    let options = ActivityOptions::new()
        .task_queue(queue)
        .start_to_close_timeout(Duration::from_secs(10))
        .retry_policy(
            ActivityRetryPolicy::new(3)
                .backoff_intervals([Duration::ZERO])
                .non_retryable_error_type("ledger.storage_busy"),
        );
    let failure = match ctx
        .activity_with_options(ACTIVITY, options, json!([{}]))
        .await
    {
        Err(Error::ActivityFailed(failure)) => failure,
        Err(other) => return Err(other),
        Ok(_) => return Err(Error::WorkerLoop("expected an activity failure".into())),
    };
    let details = failure
        .exception
        .as_ref()
        .and_then(|value| value.get("details"))
        .ok_or_else(|| Error::Codec("activity failure details are missing".into()))?;
    let envelope: PayloadEnvelope =
        serde_json::from_value(details.clone()).map_err(|error| Error::Codec(error.to_string()))?;
    let causes: Vec<Value> = failure
        .causes()
        .iter()
        .map(|cause| json!({"type": cause.failure_type, "message": cause.message}))
        .collect();
    Ok(json!({
        "exception_type": failure.exception_type,
        "message": failure.message,
        "non_retryable": failure.non_retryable,
        "details_value": decode_payload::<i64>(&envelope)?,
        "causes": causes,
    }))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    // Worker logs, including cause-list fallbacks, go to stderr.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(tracing::Level::INFO)
        .init();
    let args: Vec<_> = env::args().skip(1).collect();
    if let [verb, file] = args.as_slice() {
        if verb == "replay" {
            let bytes = tokio::fs::read(file).await.expect("envelope file");
            let history = WorkflowHistory::from_portable_export_json(&bytes, None, None)
                .or_else(|_| WorkflowHistory::from_portable_export_json(&bytes, None, Some(&[])))?;
            let observed = Arc::new(Mutex::new(None));
            let seen = Arc::clone(&observed);
            let mut environment = WorkflowEnvironment::new()?;
            environment.register_workflow(WORKFLOW, move |ctx, input| {
                let seen = Arc::clone(&seen);
                async move {
                    let result = workflow(ctx, input).await?;
                    *seen.lock().expect("observation") = Some(result.clone());
                    Ok(result)
                }
            });
            let report = environment.replay(&history)?;
            // A replay that reaches the recorded end re-emits only the
            // completion, with the recorded output. Compare decoded values:
            // another SDK may have encoded the same map in another key order.
            let decoded = |output: &Value| {
                serde_json::from_value::<PayloadEnvelope>(output.clone())
                    .ok()
                    .and_then(|envelope| decode_payload::<Value>(&envelope).ok())
            };
            let recorded = history
                .events()
                .iter()
                .rev()
                .find(|event| event.event_type == "WorkflowCompleted")
                .and_then(|event| decoded(&event.payload["output"]));
            let matches = match report.commands.as_slice() {
                [] => true,
                [command] => {
                    command["type"] == "complete_workflow"
                        && recorded.is_some()
                        && decoded(&command["result"]) == recorded
                }
                _ => false,
            };
            if !report.completed || !matches {
                return Err(Error::WorkerLoop(format!(
                    "replay diverged: completed={} commands={:?}",
                    report.completed, report.commands
                )));
            }
            let observed = observed.lock().expect("observation").take();
            println!("{}", json!({"observed": observed}));
            return Ok(());
        }
    }
    let endpoint = env::var("DW_REPLAY_ENDPOINT").expect("isolated Native origin");
    let token_file = env::var("DW_REPLAY_TOKEN_FILE").expect("isolated token file");
    let token = tokio::fs::read_to_string(token_file)
        .await
        .expect("isolated token");
    let client = Client::builder(endpoint)
        .token(Some(token.trim().to_owned()))
        .build()?;
    let result = match args.as_slice() {
        [verb, role, queue] if verb == "worker" => {
            let mut worker = Worker::new(client, queue).poll_timeout(Duration::from_secs(1));
            match role.as_str() {
                "activity" => {
                    worker.register_activity(ACTIVITY, |ctx: ActivityContext, _| async move {
                        Err::<Value, _>(activity_failure(ctx.attempt_number))
                    })
                }
                "workflow" => worker.register_workflow(WORKFLOW, workflow),
                _ => return Err(Error::WorkerLoop("unknown worker role".into())),
            };
            let mut shutdown = signal(SignalKind::terminate()).expect("install SIGTERM handler");
            return worker
                .run_until(async move {
                    shutdown.recv().await;
                })
                .await;
        }
        [verb, workflow_queue, activity_queue, workflow_id] if verb == "run" => {
            let handle = client
                .start_workflow(
                    WORKFLOW,
                    workflow_queue,
                    workflow_id,
                    json!([{"activity_queue": activity_queue}]),
                )
                .await?;
            let observed = handle
                .result_selected_run(WorkflowResultOptions::default())
                .await?;
            json!({"workflow_id": handle.workflow_id, "run_id": handle.run_id, "observed": observed})
        }
        [verb, workflow_id, run_id, out] if verb == "export" => {
            let envelope = client
                .export_portable_workflow_history(workflow_id, run_id, None)
                .await?;
            tokio::fs::write(out, serde_json::to_vec(&envelope)?)
                .await
                .expect("write envelope");
            json!({"ok": true})
        }
        // Live 422 control: report one claimed attempt with a blank cause
        // type. The client logs the refusal and resends without the list.
        [verb, queue] if verb == "fail-invalid" => {
            let worker_id = "rust-invalid-cause-producer";
            client
                .register_worker(worker_id, queue, vec![], vec![ACTIVITY.into()], 1, 1)
                .await?;
            let task = loop {
                if let Some(task) = client
                    .poll_activity_task(worker_id, queue, Duration::from_secs(5))
                    .await?
                {
                    break task;
                }
            };
            let attempt = task
                .activity_attempt_id
                .clone()
                .or(task.attempt_id.clone())
                .unwrap_or_default();
            let owner = task.lease_owner.clone().unwrap_or(worker_id.into());
            client
                .fail_activity_task_with_failure(
                    &task.task_id,
                    &attempt,
                    &owner,
                    json!({"type": "ledger.limit_exceeded", "message": "The ledger limit was exceeded",
                        "non_retryable": true, "causes": [{"type": " ", "message": "blank type"}]}),
                )
                .await?
        }
        _ => return Err(Error::WorkerLoop("unknown adapter command".into())),
    };
    println!("{result}");
    Ok(())
}
