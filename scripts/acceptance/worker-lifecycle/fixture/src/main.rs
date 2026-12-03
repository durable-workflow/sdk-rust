use durable_workflow::{
    json, ActivityError, ActivityOptions, ActivityRetryPolicy, CancellationPolicy, Client,
    CooperativeCancellationOptions, Error, Result, Worker,
};
use std::env;
use std::fs;
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};

const WORKFLOW: &str = "lifecycle.workflow";
const ACTIVITY: &str = "lifecycle.activity";

#[derive(Debug)]
struct FixtureFailure(ActivityError);

impl std::fmt::Display for FixtureFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("fixture application failure")
    }
}

impl std::error::Error for FixtureFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

async fn run_worker(
    client: Client,
    queue: &str,
    id: &str,
    mode: &str,
    control: &str,
) -> Result<()> {
    let mut shutdown = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    let mut worker = Worker::new(client, queue)
        .worker_id(id)
        .poll_timeout(Duration::from_secs(1))
        .max_concurrent_activity_tasks(1)
        .cooperative_cancellation(mode == "cancel" || mode == "cancel-driver");
    if matches!(mode, "driver" | "cancel-driver") {
        let cancel = mode == "cancel-driver";
        let queue = queue.to_owned();
        worker.register_workflow(WORKFLOW, move |ctx, _| {
            let queue = queue.clone();
            async move {
                let options = ActivityOptions::new()
                    .task_queue(queue)
                    .retry_policy(ActivityRetryPolicy::new(2).backoff_intervals([Duration::ZERO]));
                let options = if cancel {
                    options.cancellation_policy(CancellationPolicy::WaitCancellationCompleted)
                } else {
                    options
                };
                ctx.activity_with_options(ACTIVITY, options, ()).await
            }
        });
    } else {
        let hold = matches!(mode, "hold" | "cancel");
        let control = control.to_owned();
        let mode = mode.to_owned();
        worker.register_activity(ACTIVITY, move |ctx, _| {
            let control = control.clone();
            let mode = mode.clone();
            async move {
                let _stop = CallbackExit;
                println!(
                    "{}",
                    json!({
                        "stage": "callback_started",
                        "task_id": ctx.task_id,
                        "activity_id": ctx.activity_execution_id(),
                        "attempt_id": ctx.activity_attempt_id,
                        "number": ctx.attempt_number,
                        "owner": ctx.lease_owner,
                    })
                );
                while hold && !std::path::Path::new(&control).is_file() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                if mode == "failure" {
                    return Err(Error::activity_handler(Box::new(FixtureFailure(
                        ActivityError::new(
                            "ledger.period_closed",
                            "the statement period is closed",
                        )
                        .non_retryable(true),
                    ))));
                }
                Ok(json!("lifecycle-result"))
            }
        });
    }
    println!("{}", json!({"stage": "ready"}));
    worker
        .run_until(async move {
            shutdown.recv().await;
            println!("{}", json!({"stage": "drain_started"}));
        })
        .await
}

struct CallbackExit;

impl Drop for CallbackExit {
    fn drop(&mut self) {
        println!("{}", json!({"stage": "callback_stopped"}));
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let endpoint = env::var("DW_REPLAY_ENDPOINT").expect("isolated runtime endpoint");
    assert!(endpoint.starts_with("http://127.0.0.1:"));
    let token = fs::read_to_string(env::var("DW_REPLAY_TOKEN_FILE").expect("isolated token file"))
        .expect("isolated disposable credential");
    let client = Client::builder(endpoint).token(Some(token)).build()?;
    let args: Vec<String> = env::args().skip(1).collect();
    let result = match args.as_slice() {
        [verb, queue, id, mode, control] if verb == "worker" => {
            return run_worker(client, queue, id, mode, control).await;
        }
        [verb, queue, id] if verb == "start" => {
            let handle = client.start_workflow(WORKFLOW, queue, id, ()).await?;
            json!({"workflow_id": handle.workflow_id, "run_id": handle.run_id})
        }
        [verb, workflow_id, run_id] if verb == "export" => {
            client.export_workflow_history(workflow_id, run_id).await?
        }
        [verb, workflow_id, run_id] if verb == "cancel" => {
            let receipt = client
                .request_workflow_run_cancellation(
                    workflow_id,
                    run_id,
                    CooperativeCancellationOptions::default(),
                )
                .await?;
            json!({
                "run_id": receipt.run_id, "request_id": receipt.cancellation_request.request_id,
            })
        }
        [verb, task_id, attempt_id, owner] if verb == "status" => {
            client
                .activity_task_status(task_id, attempt_id, owner)
                .await?
        }
        _ => {
            return Err(Error::WorkerLoop(
                "invalid lifecycle fixture command".into(),
            ))
        }
    };
    println!("{result}");
    Ok(())
}
