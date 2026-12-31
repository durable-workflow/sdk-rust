use durable_workflow::{
    decode_avro_value, json,
    testing::{WorkflowEnvironment, WorkflowHistory},
    AvroValue, ChildWorkflowOptions, Client, ConditionWaitOptions, Error, PayloadEnvelope,
    ReplayFailure, Result, Value, Worker, WorkflowContext,
};
use std::{
    env, fs,
    sync::{Arc, Mutex},
    time::Duration,
};

const QUEUE: &str = "cross-release-replay";
const ECHO: &str = "release-replay.echo";
const FAILING_CHILD: &str = "release-replay.failing-child";
const SECOND: &str = "release-replay.second";
const AFTER_CHECKPOINT: &str = "release-replay.after-checkpoint";

const FAMILIES: [&str; 7] = [
    "single-activity",
    "signal-wait",
    "condition-timeout",
    "update-wait",
    "version-marker",
    "saga-compensation",
    "reorder-after-restart",
];

type OfflineActivity = Arc<Mutex<Option<Value>>>;

async fn run_family(
    family: &str,
    ctx: &WorkflowContext,
    control_result: Option<Value>,
    offline_activity: Option<OfflineActivity>,
) -> Result<Value> {
    let outcome = match family {
        "single-activity" => ctx.activity(ECHO, json!(["activity-result"])).await?,
        "signal-wait" => json!(ctx.wait_signal("input").await?),
        "condition-timeout" => {
            let result = ctx
                .wait_condition(
                    ConditionWaitOptions::new("timeout", "fixed-false-v1")
                        .timeout(Duration::from_secs(1)),
                    || Ok(false),
                )
                .await?;
            json!(result)
        }
        "update-wait" => {
            let observer = ctx.clone();
            ctx.wait_condition(
                ConditionWaitOptions::new("until-update", "update-observed-v1"),
                move || Ok(!observer.updates("record")?.is_empty()),
            )
            .await?;
            json!(ctx.updates("record")?)
        }
        "version-marker" => json!(ctx.get_version("release-replay", 1, 2)?),
        "saga-compensation" => {
            let child = ctx
                .start_child_workflow(FAILING_CHILD, ChildWorkflowOptions::new(QUEUE), ())
                .await;
            if !matches!(child, Err(Error::ChildWorkflowFailed(_))) {
                return Err(Error::WorkerLoop("expected the failed child".to_owned()));
            }
            ctx.activity(ECHO, json!(["compensated"])).await?
        }
        "reorder-after-restart" => {
            let first = ctx.activity(ECHO, json!(["first"])).await?;
            // The restarted specimen observes the second recorded completion at
            // the first call. The Native history and worker transport stay intact.
            let inject = control_result.is_some();
            let first = control_result.unwrap_or(first);
            if first == "first" {
                ctx.activity(SECOND, json!(["second"])).await?
            } else {
                let timer = ctx.sleep(Duration::from_secs(1)).await;
                if inject {
                    if let Err(Error::NonDeterministicReplay(failure)) = &timer {
                        println!("control {}", failure_record(failure));
                    }
                }
                timer?;
                first
            }
        }
        _ => {
            return Err(Error::WorkerLoop(
                "unknown replay fixture family".to_owned(),
            ))
        }
    };
    ctx.wait_signal("resume").await?;
    let arguments = json!([outcome]);
    if let Some(observation) = offline_activity {
        *observation.lock().expect("fixture observation lock") = Some(json!({
            "activity_type": AFTER_CHECKPOINT,
            "arguments": PayloadEnvelope::avro(&arguments)?,
        }));
    }
    let outcome = ctx.activity(AFTER_CHECKPOINT, arguments).await?;
    Ok(json!({"outcome": outcome}))
}

/// This file is built with the release before, too. Version 6.20.0 takes all signals of a workflow in one call, and 6.21.0
/// one signal per call. A method of `Worker` itself comes before one of a trait. Delete both traits after 6.21.0.
trait Since {
    fn declare_workflow_signals(&mut self, workflow: &str, signals: &[&str]) -> Result<()>;
}

impl Since for Worker {
    fn declare_workflow_signals(&mut self, workflow: &str, signals: &[&str]) -> Result<()> {
        signals
            .iter()
            .try_for_each(|signal| self.declare_workflow_signal::<Vec<Value>>(workflow, signal))
    }
}

#[allow(dead_code)]
trait Before {
    fn declare_workflow_signal<T>(&mut self, _: &str, _: &str) -> Result<()> {
        unreachable!("6.20.0 declares all signals in one call")
    }
}

impl Before for Worker {}

fn configured_worker(
    client: Client,
    control_result: Option<Value>,
    offline_activity: Option<OfflineActivity>,
) -> Worker {
    let mut worker = Worker::new(client, QUEUE).poll_timeout(Duration::from_secs(1));
    for activity in [ECHO, SECOND, AFTER_CHECKPOINT] {
        worker.register_activity(activity, |_, args| async move { Ok(args[0].clone()) });
    }
    worker.register_workflow(FAILING_CHILD, |_, _| async {
        Err(Error::WorkerLoop("fixture child failure".to_owned()))
    });
    for family in FAMILIES {
        let control_result = control_result.clone();
        let offline_activity = offline_activity.clone();
        worker.register_workflow(family, move |ctx, _| {
            let control_result = control_result.clone();
            let offline_activity = offline_activity.clone();
            async move { run_family(family, &ctx, control_result, offline_activity).await }
        });
        let signals: &[&str] = match family {
            "signal-wait" => &["input", "resume"],
            _ => &["resume"],
        };
        worker
            .declare_workflow_signals(family, signals)
            .expect("valid fixture signal declarations");
    }
    worker.register_update("update-wait", "record", |_, args| async move { Ok(args) });
    worker
}

fn failure_record(failure: &ReplayFailure) -> Value {
    json!({
        "reason": failure.reason, "sequence": failure.sequence,
        "expected": failure.expected, "actual": failure.actual,
    })
}

fn control_result() -> Result<Option<Value>> {
    let Some(path) = env::var_os("DW_REPLAY_CONTROL_RESULT") else {
        return Ok(None);
    };
    let bytes = fs::read(path).expect("read synthetic fixture completion");
    let envelope: PayloadEnvelope =
        serde_json::from_slice(&bytes).expect("parse fixture completion");
    match decode_avro_value(&envelope)? {
        AvroValue::String(value) if value == "second" => Ok(Some(json!(value))),
        _ => Err(Error::WorkerLoop(
            "unexpected synthetic fixture completion".to_owned(),
        )),
    }
}

fn live_client() -> Result<Client> {
    let endpoint = env::var("DW_REPLAY_ENDPOINT").expect("isolated Native endpoint");
    let token = fs::read_to_string(env::var("DW_REPLAY_TOKEN_FILE").expect("local token file"))
        .expect("read fixture token");
    Client::builder(endpoint)
        .token(Some(token.trim().to_owned()))
        .build()
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let result = match args.as_slice() {
        [command] if command == "worker" => {
            let worker = configured_worker(live_client()?, control_result()?, None).worker_id(
                env::var("DW_REPLAY_WORKER_ID").expect("unique fixture worker identity"),
            );
            worker.register().await?;
            println!("registered");
            let mut stop =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("register SIGTERM");
            worker
                .run_until(async {
                    stop.recv().await;
                })
                .await?;
            return Ok(());
        }
        [command, family, workflow] if command == "start" => {
            let handle = live_client()?
                .start_workflow(family, QUEUE, workflow, ())
                .await?;
            json!({"workflow_id": handle.workflow_id, "run_id": handle.run_id})
        }
        [command, workflow, run] if command == "export" => {
            live_client()?
                .export_workflow_history(workflow, run)
                .await?
        }
        [command, workflow, run, name] if command == "signal" => {
            live_client()?
                .signal_workflow_run(workflow, run, name, json!(["signal-result"]))
                .await?
        }
        [command, workflow] if command == "update" => {
            live_client()?
                .update_workflow(workflow, "record", json!(["update-result"]), None)
                .await?
        }
        [command, path] if command == "replay" => {
            let export: Value =
                serde_json::from_slice(&fs::read(path).expect("read retained export"))
                    .expect("parse retained export");
            let history = if export["schema"] == "durable-workflow.cross-release-replay-control.v1"
            {
                WorkflowHistory::from_history(
                    "reorder-after-restart",
                    (),
                    export["history_events"].clone(),
                )?
            } else {
                WorkflowHistory::from_export(export)?
            };
            let client = Client::builder("http://127.0.0.1:1").build()?;
            let activity = OfflineActivity::default();
            let env = WorkflowEnvironment::from_worker(configured_worker(
                client,
                None,
                Some(activity.clone()),
            ));
            match env.replay(&history) {
                Ok(report) => json!({
                    "completed": report.completed, "commands": report.commands,
                    "after_checkpoint_activity": *activity.lock().expect("fixture observation lock"),
                }),
                Err(Error::NonDeterministicReplay(failure)) => {
                    json!({"failure": failure_record(&failure)})
                }
                Err(error) => return Err(error),
            }
        }
        _ => {
            return Err(Error::WorkerLoop(
                "invalid replay fixture command".to_owned(),
            ))
        }
    };
    println!("{result}");
    Ok(())
}
