//! Condition waits that were satisfied when first evaluated replay after a
//! worker replacement, against an isolated published Server.
//!
//! `CONDITION_REPLAY_STOP_AFTER_FIRST_WORKER=1` stops after the first Worker
//! and prints the run; `CONDITION_REPLAY_RESUME=<workflow_id>,<run_id>,<queue>`
//! skips to the replacement Worker. Together they replay a history that
//! another SDK build recorded.
use durable_workflow::{
    json,
    testing::{WorkflowEnvironment, WorkflowHistory},
    wait_condition, Client, Value, Worker, WorkflowResultOptions,
};
use std::time::Duration;

const WORKFLOW: &str = "condition-immediate-replay";

fn client() -> Client {
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

/// A fresh Worker with its own Client, as a replacement process would build.
fn worker(queue: &str) -> Worker {
    let mut worker = Worker::new(client(), queue).poll_timeout(Duration::from_millis(10));
    worker.register_workflow(WORKFLOW, |ctx, _| async move {
        // The approval arrives while the timer runs, so the next two waits are
        // satisfied when first evaluated and record no command.
        ctx.sleep(Duration::from_secs(1)).await?;
        let approved = wait_condition!(ctx, "approved", {
            let reads = ctx.clone();
            move || Ok(!reads.signals("approve")?.is_empty())
        })
        .await?;
        let captured: String = ctx.side_effect(|| "captured".to_string())?;
        let ready = wait_condition!(ctx, "ready", {
            let reads = ctx.clone();
            move || Ok(!reads.signals("approve")?.is_empty())
        })
        .await?;
        let shipped = wait_condition!(ctx, "shipped", {
            let reads = ctx.clone();
            move || Ok(!reads.signals("ship")?.is_empty())
        })
        .await?;
        Ok(json!([approved, captured, ready, shipped]))
    });
    worker
        .declare_workflow_signals(WORKFLOW, &["approve", "ship"])
        .unwrap();
    worker
}

fn condition_waits(export: &Value) -> Vec<&Value> {
    export["history_events"]
        .as_array()
        .into_iter()
        .flatten()
        // Exports name the event type `type`; worker tasks name it `event_type`.
        .filter(|event| {
            event["type"] == "ConditionWaitOpened" || event["event_type"] == "ConditionWaitOpened"
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires isolated published Server"]
async fn immediately_satisfied_conditions_replay_after_worker_replacement() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let client = client();
    let (workflow_id, run_id, queue) = match std::env::var("CONDITION_REPLAY_RESUME") {
        Ok(resume) => {
            let parts: Vec<_> = resume.split(',').map(str::to_string).collect();
            let [workflow_id, run_id, queue] = <[String; 3]>::try_from(parts).unwrap();
            (workflow_id, run_id, queue)
        }
        Err(_) => {
            let queue = format!("rust-condition-replay-{}", durable_workflow::Uuid::new_v4());
            let first_worker = worker(&queue);
            first_worker.register().await.unwrap();
            let handle = client
                .start_workflow(WORKFLOW, &queue, &queue, json!([]))
                .await
                .unwrap();
            let run_id = handle.run_id.clone().unwrap();
            handle.signal("approve", json!(["Ada"])).await.unwrap();

            // The first Worker runs until `shipped` opens the run's only wait.
            let watcher = client.clone();
            let (watched_id, watched_run) = (handle.workflow_id.clone(), run_id.clone());
            tokio::time::timeout(
                Duration::from_secs(45),
                first_worker.run_until(async move {
                    loop {
                        let export = watcher
                            .export_workflow_history(&watched_id, &watched_run)
                            .await
                            .unwrap();
                        if !condition_waits(&export).is_empty() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }),
            )
            .await
            .unwrap()
            .unwrap();
            drop(first_worker);
            if std::env::var("CONDITION_REPLAY_STOP_AFTER_FIRST_WORKER").as_deref() == Ok("1") {
                println!("RECORDED: {},{},{}", handle.workflow_id, run_id, queue);
                return;
            }
            (handle.workflow_id, run_id, queue)
        }
    };

    // The ship signal arrives while no Worker runs. The replacement replays the
    // whole history from the start, through both unrecorded waits.
    let handle = client.workflow_handle(workflow_id.clone(), Some(run_id.clone()));
    handle.signal("ship", json!(["now"])).await.unwrap();
    let replacement = worker(&queue);
    replacement.register().await.unwrap();
    let watcher = handle.clone();
    tokio::time::timeout(
        Duration::from_secs(45),
        replacement.run_until(async move {
            loop {
                if watcher.describe().await.unwrap().is_terminal() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!(["satisfied", "captured", "satisfied", "satisfied"])
    );

    let export = client
        .export_workflow_history(&workflow_id, &run_id)
        .await
        .unwrap();
    assert_eq!(condition_waits(&export).len(), 1, "{export}");
    let history = WorkflowHistory::from_export(export).unwrap();
    let report = WorkflowEnvironment::from_worker(worker(&queue))
        .replay(&history)
        .unwrap();
    assert!(report.completed);
    println!(
        "PASS: two conditions satisfied without a command replayed before a side effect and a \
         recorded wait across a worker replacement; the export replayed offline"
    );
}
