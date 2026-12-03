#![cfg(feature = "payload-protection")]

//! Committed protected signal replay with a worker that lacks a rotated read key.

use durable_workflow::interceptors::{
    InterceptorFuture, WorkflowTaskInterceptorContext, WorkflowTaskNext, WorkflowTaskOutcome,
};
use durable_workflow::payload_protection::PayloadProtection;
use durable_workflow::{
    json, wait_condition, Client, Error, Result, Value, Worker, WorkerInterceptor, WorkflowHandle,
    WorkflowResultOptions,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const WORKFLOW: &str = "signal-replay-recovery";
const SIGNAL: &str = "adjust";

fn client_builder() -> durable_workflow::ClientBuilder {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
}

fn protected_client(reads_rotated_key: bool, writer: &str) -> Client {
    let mut keys = vec![("initial".into(), [11; 32])];
    if reads_rotated_key {
        keys.push(("rotated".into(), [23; 32]));
    }
    client_builder()
        .payload_protection(Arc::new(
            PayloadProtection::new(keys, Some(writer.into())).unwrap(),
        ))
        .build()
        .unwrap()
}

#[derive(Clone, Default)]
struct ReplayFault(Arc<Mutex<Option<(String, String)>>>);

impl WorkerInterceptor for ReplayFault {
    fn execute_workflow_task<'a>(
        &'a self,
        context: &'a WorkflowTaskInterceptorContext,
        next: WorkflowTaskNext<'a>,
    ) -> InterceptorFuture<'a, Result<WorkflowTaskOutcome>> {
        Box::pin(async move {
            let result = next.run().await;
            if let Err(Error::WorkflowTaskFailed(failure)) = &result {
                *self.0.lock().unwrap() = Some((
                    context.run_id().unwrap().to_owned(),
                    failure.debug().to_owned(),
                ));
            }
            result
        })
    }
}

fn worker(client: Client, queue: &str, faults: ReplayFault) -> Worker {
    let mut worker = Worker::new(client, queue)
        .poll_timeout(Duration::from_millis(100))
        .interceptor(faults);
    worker.register_workflow(WORKFLOW, |context, _| async move {
        wait_condition!(
            context,
            "ready",
            timeout: Duration::from_secs(12),
            {
                let reads = context.clone();
                move || {
                    Ok(reads
                        .signals(SIGNAL)?
                        .iter()
                        .any(|args| args.first().is_some_and(|arg| arg["Ready"] == true)))
                }
            }
        )
        .await?;
        Ok(json!(context.signals(SIGNAL)?))
    });
    worker
        .declare_workflow_signals(WORKFLOW, &[SIGNAL])
        .unwrap();
    worker
}

fn events(history: &Value) -> &[Value] {
    history["history_events"].as_array().unwrap()
}

async fn wait_for_opened_conditions(
    inspector: &Client,
    handle: &WorkflowHandle,
    required: usize,
) -> Value {
    tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            let history = inspector
                .export_workflow_history(&handle.workflow_id, handle.run_id.as_deref().unwrap())
                .await
                .unwrap();
            if events(&history)
                .iter()
                .filter(|event| event["type"] == "ConditionWaitOpened")
                .count()
                >= required
            {
                break history;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("the expected condition wake and reopen must be recorded")
}

#[tokio::test]
#[ignore = "requires an isolated published Native Server"]
async fn protected_signal_replay_recovers_the_original_run_after_a_key_mismatch() {
    let queue = format!("{WORKFLOW}-{}", durable_workflow::Uuid::new_v4());
    let initial = protected_client(true, "initial");
    let publisher = protected_client(true, "rotated");
    let inspector = client_builder().build().unwrap();
    let initial_worker = worker(initial.clone(), &queue, ReplayFault::default());
    initial_worker.register().await.unwrap();
    let handle = initial
        .start_workflow(WORKFLOW, &queue, &queue, json!([]))
        .await
        .unwrap();
    let run_id = handle.run_id.as_deref().unwrap();

    let (stop, stopped) = tokio::sync::oneshot::channel();
    let initial_run = tokio::spawn(async move {
        initial_worker
            .run_until(async move { stopped.await.unwrap() })
            .await
            .unwrap();
    });
    wait_for_opened_conditions(&inspector, &handle, 1).await;
    publisher
        .workflow_handle(&handle.workflow_id, Some(run_id.to_owned()))
        .signal_selected_run(SIGNAL, json!([{"Ready":false}]))
        .await
        .unwrap();
    let reopened = wait_for_opened_conditions(&inspector, &handle, 2).await;
    stop.send(()).unwrap();
    initial_run.await.unwrap();
    let recorded_signal = events(&reopened)
        .iter()
        .find(|event| {
            event["type"] == "SignalReceived" && event["payload"]["signal_name"] == SIGNAL
        })
        .unwrap();
    let sequence = recorded_signal["sequence"].as_u64().unwrap();

    let faults = ReplayFault::default();
    let incompatible = worker(protected_client(false, "initial"), &queue, faults.clone());
    incompatible.register().await.unwrap();
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            incompatible.run_once().await.unwrap();
            if faults.0.lock().unwrap().is_some() {
                break;
            }
        }
    })
    .await
    .expect("the reopened condition's timer must wake the incompatible worker");
    let (faulted_run, report) = faults.0.lock().unwrap().take().unwrap();
    assert_eq!(faulted_run, run_id);
    assert!(report.contains(&format!(
        "SignalReplayFault {{ sequence: Some({sequence}) }}"
    )));
    assert!(!handle.describe().await.unwrap().is_terminal());
    drop(incompatible);

    let compatible = worker(
        protected_client(true, "initial"),
        &queue,
        ReplayFault::default(),
    );
    compatible.register().await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(25),
        compatible.run_until(async {
            while !handle.describe().await.unwrap().is_terminal() {
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }),
    )
    .await
    .expect("a worker with the key must finish the original run")
    .unwrap();
    let result = handle
        .result(WorkflowResultOptions::default())
        .await
        .unwrap();
    assert_eq!(result, json!([[{"Ready":false}]]));
}
