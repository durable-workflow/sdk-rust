//! Shared update argument and replay acceptance against an isolated published Native runtime.
//! Use the local_activity_server runtime variables. An installed consumer also
//! copies fixtures/update-argument-decode-recovery-v1.json.

use durable_workflow::interceptors::{
    InterceptorFuture, WorkflowTaskInterceptorContext, WorkflowTaskNext, WorkflowTaskOutcome,
};
use durable_workflow::{
    json, AvroValue, Client, Error, Result, Value, Worker, WorkerInterceptor, WorkflowResultOptions,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

const WORKFLOW: &str = "cases.update-decode-recovery";
const QUEUE_PREFIX: &str = "rust-update-decode";

#[derive(Clone, Copy)]
enum Handlers {
    Compatible,
    Incompatible,
    Missing,
}

#[derive(Clone, Default)]
struct Faults(Arc<Mutex<Vec<(String, String, String)>>>);

impl WorkerInterceptor for Faults {
    fn execute_workflow_task<'a>(
        &'a self,
        context: &'a WorkflowTaskInterceptorContext,
        next: WorkflowTaskNext<'a>,
    ) -> InterceptorFuture<'a, Result<WorkflowTaskOutcome>> {
        Box::pin(async move {
            let result = next.run().await;
            if let Err(Error::WorkflowTaskFailed(failure)) = &result {
                self.0.lock().unwrap().push((
                    context.task_id().to_owned(),
                    context.run_id().unwrap_or_default().to_owned(),
                    failure.debug().to_owned(),
                ));
            }
            result
        })
    }
}

fn worker(client: &Client, queue: &str, fixture: &Value, handlers: Handlers) -> (Worker, Faults) {
    let faults = Faults::default();
    let delay = Duration::from_secs(fixture["input"]["timer_delay_seconds"].as_u64().unwrap());
    let recorded = fixture["input"]["committed_update"]
        .as_str()
        .unwrap()
        .to_owned();
    let bad = fixture["input"]["bad_input_update"]
        .as_str()
        .unwrap()
        .to_owned();
    let field = fixture["input"]["argument_field"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut worker = Worker::new(client.clone(), queue)
        .poll_timeout(Duration::from_millis(100))
        .interceptor(faults.clone());
    worker.register_workflow(WORKFLOW, {
        let recorded = recorded.clone();
        let field = field.clone();
        move |context, _| {
            let recorded = recorded.clone();
            let field = field.clone();
            async move {
                context.sleep(delay).await?;
                let updates = context.updates_avro_value(&recorded)?;
                assert_eq!(updates.len(), 1);
                let AvroValue::Map(fields) = &updates[0][0] else {
                    panic!("the recorded update must retain its argument record");
                };
                let AvroValue::Long(value) = &fields[&field] else {
                    panic!("the recovered result must retain its Avro long");
                };
                Ok(json!(value))
            }
        }
    });
    if matches!(handlers, Handlers::Compatible) {
        worker.register_update_avro_value(WORKFLOW, bad, |_, arguments| async move {
            arguments
                .deserialize::<Vec<BTreeMap<String, BTreeMap<String, i64>>>>()
                .map_err(|_| Error::UpdateArgumentDecode)?;
            Ok(AvroValue::Null)
        });
    }
    if !matches!(handlers, Handlers::Missing) {
        worker.register_update_avro_value(WORKFLOW, recorded, move |_, arguments| {
            let field = field.clone();
            async move {
                if matches!(handlers, Handlers::Incompatible) {
                    arguments
                        .deserialize::<Vec<BTreeMap<String, BTreeMap<String, i64>>>>()
                        .map_err(|_| Error::UpdateArgumentDecode)?;
                    return Ok(AvroValue::Null);
                }
                let fields = arguments
                    .deserialize::<Vec<BTreeMap<String, i64>>>()
                    .map_err(|_| Error::UpdateArgumentDecode)?;
                Ok(AvroValue::Long(fields[0][&field]))
            }
        });
    }
    (worker, faults)
}

fn events(history: &Value) -> &[Value] {
    history["history_events"].as_array().unwrap()
}

async fn next_task(worker: &Worker) {
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            if worker.run_once().await.unwrap() != 0 {
                break;
            }
        }
    })
    .await
    .expect("worker must receive a workflow task");
}

#[tokio::test]
#[ignore = "requires an isolated published Native Server"]
async fn published_native_replays_update_argument_failures_and_resumes_the_same_run() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/update-argument-decode-recovery-v1.json"
    ))
    .unwrap();
    let name = format!("{QUEUE_PREFIX}-{}", durable_workflow::Uuid::new_v4());
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let (initial, initial_faults) = worker(&client, &name, &fixture, Handlers::Compatible);
    initial.register().await.unwrap();
    let handle = client
        .start_workflow(WORKFLOW, &name, &name, json!([]))
        .await
        .unwrap();
    let run_id = handle.run_id.as_deref().unwrap();
    next_task(&initial).await;

    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let initial_run = tokio::spawn(async move {
        initial
            .run_until(async move {
                let _ = stopped.await;
            })
            .await
    });
    let field = fixture["input"]["argument_field"].as_str().unwrap();
    let input = [BTreeMap::from([(field, i64::MAX)])];
    let bad = fixture["input"]["bad_input_update"].as_str().unwrap();
    let refused = client
        .update_workflow_receipt(&name, bad, input.clone(), Some("bad-input"))
        .await
        .expect_err("the bad update must fail independently of its workflow run")
        .update_execution_failure()
        .expect("the Server must return a typed failure receipt");
    assert_eq!(
        refused.body["update_status"],
        fixture["expected"]["claimed_input"]["update_status"]
    );
    assert_eq!(refused.run_id, run_id);
    let recorded = fixture["input"]["committed_update"].as_str().unwrap();
    let result = client
        .update_workflow_avro_value(&name, recorded, input, Some("recorded-input"))
        .await
        .unwrap();
    assert_eq!(result, AvroValue::Long(i64::MAX));
    shutdown.send(()).unwrap();
    initial_run.await.unwrap().unwrap();
    assert!(initial_faults.0.lock().unwrap().is_empty());

    let accepted_history = client.export_workflow_history(&name, run_id).await.unwrap();
    assert!(!events(&accepted_history)
        .iter()
        .any(|event| event["type"] == "TimerFired"));
    let refused_update = events(&accepted_history)
        .iter()
        .find(|event| {
            event["type"] == "UpdateCompleted" && event["payload"]["update_id"] == refused.update_id
        })
        .expect("the refused update is recorded");
    assert_eq!(
        refused_update["payload"]["exception_type"],
        fixture["expected"]["claimed_input"]["exception_type"]
    );
    assert_eq!(
        refused_update["payload"]["message"],
        "The worker could not decode the update arguments."
    );

    for (mode, fixture_key) in [
        (Handlers::Incompatible, "committed_history"),
        (Handlers::Missing, "missing_handler"),
    ] {
        let (replacement, faults) = worker(&client, &name, &fixture, mode);
        replacement.register().await.unwrap();
        next_task(&replacement).await;
        let faults = faults.0.lock().unwrap();
        assert_eq!(faults.len(), 1);
        assert!(!faults[0].0.is_empty());
        assert_eq!(faults[0].1, run_id);
        let failure = &fixture["expected"][fixture_key]["failure"];
        assert!(
            faults[0].2.contains(failure["reason"].as_str().unwrap()),
            "{:?}",
            faults[0]
        );
        assert!(faults[0]
            .2
            .contains(&format!("sequence: Some({})", failure["sequence"])));
        drop(faults);
        assert!(!client
            .describe_workflow_run(&name, run_id)
            .await
            .unwrap()
            .is_terminal());
    }

    let (compatible, recovered_faults) = worker(&client, &name, &fixture, Handlers::Compatible);
    compatible.register().await.unwrap();
    next_task(&compatible).await;
    assert!(recovered_faults.0.lock().unwrap().is_empty());
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!(i64::MAX)
    );
    let after = client.export_workflow_history(&name, run_id).await.unwrap();
    let observed: Vec<_> = events(&after)
        .iter()
        .map(|event| event["type"].clone())
        .collect();
    assert_eq!(json!(observed), fixture["expected"]["recovery"]["history"]);
}
