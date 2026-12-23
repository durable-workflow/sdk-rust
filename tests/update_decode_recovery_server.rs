//! Shared update argument and replay acceptance against an isolated published Native runtime.
//! Use the local_activity_server runtime variables. An installed consumer also
//! copies fixtures/update-argument-decode-recovery-v1.json.

use durable_workflow::{json, AvroValue, Client, Error, Value, Worker, WorkflowResultOptions};
use std::{collections::BTreeMap, time::Duration};

const WORKFLOW: &str = "cases.update-decode-recovery";
const QUEUE_PREFIX: &str = "rust-update-decode";

fn worker(client: &Client, queue: &str, fixture: &Value, register_updates: bool) -> Worker {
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
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(100));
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
    if register_updates {
        worker.register_update_avro_value(WORKFLOW, bad, |_, arguments| async move {
            arguments
                .deserialize::<Vec<BTreeMap<String, BTreeMap<String, i64>>>>()
                .map_err(|_| Error::UpdateArgumentDecode)?;
            Ok(AvroValue::Null)
        });
        worker.register_update_avro_value(WORKFLOW, recorded, move |_, arguments| {
            let field = field.clone();
            async move {
                let fields = arguments
                    .deserialize::<Vec<BTreeMap<String, i64>>>()
                    .map_err(|_| Error::UpdateArgumentDecode)?;
                Ok(AvroValue::Long(fields[0][&field]))
            }
        });
    }
    worker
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
async fn published_native_settles_bad_input_and_replays_committed_update_history() {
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
    let initial = worker(&client, &name, &fixture, true);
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

    // Cold replay consumes the committed arguments without an update callback.
    let replacement = worker(&client, &name, &fixture, false);
    replacement.register().await.unwrap();
    next_task(&replacement).await;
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
    // The Server applies every update before the task that answers it.
    let update = [
        "UpdateAccepted",
        "UpdateApplied",
        "MessageCursorAdvanced",
        "UpdateCompleted",
    ];
    let expected = [
        &["StartAccepted", "WorkflowStarted", "TimerScheduled"][..],
        &update,
        &update,
        &["TimerFired", "WorkflowCompleted"],
    ]
    .concat();
    assert_eq!(observed, expected);
}
