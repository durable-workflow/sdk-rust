//! Started conditions that the workflow makes true, against a live Server.
use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{json, Client, Value, Worker, WorkflowResultOptions};
use std::time::Duration;

mod started_conditions_support;
use started_conditions_support::{register, FORMS, WORKFLOW_TYPE};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_started_condition_ends_when_the_workflow_makes_it_true() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok())
        .build()
        .unwrap();
    let queue = format!("started-conditions-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue);
    register(&mut worker);
    let mut wrong = Vec::new();
    let checks = async {
        let mut runs = Vec::new();
        let forms = FORMS.map(|(form, wanted)| (WORKFLOW_TYPE, form, json!(wanted)));
        let cancelled = ("in-a-cancelled-scope", "in a cancelled scope", json!(true));
        for (workflow, form, wanted) in forms.into_iter().chain([cancelled]) {
            let id = format!("{}-{queue}", form.replace([' ', ','], "-"));
            let run = client
                .start_workflow(workflow, &queue, &id, json!([form]))
                .await
                .unwrap();
            runs.push((form, wanted, id, run));
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        for (form, _, _, run) in &runs {
            if *form == "signal" {
                run.signal("go", json!([])).await.unwrap();
            }
        }
        for (form, wanted, id, run) in runs {
            let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(20));
            let result = run.result(limit).await.ok();
            let run_id = run.run_id.as_deref().unwrap();
            let export = client.export_workflow_history(&id, run_id).await.unwrap();
            let events = export["history_events"].as_array().unwrap();
            let kinds: Vec<_> = events.iter().map(|event| event["type"].clone()).collect();
            let mut offline = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
            register(&mut offline);
            let replay = WorkflowEnvironment::from_worker(offline)
                .replay(&WorkflowHistory::from_export(export).unwrap());
            println!("{form}: {result:?}: {}", Value::from(kinds));
            // History doesn't have the error, so a finished run has none to replay.
            let replays = form.contains("fails") || replay.as_ref().is_ok_and(|it| it.completed);
            if result != Some(wanted) || !replays {
                wrong.push(format!("{form}: {result:?}, {replay:?}"));
            }
        }
    };
    worker.run_until(checks).await.unwrap();
    assert!(wrong.is_empty(), "{wrong:#?}");
}
