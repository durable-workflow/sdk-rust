//! A worker that is stopping keeps the tasks that it still runs, although another one is waiting.
//! The Server counts a worker as lost when it doesn't hear from it for a while. Set its
//! `DW_WORKER_STALE_AFTER_SECONDS` to 12 to see these cases fail without the worker's heartbeats.
use durable_workflow::{
    json, ActivityError, ActivityOptions, ActivityRetryPolicy, Client, Error, LocalActivityOptions,
    Uuid, Worker, WorkerSessionOptions, WorkflowResultOptions,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const LONG: Duration = Duration::from_secs(20);

fn worker(client: &Client, queue: &str, name: &str, ran: &Arc<Mutex<Vec<String>>>) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).worker_id(format!("{queue}-{name}"));
    let (ran, name) = (ran.clone(), name.to_owned());
    worker.register_activity("long", move |ctx, input| {
        let name = name.clone();
        ran.lock().unwrap().push(name.clone());
        async move {
            if input[0] != "between two attempts" {
                tokio::time::sleep(LONG).await;
            } else if ctx.attempt_number == 1 {
                return Err(ActivityError::new("NotYet", "not yet").into());
            }
            Ok(json!(name))
        }
    });
    let session = WorkerSessionOptions::new(format!("{queue}-session")).lease_seconds(10);
    worker.register_workflow("tests.long-step", move |ctx, input| {
        let session = session.clone();
        async move {
            ctx.sleep(Duration::from_secs(1)).await?;
            let form = input[0].as_str().unwrap();
            let once = ActivityRetryPolicy::new(1);
            let local = LocalActivityOptions::new();
            match form {
                "activity" | "in a session" => {
                    let options = ActivityOptions::new().retry_policy(once);
                    let call = ctx.activity_with_options("long", options, json!([form]));
                    match form {
                        "activity" => call.await,
                        _ => call.in_worker_session(session).await,
                    }
                }
                "between two attempts" => {
                    let twice = ActivityRetryPolicy::new(2).backoff_intervals([LONG]);
                    ctx.local_activity_with_options(
                        "long",
                        local.retry_policy(twice),
                        json!([form]),
                    )
                    .await
                }
                _ => {
                    let options = local.retry_policy(once);
                    ctx.local_activity_with_options("long", options, json!([form]))
                        .await
                }
            }
        }
    });
    worker
}

async fn check(form: &str) {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok())
        .build()
        .unwrap();
    let queue = format!("rust-stopping-{}", Uuid::new_v4());
    let ran = Arc::default();
    let (first, second) = (
        worker(&client, &queue, "first", &ran),
        worker(&client, &queue, "second", &ran),
    );
    let run = client
        .start_workflow("tests.long-step", &queue, &queue, json!([form]))
        .await
        .unwrap();
    let begun = || async {
        while ran.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let over = tokio::sync::watch::channel(false).0;
    let mut ended = over.subscribe();
    let first = first.run_until(async {
        begun().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let second = async {
        begun().await;
        second
            .run_until(async move {
                ended.wait_for(|ended| *ended).await.unwrap();
            })
            .await
    };
    let result = async {
        let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(60));
        let result: Result<_, Error> = run.result(limit).await;
        over.send_replace(true);
        result
    };
    let (first, second, result) = tokio::join!(first, second, result);
    let ran = ran.lock().unwrap();
    assert!(ran.iter().all(|name| name == "first"), "{form}: {ran:?}");
    let attempts = if form == "between two attempts" { 2 } else { 1 };
    assert_eq!(ran.len(), attempts, "{form}");
    assert_eq!(result.unwrap(), json!("first"), "{form}");
    first.unwrap();
    second.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_stopping_worker_keeps_its_tasks() {
    let forms = [
        "activity",
        "in a session",
        "local activity",
        "between two attempts",
    ];
    let checks = forms.map(|form| tokio::spawn(check(form)));
    let mut failed = Vec::new();
    for (form, ended) in forms.iter().zip(checks) {
        if ended.await.is_err() {
            failed.push(form);
        }
    }
    assert!(failed.is_empty(), "{failed:?}");
}
