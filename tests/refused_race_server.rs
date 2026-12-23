//! A race whose condition a signal left false goes on: its time limit stays
//! (sdk-rust#702), and a cancellation still gets through (sdk-rust#701).
use durable_workflow::{json, Client, CooperativeCancellationOptions, Value, Worker};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod refused_race;
use refused_race::{register, WORKFLOW_TYPE};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Native Server 3.67.0 or later"]
async fn a_signal_that_leaves_a_condition_false_changes_nothing() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let queue = format!("refused-race-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue).cooperative_cancellation(true);
    register(&mut worker);
    let released = Arc::new(Mutex::new(Vec::new()));
    let record = released.clone();
    worker.register_activity("release", move |_, input: Value| {
        record.lock().unwrap().push(input[0].clone());
        async { Ok(json!("released")) }
    });
    let running = tokio::spawn(async move { worker.run().await });

    let mut cases = tokio::task::JoinSet::new();
    for (kind, refusals) in [
        ("limit", 1),
        ("limit", 3),
        ("race", 0),
        ("race", 1),
        ("race", 3),
        ("join", 1),
        ("join", 3),
    ] {
        let (client, queue) = (client.clone(), queue.clone());
        cases.spawn(async move {
            let id = format!("{queue}-{kind}-{refusals}");
            let run = client
                .start_workflow(WORKFLOW_TYPE, &queue, &id, json!([kind, id]))
                .await
                .unwrap();
            let started = Instant::now();
            for _ in 0..refusals {
                tokio::time::sleep(Duration::from_secs(2)).await;
                client
                    .signal_workflow(&id, "approve", json!([false]))
                    .await
                    .unwrap();
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
            if kind != "limit" {
                assert_eq!(
                    run.describe().await.unwrap().status.unwrap(),
                    "waiting",
                    "{id}"
                );
                client
                    .request_workflow_cancellation(
                        &id,
                        CooperativeCancellationOptions::new().cleanup_timeout_seconds(20),
                    )
                    .await
                    .unwrap();
            }
            let status = loop {
                let status = run.describe().await.unwrap().status.unwrap();
                if ["completed", "cancelled", "failed"].contains(&status.as_str()) {
                    break status;
                }
                assert!(
                    started.elapsed() < Duration::from_secs(60),
                    "{id} stands still"
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            };
            println!("{id}: {status} after {:?}", started.elapsed());
            (kind, status, started.elapsed(), id)
        });
    }
    while let Some(case) = cases.join_next().await {
        let (kind, status, elapsed, id) = case.unwrap();
        if kind == "limit" {
            assert_eq!(status, "completed");
            assert!(elapsed < Duration::from_secs(11), "{elapsed:?}");
        } else {
            assert_eq!(status, "cancelled", "{id}");
            assert!(
                released.lock().unwrap().contains(&json!(id)),
                "{id} didn't clean up"
            );
        }
    }
    running.abort();
}
