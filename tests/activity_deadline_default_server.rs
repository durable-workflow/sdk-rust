//! A remote activity scheduled without any timeout gets the namespace's default
//! start-to-close deadline from Native (durable-workflow/.github#528).
use durable_workflow::{
    json, ActivityOptions, Client, Worker, WorkflowHistoryOptions, WorkflowResultOptions,
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires isolated published Server"]
async fn an_activity_without_timeouts_records_the_namespace_default_deadline() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let queue = format!("rust-deadline-default-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(format!("{queue}-worker"))
        .poll_timeout(Duration::from_millis(10));
    worker.register_activity("deadline.default", |_ctx, input| async move {
        Ok(input[0].clone())
    });
    let activity_queue = queue.clone();
    worker.register_workflow("tests.activity-deadline-default", move |ctx, _| {
        let activity_queue = activity_queue.clone();
        async move {
            // No start-to-close, schedule-to-close or heartbeat timeout.
            ctx.activity_with_options(
                "deadline.default",
                ActivityOptions::new().task_queue(&activity_queue),
                json!(["done"]),
            )
            .await
        }
    });
    worker.register().await.unwrap();
    let handle = client
        .start_workflow("tests.activity-deadline-default", &queue, &queue, json!([]))
        .await
        .unwrap();
    let watch = handle.clone();
    tokio::time::timeout(
        Duration::from_secs(60),
        worker.run_until(async move {
            while !watch.describe().await.unwrap().is_terminal() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }),
    )
    .await
    .expect("the activity must complete")
    .unwrap();
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!("done")
    );

    let history = client
        .get_workflow_history(
            &handle.workflow_id,
            handle.run_id.as_deref().unwrap(),
            WorkflowHistoryOptions::default(),
        )
        .await
        .unwrap();
    let scheduled: Vec<_> = history
        .events
        .iter()
        .filter(|event| event.event_type == "ActivityScheduled")
        .collect();
    assert_eq!(scheduled.len(), 1);
    // The default namespace keeps Native's 3,600-second default.
    assert_eq!(
        scheduled[0].payload["activity"]["namespace_start_to_close_timeout_seconds"],
        json!(3600)
    );
    println!("activity deadline default passed: namespace_start_to_close_timeout_seconds=3600");
}
