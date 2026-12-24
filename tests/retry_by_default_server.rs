//! Activities that fail against a live Server, with and without a retry policy.
use durable_workflow::{
    json, ActivityOptions, ActivityRetryPolicy, Client, Error, Value, Worker, WorkflowResultOptions,
};
use std::time::Duration;
use tokio::time::sleep;

/// Without a policy, and with one that has no limit, an activity runs again
/// until it succeeds. `new(1)` and an error that says so end it at once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn an_activity_runs_again_unless_something_says_otherwise() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let queue = format!("retries-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(500));
    worker.register_activity("flaky", |ctx, input| async move {
        if ctx.attempt_number < 3 {
            let failed = durable_workflow::ActivityError::new("Flaky", "not yet");
            return Err(failed.non_retryable(input[0] == "final").into());
        }
        Ok(json!(ctx.attempt_number))
    });
    worker.register_workflow("retries", |ctx, input: Value| async move {
        let options = match input[0].as_str().unwrap() {
            "unlimited" => ActivityOptions::new().retry_policy(ActivityRetryPolicy::unlimited()),
            "once" => ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1)),
            _ => ActivityOptions::new(),
        };
        ctx.activity_with_options("flaky", options, input).await
    });
    let mut handles = Vec::new();
    for case in ["default", "unlimited", "once", "final"] {
        let id = format!("{case}-{queue}");
        let run = client.start_workflow("retries", &queue, &id, json!([case]));
        handles.push((case, run.await.unwrap()));
    }
    let running =
        tokio::spawn(async move { worker.run_until(sleep(Duration::from_secs(15))).await });
    for (case, handle) in handles {
        let wait = WorkflowResultOptions::new().timeout(Duration::from_secs(20));
        let ended = handle.result(wait).await;
        println!("{case}: {ended:?}");
        match case {
            "default" | "unlimited" => assert_eq!(ended.unwrap(), json!(3), "{case}"),
            _ => assert!(matches!(ended, Err(Error::WorkflowFailed(_))), "{case}"),
        }
    }
    running.await.unwrap().unwrap();
}
