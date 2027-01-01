//! A workflow starts a group in a scope, goes on after one member failed,
//! cancels the scope and leaves it. The open member takes the cancellation.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.left-group";

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        ctx.cancellation_scope(false, |at| async move {
            // No worker has this queue.
            let nobody = ActivityOptions::new().task_queue("nobody");
            let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
            let members = vec![
                ParallelOperation::activity_with_options("open", nobody, json!([])),
                ParallelOperation::activity_with_options("fails", once, json!([])),
            ];
            let failed = at.start(at.parallel(members)).await.is_err();
            let scope = at.current_cancellation_scope().expect("in a scope");
            scope.cancel(Some("left"))?;
            Ok(failed)
        })
        .await?;
        ctx.activity("work", json!([])).await
    });
    worker
}

/// The worker asks the Server to cancel the open member, in this task.
pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let task = json!({
        "task_id": WORKFLOW_TYPE,
        "workflow_id": format!("regression-corpus-{}", fixture["id"].as_str().unwrap()),
        "run_id": "regression-corpus-run",
        "workflow_type": WORKFLOW_TYPE,
        "arguments": encode_payload(&json!([]), DEFAULT_CODEC).unwrap(),
        "payload_codec": DEFAULT_CODEC,
        "history_events": fixture["history"],
        "workflow_task_attempt": 1,
        "lease_owner": "regression-corpus-worker",
    });
    let server = FixtureServer::start(task, 0, None);
    let client = Client::new(server.base_url()).expect("fixture client");
    let worker = worker(client, "left-group").worker_id("regression-corpus-worker");
    // The Server of this test doesn't answer the request.
    let outcome = worker.run_once().await;
    let path = format!("/api/worker/workflow-tasks/{WORKFLOW_TYPE}/cancellation-scopes/prepare");
    let request = server
        .request_body(&path)
        .ok_or_else(|| format!("the open member gets no cancellation: {outcome:?}"))?;
    fixture_matches(&fixture["expected"]["delivery"], &request, "delivery")?;
    Ok(request)
}
