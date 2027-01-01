//! A workflow starts a group in a scope, goes on after one member failed,
//! cancels the scope and leaves it. The open member takes the cancellation.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.left-group";
/// Cancels a scope whose child takes its time to stop, and waits in the scope
/// around it, which an update cancels.
pub(super) const INNER: &str = "corpus.inner-delivery";

async fn leaves_a_child(at: WorkflowContext) -> durable_workflow::Result<Value> {
    let options = ChildWorkflowOptions::new("inner-delivery")
        .cancellation_policy(durable_workflow::CancellationPolicy::WaitCancellationCompleted);
    let child = ParallelOperation::child_workflow("slow-to-stop", options, json!([]));
    let second = ParallelOperation::timer(Duration::from_secs(1));
    at.select(vec![child, second]).await?;
    at.current_cancellation_scope()
        .expect("in a scope")
        .cancel(Some("inner"))?;
    Ok(Value::Null)
}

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
    worker.register_workflow(INNER, |ctx, _input| async move {
        ctx.cancellation_scope(false, |at| async move {
            at.cancellation_scope(false, leaves_a_child).await?;
            at.sleep(Duration::from_secs(3600)).await?;
            Ok(Value::Null)
        })
        .await
    });
    worker.register_update(INNER, "stop", |ctx, _: Value| async move {
        let mut events = ctx.history_events().iter();
        let opened = events.find(|event| event.event_type == "CancellationScopeOpened");
        let scope = opened.expect("a scope").payload["scope_id"].as_str();
        ctx.request_scope_cancellation(scope.expect("its ID"), Some("outer"))?;
        Ok(Value::Null)
    });
    worker
}

/// The request about a scope's cancellation that the worker sends in this task.
pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let task = json!({
        "task_id": "the-task",
        "workflow_id": format!("regression-corpus-{}", fixture["id"].as_str().unwrap()),
        "run_id": "regression-corpus-run",
        "workflow_type": fixture["workflow"]["type"],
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
    let sent = server
        .request_body("/api/worker/workflow-tasks/the-task/cancellation-scopes/prepare")
        .ok_or_else(|| format!("no scope gets its cancellation: {outcome:?}"))?;
    fixture_matches(&fixture["expected"]["delivery"], &sent, "delivery")?;
    Ok(sent)
}
