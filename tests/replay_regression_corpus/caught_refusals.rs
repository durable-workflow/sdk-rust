//! A workflow that catches what the SDK refuses at a step, and goes on. The next
//! step is then at that place in the history.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.caught-refusals";

pub(super) fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        let mut child = ChildWorkflowOptions::new("children");
        child.run_timeout_seconds = Some(0);
        let child = ctx.start_child_workflow("child", child, json!([])).await;
        let service = ctx.call_nexus_service("", "service", "operation", json!([]));
        let refused = [
            child.unwrap_err().to_string(),
            service.await.unwrap_err().to_string(),
        ];
        let paid = ConditionWaitOptions::new("paid\u{200b}", "v1").timeout(Duration::from_secs(1));
        ctx.wait_condition(paid, || Ok(false)).await?;
        ctx.activity("work", json!([])).await?;
        Ok(json!(refused))
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    recording::replay_recording(fixture, worker)
}
