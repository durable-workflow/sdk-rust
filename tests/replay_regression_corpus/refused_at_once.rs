//! A workflow that catches what the SDK refuses at once, and goes on. The replay
//! refuses the same again and doesn't look for it in the history (.github#989).

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.refused-at-once";

pub(super) fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        let mut child = ChildWorkflowOptions::new("children");
        child.run_timeout_seconds = Some(0);
        let empty = || json!([]);
        let refused = [
            ctx.activity(" work", empty()).await.map(drop),
            ctx.start_child_workflow("child", child, empty())
                .await
                .map(drop),
            ctx.call_nexus_service("", "service", "operation", empty())
                .await
                .map(drop),
            ctx.wait_signal("go\u{200b}").await.map(drop),
        ];
        // The replay's own error says that the history has another step.
        let refused = refused.map(|step| step.unwrap_err().to_string().starts_with("invalid"));
        let paid = ConditionWaitOptions::new("paid\u{200b}", "v1").timeout(Duration::from_secs(1));
        ctx.wait_condition(paid, || Ok(false)).await?;
        ctx.activity("work", empty()).await?;
        Ok(json!(refused))
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    recording::replay_recording(fixture, worker)
}
