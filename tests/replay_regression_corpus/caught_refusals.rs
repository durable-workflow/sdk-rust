//! A workflow that catches the errors of mistakes in its calls, and goes on. Its
//! task fails, so the run waits for corrected code.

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
    let error = recording::replay_recording(fixture, worker)
        .err()
        .ok_or("the workflow went on behind a mistake")?;
    let actual = json!({"completed": false, "commands": [], "error": error});
    fixture_matches(&fixture["expected"], &actual, "mistakes in calls")?;
    Ok(actual)
}
