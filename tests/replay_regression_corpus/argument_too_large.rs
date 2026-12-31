//! A workflow that goes on after an argument that can't be encoded.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.argument-too-large";

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        let _ = ctx.activity("charge", (u64::MAX,)).await;
        ctx.activity("charge", json!([])).await
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let expected = fixture["expected"]["error"]
        .as_str()
        .ok_or("the fixture names no error")?;
    match recording::replay_recording(fixture, worker) {
        Err(error) if error.contains(expected) => Ok(json!({ "error": expected })),
        other => Err(format!("the replay ended with {other:?}")),
    }
}
