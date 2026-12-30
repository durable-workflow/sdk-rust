//! .github#904: the run is cancelled in a scope, and the cleanup after the
//! scope has no shield.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "around";

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        let within = &ctx;
        let ended = ctx.cancellation_scope(false, |scope| async move {
            let slept = scope.sleep(Duration::from_secs(600)).await;
            within.side_effect(|| 1)?;
            slept
        });
        let error = ended.await.expect_err("the run is cancelled");
        let cancelled = ctx.is_cancellation_requested()?;
        let mut seen = vec![json!(match cancelled {
            true => "scope, run cancelled",
            false => "scope, run not cancelled",
        })];
        for what in ["released", "told"] {
            seen.push(ctx.activity("after", json!([what])).await?);
        }
        ctx.activity("report", json!([seen])).await?;
        Err(error)
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    recording::replay_recording(fixture, worker)
}
