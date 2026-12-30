//! A timer in the cleanup of a cancelled scope that fires after the cleanup time.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.cleanup-timer";

pub(super) fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        let scope = ctx.cancellation_scope(false, kept).await?;
        let work = ctx.start(scope.context().sleep(Duration::from_secs(86_400)));
        scope.cancel_with_cleanup_timeout(Some("not needed"), Duration::from_secs(5))?;
        let Err(Error::CancellationScopeRequested(cancelled)) = work.await else {
            panic!("the scope is cancelled");
        };
        let left = cancelled.context.root_context().remaining()?.as_secs();
        let _shield = scope.context().cancellation_shield()?;
        scope.context().sleep(Duration::from_secs(8)).await?;
        ctx.activity("release", json!([])).await?;
        Ok(json!([left, cancelled.context.deadline().to_string()]))
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    recording::replay_recording(fixture, worker)
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
