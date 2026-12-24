//! A run whose workflow awaits the loser of a race, which has its result, and
//! whose next step is cancelled.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.loser-then-cancelled";

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        let quick = ParallelOperation::activity("work", json!([]));
        let race = vec![quick, ParallelOperation::timer(Duration::from_secs(1))];
        let loser = ctx.select(race).await?.handles.remove(1);
        ctx.sleep(Duration::from_secs(1)).await?;
        loser.await_result().await?;
        let ended = ctx.sleep(Duration::from_secs(86_400)).await;
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("work", json!(["cleanup"])).await?;
        ended.map(|()| Value::Null)
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    recording::replay_recording(fixture, worker)
}
