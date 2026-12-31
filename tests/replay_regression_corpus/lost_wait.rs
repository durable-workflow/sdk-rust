//! A signal comes for the wait that lost a race, and the next race takes it.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.lost-wait-then-race";

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _input| async move {
        let race = |names: [&str; 2]| -> Vec<_> { names.map(ParallelOperation::signal).into() };
        ctx.select(race(["a", "b"])).await?;
        ctx.select(race(["b", "a"])).await?;
        ctx.activity("work", json!([])).await
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    recording::replay_recording(fixture, worker)
}
