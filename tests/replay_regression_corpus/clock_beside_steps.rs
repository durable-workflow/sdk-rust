//! A recorded run that reads its time directly after a side effect, a version
//! marker, a local activity and two timers that it awaits in reverse order.
//! These steps don't move the clock, and the time never goes back.

use super::*;
use std::sync::Mutex;

pub(super) const WORKFLOW_TYPE: &str = "corpus.clock-beside-steps";

pub(super) fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue).local_activities(true);
    worker.register_activity("work", |_, _| async { Ok(json!(1)) });
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _| async move {
        let second = Duration::from_secs(1);
        ctx.activity("work", json!([])).await?;
        let start = ctx.replay_now()?;
        let reads = Mutex::new(Vec::new());
        let note = |step: &str| {
            // A release that has no time here notes null.
            let now = ctx.replay_now().ok();
            let passed = now.map(|now| now.duration_since(start).as_micros() as u64);
            reads.lock().unwrap().push(json!([step, passed]));
        };
        ctx.side_effect(|| json!(1))?;
        note("side effect");
        ctx.sleep(second).await?;
        ctx.get_version("change", 0, 1)?;
        note("version");
        ctx.sleep(second).await?;
        ctx.local_activity("work", json!([])).await?;
        note("local activity");
        let quick = ctx.start(ctx.sleep(second));
        let slow = ctx.start(ctx.sleep(3 * second));
        slow.await?;
        note("slow timer");
        quick.await?;
        note("quick timer");
        let reads = reads.lock().unwrap().clone();
        Ok(json!(reads))
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> std::result::Result<Value, String> {
    signal_clock::replay_recording(fixture, worker)
}
