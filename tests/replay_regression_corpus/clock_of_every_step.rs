//! A run recorded live by release 6.16.0 that reads its time after every kind
//! of step. Each timer's length depends on the time, and the run returns all of
//! them, so a replay that reads another time fails.

use super::*;
use durable_workflow::jiff::Timestamp;
use std::sync::Mutex;

pub(super) const WORKFLOW_TYPE: &str = "corpus.clock-of-every-step";

struct Reads {
    ctx: WorkflowContext,
    start: Timestamp,
    all: Mutex<Vec<Value>>,
}

impl Reads {
    async fn note(&self, step: &str) -> Result<(), Error> {
        let passed = self.ctx.replay_now()?.duration_since(self.start);
        let passed = passed.as_micros() as u64;
        self.all.lock().unwrap().push(json!([step, passed]));
        let seconds = 1 + passed / 1000 % 2;
        self.ctx.sleep(Duration::from_secs(seconds)).await
    }
}

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker =
        Worker::new(client, queue).parallel_group_policies([ParallelFailurePolicy::Propagate]);
    let queue = queue.to_string();
    worker.register_workflow(WORKFLOW_TYPE, move |ctx, _| {
        let queue = queue.clone();
        async move {
            let second = Duration::from_secs(1);
            let reads = Reads {
                start: ctx.replay_now()?,
                ctx: ctx.clone(),
                all: Mutex::default(),
            };
            reads.note("start").await?;
            ctx.activity("work", json!([])).await?;
            reads.note("activity").await?;
            let child = ChildWorkflowOptions::new(queue);
            ctx.start_child_workflow("corpus.clock-child", child, json!([]))
                .await?;
            reads.note("child").await?;
            ctx.wait_signal("go").await?;
            reads.note("signal").await?;
            let c = ctx.clone();
            ctx.wait_condition(
                ConditionWaitOptions::new(
                    "ready",
                    "sha256:415bcbb0fbcb048402b1730d6542f47051a3a27e6e6313cd564d62c380580ad3",
                ),
                move || Ok(!c.signals("ready")?.is_empty()),
            )
            .await?;
            reads.note("condition").await?;
            let c = ctx.clone();
            ctx.wait_condition(
                ConditionWaitOptions::new(
                    "never",
                    "sha256:ae980f166cc711a3754acf3a04080cbd90c57923dc9615289df2eaff28d71f97",
                )
                .timeout(second),
                move || Ok(!c.signals("never")?.is_empty()),
            )
            .await?;
            reads.note("time limit").await?;
            ctx.parallel(vec![
                ParallelOperation::activity("work", json!([])),
                ParallelOperation::timer(second),
            ])
            .await?;
            reads.note("group").await?;
            let failed = ctx
                .parallel_propagate(vec![
                    ParallelOperation::activity("work", json!([])),
                    ParallelOperation::activity("fails", json!([])),
                ])
                .await;
            assert!(matches!(failed, Err(Error::ParallelFailed(_))));
            reads.note("failed group").await?;
            ctx.select(vec![
                ParallelOperation::timer(second),
                ParallelOperation::condition(
                    ConditionWaitOptions::new("other", "sha256:other"),
                    || Ok(false),
                ),
            ])
            .await?;
            reads.note("race").await?;
            ctx.side_effect(|| json!(1))?;
            ctx.get_version("change", 0, 1)?;
            ctx.sleep(second).await?;
            reads.note("side effect and version").await?;
            let all = reads.all.lock().unwrap().clone();
            Ok(json!(all))
        }
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    signal_clock::replay_recording(fixture, worker)
}
