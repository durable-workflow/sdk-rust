//! A run that release 6.16.0 sent into the old branch although its staged patch
//! was active: a child workflow and an activity ended before the same task, and
//! the workflow asked for the patch between the two. The run stays there.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.staged-patch-after-child";

pub(super) fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue)
        .supported_patch_ids(&["pricing"])
        .unwrap();
    let others = format!("{queue}-steps");
    worker.register_workflow(WORKFLOW_TYPE, move |ctx, _| {
        let others = others.clone();
        async move {
            let options = ActivityOptions::new().task_queue(others.clone());
            let decide = async {
                let child = ChildWorkflowOptions::new(others.clone());
                ctx.start_child_workflow("corpus.child", child, json!([]))
                    .await?;
                ctx.patched("pricing")
            };
            let work = ctx.activity_with_options("work", options.clone(), json!([]));
            let (new, _) = tokio::try_join!(biased; decide, work)?;
            let branch = if new { "new" } else { "old" };
            ctx.activity_with_options(branch, options, json!([]))
                .await?;
            Ok(json!([branch, ctx.patched("pricing")?]))
        }
    });
    worker
}

pub(super) fn execute(fixture: &Value) -> std::result::Result<Value, String> {
    signal_clock::replay_recording(fixture, worker)
}
