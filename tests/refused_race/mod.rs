//! The workflow of the live test and of the recorded runs in the corpus.
use durable_workflow::{
    json, ConditionWaitOptions, Error, ParallelOperation, Result, Value, Worker, WorkflowContext,
};
use std::time::Duration;

pub const WORKFLOW_TYPE: &str = "corpus.refused-race";
const DAY: Duration = Duration::from_secs(86_400);

fn approval(ctx: &WorkflowContext, key: &str, limit: Option<Duration>) -> ParallelOperation {
    let signals = ctx.clone();
    let mut options = ConditionWaitOptions::new(key, "v1");
    if let Some(limit) = limit {
        options = options.timeout(limit);
    }
    ParallelOperation::condition(options, move || {
        Ok(signals
            .signals("approve")?
            .iter()
            .any(|args| args[0] == true))
    })
}

async fn race(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let scope = ctx.cancellation_scope(false, kept).await?;
    let work = scope.context();
    let ended = match input[0].as_str().unwrap() {
        "limit" => work
            .select(vec![
                approval(&ctx, "approved", Some(Duration::from_secs(8))),
                ParallelOperation::timer(DAY),
            ])
            .await
            .map(|_| ()),
        "race" => work
            .select(vec![
                approval(&ctx, "approved", None),
                ParallelOperation::timer(DAY),
            ])
            .await
            .map(|_| ()),
        _ => work
            .join(vec![
                approval(&ctx, "approved", None),
                ParallelOperation::timer(DAY),
            ])
            .await
            .map(|_| ()),
    };
    match ended {
        Err(cancelled @ Error::CancellationScopeRequested(_)) => {
            let _shield = ctx.cancellation_shield()?;
            ctx.activity("release", json!([input[1]])).await?;
            Err(cancelled)
        }
        ended => ended.map(|()| json!("ended")),
    }
}

pub fn register(worker: &mut Worker) {
    worker.register_workflow(WORKFLOW_TYPE, race);
    worker
        .declare_workflow_signal::<Vec<Value>>(WORKFLOW_TYPE, "approve")
        .unwrap();
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
