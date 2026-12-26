//! Workflow code for condition waits that already hold. The replay corpus
//! replays with it the runs that it recorded live.

use std::time::Duration;

use durable_workflow::{
    json, Client, ConditionWaitOptions, Error, ParallelOperation, ParallelResult, Value, Worker,
    WorkflowContext,
};

pub const WORKFLOW_TYPE: &str = "corpus.already-true-wait";

fn key(name: &str) -> ConditionWaitOptions {
    ConditionWaitOptions::new(name, "v1")
}

fn held() -> ParallelOperation {
    ParallelOperation::condition(key("held"), || Ok(true))
}

fn timer(seconds: u64) -> ParallelOperation {
    ParallelOperation::timer(Duration::from_secs(seconds))
}

fn names(results: Vec<ParallelResult>) -> Value {
    results
        .into_iter()
        .map(|result| match result {
            ParallelResult::Condition(wait) if wait.is_satisfied() => json!("held"),
            ParallelResult::Condition(_) => json!("timed out"),
            ParallelResult::Group(members) => names(members),
            _ => json!("timer"),
        })
        .collect()
}

/// Holds first, last, in nested groups and throughout, then one more wait,
/// which must keep its number.
async fn groups(ctx: &WorkflowContext) -> Result<Value, Error> {
    let second = Duration::from_secs(1);
    let open = || ParallelOperation::condition(key("open").timeout(second), || Ok(false));
    let mixed = vec![
        held(),
        ParallelOperation::group(vec![held()]),
        ParallelOperation::group(vec![open(), held(), timer(1)]),
        held(),
    ];
    let mixed = names(ctx.parallel(mixed).await?);
    let all = names(ctx.parallel(vec![held(), held()]).await?);
    let last = ctx
        .wait_condition(key("last").timeout(second), || Ok(false))
        .await?;
    Ok(json!([mixed, all, last.is_satisfied()]))
}

/// A held wait right before a scope opens, and as the last step in it.
async fn scopes(ctx: &WorkflowContext) -> Result<Value, Error> {
    ctx.wait_condition(key("held"), || Ok(true)).await?;
    let scope = ctx.cancellation_scope(false, kept).await?;
    scope.context().sleep(Duration::from_secs(1)).await?;
    scope
        .context()
        .wait_condition(key("held"), || Ok(true))
        .await?;
    ctx.sleep(Duration::from_secs(1)).await?;
    let last = ctx
        .wait_condition(key("last").timeout(Duration::from_secs(1)), || Ok(false))
        .await?;
    Ok(json!(last.is_satisfied()))
}

/// Waits an hour in a group with held waits, until the run or the scope is
/// cancelled.
async fn cancelled(ctx: &WorkflowContext) -> Result<Value, Error> {
    match ctx.parallel(vec![held(), timer(3600), held()]).await {
        Err(Error::CooperativeCancellationRequested(_)) => Ok(json!("run cancelled")),
        Err(Error::CancellationScopeRequested(_)) => Ok(json!("scope cancelled")),
        Err(error) => Err(error),
        Ok(_) => Ok(json!("not cancelled")),
    }
}

pub fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(WORKFLOW_TYPE, |ctx, args| async move {
        match args[0]["shape"].as_str().unwrap_or_default() {
            "groups" => groups(&ctx).await,
            "scopes" => scopes(&ctx).await,
            "cancelled run" => cancelled(&ctx).await,
            _ => {
                let scope = ctx.cancellation_scope(false, kept).await?;
                cancelled(scope.context()).await
            }
        }
    });
    worker.register_update(WORKFLOW_TYPE, "stop", |ctx, _| async move {
        let scope = ctx.cancellation_scope_id();
        if let Some(scope) = scope.as_deref() {
            ctx.request_scope_cancellation(scope, Some("stop"))?;
        }
        Ok(json!(scope))
    });
    worker
}

/// Opens a scope and keeps its handle for later code.
async fn kept(ctx: durable_workflow::WorkflowContext) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
