//! A cancellation scope opens at once beside a wait that the workflow started
//! and hasn't awaited yet (sdk-rust#728). Needs `DURABLE_WORKFLOW_SERVER_URL`
//! and `DURABLE_WORKFLOW_AUTH_TOKEN`.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, Client, ConditionWaitOptions, ParallelOperation, Result, Value, Worker, WorkflowContext,
    WorkflowResultOptions,
};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

type Wait = Pin<Box<dyn Future<Output = Result<Value>> + Send>>;

fn wait(ctx: &WorkflowContext, kind: &str) -> Result<Wait> {
    let approved = {
        let ctx = ctx.clone();
        move || Ok(!ctx.signals("approve")?.is_empty())
    };
    let options = ConditionWaitOptions::new("approved", "v1");
    let long = Duration::from_secs(600);
    Ok(match kind {
        "signal" => {
            let call = ctx.wait_signal("approve");
            Box::pin(async move { Ok(json!(call.await?[0])) })
        }
        "condition" => {
            let call = ctx.wait_condition(options, approved);
            Box::pin(async move { call.await.map(|_| json!("yes")) })
        }
        "condition with a time limit" => {
            let call = ctx.wait_condition(options.timeout(long), approved);
            Box::pin(async move { call.await.map(|_| json!("yes")) })
        }
        "race" => {
            let approval = ParallelOperation::condition(options, approved);
            let call = ctx.select(vec![approval, ParallelOperation::timer(long)]);
            Box::pin(async move { call.await.map(|_| json!("yes")) })
        }
        _ => {
            let orders = ctx.message_stream("orders")?;
            Box::pin(async move { Ok(json!(orders.receive_one().await?.message_id)) })
        }
    })
}

/// The wait ends after the scope, which has a step in it.
async fn beside(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let wait = ctx.start(wait(&ctx, input[0].as_str().unwrap())?);
    for number in 0..input[1].as_u64().unwrap() {
        ctx.side_effect(|| number)?;
    }
    let mut steps = Vec::new();
    for _ in 0..2 {
        let step =
            ctx.cancellation_scope(
                false,
                |ctx| async move { ctx.activity("step", json!([])).await },
            );
        steps.push(step.await?);
    }
    Ok(json!([steps, wait.await?]))
}

fn worker(client: &Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(250));
    worker.register_workflow("beside", beside);
    worker
        .declare_workflow_signal::<Vec<Value>>("beside", "approve")
        .unwrap();
    worker.register_activity("step", |_, _| async { Ok(json!("done")) });
    worker
}

async fn live(client: Client, kind: &str, before: u64) -> std::result::Result<(), String> {
    let queue = format!("beside-{}", durable_workflow::Uuid::new_v4());
    let worker = worker(&client, &queue);
    worker.register().await.unwrap();
    let input = json!([kind, before]);
    let handle = client
        .start_workflow("beside", &queue, &queue, input)
        .await
        .unwrap();
    let run = handle.run_id.clone().unwrap();
    let mut answered = false;
    let mut history = Value::Null;
    for _ in 0..60 {
        if let Err(error) = worker.run_once().await {
            return Err(format!("{kind}, {before}: {error}"));
        }
        history = client.export_workflow_history(&queue, &run).await.unwrap();
        let recorded = |kind: &str| history.to_string().matches(&format!("\"{kind}\"")).count();
        if recorded("WorkflowCompleted") + recorded("WorkflowFailed") > 0 {
            break;
        }
        // Both scopes are through before the wait gets what it waits for.
        if !answered && recorded("ActivityCompleted") >= 2 {
            answered = true;
            if kind == "message" {
                let sent = client.append_message_stream(&queue, "orders", "yes", json!([]));
                sent.await.unwrap();
            } else {
                handle.signal("approve", json!(["yes"])).await.unwrap();
            }
        }
    }
    let result = handle
        .result(WorkflowResultOptions::new().timeout(Duration::from_secs(1)))
        .await;
    if !matches!(&result, Ok(result) if *result == json!([["done", "done"], "yes"])) {
        let kinds: Vec<_> = history["history_events"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|event| event["type"].to_string())
            .collect();
        return Err(format!("{kind}, {before}: {:?}, {kinds:?}", result.ok()));
    }
    let history = WorkflowHistory::from_export(history).unwrap();
    let replayed = WorkflowEnvironment::from_worker(self::worker(&client, &queue)).replay(&history);
    replayed
        .map(|_| ())
        .map_err(|error| format!("{kind}, {before}: {error}"))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Durable Workflow Server"]
async fn a_scope_opens_beside_an_open_wait() {
    let env = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let client = Client::builder(env("DURABLE_WORKFLOW_SERVER_URL"))
        .token(Some(env("DURABLE_WORKFLOW_AUTH_TOKEN")))
        .build()
        .unwrap();
    let mut runs = Vec::new();
    for kind in [
        "signal",
        "condition",
        "condition with a time limit",
        "race",
        "message",
    ] {
        // A checkpoint takes 100 commands.
        for before in [0, 1, 99, 150] {
            let client = client.clone();
            runs.push(tokio::spawn(
                async move { live(client, kind, before).await },
            ));
        }
    }
    let mut wrong = Vec::new();
    for run in runs {
        wrong.extend(run.await.unwrap().err());
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
