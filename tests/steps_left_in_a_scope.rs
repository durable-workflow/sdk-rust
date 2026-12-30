//! A workflow starts steps in a scope, leaves the scope, cancels it and waits
//! for something else (sdk-rust#747). The steps stop, and the workflow goes
//! on. Needs `DURABLE_WORKFLOW_SERVER_URL` and `DURABLE_WORKFLOW_AUTH_TOKEN`.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, ActivityOptions, CancellationPolicy, ChildWorkflowOptions, Client, ConditionWaitOptions,
    Error, ParallelOperation, Result, Value, Worker, WorkflowContext, WorkflowResultOptions,
};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

const LONG: Duration = Duration::from_secs(600);
type Step = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// The kinds of steps, and the events that show how each one stopped while the
/// workflow waited outside.
const STEPS: &[(&str, &[(&str, usize)])] = &[
    ("timer", &[("TimerCancelled", 1)]),
    ("two timers", &[("TimerCancelled", 2)]),
    ("activity", &[("ActivityCancelled", 1)]),
    ("child", &[("ChildCancellationRequested", 1)]),
    ("group", &[("TimerCancelled", 2)]),
    ("signal", &[("SignalWaitCancelled", 1)]),
    ("condition", &[("ConditionWaitCancelled", 1)]),
    ("abandoned child", &[("TimerCancelled", 0)]),
    ("shielded timer", &[("TimerCancelled", 0)]),
    // The Server would cancel both, so both run on.
    ("timer and shielded timer", &[("TimerCancelled", 0)]),
];

/// `nobody` is a task queue without a worker.
fn begin(at: &WorkflowContext, kind: &str, nobody: &str) -> Vec<Step> {
    let timer = |length| -> Step { Box::pin(at.start(at.sleep(length))) };
    let child = |policy| -> Step {
        let options = ChildWorkflowOptions::new(nobody).cancellation_policy(policy);
        let call = at.start(at.start_child_workflow("kid", options, json!([])));
        Box::pin(async move { call.await.map(|_| ()) })
    };
    match kind {
        "two timers" => vec![timer(LONG), timer(LONG)],
        "activity" => {
            let options = ActivityOptions::new().task_queue(nobody);
            let call = at.start(at.activity_with_options("never", options, json!([])));
            vec![Box::pin(async move { call.await.map(|_: Value| ()) })]
        }
        "child" => vec![child(CancellationPolicy::TryCancel)],
        "abandoned child" => vec![child(CancellationPolicy::Abandon)],
        "group" => {
            let timers = vec![
                ParallelOperation::timer(LONG),
                ParallelOperation::timer(LONG),
            ];
            let call = at.start(at.parallel(timers));
            vec![Box::pin(async move { call.await.map(|_| ()) })]
        }
        "signal" => {
            let call = at.start(at.wait_signal("never"));
            vec![Box::pin(async move { call.await.map(|_| ()) })]
        }
        "condition" => {
            let options = ConditionWaitOptions::new("never", "v1");
            let call = at.start(at.wait_condition(options, || Ok(false)));
            vec![Box::pin(async move { call.await.map(|_| ()) })]
        }
        "shielded timer" => {
            let _shield = at.cancellation_shield().unwrap();
            vec![timer(LONG)]
        }
        "timer and shielded timer" => {
            let mut steps = vec![timer(LONG)];
            let _shield = at.cancellation_shield().unwrap();
            steps.push(timer(LONG));
            steps
        }
        _ => vec![timer(LONG)],
    }
}

/// Cancels the scope from outside, in the task that starts the steps or later,
/// and waits for a timer. Then it reads what became of the steps.
async fn leaves(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let part = |index: usize| input[index].as_str().unwrap();
    let begun = ctx.cancellation_scope(false, |at| async move {
        let steps = begin(&at, part(0), part(2));
        Ok((steps, at.current_cancellation_scope().unwrap()))
    });
    let (steps, scope) = begun.await?;
    if part(1) == "later" {
        ctx.sleep(Duration::from_secs(1)).await?;
    }
    if part(1) != "by an update" {
        scope.cancel(Some("enough"))?;
    }
    // All runs share one Server, so the cancellation can take some seconds.
    ctx.sleep(Duration::from_secs(12)).await?;
    let mut ended = Vec::new();
    // These run on, so there is nothing to wait for.
    if !matches!(
        part(0),
        "abandoned child" | "shielded timer" | "timer and shielded timer"
    ) {
        for step in steps {
            ended.push(match step.await {
                Ok(()) => "ended",
                Err(Error::CancellationScopeRequested(_)) => "cancelled",
                Err(_) => "failed",
            });
        }
    }
    Ok(json!(ended))
}

fn worker(client: &Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(250));
    worker.register_workflow("leaves", leaves);
    worker
        .declare_workflow_signal::<Vec<Value>>("leaves", "never")
        .unwrap();
    worker.register_update("leaves", "stop", |ctx, scope| async move {
        ctx.request_scope_cancellation(scope[0].as_str().unwrap(), Some("enough"))?;
        Ok(json!("stopped"))
    });
    worker
}

async fn live(
    client: Client,
    kind: &str,
    when: &str,
    stopped: &[(&str, usize)],
) -> std::result::Result<(), String> {
    let queue = format!("leaves-{}", durable_workflow::Uuid::new_v4());
    let worker = worker(&client, &queue);
    worker.register().await.unwrap();
    let input = json!([kind, when, format!("{queue}-nobody")]);
    let handle = client
        .start_workflow("leaves", &queue, &queue, input)
        .await
        .unwrap();
    let run = handle.run_id.clone().unwrap();
    let mut history = Value::Null;
    let mut kinds: Vec<String> = Vec::new();
    let mut update = None;
    for _ in 0..200 {
        if let Err(error) = worker.run_once().await {
            return Err(format!("{kind}, {when}: {error}, {kinds:?}"));
        }
        history = client.export_workflow_history(&queue, &run).await.unwrap();
        kinds = history["history_events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["type"].as_str().unwrap().to_owned())
            .collect();
        let events = history["history_events"].as_array().unwrap();
        let opened = events
            .iter()
            .find(|event| event["type"] == "CancellationScopeOpened");
        if let Some(opened) = opened.filter(|_| when == "by an update" && update.is_none()) {
            let scope = opened["payload"]["scope_id"].clone();
            let (client, queue) = (client.clone(), queue.clone());
            update = Some(tokio::spawn(async move {
                let update = client.update_workflow(&queue, "stop", json!([scope]), None);
                update.await.unwrap()
            }));
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        if kinds
            .iter()
            .any(|kind| kind == "WorkflowCompleted" || kind == "WorkflowFailed")
        {
            break;
        }
    }
    let result = handle
        .result(WorkflowResultOptions::new().timeout(Duration::from_secs(1)))
        .await;
    println!("{kind}, {when}: {result:?}");
    // The end of the run stops what is still open, so only the time before counts.
    let waited = kinds.iter().rposition(|kind| kind == "TimerFired");
    let right = stopped.iter().all(|(event, count)| {
        let before = kinds.iter().take(waited.unwrap_or(0));
        before.filter(|kind| kind == event).count() == *count
    });
    if result.is_err() || !right {
        return Err(format!("{kind}, {when}: {:?}, {kinds:?}", result.ok()));
    }
    let history = WorkflowHistory::from_export(history).unwrap();
    let replayed = WorkflowEnvironment::from_worker(self::worker(&client, &queue)).replay(&history);
    replayed
        .map(|_| ())
        .map_err(|error| format!("{kind}, {when}: {error}"))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Durable Workflow Server"]
async fn steps_stop_when_the_workflow_cancels_their_scope_from_outside() {
    let env = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let client = Client::builder(env("DURABLE_WORKFLOW_SERVER_URL"))
        .token(Some(env("DURABLE_WORKFLOW_AUTH_TOKEN")))
        .build()
        .unwrap();
    let mut runs = Vec::new();
    for &(kind, stopped) in STEPS {
        for when in ["at once", "later", "by an update"] {
            let client = client.clone();
            runs.push(tokio::spawn(async move {
                live(client, kind, when, stopped).await
            }));
        }
    }
    let mut wrong = Vec::new();
    for run in runs {
        wrong.extend(run.await.unwrap().err());
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
