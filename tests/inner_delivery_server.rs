//! A cancelled scope waits for its child to stop. Meanwhile the scope or the
//! run around it is cancelled, too.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, ActivityOptions, ActivityRetryPolicy, CancelOptions, CancellationPolicy,
    ChildWorkflowOptions, Client, Error, ParallelOperation, Result, Value, Worker, WorkflowContext,
    WorkflowHandle, WorkflowResultOptions,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{copy, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::sleep;

const SLOW: &str = "slow-to-stop";
const HOUR: Duration = Duration::from_secs(3600);

fn timer(seconds: u64) -> ParallelOperation {
    ParallelOperation::timer(Duration::from_secs(seconds))
}

/// An activity that no worker runs.
fn long() -> ParallelOperation {
    let nobody = ActivityOptions::new().task_queue("nobody");
    ParallelOperation::activity_with_options("long", nobody, json!([]))
}

/// Leaves a child that takes its time to stop, and cancels its scope.
async fn inner(at: WorkflowContext, input: Value) -> Result<Value> {
    let options = ChildWorkflowOptions::new(input[2].as_str().unwrap());
    let options = options.cancellation_policy(match input[4].as_str() {
        Some("default") => CancellationPolicy::default(),
        _ => CancellationPolicy::WaitCancellationCompleted,
    });
    let child = ParallelOperation::child_workflow(SLOW, options.clone(), json!([]));
    match input[3].as_str().unwrap() {
        "race" => drop(at.select(vec![child, timer(1)]).await?),
        "group" => {
            let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
            let fails = ParallelOperation::activity_with_options("fails", once, json!([]));
            let group = at.start(at.parallel(vec![child, fails]));
            assert!(group.await.is_err());
        }
        _ => {
            drop(at.start(at.start_child_workflow(SLOW, options, json!([]))));
            at.sleep(Duration::from_secs(1)).await?;
        }
    }
    let scope = at.current_cancellation_scope().unwrap();
    scope.cancel(Some("inner"))?;
    Ok(Value::Null)
}

/// Cancels a scope inside this one, and waits for another step.
async fn around(at: WorkflowContext, input: Value) -> Result<Value> {
    let left = input.clone();
    at.cancellation_scope(false, |at| inner(at, left)).await?;
    match input[0].as_str().unwrap() {
        "timer" => at.sleep(HOUR).await?,
        "group" => drop(at.parallel(vec![timer(3600), timer(3600)]).await?),
        "race" => drop(at.select(vec![long(), timer(3600)]).await?),
        "loser" => {
            let race = at.select(vec![long(), timer(1)]).await?;
            race.handles[0].await_result().await?;
        }
        // Its first steps are new in the task that has both cancellations.
        "new-steps" => {
            at.sleep(Duration::from_secs(1)).await?;
            at.side_effect(|| 1)?;
            drop(at.start(at.activity("release", json!([]))));
            at.sleep(HOUR).await?;
        }
        _ => {
            let started = at.start(at.sleep(HOUR));
            at.sleep(Duration::from_secs(1)).await?;
            started.await?;
        }
    }
    Ok(Value::Null)
}

async fn outer(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let stopped = if input[1] == "in-the-run" {
        around(ctx.clone(), input).await
    } else {
        let scoped = |at| around(at, input);
        ctx.cancellation_scope(false, scoped).await
    };
    let _shield = ctx.cancellation_shield()?;
    ctx.activity("release", json!([])).await?;
    stopped
}

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow("outer", outer);
    worker.register_update("outer", "stop", |ctx, _: Value| async move {
        let mut events = ctx.history_events().iter();
        let opened = events.find(|event| event.event_type == "CancellationScopeOpened");
        let scope = opened.unwrap().payload["scope_id"].as_str().unwrap();
        ctx.request_scope_cancellation(scope, Some("outer"))?;
        Ok(Value::Null)
    });
    worker.register_workflow(SLOW, |ctx, _| async move {
        let stopped = ctx.sleep(HOUR).await;
        let _shield = ctx.cancellation_shield()?;
        ctx.sleep(Duration::from_secs(10)).await?;
        stopped.map(|()| Value::Null)
    });
    worker.register_activity("release", |_, _| async { Ok(Value::Null) });
    worker.register_activity("fails", |_, _| async {
        Err::<Value, _>(Error::Codec("no".into()))
    });
    worker
}

fn client(url: &str) -> Client {
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok();
    Client::builder(url).token(token).build().unwrap()
}

fn server() -> String {
    std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap()
}

/// A workflow with its input: what it waits for, what is cancelled, its queue,
/// how it leaves the child, and the child's policy.
struct Run {
    input: [String; 5],
    handle: WorkflowHandle,
    export: Value,
}

impl Run {
    async fn start(client: &Client, input: [&str; 5]) -> Self {
        let id = format!("{}-{}", input.join("-"), durable_workflow::Uuid::new_v4());
        let started = client.start_workflow("outer", input[2], &id, json!(input));
        Self {
            handle: started.await.unwrap(),
            input: input.map(str::to_owned),
            export: Value::Null,
        }
    }

    async fn count(&mut self, client: &Client, kind: &str) -> usize {
        let (id, run) = (&self.handle.workflow_id, self.handle.run_id.as_ref());
        let export = client.export_workflow_history(id, run.unwrap()).await;
        self.export = export.unwrap();
        let events = self.export["history_events"].as_array().unwrap();
        events.iter().filter(|event| event["type"] == kind).count()
    }

    async fn reaches(&mut self, client: &Client, kind: &str) {
        for _ in 0..400 {
            if self.count(client, kind).await > 0 {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
        panic!("no {kind}: {:?}", self.input);
    }

    /// Cancels the scope around the child's, or the run.
    async fn cancel(&self) {
        if self.input[1] == "scope" {
            let stop = self.handle.clone();
            tokio::spawn(async move { stop.update("stop", json!([]), None).await });
        } else {
            self.handle.cancel(CancelOptions::new()).await.unwrap();
        }
    }

    /// The run ends with the cancellation, each scope has got its own, and the
    /// history replays.
    async fn ends(&mut self, client: &Client) -> std::result::Result<(), String> {
        let options = WorkflowResultOptions::new().timeout(Duration::from_secs(80));
        let ended = self.handle.result(options).await;
        let right = match self.input[1].as_str() {
            "scope" => !matches!(ended, Err(Error::WorkflowTimedOut(_)) | Ok(_)),
            _ => matches!(ended, Err(Error::WorkflowCancelled(_))),
        };
        let scopes = if self.input[1] == "in-the-run" { 1 } else { 2 };
        if !right
            || self.count(client, "CancellationScopeDelivered").await != scopes
            || self.count(client, "ActivityCompleted").await < 1
        {
            let events = self.export["history_events"].as_array().unwrap();
            let kinds: Vec<_> = events.iter().map(|event| &event["type"]).collect();
            let ended = format!("{ended:?}");
            return Err(format!("{:?}: {ended:.200} {kinds:?}", self.input));
        }
        let history = WorkflowHistory::from_export(self.export.clone()).unwrap();
        let offline = worker(Client::new("http://127.0.0.1:9").unwrap(), &self.input[2]);
        let replay = WorkflowEnvironment::from_worker(offline).replay(&history);
        assert!(replay.unwrap().completed, "{:?}", self.input);
        Ok(())
    }
}

async fn all_end(client: &Client, runs: &mut [Run]) {
    let mut wrong = Vec::new();
    for run in runs {
        wrong.extend(run.ends(client).await.err());
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cancellation_around_a_scope_waits_for_the_one_inside() {
    let client = client(&server());
    let queue = "inner-delivery";
    let mut runs = Vec::new();
    for waits_for in ["timer", "group", "race", "loser", "started", "new-steps"] {
        for cancelled in ["scope", "run", "in-the-run"] {
            runs.push(Run::start(&client, [waits_for, cancelled, queue, "race", "waits"]).await);
        }
    }
    let begun = async {
        for run in &mut runs {
            // The child has the cancellation, and its scope's delivery waits for it.
            run.reaches(&client, "ChildCancellationRequested").await;
        }
        sleep(Duration::from_millis(500)).await;
    };
    let first = worker(client.clone(), queue);
    first.run_until(begun).await.unwrap();
    // Without a worker, the next timers fire before the cancellation.
    sleep(Duration::from_millis(1500)).await;
    let checks = async {
        for run in &runs {
            run.cancel().await;
        }
        all_end(&client, &mut runs).await;
    };
    let second = worker(client.clone(), queue);
    second.run_until(checks).await.unwrap();
}

/// The Server at another address. While it `holds`, no delivery gets through.
async fn holds_deliveries(holds: Arc<AtomicBool>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let server = server().trim_start_matches("http://").to_owned();
    tokio::spawn(async move {
        loop {
            let (worker, _) = listener.accept().await.unwrap();
            let server = TcpStream::connect(&server).await.unwrap();
            let (mut from_worker, mut to_worker) = worker.into_split();
            let (mut from_server, mut to_server) = server.into_split();
            tokio::spawn(async move { copy(&mut from_server, &mut to_worker).await });
            let holds = holds.clone();
            tokio::spawn(async move {
                let mut bytes = vec![0; 1 << 16];
                while let Ok(read @ 1..) = from_worker.read(&mut bytes).await {
                    let request = String::from_utf8_lossy(&bytes[..read]);
                    if holds.load(Ordering::SeqCst)
                        && request.contains("/cancellation-scopes/deliver")
                    {
                        break;
                    }
                    if to_server.write_all(&bytes[..read]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    address
}

/// The workflow has left the scope and its child. Between the preparation and
/// the delivery, the scope around it or the run is cancelled.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_scope_that_was_left_gets_its_delivery_first() {
    let client = client(&server());
    for queue in ["same-worker", "other-worker"] {
        let holds = Arc::new(AtomicBool::new(true));
        let held = holds_deliveries(holds.clone()).await;
        // Each held delivery keeps its workflow task.
        let first = worker(self::client(&held), queue).max_concurrent_workflow_tasks(20);
        let first = tokio::spawn(async move { first.run_until(sleep(HOUR)).await });
        let mut runs = Vec::new();
        for leaves in ["race", "group", "started"] {
            for cancelled in ["scope", "run"] {
                for policy in ["waits", "default"] {
                    let input = ["timer", cancelled, queue, leaves, policy];
                    runs.push(Run::start(&client, input).await);
                }
            }
        }
        for run in &mut runs {
            let prepared = "CancellationScopeDeliveryPrepared";
            run.reaches(&client, prepared).await;
            assert_eq!(run.count(&client, "CancellationScopeDelivered").await, 0);
            run.cancel().await;
        }
        sleep(Duration::from_secs(1)).await;
        if queue == "same-worker" {
            holds.store(false, Ordering::SeqCst);
            all_end(&client, &mut runs).await;
        } else {
            first.abort();
            let second = worker(client.clone(), queue);
            let checks = all_end(&client, &mut runs);
            second.run_until(checks).await.unwrap();
        }
    }
}
