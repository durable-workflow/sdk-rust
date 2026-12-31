//! The run is cancelled in a scope, and the code around the scope cleans up
//! without a shield (.github#904).
//!
//! The histories in `fixtures/around-a-scope` are from the ignored test. It
//! needs `DURABLE_WORKFLOW_SERVER_URL` and `DURABLE_WORKFLOW_AUTH_TOKEN`, and
//! writes them to `DURABLE_WORKFLOW_HISTORY_DIR` if that is set.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, ActivityError, ActivityOptions, ChildWorkflowOptions, Client, ConditionWaitOptions,
    Error, ParallelOperation, Result, SelectionResult, Value, Worker, WorkflowContext,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const EXIT: &str = "cancellation_scope";
const LONG: Duration = Duration::from_secs(600);

/// A form of the wait, the call that gets the run's cancellation, what the
/// workflow sees before its cleanup, and the event after which the run is
/// cancelled.
type Form = (
    &'static str,
    &'static str,
    &'static [&'static str],
    &'static str,
    usize,
);

#[rustfmt::skip]
const FORMS: &[Form] = &[
    ("timer", EXIT, &["scope, run cancelled"], "TimerScheduled", 1),
    ("activity", EXIT, &["scope, run cancelled"], "ActivityScheduled", 1),
    ("child", EXIT, &["scope, run cancelled"], "ChildWorkflowScheduled", 1),
    ("condition", EXIT, &["scope, run cancelled"], "ConditionWaitOpened", 1),
    ("signal", EXIT, &["scope, run cancelled"], "SignalWaitOpened", 1),
    ("group", EXIT, &["scope, run cancelled"], "TimerScheduled", 2),
    ("race", EXIT, &["scope, run cancelled"], "TimerScheduled", 1),
    ("nested", EXIT, &["scope, run cancelled"], "TimerScheduled", 1),
    ("wrapped", EXIT, &["scope, run cancelled"], "TimerScheduled", 1),
    ("side effect before the exit", EXIT, &["scope, run cancelled"], "TimerScheduled", 1),
    ("cleanup in both scopes", EXIT, &["inner", "outer", "scope, run cancelled"], "TimerScheduled", 1),
    ("a shield in the scope", EXIT, &["shielded step", "scope, run cancelled"], "TimerScheduled", 1),
    ("a member of an ended scope", EXIT, &["scope, run cancelled"], "TimerFired", 1),
    ("a member of an ended scope inside", EXIT, &["scope, run cancelled"], "TimerFired", 1),
    ("a started step of an ended scope", EXIT, &["scope, run cancelled"], "TimerScheduled", 1),
    ("a started group of an ended scope", EXIT, &["scope, run cancelled"], "TimerScheduled", 2),
    ("handled inside", "activity", &["handled", "run, run cancelled"], "TimerScheduled", 1),
    ("replaced inside", "activity", &["another error", "run, run cancelled"], "TimerScheduled", 1),
    ("a shield around the scope", "activity", &["whole scope", "run, run cancelled"], "TimerScheduled", 1),
    ("cancelled by the workflow first", "activity", &["inside", "scope, run not cancelled", "run, run cancelled"], "TimerScheduled", 2),
    ("a scope without an end", "activity", &["scope, run not cancelled", "run, run cancelled"], "TimerScheduled", 1),
];

#[derive(Clone)]
struct Around {
    ctx: WorkflowContext,
    seen: Arc<Mutex<Vec<Value>>>,
}

impl Around {
    fn see(&self, what: impl Into<Value>) {
        self.seen.lock().unwrap().push(what.into());
    }

    fn tell(&self, error: &Error) -> Result<()> {
        let mut source = Some(error as &(dyn std::error::Error + 'static));
        let mut kind = "no cancellation";
        while let Some(error) = source {
            match error.downcast_ref::<Error>() {
                Some(Error::CancellationScopeRequested(_)) => kind = "scope",
                Some(Error::CooperativeCancellationRequested(_)) => kind = "run",
                _ => {}
            }
            source = error.source();
        }
        let not = if self.ctx.is_cancellation_requested()? {
            ""
        } else {
            "not "
        };
        self.see(format!("{kind}, run {not}cancelled"));
        Ok(())
    }

    async fn shielded(&self, at: &WorkflowContext, what: &str) -> Result<()> {
        let _shield = at.cancellation_shield()?;
        let done = after(at, what).await?;
        self.see(done);
        Ok(())
    }

    async fn body(&self, form: &str) -> Result<()> {
        let ctx = &self.ctx;
        let long = || ParallelOperation::timer(LONG);
        match form {
            "a member of an ended scope" => {
                let raced = ctx.cancellation_scope(false, race).await?;
                return raced.handles[1].await_result().await.map(|_| ());
            }
            "a started step of an ended scope" => {
                let started = ctx
                    .cancellation_scope(false, |ctx| async move { Ok(ctx.start(ctx.sleep(LONG))) });
                return started.await?.await;
            }
            "a started group of an ended scope" => {
                let started = ctx.cancellation_scope(false, |ctx| async move {
                    Ok(ctx.start(ctx.parallel(vec![long(), long()])))
                });
                return started.await?.await.map(|_| ());
            }
            "a shield around the scope" => {
                let _shield = ctx.cancellation_shield()?;
                let scope = ctx.cancellation_scope(false, |ctx| async move {
                    ctx.sleep(Duration::from_secs(4)).await
                });
                scope.await?;
                self.see("whole scope");
                return Ok(());
            }
            #[allow(deprecated)]
            "a scope without an end" => {
                let scope = ctx.open_cancellation_scope(false).await?;
                return scope.context().sleep(LONG).await;
            }
            _ => {}
        }
        let ended = ctx.cancellation_scope(false, |ctx| async move {
            match form {
                "activity" => never(&ctx).await,
                "child" => {
                    let child = ctx.start_child_workflow(
                        "waits",
                        ChildWorkflowOptions::new("nobody"),
                        json!([]),
                    );
                    child.await.map(|_| ())
                }
                "condition" => {
                    let options = ConditionWaitOptions::new("never", "v1");
                    ctx.wait_condition(options, || Ok(false)).await.map(|_| ())
                }
                "signal" => ctx.wait_signal("never").await.map(|_| ()),
                "group" => ctx.parallel(vec![long(), long()]).await.map(|_| ()),
                "race" => ctx.select(vec![nobody(), long()]).await.map(|_| ()),
                "nested" => {
                    ctx.cancellation_scope(false, |ctx| async move { ctx.sleep(LONG).await })
                        .await
                }
                "cleanup in both scopes" => {
                    let outer = &ctx;
                    let inner = ctx.cancellation_scope(false, |ctx| async move {
                        let ended = ctx.sleep(LONG).await;
                        self.shielded(&ctx, "inner").await?;
                        ended
                    });
                    let ended = inner.await;
                    self.shielded(outer, "outer").await?;
                    ended
                }
                "a shield in the scope" => {
                    {
                        let _shield = ctx.cancellation_shield()?;
                        ctx.sleep(Duration::from_secs(4)).await?;
                    }
                    self.shielded(&ctx, "shielded step").await?;
                    ctx.sleep(LONG).await
                }
                "a member of an ended scope inside" => {
                    let raced = ctx.cancellation_scope(false, race).await?;
                    raced.handles[1].await_result().await.map(|_| ())
                }
                "cancelled by the workflow first" => {
                    ctx.current_cancellation_scope()
                        .unwrap()
                        .cancel(Some("enough"))?;
                    let ended = ctx.sleep(LONG).await;
                    // The run is cancelled meanwhile.
                    let _shield = ctx.cancellation_shield()?;
                    ctx.sleep(Duration::from_secs(4)).await?;
                    self.see("inside");
                    ended
                }
                _ => match ctx.sleep(LONG).await {
                    Err(error) if form == "wrapped" => {
                        Err(ActivityError::new("Stopped", "the order stopped")
                            .with_source(error)
                            .into())
                    }
                    Err(_) if form == "replaced inside" => {
                        Err(ActivityError::new("Stopped", "the order stopped").into())
                    }
                    Err(_) if form == "handled inside" => {
                        self.see("handled");
                        Ok(())
                    }
                    Err(error) if form == "side effect before the exit" => {
                        self.ctx.side_effect(|| 1)?;
                        Err(error)
                    }
                    ended => ended,
                },
            }
        });
        match ended.await {
            Err(_) if form == "replaced inside" => {
                self.see("another error");
                Ok(())
            }
            ended => ended,
        }
    }
}

fn nobody() -> ParallelOperation {
    let options = ActivityOptions::new().task_queue("nobody");
    ParallelOperation::activity_with_options("never", options, json!([]))
}

async fn never(ctx: &WorkflowContext) -> Result<()> {
    let options = ActivityOptions::new().task_queue("nobody");
    ctx.activity_with_options("never", options, json!([]))
        .await
        .map(|_| ())
}

async fn race(ctx: WorkflowContext) -> Result<SelectionResult> {
    ctx.select(vec![
        ParallelOperation::timer(Duration::from_secs(1)),
        nobody(),
    ])
    .await
}

async fn after(ctx: &WorkflowContext, what: &str) -> Result<Value> {
    ctx.activity("after", json!([what])).await
}

async fn around(ctx: WorkflowContext, form: String) -> Result<Value> {
    let around = Around {
        ctx: ctx.clone(),
        seen: Arc::default(),
    };
    let waited = match around.body(&form).await {
        Ok(()) => after(&ctx, "next").await,
        Err(error) => Err(error),
    };
    let Err(error) = waited else {
        return waited;
    };
    around.tell(&error)?;
    if !ctx.is_cancellation_requested()? {
        // Only the scope was cancelled. The run's cancellation comes at this step.
        if let Err(error) = after(&ctx, "next").await {
            around.tell(&error)?;
        }
    }
    for what in ["released", "told"] {
        around.see(after(&ctx, what).await?);
    }
    let seen = around.seen.lock().unwrap().clone();
    ctx.activity("report", json!([seen])).await?;
    Err(error)
}

fn worker(client: Client, queue: &str, reported: Arc<Mutex<Value>>) -> Worker {
    let mut worker = Worker::new(client, queue).poll_timeout(Duration::from_secs(1));
    worker.register_workflow("around", |ctx, input: Value| async move {
        around(ctx, input[0].as_str().unwrap_or_default().to_owned()).await
    });
    worker
        .declare_workflow_signal::<Vec<Value>>("around", "never")
        .unwrap();
    worker.register_activity("after", |_, input| async move { Ok(input[0].clone()) });
    worker.register_activity("report", move |_, input| {
        let reported = Arc::clone(&reported);
        async move {
            *reported.lock().unwrap() = input[0].clone();
            Ok(Value::Null)
        }
    });
    worker
}

fn replay(export: &Value) -> Result<Vec<Value>> {
    let offline = Client::new("http://127.0.0.1:9")?;
    let worker = worker(offline, "around", Arc::default());
    let history = WorkflowHistory::from_export(export.clone())?;
    Ok(WorkflowEnvironment::from_worker(worker)
        .replay(&history)?
        .commands)
}

fn file(form: &str) -> String {
    format!("{}.json", form.replace(' ', "-"))
}

fn recorded(form: &str) -> Value {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/around-a-scope");
    let text = std::fs::read_to_string(format!("{folder}/{}", file(form)));
    serde_json::from_str(&text.unwrap_or_else(|error| panic!("{form}: {error}"))).unwrap()
}

fn events(export: &mut Value) -> &mut Vec<Value> {
    export["history_events"].as_array_mut().unwrap()
}

fn delivery(export: &mut Value) -> usize {
    let is_delivery = |event: &Value| event["type"] == "CooperativeCancellationDelivered";
    events(export)
        .iter()
        .position(is_delivery)
        .expect("the run's delivery")
}

#[test]
fn the_runs_replay_to_their_end() {
    for (form, call, ..) in FORMS {
        let mut export = recorded(form);
        let commands = replay(&export).unwrap_or_else(|error| panic!("{form}: {error}"));
        let [end] = commands.as_slice() else {
            panic!("{form}: {commands:?}");
        };
        assert_eq!(end["type"], "fail_workflow", "{form}");
        // Neither another error nor that of a scope which the workflow
        // cancelled itself is a clean end.
        let clean = !["wrapped", "cancelled by the workflow first"].contains(form);
        let marked = end["failure"]["interruption"] == "cancellation";
        assert_eq!(marked, clean, "{form}: {end}");
        let at = delivery(&mut export);
        assert_eq!(
            events(&mut export)[at]["payload"]["call_kind"],
            *call,
            "{form}"
        );
    }
}

#[test]
fn a_history_without_the_delivery_or_with_another_one_is_refused() {
    for (form, call, ..) in FORMS {
        let mut other = recorded(form);
        let at = delivery(&mut other);
        let mut without = other.clone();
        if *call == EXIT {
            events(&mut without).remove(at);
            assert!(replay(&without).is_err(), "{form}: without the delivery");
        }
        let another = if *call == EXIT { "timer" } else { EXIT };
        events(&mut other)[at]["payload"]["call_kind"] = json!(another);
        assert!(replay(&other).is_err(), "{form}: delivered at another call");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Durable Workflow Server"]
async fn the_code_around_the_scope_cleans_up_without_a_shield() {
    let env = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let client = Client::builder(env("DURABLE_WORKFLOW_SERVER_URL"))
        .token(Some(env("DURABLE_WORKFLOW_AUTH_TOKEN")))
        .build()
        .unwrap();
    let only = std::env::var("FORM").ok();
    let runs = FORMS
        .iter()
        .filter(|form| only.as_deref().is_none_or(|only| only == form.0));
    let mut wrong = Vec::new();
    for run in runs
        .map(|form| tokio::spawn(live(client.clone(), *form)))
        .collect::<Vec<_>>()
    {
        wrong.extend(run.await.unwrap().err());
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

async fn live(client: Client, form: Form) -> std::result::Result<(), String> {
    let (form, call, seen, event, count) = form;
    let queue = format!("around-{}", durable_workflow::Uuid::new_v4());
    let reported = Arc::new(Mutex::new(Value::Null));
    let worker = worker(client.clone(), &queue, Arc::clone(&reported));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ticks = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move {
            worker.register().await.unwrap();
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                if let Err(error) = worker.run_once().await {
                    eprintln!("{form}: {error}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    });
    let handle = client
        .start_workflow("around", &queue, &queue, json!([form]))
        .await
        .unwrap();
    let run = handle.run_id.clone().unwrap();
    let mut export = Value::Null;
    let mut cancelled = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        export = client.export_workflow_history(&queue, &run).await.unwrap();
        let recorded = |kind: &str| {
            events(&mut export.clone())
                .iter()
                .filter(|event| event["type"] == kind)
                .count()
        };
        if !cancelled && recorded(event) >= count {
            handle
                .cancel(durable_workflow::CancelOptions::new().reason("stop"))
                .await
                .unwrap();
            cancelled = true;
        }
        if recorded("WorkflowCancelled") > 0 {
            break;
        }
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    ticks.await.unwrap();
    if let Ok(folder) = std::env::var("DURABLE_WORKFLOW_HISTORY_DIR") {
        std::fs::write(
            format!("{folder}/{}", file(form)),
            serde_json::to_string_pretty(&export).unwrap() + "\n",
        )
        .unwrap();
    }
    let kinds: Vec<_> = events(&mut export)
        .iter()
        .map(|event| event["type"].as_str().unwrap_or_default().to_owned())
        .collect();
    let expected: Vec<_> = seen
        .iter()
        .copied()
        .chain(["released", "told"])
        .map(Value::from)
        .collect();
    let reported = reported.lock().unwrap().clone();
    if reported != Value::from(expected) || !kinds.iter().any(|kind| kind == "WorkflowCancelled") {
        return Err(format!("{form}: {reported}, {kinds:?}"));
    }
    let at = delivery(&mut export);
    let delivered = events(&mut export)[at]["payload"]["call_kind"].clone();
    if delivered != call {
        return Err(format!("{form}: delivered at {delivered}"));
    }
    replay(&export)
        .map(|_| ())
        .map_err(|error| format!("{form}: {error}"))
}
