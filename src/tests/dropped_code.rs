//! A workflow's values are dropped wherever it waits. By then the task is
//! decided, and their `Drop` changes nothing.

use super::*;
use crate::local_activity::WorkflowTurn;
use std::sync::atomic::AtomicBool;

type Lines = Arc<Mutex<Vec<String>>>;

/// Keeps what the worker logs about a panic in a `Drop`.
#[derive(Clone, Default)]
struct Log(Lines);

struct Line(String);
impl tracing::field::Visit for Line {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0 += &format!("{}={value:?} ", field.name());
    }
}

impl tracing::Subscriber for Log {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = Line(String::new());
        event.record(&mut line);
        if line.0.contains("a Drop in the code") {
            self.0.lock().unwrap().push(line.0);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Runs `1` when it is dropped, unless it holds a result by then.
struct OnDrop<F: FnMut()>(F, Option<Value>);
impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        if self.1.is_none() {
            (self.0)();
        }
    }
}

fn missing() {
    panic!("the receipt is missing");
}

fn kinds(commands: &[Value]) -> Vec<&str> {
    let types = commands.iter();
    types.map(|one| one["type"].as_str().unwrap()).collect()
}

/// A worker whose workflow runs a local activity and then waits for a timer.
fn charging(
    on_drop: impl Fn(WorkflowContext) + Clone + Send + Sync + 'static,
) -> (MockWorkerServer, Worker, WorkflowTask, Arc<AtomicUsize>) {
    let (server, mut worker, task) = local_activity::setup("slow");
    worker.register_workflow("local.workflow", move |ctx, _| {
        let on_drop = on_drop.clone();
        async move {
            let inner = ctx.clone();
            let mut receipt = OnDrop(move || on_drop(inner.clone()), None);
            let charged = ctx.local_activity("charge", json!([])).await?;
            ctx.sleep(Duration::from_secs(60)).await?;
            receipt.1 = Some(charged);
            Ok(json!("ok"))
        }
    });
    let ran = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&ran);
    worker.register_activity("charge", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!("charged")) }
    });
    (server, worker, task, ran)
}

/// The panic took the decision with it, and each new try ran the local activity
/// again.
#[tokio::test]
async fn a_panic_in_a_drop_leaves_the_decision_of_the_task() {
    let log = Log::default();
    let _logs = tracing::subscriber::set_default(log.clone());
    let (_server, worker, mut task, ran) = charging(|_| missing());
    let turn = worker.execute_workflow_turn(task.clone(), None, None).await;
    let Ok(WorkflowTurn::Decided(decision)) = turn else {
        panic!("the decision was lost");
    };
    assert_eq!(
        kinds(&decision.commands),
        ["record_local_activity", "start_timer"]
    );
    {
        let lines = log.0.lock().unwrap();
        assert_eq!(lines.len(), 1);
        for part in [
            "workflow_type=local.workflow",
            "run_id=\"local-run\"",
            "panic=\"the receipt is missing\"",
        ] {
            assert!(lines[0].contains(part), "{}", lines[0]);
        }
    }

    // The code runs twice for this task, and the log tells of it once.
    task.history_events = local_activity::committed_local_history(&decision.commands[0]);
    for _ in 0..2 {
        let turn = worker.execute_workflow_turn(task.clone(), None, None).await;
        assert!(matches!(turn, Ok(WorkflowTurn::Decided(_))));
    }
    assert_eq!(log.0.lock().unwrap().len(), 1);
    assert_eq!(ran.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_drop_starts_nothing() {
    let seen: Arc<Mutex<Vec<bool>>> = Arc::default();
    let called = Arc::new(AtomicBool::new(false));
    let (refused, effect) = (Arc::clone(&seen), Arc::clone(&called));
    let (_server, worker, task, _) = charging(move |ctx| {
        let _step = ctx.start(ctx.activity("step", json!([])));
        let _near = ctx.start(ctx.local_activity("charge", json!([])));
        let value = ctx.side_effect(|| effect.store(true, Ordering::SeqCst));
        let typed = ctx.side_effect_avro_value(|| {
            effect.store(true, Ordering::SeqCst);
            AvroValue::Null
        });
        refused.lock().unwrap().extend([
            matches!(value, Err(Error::WorkflowNotRunning)),
            matches!(typed, Err(Error::WorkflowNotRunning)),
            matches!(ctx.uuid_v4(), Err(Error::WorkflowNotRunning)),
        ]);
    });
    let turn = worker.execute_workflow_turn(task, None, None).await;
    let Ok(WorkflowTurn::Decided(decision)) = turn else {
        panic!("the decision was lost");
    };
    assert_eq!(
        kinds(&decision.commands),
        ["record_local_activity", "start_timer"]
    );
    assert_eq!(*seen.lock().unwrap(), [true; 3]);
    assert!(!called.load(Ordering::SeqCst));
}

/// The worker stops, or it loses the task, while a local activity runs.
#[tokio::test]
async fn a_panic_in_a_drop_stays_in_a_task_that_ends_early() {
    let log = Log::default();
    let _logs = tracing::subscriber::set_default(log.clone());
    let (_server, mut worker, task) = local_activity::setup("slow");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        let _receipt = OnDrop(missing, None);
        ctx.local_activity("charge", json!([])).await
    });
    worker.register_activity("charge", |_, _| std::future::pending());
    let turn = worker.execute_workflow_turn(task, None, None);
    assert!(tokio::time::timeout(Duration::from_millis(50), turn)
        .await
        .is_err());
    assert_eq!(log.0.lock().unwrap().len(), 1);
}

/// Only what runs after the decision is contained.
#[tokio::test]
async fn a_panic_in_a_drop_of_running_code_fails_the_task() {
    let (_server, mut worker, task) = local_activity::setup("slow");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        {
            let _receipt = OnDrop(missing, None);
        }
        ctx.sleep(Duration::from_secs(60)).await?;
        Ok(json!("ok"))
    });
    let turn = std::panic::AssertUnwindSafe(worker.execute_workflow_turn(task, None, None));
    assert!(turn.catch_unwind().await.is_err());
}

/// A query and the check of an update run the code up to where it waits, too.
#[tokio::test]
async fn a_drop_does_not_reach_a_query_or_an_update() {
    let log = Log::default();
    let _logs = tracing::subscriber::set_default(log.clone());
    for panics in [false, true] {
        let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "rust-workers")
            .worker_id("observer");
        worker.register_replayed_workflow(
            "stamped",
            || "new",
            move |ctx, _, state| async move {
                let (inner, kept) = (ctx.clone(), state.clone());
                let mut guard = OnDrop(
                    move || {
                        kept.update(|stage| *stage = "dropped").unwrap();
                        let _step = inner.start(inner.activity("step", json!([])));
                        assert!(!panics, "the receipt is missing");
                    },
                    None,
                );
                state.update(|stage| *stage = "waiting")?;
                ctx.sleep(Duration::from_secs(1)).await?;
                guard.1 = Some(Value::Null);
                Ok(Value::Null)
            },
        );
        worker.register_replayed_query::<&str, _, _>(
            "stamped",
            "stamp",
            |_, stage, _| async move { Ok(json!(*stage)) },
        );
        worker.register_update("stamped", "restamp", |_, args| async move { Ok(args) });
        worker.register_replayed_update_validator(
            "stamped",
            "restamp",
            |_, stage: Arc<&str>, _| {
                assert_eq!(*stage, "waiting");
                Ok(())
            },
        );
        let waiting = observation_side_effect::waiting();
        assert_eq!(
            observation_side_effect::observed(&worker, waiting.clone()).await,
            json!("waiting")
        );
        worker
            .decide_update_validation(observation_side_effect::validation(waiting))
            .await
            .unwrap();
    }
    assert_eq!(log.0.lock().unwrap().len(), 2);
}
