//! Code that no longer fits the history fails the workflow task, whatever the
//! workflow does with the error.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

const WAITING: [&str; 15] = [
    "activity",
    "local activity",
    "timer",
    "child",
    "condition",
    "true condition",
    "signal",
    "external signal",
    "nexus",
    "group",
    "settled group",
    "race",
    "scope",
    "step in a body",
    "started activity",
];

const AT_ONCE: [&str; 6] = [
    "side effect",
    "search attributes",
    "memo",
    "stream",
    "close a stream",
    "version",
];

async fn step(ctx: &WorkflowContext, kind: &str) -> Result<()> {
    let members = || {
        vec![
            ParallelOperation::activity("work", json!([])),
            ParallelOperation::timer(Duration::from_secs(1)),
        ]
    };
    let options = ConditionWaitOptions::new("ready", "v1");
    match kind {
        "activity" => ctx.activity("work", json!([])).await.map(drop),
        "local activity" => ctx.local_activity("work", json!([])).await.map(drop),
        "timer" => ctx.sleep(Duration::from_secs(1)).await,
        "child" => {
            let child =
                ctx.start_child_workflow("child", ChildWorkflowOptions::new("q"), json!([]));
            child.await.map(drop)
        }
        "condition" => ctx.wait_condition(options, || Ok(false)).await.map(drop),
        "true condition" => ctx.wait_condition(options, || Ok(true)).await.map(drop),
        "signal" => ctx.wait_signal("go").await.map(drop),
        "external signal" => {
            let signal = ctx.signal_external_workflow("other", "go", json!([]));
            signal.await.map(drop)
        }
        "nexus" => {
            let call = ctx.call_nexus_service("endpoint", "service", "operation", json!([]));
            call.await.map(drop)
        }
        "group" => ctx.parallel(members()).await.map(drop),
        "settled group" => ctx.parallel_settled(members()).await.map(drop),
        "race" => ctx.select(members()).await.map(drop),
        "scope" => ctx.open_cancellation_scope(false).await.map(drop),
        "step in a body" => {
            let body =
                |ctx: WorkflowContext| async move { ctx.sleep(Duration::from_secs(1)).await };
            ctx.cancellation_scope(false, body).await
        }
        "started activity" => {
            let started = ctx.start(ctx.activity("work", json!([])));
            started.await.map(drop)
        }
        "side effect" => ctx
            .side_effect(|| json!("text"))
            .and_then(|_| ctx.side_effect(|| 1).map(drop)),
        "search attributes" => {
            ctx.upsert_search_attributes(SearchAttributeUpdate::new().keyword("state", "new")?)
        }
        "memo" => ctx.upsert_memo(json!({"state": "new"})),
        "stream" => {
            let item = WorkflowStreamAppendItem::new(json!(1))?;
            ctx.append_workflow_stream("output", &[item], None)
        }
        "close a stream" => ctx.close_workflow_stream("output", None),
        "version" => ctx.get_version("change", 1, 2).map(drop),
        _ => unreachable!("{kind}"),
    }
}

/// The workflow ignores what becomes of its first step. History has `recorded`
/// instead of it, which the workflow's next step fits.
fn ignores(kind: &'static str) -> (Result<Vec<Value>>, bool) {
    let went_on = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&went_on);
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("ignores", move |ctx, _| {
        let seen = Arc::clone(&seen);
        async move {
            drop(step(&ctx, kind).await);
            seen.store(true, Ordering::Relaxed);
            if matches!(kind, "stream" | "close a stream" | "side effect") {
                ctx.sleep(Duration::from_secs(1)).await?;
            } else {
                ctx.side_effect(|| 1)?;
            }
            Ok(Value::Null)
        }
    });
    worker
        .declare_workflow_signal::<()>("ignores", "go")
        .unwrap();
    worker.register_activity("work", |_, _| async move { Ok(Value::Null) });
    let recorded = if matches!(kind, "stream" | "close a stream" | "side effect") {
        let timer = json!({"sequence": 1, "timer_id": "timer", "delay_seconds": 1});
        vec![
            history_event("TimerScheduled", timer.clone()),
            history_event("TimerFired", timer.clone()),
        ]
    } else {
        let value = json!({"sequence": 1, "result": fixture_envelope(json!(1))});
        vec![history_event("SideEffectRecorded", value)]
    };
    let ended = worker.execute_workflow_task(workflow_task("ignores", recorded, DEFAULT_CODEC));
    (ended, went_on.load(Ordering::Relaxed))
}

#[test]
fn a_workflow_that_ignores_a_changed_step_fails_its_task() {
    let mut wrong = Vec::new();
    for kind in WAITING.into_iter().chain(AT_ONCE) {
        let (ended, went_on) = ignores(kind);
        let failed = matches!(ended, Err(Error::NonDeterministicReplay(_)));
        if !failed || went_on == WAITING.contains(&kind) {
            wrong.push(format!("{kind}: {went_on} {ended:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
