//! The cancellation of a scope is prepared at a step that takes a while to stop.
//! Meanwhile the workflow goes on outside the scope, and comes to a call that
//! belongs to it. The delivery keeps its step: the call waits for it, sends
//! nothing and gets the scope's cancellation. A new step in a shield runs, and
//! belongs to the scope around the cancelled one.

use durable_workflow::{
    json, ActivityOptions, CancellationPolicy, ChildWorkflowOptions, Client, ConditionWaitOptions,
    Error, ParallelOperation, Result, StickyCacheOptions, Uuid, Worker, WorkflowContext,
    WorkflowResultOptions,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::sleep;

const KINDS: [&str; 10] = [
    "activity",
    "child",
    "timer",
    "signal",
    "condition",
    "group",
    "race",
    "race with a condition",
    "scope",
    "a race's member that never started",
];

/// How the step ends that the delivery is prepared at.
const ENDS: [&str; 4] = ["cancelled", "by itself", "too late", "activity"];

/// A race's member belongs to the scope of the race, also if it's awaited in a shield.
fn runs(kind: &str, shielded: bool) -> bool {
    shielded && kind != KINDS[9]
}

type Log = Arc<Mutex<Vec<String>>>;

async fn call(ctx: WorkflowContext, kind: &str, name: &str, queue: &str) -> Result<()> {
    let work = || ParallelOperation::activity("work", json!([name]));
    let moment = || ParallelOperation::timer(Duration::from_millis(50));
    let wait = || ConditionWaitOptions::new("ready", "v1").timeout(Duration::from_millis(50));
    match kind {
        "activity" => ctx.activity("work", json!([name])).await.map(drop),
        "child" => {
            let options = ChildWorkflowOptions::new(queue);
            let child = ctx.start_child_workflow("child", options, json!([name]));
            child.await.map(drop)
        }
        "timer" => ctx.sleep(Duration::from_millis(50)).await,
        "signal" => ctx.wait_signal("proceed").await.map(drop),
        "condition" => ctx.wait_condition(wait(), || Ok(false)).await.map(drop),
        "group" => ctx.parallel(vec![work(), work()]).await.map(drop),
        "race" => ctx.select(vec![work(), moment()]).await.map(drop),
        "race with a condition" => {
            let ready = ParallelOperation::condition(wait(), || Ok(true));
            ctx.select(vec![ready, moment()]).await.map(drop)
        }
        "scope" => {
            let inner =
                |ctx: WorkflowContext| async move { ctx.activity("work", json!(["inner"])).await };
            ctx.cancellation_scope(false, inner).await.map(drop)
        }
        _ => unreachable!(),
    }
}

async fn around(
    ctx: WorkflowContext,
    kind: &str,
    ends: &str,
    shielded: bool,
    queue: &str,
) -> Result<()> {
    let (kept, unstarted, slow) = ctx
        .cancellation_scope(false, |ctx| async move {
            let ready = ConditionWaitOptions::new("ready", "v1");
            let race = vec![
                ParallelOperation::condition(ready, || Ok(true)),
                ParallelOperation::activity("work", json!(["unstarted"])),
            ];
            let unstarted = ctx.select(race).await?.handles.remove(1);
            let policy = CancellationPolicy::WaitCancellationCompleted;
            let slow: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>> =
                if ends == "activity" {
                    let options = ActivityOptions::new().cancellation_policy(policy);
                    let slow = ctx.start(ctx.activity_with_options("slow", options, json!([])));
                    Box::pin(async move { slow.await.map(drop) })
                } else {
                    let options = ChildWorkflowOptions::new(queue).cancellation_policy(policy);
                    let slow = ctx.start(ctx.start_child_workflow("slow", options, json!([ends])));
                    Box::pin(async move { slow.await.map(drop) })
                };
            ctx.sleep(Duration::from_millis(500)).await?;
            let scope = ctx.current_cancellation_scope().unwrap();
            let cleanup = if ends == "too late" { 3 } else { 600 };
            scope.cancel_with_cleanup_timeout(None, Duration::from_secs(cleanup))?;
            Ok((ctx.clone(), unstarted, slow))
        })
        .await?;
    ctx.sleep(Duration::from_millis(1500)).await?;
    for name in ["first", "second"] {
        let shield = shielded.then(|| ctx.cancellation_shield()).transpose()?;
        let outcome = if kind == KINDS[9] {
            unstarted.await_result().await.map(drop)
        } else {
            call(kept.clone(), kind, name, queue).await
        };
        drop(shield);
        let good = match &outcome {
            Ok(()) => runs(kind, shielded),
            Err(error) => !runs(kind, shielded) && error.is_cancellation(),
        };
        if !good {
            return Err(Error::activity_handler(format!(
                "the {name} call gave {outcome:?}"
            )));
        }
        ctx.activity("work", json!([format!("after the {name}")]))
            .await?;
    }
    let slow = slow.await;
    if !matches!(&slow, Err(error) if error.is_cancellation()) {
        return Err(Error::activity_handler(format!(
            "the slow step gave {slow:?}"
        )));
    }
    ctx.activity("work", json!(["last"])).await.map(drop)
}

async fn case(
    client: Client,
    kind: &'static str,
    ends: &'static str,
    shielded: bool,
    cache: usize,
) -> Option<String> {
    let queue = format!("prepared-earlier-{}", Uuid::new_v4());
    let log = Log::default();
    let note = |log: &Log| {
        let log = log.clone();
        move |what: &str| log.lock().unwrap().push(what.to_owned())
    };
    let mut worker = Worker::new(client.clone(), &queue);
    if cache > 0 {
        worker = worker.sticky_cache(StickyCacheOptions::new(cache)).unwrap();
    }
    let noted = note(&log);
    worker.register_activity("work", move |_, input| {
        noted(input[0].as_str().unwrap());
        async move { Ok(input) }
    });
    let noted = note(&log);
    worker.register_activity("slow", move |ctx, _| {
        let noted = noted.clone();
        async move {
            while ctx.heartbeat(json!({})).await.is_ok() {
                sleep(Duration::from_millis(200)).await;
            }
            sleep(Duration::from_secs(5)).await;
            noted("stopped");
            Ok(json!(null))
        }
    });
    worker.register_workflow("child", |ctx, input| async move {
        ctx.activity("work", input).await
    });
    worker.register_workflow("slow", |ctx, input| async move {
        let ended = ctx.sleep(Duration::from_secs(3600)).await;
        let _shield = ctx.cancellation_shield()?;
        let takes = if input[0] == "too late" { 9 } else { 5 };
        ctx.sleep(Duration::from_secs(takes)).await?;
        ctx.activity("work", json!(["stopped"])).await?;
        if input[0] == "by itself" {
            return Ok(json!("ended"));
        }
        ended.map(|()| json!(null))
    });
    let on = queue.clone();
    worker.register_workflow("around", move |ctx, _| {
        let queue = on.clone();
        async move {
            around(ctx, kind, ends, shielded, &queue)
                .await
                .map(|()| json!("done"))
        }
    });
    worker
        .declare_workflow_signal::<(String,)>("around", "proceed")
        .unwrap();
    let handle = client
        .start_workflow("around", &queue, &queue, json!([]))
        .await
        .unwrap();
    if shielded && kind == "signal" {
        for name in ["first", "second"] {
            handle.signal("proceed", json!([name])).await.unwrap();
        }
    }
    let done = tokio::sync::Notify::new();
    let outcome = async {
        let options = WorkflowResultOptions::default().timeout(Duration::from_secs(40));
        let outcome = handle.result(options).await;
        done.notify_one();
        outcome
    };
    let (worked, outcome) = tokio::join!(worker.run_until(done.notified()), outcome);
    let export = client
        .export_workflow_history(&queue, handle.run_id.as_deref().unwrap())
        .await
        .unwrap();
    let events = export["history_events"].as_array().unwrap();
    let at = |kind: &str, nth| {
        let mut found = events
            .iter()
            .enumerate()
            .filter(|(_, event)| event["type"] == kind);
        found.nth(nth).map(|(index, _)| index)
    };
    let (prepared, fired) = (
        at("CancellationScopeDeliveryPrepared", 0),
        at("TimerFired", 1),
    );
    let ordered = prepared.is_some()
        && prepared < fired
        && at("CancellationScopeDelivered", 0).is_none_or(|delivered| fired < Some(delivered));
    let log = log.lock().unwrap();
    let place = |name: &str| log.iter().position(|noted| noted == name);
    // At the deadline of its cleanup, the delivery doesn't wait for the step any more.
    let waited = ends == "too late" || place("stopped") < place("after the first");
    let once = ["after the first", "after the second", "last"]
        .iter()
        .all(|name| log.iter().filter(|noted| noted == name).count() == 1);
    let sent = log
        .iter()
        .any(|noted| ["first", "second", "inner", "unstarted"].contains(&noted.as_str()));
    let good = outcome.is_ok()
        && worked.is_ok()
        && once
        && ordered
        && (runs(kind, shielded) || !sent)
        && (shielded || waited);
    let why = match &outcome {
        Ok(_) => "ok".to_owned(),
        Err(error) => error.to_string().chars().take(300).collect(),
    };
    (!good).then(|| format!("{kind}/{ends}/shielded {shielded}/cache {cache}: {why}, ordered {ordered}, waited {waited}, {log:?}, {queue}"))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_call_after_the_delivery_was_prepared_at_an_earlier_step() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok())
        .build()
        .unwrap();
    let mut wrong = Vec::new();
    for cache in [0, 100] {
        for shielded in [false, true] {
            for ends in ENDS {
                let cases = KINDS
                    .map(|kind| tokio::spawn(case(client.clone(), kind, ends, shielded, cache)));
                for case in cases {
                    wrong.extend(case.await.unwrap());
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
