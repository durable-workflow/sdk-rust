//! Each kind of call at each place around the cancellation of a scope. A call
//! that came first keeps its recorded step. One without a shield that comes after
//! it runs nothing and leaves nothing in history, although the next recorded step
//! is from a call of the same kind.

use durable_workflow::{
    json, CancelOptions, ChildWorkflowOptions, Client, ConditionWaitOptions, Error,
    ParallelOperation, Result, StickyCacheOptions, Uuid, Worker, WorkflowContext,
    WorkflowResultOptions,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::mpsc, time::sleep};

const KINDS: [&str; 18] = [
    "activity",
    "child",
    "timer",
    "signal",
    "early signal",
    "condition",
    "group",
    "race",
    "race with a signal",
    "race with a condition",
    "scope",
    "two started",
    "a side effect after a start",
    "a version after a start",
    "a scope's cancellation after a start",
    "a side effect beside it",
    "a version beside it",
    "a scope's cancellation beside it",
];

/// "open" is a call that is still open when the cancellation comes, "later" one
/// that comes last. A call named "never" must not run.
async fn call(
    ctx: WorkflowContext,
    kind: &'static str,
    name: &'static str,
    queue: String,
    reached: mpsc::UnboundedSender<&'static str>,
) -> Result<()> {
    let args = || json!([name]);
    let work = || ParallelOperation::activity("work", args());
    let hour = || ParallelOperation::timer(Duration::from_secs(3600));
    let limit = if name == "open" { 3_600_000 } else { 50 };
    let limit = Duration::from_millis(limit);
    let ready = || ConditionWaitOptions::new("ready", "v1");
    match kind {
        "activity" => ctx.activity("work", args()).await.map(drop),
        "child" => {
            let options = ChildWorkflowOptions::new(queue);
            ctx.start_child_workflow("child", options, args())
                .await
                .map(drop)
        }
        "timer" => ctx.sleep(limit).await,
        "signal" => {
            let _ = reached.send(name);
            ctx.wait_signal("proceed").await.map(drop)
        }
        // It comes while an activity runs that the workflow calls before it waits.
        "early signal" => {
            if name != "never" && name != "open" {
                let _ = reached.send(name);
                let told = json!([format!("told {name}")]);
                ctx.activity("work", told).await?;
            }
            ctx.wait_signal("proceed").await.map(drop)
        }
        "condition" => ctx
            .wait_condition(ready().timeout(limit), || Ok(false))
            .await
            .map(drop),
        "group" if name == "later" => ctx
            .parallel_cancel_remaining(vec![work(), work()])
            .await
            .map(drop),
        "group" => ctx.parallel_settled(vec![work(), work()]).await.map(drop),
        "race" => ctx.select(vec![work(), hour()]).await.map(drop),
        "race with a signal" => {
            let _ = reached.send(name);
            let signals = ["proceed", "other"].map(ParallelOperation::signal);
            ctx.select(signals.into()).await.map(drop)
        }
        "race with a condition" => {
            let ready = ParallelOperation::condition(ready(), move || Ok(name != "open"));
            ctx.select(vec![ready, hour()]).await.map(drop)
        }
        "scope" => ctx
            .cancellation_scope(name == "later", |ctx| async move {
                ctx.activity("work", args()).await
            })
            .await
            .map(drop),
        "two started" => {
            let first = ctx.start(ctx.activity("work", args()));
            let second = ctx.start(ctx.activity("work", args()));
            let (first, second) = (first.await, second.await);
            first.and(second).map(drop)
        }
        // The last step that history has before the cancellation is one that
        // doesn't ask whether its scope is cancelled.
        _ => {
            let inner = ctx
                .cancellation_scope(false, |ctx| async move {
                    Ok(ctx.current_cancellation_scope().unwrap())
                })
                .await?;
            let last = || match kind {
                _ if kind.starts_with("a side effect") => ctx.side_effect(|| 1).map(drop),
                _ if kind.starts_with("a version") => ctx.patched(name).map(drop),
                _ => inner.cancel(None),
            };
            if kind.ends_with("after a start") {
                let step = ctx.start(ctx.activity("work", args()));
                last()?;
                return step.await.map(drop);
            }
            let beside = async { last() };
            let (step, beside) = tokio::join!(ctx.activity("work", args()), beside);
            beside.and(step.map(drop))
        }
    }
}

fn cancelled(at: &str, outcome: Result<()>) -> Result<()> {
    match outcome {
        Err(error) if error.is_cancellation() => Ok(()),
        other => Err(Error::activity_handler(format!(
            "{at} gave {other:?}, not the cancellation"
        ))),
    }
}

async fn run(
    ctx: WorkflowContext,
    kind: &'static str,
    place: &'static str,
    queue: String,
    reached: mpsc::UnboundedSender<&'static str>,
) -> Result<()> {
    let step =
        |ctx: &WorkflowContext, name| call(ctx.clone(), kind, name, queue.clone(), reached.clone());
    ctx.cancellation_scope(false, |ctx| async move {
        if place == "before" {
            step(&ctx, "first").await?;
        }
        if place == "open" {
            return cancelled("the open call", step(&ctx, "open").await);
        }
        ctx.current_cancellation_scope().unwrap().cancel(None)?;
        let timer = ctx.sleep(Duration::from_secs(3600)).await;
        cancelled("the next timer", timer)?;
        if place == "after" {
            for _ in 0..2 {
                cancelled("the call after it", step(&ctx, "never").await)?;
            }
        }
        if place == "shield" {
            let shielded = |ctx: WorkflowContext| async move { step(&ctx, "shielded").await };
            ctx.cancellation_scope(true, shielded).await?;
        }
        Ok(())
    })
    .await?;
    let _shield = ctx.cancellation_shield()?;
    step(&ctx, "later").await?;
    ctx.activity("work", json!(["last 1"])).await?;
    ctx.activity("work", json!(["last 2"])).await?;
    Ok(())
}

async fn case(
    client: Client,
    kind: &'static str,
    place: &'static str,
    cache: usize,
) -> Option<String> {
    let queue = format!("scope-rule-{}", Uuid::new_v4());
    let ran = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
    let (reached, mut signals) = mpsc::unbounded_channel();
    let mut worker = Worker::new(client.clone(), &queue);
    if cache > 0 {
        worker = worker.sticky_cache(StickyCacheOptions::new(cache)).unwrap();
    }
    worker.register_activity("work", {
        let ran = ran.clone();
        move |_, input| {
            let name = input[0].as_str().unwrap().to_owned();
            *ran.lock().unwrap().entry(name.clone()).or_default() += 1;
            async move {
                if name.starts_with("told") {
                    sleep(Duration::from_secs(1)).await;
                }
                if name == "open" {
                    sleep(Duration::from_secs(3)).await;
                }
                Ok(json!(name))
            }
        }
    });
    worker.register_workflow("child", |ctx, input| async move {
        ctx.activity("work", input).await
    });
    let on = queue.clone();
    worker.register_workflow("around", move |ctx, _| {
        let (queue, reached) = (on.clone(), reached.clone());
        async move {
            run(ctx, kind, place, queue, reached)
                .await
                .map(|()| json!("done"))
        }
    });
    for signal in ["proceed", "other"] {
        worker
            .declare_workflow_signal::<(String,)>("around", signal)
            .unwrap();
    }
    let done = tokio::sync::Notify::new();
    let outcome = async {
        let handle = client
            .start_workflow("around", &queue, &queue, json!([]))
            .await
            .unwrap();
        let watch = async {
            if place == "open" {
                sleep(Duration::from_millis(1500)).await;
                handle.cancel(CancelOptions::default()).await.unwrap();
            }
            let options = WorkflowResultOptions::default().timeout(Duration::from_secs(40));
            let outcome = handle.result(options).await;
            done.notify_one();
            outcome
        };
        let send = async {
            let mut sent = vec!["open", "never"];
            while let Some(name) = signals.recv().await {
                if !sent.contains(&name) {
                    sent.push(name);
                    sleep(Duration::from_millis(200)).await;
                    handle.signal("proceed", json!([name])).await.unwrap();
                }
            }
        };
        tokio::select! { outcome = watch => outcome, () = send => unreachable!() }
    };
    let (worked, outcome) = tokio::join!(worker.run_until(done.notified()), outcome);
    let ran = ran.lock().unwrap();
    let times = if ["group", "two started"].contains(&kind) {
        2
    } else {
        1
    };
    let good = match &outcome {
        Ok(_) => place != "open",
        Err(Error::WorkflowCancelled(_)) => place == "open",
        _ => false,
    };
    let twice = ran.iter().any(|(name, count)| {
        name == "never" || *count > times || name.starts_with("last") && *count != 1
    });
    let whole = ran.contains_key("last 1") && ran.contains_key("last 2");
    (!good || twice || !whole || worked.is_err())
        .then(|| format!("{kind}/{place}/cache {cache}: {outcome:?}, ran {ran:?}, {worked:?}"))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn each_kind_of_call_around_the_cancellation_of_its_scope() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok())
        .build()
        .unwrap();
    let mut wrong = Vec::new();
    for cache in [0, 100] {
        for place in ["before", "open", "after", "shield"] {
            let cases = KINDS.map(|kind| tokio::spawn(case(client.clone(), kind, place, cache)));
            for case in cases {
                wrong.extend(case.await.unwrap());
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
