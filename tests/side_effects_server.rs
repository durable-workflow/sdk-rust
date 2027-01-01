//! A side effect's function runs once, although the worker can replay the
//! workflow several times in one task.

use durable_workflow::{
    json, CancelOptions, CancellationPolicy, ChildWorkflowOptions, Client, ParallelOperation,
    Result, Value, Worker, WorkflowContext, WorkflowResultOptions,
};
use std::collections::BTreeMap;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::Mutex;
use std::task::Poll;
use std::time::Duration;

static RUNS: Mutex<BTreeMap<String, u32>> = Mutex::new(BTreeMap::new());

const HOUR: Duration = Duration::from_secs(3600);

/// Runs a function that counts itself. All calls have the same place in the code.
fn effect(ctx: &WorkflowContext, kind: &str, name: &str) -> Result<()> {
    let name = format!("{kind}: {name}");
    let result = ctx.side_effect(|| {
        let mut runs = RUNS.lock().unwrap();
        *runs.entry(name.clone()).or_default() += 1;
        name.clone()
    })?;
    assert_eq!(result, name, "the result of another call");
    Ok(())
}

async fn effects(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let kind = input[0].as_str().unwrap();
    let queue = input[1].as_str().unwrap();
    effect(&ctx, kind, "first")?;
    if kind == "local activity" {
        let slow = ctx.local_activity("slow", json!([]));
        let stopped = slow.await;
        effect(&ctx, kind, "after it")?;
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("quick", json!([])).await?;
        return stopped;
    }
    let child = |at: &WorkflowContext| {
        let options = ChildWorkflowOptions::new(queue)
            .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
        at.start_child_workflow("kid", options, json!([]))
    };
    if kind == "cancelled run" {
        {
            let _shield = ctx.cancellation_shield()?;
            ctx.sleep(Duration::from_secs(5)).await?;
        }
        effect(&ctx, kind, "after the shield")?;
        let started = ctx.start(child(&ctx));
        effect(&ctx, kind, "after the start")?;
        let stopped = started.await;
        effect(&ctx, kind, "after the child")?;
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("quick", json!([])).await?;
        return stopped.map(|_| Value::Null);
    }
    let scoped = ctx.cancellation_scope(false, |at| async move {
        effect(&at, kind, "in the scope")?;
        let mut other = at.start(at.activity("quick", json!([])));
        let earlier = kind.starts_with("earlier").then(|| at.start(child(&at)));
        at.sleep(Duration::from_secs(1)).await?;
        at.current_cancellation_scope().unwrap().cancel(None)?;
        effect(&at, kind, "after the request")?;
        if kind.starts_with("started") || earlier.is_some() {
            // The next start is the first step that the cancellation can reach.
            let _shield = at.cancellation_shield()?;
            at.activity("quick", json!([])).await?;
        }
        let child = || child(&at);
        match kind {
            "earlier child" => {
                effect(&at, kind, "before its await")?;
                earlier.unwrap().await.map(drop)
            }
            "earlier child and left" => {
                effect(&at, kind, "before the end")?;
                Ok(())
            }
            "started child" => {
                let _child = at.start(child());
                effect(&at, kind, "after the start")?;
                let inner = at.cancellation_scope(false, |at| async move { at.sleep(HOUR).await });
                inner.await
            }
            "started steps" => {
                let _timer = at.start(at.sleep(HOUR));
                effect(&at, kind, "after the timer")?;
                let _activity = at.start(at.activity("quick", json!([])));
                effect(&at, kind, "after the activity")?;
                let group = vec![
                    ParallelOperation::timer(HOUR),
                    ParallelOperation::timer(HOUR),
                ];
                let _group = at.start(at.parallel(group));
                effect(&at, kind, "after the group")?;
                at.sleep(HOUR).await
            }
            // The workflow gets the cancellation at the await, so it isn't cancelled here
            // yet, neither before the delivery nor after it.
            "started and asked" => {
                let _child = at.start(child());
                let asked = at.is_cancellation_requested()?;
                effect(&at, kind, if asked { "asked, yes" } else { "asked, no" })?;
                at.sleep(HOUR).await
            }
            // Only after the delivery does the child win the race. The side effect of the way
            // that is dropped doesn't run.
            "started and raced" => {
                let mut child = at.start(child());
                let won = poll_fn(|cx| {
                    if Pin::new(&mut child).poll(cx).is_ready() {
                        return Poll::Ready("the child won");
                    }
                    Pin::new(&mut other).poll(cx).map(|_| "the other won")
                });
                let won = won.await;
                effect(&at, kind, won)?;
                at.sleep(HOUR).await
            }
            // The other step's result is the same both times.
            "started and awaited" => {
                let _child = at.start(child());
                (&mut other).await?;
                effect(&at, kind, "after the other")?;
                at.sleep(HOUR).await
            }
            // Code that doesn't pass on the error of the side effect that can't run yet.
            "started and unwrapped" => {
                let _child = at.start(child());
                effect(&at, kind, "after the start").unwrap();
                at.sleep(HOUR).await
            }
            "started and ignored" => {
                let _child = at.start(child());
                let _ = effect(&at, kind, "after the start");
                let _ = effect(&at, kind, "after that");
                at.activity("quick", json!([])).await.map(drop)
            }
            "started and left" => {
                let _child = at.start(child());
                effect(&at, kind, "after the start")?;
                Ok(())
            }
            _ => at.sleep(HOUR).await,
        }
    });
    drop(scoped.await);
    effect(&ctx, kind, "after the scope")?;
    ctx.activity("quick", json!([])).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn each_side_effect_runs_once() {
    let env = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let client = Client::builder(env("DURABLE_WORKFLOW_SERVER_URL"))
        .token(Some(env("DURABLE_WORKFLOW_AUTH_TOKEN")))
        .build()
        .unwrap();
    let queue = format!("effects-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue);
    worker.register_workflow("effects", effects);
    worker.register_workflow("kid", |ctx, _: Value| async move {
        ctx.sleep(HOUR).await?;
        Ok(Value::Null)
    });
    worker.register_activity("quick", |_, _: Value| async { Ok(Value::Null) });
    worker.register_activity("slow", |ctx, _: Value| async move {
        loop {
            ctx.heartbeat(json!([])).await?;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        #[allow(unreachable_code)]
        Ok(Value::Null)
    });
    let kinds = [
        ("plain", 4),
        ("started child", 5),
        ("started steps", 7),
        ("started and left", 5),
        ("started and unwrapped", 5),
        ("started and ignored", 6),
        ("started and asked", 5),
        ("started and raced", 5),
        ("started and awaited", 5),
        ("earlier child", 5),
        ("earlier child and left", 5),
        ("cancelled run", 4),
        ("local activity", 2),
    ];
    let checks = async {
        for (kind, _) in kinds {
            let id = format!("{queue}-{}", kind.replace(' ', "-"));
            let input = json!([kind, queue]);
            let run = client
                .start_workflow("effects", &queue, &id, input)
                .await
                .unwrap();
            if kind == "local activity" || kind == "cancelled run" {
                tokio::time::sleep(Duration::from_secs(3)).await;
                run.cancel(CancelOptions::new()).await.unwrap();
            }
            let options = WorkflowResultOptions::new().timeout(Duration::from_secs(30));
            let ended: std::result::Result<Value, _> = run.result(options).await;
            println!("{kind}: {ended:?}");
        }
    };
    worker.run_until(checks).await.unwrap();
    let runs = RUNS.lock().unwrap();
    println!("{runs:#?}");
    for (kind, effects) in kinds {
        let prefix = format!("{kind}: ");
        let of_kind = runs.iter().filter(|(name, _)| name.starts_with(&prefix));
        assert_eq!(of_kind.count(), effects, "{kind}");
    }
    assert!(runs.values().all(|&count| count == 1), "{runs:?}");
}
