//! A scope's cancellation reaches every step that was started in it, whoever
//! awaits it, and also if the workflow ends right after `cancel()`
//! (durable-workflow/.github#1046, sdk-rust#783).
use durable_workflow::{
    json, CancellationPolicy, ChildWorkflowFailureKind, ChildWorkflowOptions, Client, Error,
    ParallelOperation, Result, Value, Worker, WorkflowContext, WorkflowHistoryOptions,
    WorkflowResultOptions,
};
use std::{future::Future, pin::Pin, time::Duration};
use tokio::time::sleep;

/// A step that the workflow can still await.
type Open = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

const QUEUE: &str = "leftover-steps";

fn child(kind: &str) -> ChildWorkflowOptions {
    let options = ChildWorkflowOptions::new(QUEUE);
    match kind {
        "slow" => options.cancellation_policy(CancellationPolicy::WaitCancellationCompleted),
        _ => options,
    }
}

fn step(kind: &str, input: Value) -> ParallelOperation {
    match kind {
        "activity" => ParallelOperation::activity("late", input),
        _ => ParallelOperation::child_workflow(kind, child(kind), input),
    }
}

/// Leaves a step open in a scope, cancels the scope from outside or from
/// inside, and goes on. With `error`, the scope's code ends with an error.
async fn flow(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let text = |index: usize| input[index].as_str().unwrap().to_owned();
    let (left, open, then, from) = (text(0), text(1), text(2), text(3));
    let (slow, awaits) = (open == "slow", then == "await");
    let inside = from != "outside";
    // A scope around the one that is cancelled.
    let outer = match from.as_str() {
        "nested" => {
            let opened = ctx.cancellation_scope(false, |at| async move { Ok(at) });
            Some(opened.await?)
        }
        _ => None,
    };
    let scoped = outer
        .as_ref()
        .unwrap_or(&ctx)
        .cancellation_scope(false, |at| async move {
            let scope = at.current_cancellation_scope().expect("in a scope");
            let mut handle: Option<Open> = None;
            match left.as_str() {
                "race" => {
                    let quick = ParallelOperation::timer(Duration::from_secs(1));
                    let race = at.select(vec![step(&open, json!([20])), quick]).await?;
                    let member = race.handles[0].clone();
                    handle = Some(Box::pin(
                        async move { member.await_result().await.map(drop) },
                    ));
                }
                "group" => {
                    let members = vec![step("child", json!([-1])), step(&open, json!([20]))];
                    assert!(at.parallel(members).await.is_err());
                }
                "started-group" => {
                    let members = vec![step(&open, json!([20])), step("child", json!([-1]))];
                    assert!(at.start(at.parallel(members)).await.is_err());
                }
                _ => {
                    if open == "activity" {
                        let _open = at.start(at.activity("late", json!([20])));
                    } else {
                        let call = at.start_child_workflow(&open, child(&open), json!([20]));
                        let _open = at.start(call);
                    }
                    if awaits {
                        let call = at.start_child_workflow("slow", child("slow"), json!([20]));
                        let other = at.start(call);
                        handle = Some(Box::pin(async move { other.await.map(drop) }));
                    }
                    at.sleep(Duration::from_secs(1)).await?;
                }
            }
            if inside {
                scope.cancel(Some("stop"))?;
            }
            if from == "error" {
                return Err(Error::WorkerLoop("left".into()));
            }
            Ok((scope, handle))
        })
        .await;
    let handle = match scoped {
        Ok((scope, handle)) => {
            if !inside {
                scope.cancel(Some("stop"))?;
            }
            handle
        }
        Err(Error::WorkerLoop(_)) => None,
        Err(error) => return Err(error),
    };
    match then.as_str() {
        "step" => ctx.activity("after", json!([!slow])).await,
        "await" => {
            ctx.activity("after", json!([!slow])).await?;
            match handle.expect("a step of the scope").await {
                Err(Error::CancellationScopeRequested(_)) => Ok(json!("cancelled")),
                // A step of its own, whose scope's cancellation arrived at another one.
                Err(Error::ChildWorkflowFailed(child))
                    if child.kind == ChildWorkflowFailureKind::Cancelled =>
                {
                    Ok(json!("cancelled"))
                }
                other => Ok(json!(format!("{other:?}"))),
            }
        }
        "fail" => Err(Error::WorkerLoop("no".into())),
        _ => Ok(json!("ended")),
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_scope_cancels_the_steps_that_nobody_awaits() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let mut worker = Worker::new(client.clone(), QUEUE).poll_timeout(Duration::from_millis(500));
    worker.register_workflow("flow", flow);
    worker.register_workflow("child", |ctx, input: Value| async move {
        if input[0] == -1 {
            return Err(Error::WorkerLoop("late".into()));
        }
        ctx.sleep(Duration::from_secs(20)).await?;
        Ok(json!("late"))
    });
    // Takes four seconds to clean up when it's cancelled.
    worker.register_workflow("slow", |ctx, _: Value| async move {
        let slept = ctx.sleep(Duration::from_secs(20)).await;
        let shield = ctx.cancellation_shield()?;
        ctx.sleep(Duration::from_secs(4)).await?;
        drop(shield);
        slept.map(|()| json!("late"))
    });
    worker.register_activity("late", |ctx, _: Value| async move {
        for _ in 0..200 {
            ctx.heartbeat(json!([])).await?;
            sleep(Duration::from_millis(100)).await;
        }
        Ok(json!("late"))
    });
    worker.register_activity("after", |_, input: Value| async move {
        if input[0] == true {
            sleep(Duration::from_secs(3)).await;
        }
        Ok(json!("ended"))
    });
    worker.register().await.unwrap();
    let running =
        tokio::spawn(async move { worker.run_until(sleep(Duration::from_secs(240))).await });

    let mut wrong = Vec::new();
    // One batch after the other, so that an activity slot is free for each run.
    for from in ["outside", "inside", "error", "nested"] {
        let mut runs = Vec::new();
        for left in ["start", "race", "group", "started-group"] {
            for open in ["child", "slow", "activity"] {
                for then in ["step", "end", "fail", "await"] {
                    if then == "await" && (left.ends_with("group") || from == "error") {
                        continue; // The workflow has no handle for it.
                    }
                    let id = format!(
                        "{left}-{open}-{then}-{from}-{}",
                        durable_workflow::Uuid::new_v4()
                    );
                    let input = json!([left, open, then, from]);
                    let run = client.start_workflow("flow", QUEUE, &id, input).await;
                    runs.push((id, open, then, run.unwrap()));
                }
            }
        }
        for (id, open, then, run) in runs {
            let options = WorkflowResultOptions::new().timeout(Duration::from_secs(20));
            let result = run.result(options).await;
            let expected = match then {
                "fail" => result.is_err(),
                "await" => matches!(&result, Ok(value) if *value == json!("cancelled")),
                _ => matches!(&result, Ok(value) if *value == json!("ended")),
            };
            if !expected {
                wrong.push(format!("{id}: ended with {:.300}", format!("{result:?}")));
            }
            let run_id = run.run_id.clone().unwrap_or_default();
            let page = client
                .get_workflow_history(&id, &run_id, WorkflowHistoryOptions::default())
                .await
                .unwrap();
            let kinds: Vec<_> = page
                .events
                .iter()
                .map(|one| one.event_type.clone())
                .collect();
            let at = |kind: &str| kinds.iter().position(|one| one == kind);
            let stopped = at(match open {
                "activity" => "ActivityCancelled",
                _ => "ChildCancellationRequested",
            });
            let delivered = at("CancellationScopeDelivered");
            // The step stops while the workflow's next step runs, or before the run
            // ends. The Server holds the delivery back for a child that's slow to stop.
            let end = at(match then {
                "fail" => "WorkflowFailed",
                _ => "WorkflowCompleted",
            });
            let held = open == "slow" || id.starts_with("start") && then == "await";
            let limit = match then {
                "step" | "await" if !held => at("ActivityCompleted"),
                _ => end,
            };
            if end.is_none()
                || stopped.is_none()
                || delivered.is_none()
                || stopped.max(delivered) > limit
            {
                wrong.push(format!("{id}: {kinds:?}"));
            }
        }
    }
    running.abort();
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
