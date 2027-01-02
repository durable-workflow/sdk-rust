//! The cancellation of a scope was prepared at a child that takes a while to
//! stop, and then a timer outside the scope fired. The history was recorded on
//! Server 3.85.0 by `tests/prepared_earlier_server.rs`.

use super::*;

const CALLS: [&str; 10] = [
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

async fn call(ctx: WorkflowContext, kind: &str) -> Result<()> {
    let work = || ParallelOperation::activity("work", json!([]));
    let hour = || ParallelOperation::timer(Duration::from_secs(3600));
    let wait = || ConditionWaitOptions::new("later", "v1");
    match kind {
        "activity" => ctx.activity("work", json!([])).await.map(drop),
        "child" => {
            let options = ChildWorkflowOptions::new("other");
            let child = ctx.start_child_workflow("child", options, json!([]));
            child.await.map(drop)
        }
        "timer" => ctx.sleep(Duration::from_secs(3600)).await,
        "signal" => ctx.wait_signal("proceed").await.map(drop),
        "condition" => ctx.wait_condition(wait(), || Ok(false)).await.map(drop),
        "group" => ctx.parallel(vec![work(), work()]).await.map(drop),
        "race" => ctx.select(vec![work(), hour()]).await.map(drop),
        "race with a condition" => {
            let ready = ParallelOperation::condition(wait(), || Ok(true));
            ctx.select(vec![ready, hour()]).await.map(drop)
        }
        "scope" => ctx
            .cancellation_scope(
                false,
                |ctx| async move { ctx.activity("work", json!([])).await },
            )
            .await
            .map(drop),
        _ => unreachable!(),
    }
}

async fn around(ctx: WorkflowContext, kind: &str, queue: &str) -> Result<Value> {
    let (kept, unstarted) = ctx
        .cancellation_scope(false, |ctx| async move {
            let ready = ConditionWaitOptions::new("ready", "v1");
            let race = vec![
                ParallelOperation::condition(ready, || Ok(true)),
                ParallelOperation::activity("work", json!(["unstarted"])),
            ];
            let unstarted = ctx.select(race).await?.handles.remove(1);
            let options = ChildWorkflowOptions::new(queue)
                .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
            let _slow = ctx.start(ctx.start_child_workflow("slow", options, json!(["cancelled"])));
            ctx.sleep(Duration::from_millis(500)).await?;
            let scope = ctx.current_cancellation_scope().unwrap();
            scope.cancel_with_cleanup_timeout(None, Duration::from_secs(600))?;
            Ok((ctx.clone(), unstarted))
        })
        .await?;
    ctx.sleep(Duration::from_millis(1500)).await?;
    for _ in 0..2 {
        let outcome = match kind {
            "a race's member that never started" => unstarted.await_result().await.map(drop),
            kind => call(kept.clone(), kind).await,
        };
        assert!(
            matches!(&outcome, Err(error) if error.is_cancellation()),
            "{kind}: {outcome:?}"
        );
    }
    Ok(json!("went on"))
}

fn decide(kind: &'static str, delivered: bool) -> WorkflowTaskDecision {
    let mut events: Vec<Value> = serde_json::from_str(include_str!(
        "../../tests/fixtures/delivery-prepared-earlier.json"
    ))
    .unwrap();
    if !delivered {
        let stopped = events
            .iter()
            .position(|event| event["type"] == "ChildRunCancelled");
        events.truncate(stopped.unwrap() + 1);
    }
    for event in &mut events {
        event["namespace"] = json!("default");
    }
    let start = &events[1]["payload"];
    let text = |field: &str| start[field].as_str().unwrap().to_owned();
    let (workflow, run) = (text("workflow_instance_id"), text("workflow_run_id"));
    let history = serde_json::from_value(json!(events)).unwrap();
    let mut task = workflow_task("around", history, DEFAULT_CODEC);
    // The test named the run after its queue.
    let queue = workflow.clone();
    (task.workflow_id, task.run_id) = (Some(workflow), Some(run));
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), &queue);
    worker.register_workflow("around", move |ctx, _| {
        let queue = queue.clone();
        async move { around(ctx, kind, &queue).await }
    });
    worker
        .execute_workflow_task_decision_with_cancellation(task, None)
        .unwrap_or_else(|error| panic!("{kind}: {error}"))
}

#[test]
fn a_later_call_in_the_scope_leaves_the_delivery_at_its_step() {
    for kind in CALLS {
        let decision = decide(kind, false);
        let delivery = decision.cancellation_scope_delivery;
        let boundary = delivery
            .unwrap_or_else(|| panic!("{kind}: no delivery"))
            .boundary;
        assert_eq!(boundary.sequence, 3, "{kind}");
        assert_eq!(boundary.call_kind, CancellationCallKind::Child, "{kind}");
        assert!(decision.commands.is_empty(), "{kind}");
        assert!(decision.cancellation_scope_opening.is_none(), "{kind}");
    }
}

#[test]
fn after_the_delivery_each_later_call_only_gives_the_cancellation() {
    for kind in CALLS {
        let decision = decide(kind, true);
        assert_eq!(
            decision.commands.len(),
            1,
            "{kind}: {:?}",
            decision.commands
        );
        assert_eq!(decision.commands[0]["type"], "complete_workflow", "{kind}");
    }
}
