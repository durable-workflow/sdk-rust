//! An update that cancels a scope stays open while the delivery to another
//! scope waits for a child (server#2337). The history was recorded live. The
//! child has lost a race and runs on, and the delivery is prepared at the timer
//! after it, which isn't scheduled yet.

use super::*;

fn task(recorded: &str, times: usize) -> WorkflowTask {
    let mut history: Vec<HistoryEvent> = serde_json::from_str(include_str!(
        "../../tests/fixtures/update-beside-a-waiting-delivery.json"
    ))
    .unwrap();
    let is =
        |(place, event): (usize, &HistoryEvent)| (event.event_type == recorded).then_some(place);
    let last = history.iter().enumerate().filter_map(is).nth(times - 1);
    history.truncate(last.unwrap() + 1);
    for event in &mut history {
        event.raw.insert("namespace".into(), json!("default"));
    }
    let started = &history[0].payload;
    let field = |name: &str| started[name].as_str().map(str::to_owned);
    let ids = (field("workflow_instance_id"), field("workflow_run_id"));
    let mut task = workflow_task("cancels-its-scope", history, DEFAULT_CODEC);
    (task.workflow_id, task.run_id) = ids;
    task.lease_owner = Some("worker".into());
    task.workflow_task_attempt = 1;
    task
}

async fn leaves_a_child(ctx: WorkflowContext) -> Result<Value> {
    let queue = "update-beside-a-waiting-delivery-child";
    let options = ChildWorkflowOptions::new(queue)
        .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
    let child = ParallelOperation::child_workflow("slow", options, json!([60]));
    let second = ParallelOperation::timer(Duration::from_secs(1));
    ctx.select(vec![child, second]).await?;
    {
        let _shield = ctx.cancellation_shield()?;
        ctx.sleep(Duration::from_secs(3)).await?;
    }
    ctx.sleep(Duration::from_secs(60)).await?;
    Ok(Value::Null)
}

fn decide(recorded: &str, times: usize) -> WorkflowTaskDecision {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("cancels-its-scope", |ctx, _| async move {
        let around = |ctx: WorkflowContext| async move {
            let _ = ctx.cancellation_scope(false, leaves_a_child).await;
            ctx.sleep(Duration::from_secs(60)).await?;
            Ok(Value::Null)
        };
        let _ = ctx.cancellation_scope(false, around).await;
        ctx.activity("step", json!(["after"])).await
    });
    worker.register_update(
        "cancels-its-scope",
        "cancel",
        |ctx, input: Value| async move {
            let opened = |event: &&HistoryEvent| event.event_type == "CancellationScopeOpened";
            let place = usize::from(input[0] == "inner");
            let scope = ctx.history_events.iter().filter(opened).nth(place).unwrap();
            ctx.request_scope_cancellation(scope.payload["scope_id"].as_str().unwrap(), None)?;
            Ok(json!("asked"))
        },
    );
    worker.register_update("cancels-its-scope", "ask", |_, _| async { Ok(json!(1)) });
    worker
        .execute_workflow_task_decision(task(recorded, times))
        .unwrap()
}

fn kinds(decision: &WorkflowTaskDecision) -> Vec<&str> {
    let commands = decision.commands.iter();
    commands
        .map(|command| command["type"].as_str().unwrap())
        .collect()
}

#[test]
fn only_the_other_update_is_answered_before_the_delivery() {
    let decision = decide("UpdateApplied", 3);
    assert_eq!(kinds(&decision), ["complete_update"]);
    let asked = &task("UpdateApplied", 3).history_events;
    assert_eq!(
        decision.commands[0]["update_id"],
        asked.last().unwrap().payload["update_id"]
    );
    assert!(decision.cancellation_scope_delivery.is_some());
}

#[test]
fn the_update_is_answered_after_the_delivery() {
    let decision = decide("CancellationScopeDelivered", 1);
    assert_eq!(
        kinds(&decision),
        ["request_scope_cancellation", "complete_update"]
    );
}
