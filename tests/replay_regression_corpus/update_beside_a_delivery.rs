//! An update that cancels a scope, while the delivery to another scope waits
//! for a child (server#2337). Only the other update is answered in this task.

use super::*;
use durable_workflow::CancellationPolicy;

pub(super) const WORKFLOW_TYPE: &str = "corpus.update-beside-a-delivery";

/// What the Server answers while the child runs.
pub(super) fn reply(path: &str, sent: &Value, task: &Value) -> Option<(&'static str, Value)> {
    let path = path.strip_prefix("/api/worker/workflow-tasks/")?;
    if task["workflow_type"] != WORKFLOW_TYPE {
        return None;
    }
    if path.ends_with("/cancellation-scopes/deliver") {
        let reason = "cancellation_scope_child_completion_not_established";
        return Some(("409 Conflict", json!({"reason": reason, "message": reason})));
    }
    let history = &task["history_events"];
    if path.ends_with("/history") {
        let reply = json!({"task_id": task["task_id"], "workflow_task_attempt": 1,
            "history_events": history, "next_history_page_token": null});
        return Some(("200 OK", reply));
    }
    if !path.ends_with("/cancellation-scopes/prepare") {
        return None;
    }
    let mut events = history.as_array()?.iter();
    let prepared = events.find(|event| event["type"] == "CancellationScopeDeliveryPrepared")?;
    let mut reply = prepared["payload"].clone();
    for (field, value) in [
        ("namespace", json!("default")),
        ("workflow_instance_id", task["workflow_id"].clone()),
        ("lease_owner", sent["lease_owner"].clone()),
        (
            "workflow_task_attempt",
            sent["workflow_task_attempt"].clone(),
        ),
        ("task_id", task["task_id"].clone()),
        ("prepared", json!(true)),
        ("delivered", json!(false)),
        ("claim_released", json!(false)),
        ("created_task_ids", json!([])),
        ("reason", Value::Null),
        ("preparation_history_event_id", prepared["id"].clone()),
        ("history_event_id", prepared["id"].clone()),
        ("history_refresh_page_token", json!("prepared")),
    ] {
        reply[field] = value;
    }
    Some(("200 OK", reply))
}

async fn leaves_a_child(ctx: WorkflowContext) -> durable_workflow::Result<Value> {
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

pub(super) fn register(worker: &mut Worker) {
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _| async move {
        let around = |ctx: WorkflowContext| async move {
            let _ = ctx.cancellation_scope(false, leaves_a_child).await;
            ctx.sleep(Duration::from_secs(60)).await?;
            Ok(Value::Null)
        };
        let _ = ctx.cancellation_scope(false, around).await;
        ctx.activity("step", json!(["after"])).await
    });
    worker.register_update(WORKFLOW_TYPE, "cancel", |ctx, input: Value| async move {
        let events = ctx.history_events().iter();
        let mut opened = events.filter(|event| event.event_type == "CancellationScopeOpened");
        let scope = opened.nth(usize::from(input[0] == "inner")).unwrap();
        ctx.request_scope_cancellation(scope.payload["scope_id"].as_str().unwrap(), None)?;
        Ok(json!("asked"))
    });
    worker.register_update(WORKFLOW_TYPE, "ask", |_, _| async { Ok(json!(1)) });
}
