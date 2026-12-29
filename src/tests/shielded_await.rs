//! A workflow awaits a step of a scope that it has left, and the run or the
//! scope was cancelled. The histories were recorded with the shared cases
//! `late.child.run_first.*`: the run is cancelled while the scope's body is in
//! a shield, and then the body cancels its scope.

use super::*;
use crate::cancellation_scope_history::CommittedCancellationScopeHistory;

fn recorded(name: &str) -> Vec<Value> {
    let histories: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/shielded-await.json")).unwrap();
    let mut events = histories[name].as_array().unwrap().clone();
    for event in &mut events {
        event["namespace"] = json!("default");
    }
    events
}

/// The body starts a child. Except in `outer`, it cancels its scope after a shield.
async fn begin(inner: WorkflowContext, within: &str) -> Result<StartedCall<ChildWorkflowCall>> {
    let kid = ChildWorkflowOptions::new("kids").cancellation_policy(CancellationPolicy::TryCancel);
    let shield = match within {
        "own_shield" => Some(inner.cancellation_shield()?),
        _ => None,
    };
    let step =
        inner.start(inner.start_child_workflow("matrix.sleeper", kid, json!([{"seconds": 600}])));
    drop(shield);
    if within != "outer" {
        let shield = inner.cancellation_shield()?;
        inner.sleep(Duration::from_secs(4)).await?;
        drop(shield);
        inner
            .current_cancellation_scope()
            .unwrap()
            .cancel(Some("stop"))?;
    }
    Ok(step)
}

async fn body(ctx: &WorkflowContext, at: &WorkflowContext, within: &str) -> Result<Value> {
    if within == "in_shield" {
        let ended = at.cancellation_scope(false, |inner| async move {
            let step = begin(inner.clone(), within).await?;
            let _shield = inner.cancellation_shield()?;
            step.await.map(|_| Value::Null)
        });
        return ended.await;
    }
    let step = at
        .cancellation_scope(false, |inner| begin(inner, within))
        .await?;
    let shield = at.cancellation_shield()?;
    let ended = if within == "outer" {
        at.sleep(Duration::from_secs(4)).await?;
        drop(shield);
        step.await
    } else {
        step.await
    };
    assert!(matches!(ended, Err(Error::CancellationScopeRequested(_))));
    let _shield = ctx.cancellation_shield()?;
    ctx.activity("matrix.refund", json!(["step", 1])).await
}

fn decide(name: &str, within: &'static str, events: &[Value]) -> WorkflowTaskDecision {
    let (mut task, asked) = started_steps::task(name, events);
    task.workflow_type = "shielded".into();
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("shielded", move |ctx, _| async move {
        let run = &ctx;
        if within.starts_with("outer") {
            let ended =
                ctx.cancellation_scope(
                    false,
                    |outer| async move { body(run, &outer, within).await },
                );
            return ended.await;
        }
        body(run, run, within).await
    });
    worker
        .execute_workflow_task_decision_with_cancellation(task, asked.as_ref())
        .unwrap_or_else(|error| panic!("{within}: {error}"))
}

#[test]
fn a_scopes_own_cancel_reaches_its_step_in_a_shield() {
    for (name, within) in [("shield", "shield"), ("outer_shield", "outer_shield")] {
        let events = recorded(name);
        let intent = decide(name, within, &events)
            .cancellation_scope_delivery
            .unwrap_or_else(|| panic!("{name}: no delivery"));
        let of = |kind: &str| {
            let mut events = events.iter().rev();
            events.find(|event| event["type"] == kind).unwrap()["payload"].clone()
        };
        let child = of("ChildWorkflowScheduled");
        let scope = of("ScopeCancellationRequested")["scope_id"].clone();
        assert_eq!(intent.context.scope_id(), scope, "{name}");
        assert_eq!(json!(intent.boundary.sequence), child["sequence"], "{name}");

        let run = events[0]["payload"]["workflow_run_id"].as_str().unwrap();
        let flow = events[0]["payload"]["workflow_instance_id"]
            .as_str()
            .unwrap();
        let history: Vec<HistoryEvent> = serde_json::from_value(json!(events)).unwrap();
        let scopes = cancellation_scope::CancellationScopeHistory::read(&history, run).unwrap();
        let committed = CommittedCancellationScopeHistory::read(&history, run, flow).unwrap();
        let scope = scope.as_str().unwrap();
        assert!(committed.pending_request_reaches(&intent.context, scope, &scopes));
        assert!(!committed.pending_request_reaches(&intent.context, "root", &scopes));
    }
}

/// The workflow is still in the scope, so the shield holds the cancel back.
#[test]
fn a_shield_in_the_scope_holds_the_scopes_own_cancel_back() {
    let decision = decide("shield", "in_shield", &recorded("shield"));
    assert!(decision.cancellation_scope_delivery.is_none());
    assert!(decision.commands.is_empty(), "{:?}", decision.commands);
}

/// The delivery is in history at a step that starts in a shield. The workflow
/// gets it where it awaits the step, which can be in another shield.
#[test]
fn a_scopes_delivery_at_a_step_from_a_shield_replays() {
    let commands = decide("own_shield", "own_shield", &recorded("own_shield")).commands;
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "schedule_activity");
}

/// The timer in the shield was scheduled before the cancellation arrived at the
/// child, which started before it. So it's no timer of the cleanup.
#[test]
fn a_timer_before_the_delivery_at_an_earlier_step_replays() {
    let commands = decide("outer", "outer", &recorded("outer")).commands;
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "schedule_activity");
}
