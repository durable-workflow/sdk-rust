//! Where a cancellation is delivered when a condition that already holds, and
//! so recorded nothing, comes before or beside the recorded operation. The
//! histories were recorded live. The replay corpus replays the groups to the end.

use super::*;
use std::path::Path;

fn recorded(name: &str) -> Value {
    let folder = match name.starts_with("group") {
        true => "tests/fixtures/replay-regressions",
        false => "src/tests/fixtures",
    };
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(folder)
        .join(format!("already-true-wait-{name}.json"));
    serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
}

/// The task that finds the request: its history ends before the delivery and
/// before the timer that the delivery cancelled.
fn undelivered(fixture: &Value) -> WorkflowTask {
    let history = fixture["history"].as_array().unwrap();
    let end = history
        .iter()
        .position(|event| {
            matches!(
                event["type"].as_str().unwrap(),
                "TimerCancelled" | "CancellationScopeDeliveryPrepared"
            )
        })
        .unwrap();
    let events = history[..end]
        .iter()
        .map(|event| {
            // The worker API names each event's namespace; an export doesn't.
            let mut event = event.clone();
            event["namespace"] = json!("default");
            serde_json::from_value(event).unwrap()
        })
        .collect();
    let mut task = workflow_task("already-true", events, DEFAULT_CODEC);
    let run = &fixture["history_export"]["workflow"];
    task.workflow_id = run["instance_id"].as_str().map(Into::into);
    task.run_id = run["run_id"].as_str().map(Into::into);
    task
}

fn decide(fixture: &Value, group: bool, scoped: bool) -> WorkflowTaskDecision {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue")
        .cooperative_cancellation(true)
        .candidate_cancellation_scope_authoring(true)
        .candidate_cancellation_scope_delivery(true);
    worker.register_workflow("already-true", move |ctx, _| async move {
        let scope = match scoped {
            true => Some(ctx.open_cancellation_scope(false).await?),
            false => None,
        };
        let ctx = scope.as_ref().map_or(&ctx, |scope| scope.context());
        let key = || ConditionWaitOptions::new("held", "v1");
        let hour = Duration::from_secs(3600);
        if group {
            let held = || ParallelOperation::condition(key(), || Ok(true));
            ctx.parallel(vec![held(), ParallelOperation::timer(hour), held()])
                .await?;
        } else {
            ctx.wait_condition(key(), || Ok(true)).await?;
            ctx.sleep(hour).await?;
        }
        Ok(Value::Null)
    });
    worker.register_update("already-true", "stop", |ctx, _| async move {
        let scope = ctx.cancellation_scope_id();
        if let Some(scope) = scope.as_deref() {
            ctx.request_scope_cancellation(scope, Some("stop"))?;
        }
        Ok(json!(scope))
    });
    let task = undelivered(fixture);
    let observation = task
        .history_events
        .iter()
        .find(|event| event.event_type == "CooperativeCancellationRequested")
        .map(|request| {
            let mut observation = request.payload["cancellation"].clone();
            observation["history_refresh_page_token"] = json!("page");
            CancellationRequest::from_observation(&observation).unwrap()
        });
    worker
        .execute_workflow_task_decision_with_cancellation(task, observation.as_ref())
        .unwrap()
}

#[test]
fn the_recorded_operation_takes_the_cancellation_of_the_run() {
    for (name, group, kind) in [
        ("timer-run-cancelled", false, CancellationCallKind::Timer),
        ("group-run-cancelled", true, CancellationCallKind::Parallel),
    ] {
        let decision = decide(&recorded(name), group, false);
        assert!(decision.commands.is_empty(), "{name}");
        let delivery = decision.cancellation_delivery.expect(name);
        assert_eq!(
            (
                delivery.sequence,
                delivery.sequence_span,
                delivery.call_kind
            ),
            (1, 1, kind),
            "{name}"
        );
    }
}

#[test]
fn the_recorded_operation_takes_the_cancellation_of_its_scope() {
    for (name, group, kind) in [
        ("timer-scope-cancelled", false, CancellationCallKind::Timer),
        (
            "group-scope-cancelled",
            true,
            CancellationCallKind::Parallel,
        ),
    ] {
        let decision = decide(&recorded(name), group, true);
        assert!(decision.commands.is_empty(), "{name}");
        let boundary = decision.cancellation_scope_delivery.expect(name).boundary;
        assert_eq!(
            (
                boundary.sequence,
                boundary.sequence_span,
                boundary.call_kind
            ),
            (2, 1, kind),
            "{name}"
        );
    }
}
