//! sdk-rust#643: a scope is cancelled at the step after a group that still has
//! an open member. The histories were recorded live. The replay corpus holds
//! the cancellations at the group itself.

use super::*;
use std::path::Path;

fn decide(name: &str, failing: bool) -> WorkflowTaskDecision {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/tests/fixtures")
        .join(format!("cancelled-group-{name}.json"));
    let fixture: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
    let history = fixture["history"].as_array().unwrap();
    // The task that finds the request: the delivery isn't recorded yet.
    let end = history
        .iter()
        .position(|event| event["type"] == "CancellationScopeDeliveryPrepared")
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
    let mut task = workflow_task("cancelled-group", events, DEFAULT_CODEC);
    let run = &fixture["history_export"]["workflow"];
    task.workflow_id = run["instance_id"].as_str().map(Into::into);
    task.run_id = run["run_id"].as_str().map(Into::into);

    let queue = fixture["workflow"]["task_queue"].as_str().unwrap();
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), queue)
        .cooperative_cancellation(true)
        .candidate_cancellation_scope_authoring(true)
        .candidate_cancellation_scope_delivery(true);
    worker.register_workflow("cancelled-group", move |ctx, _| async move {
        let scope = ctx.open_cancellation_scope(false).await?;
        let ctx = scope.context();
        let timer = ParallelOperation::timer(Duration::from_secs(600));
        if failing {
            let failing = ParallelOperation::activity("fixture.failing", vec![json!(0)]);
            let failure = ctx.parallel(vec![failing, timer]).await.unwrap_err();
            assert!(matches!(failure, Error::ParallelFailed(_)), "{failure:?}");
        } else {
            let step = ParallelOperation::activity("fixture.step", vec![json!(1)]);
            assert_eq!(ctx.select(vec![step, timer]).await?.index, 0);
        }
        ctx.sleep(Duration::from_secs(300)).await?;
        Ok(Value::Null)
    });
    worker.register_update("cancelled-group", "stop", |ctx, args| async move {
        ctx.request_scope_cancellation(args[0].as_str().unwrap_or_default(), Some("stop"))?;
        Ok(args[0].clone())
    });
    worker.execute_workflow_task_decision(task).unwrap()
}

#[test]
fn the_step_after_a_group_with_open_members_takes_the_cancellation() {
    for (name, failing) in [("won", false), ("group-failed", true)] {
        let decision = decide(name, failing);
        assert!(decision.commands.is_empty(), "{name}");
        let boundary = decision.cancellation_scope_delivery.expect(name).boundary;
        // The scope is step 1, and the group's members are steps 2 and 3.
        assert_eq!(
            (
                boundary.sequence,
                boundary.sequence_span,
                boundary.call_kind
            ),
            (4, 1, CancellationCallKind::Timer),
            "{name}"
        );
    }
}
