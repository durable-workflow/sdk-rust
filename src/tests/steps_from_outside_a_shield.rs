//! The workflow awaits a step in a scope that is shielded from its parent, and
//! started it before the scope. The histories were recorded live.

use super::*;

const HOLDS: &str = "the shielded scope holds the cancellation back";

fn recorded(text: &str) -> (Value, Vec<Value>) {
    let mut fixture: Value = serde_json::from_str(text).unwrap();
    let Value::Array(mut history) = fixture["history"].take() else {
        panic!("no history");
    };
    for event in &mut history {
        let kind = event.as_object_mut().unwrap().remove("type").unwrap();
        event["event_type"] = kind;
        event["namespace"] = json!("default");
        // The cleanup time of the recorded runs is over by now.
        for at in ["/payload", "/payload/cancellation"] {
            if let Some(fields) = event.pointer_mut(at).and_then(Value::as_object_mut) {
                if let Some(deadline) = fields.get_mut("cleanup_deadline_at") {
                    *deadline = json!("2099-01-01T00:00:00.000000Z");
                }
            }
        }
    }
    (fixture, history)
}

/// The workflow of these recordings, in short.
async fn awaits_in_a_shielded_scope(ctx: WorkflowContext, input: Value) -> Result<Value> {
    if input[0] == "cancelled around a shielded scope" {
        let scoped = ctx.cancellation_scope(false, |at| async move {
            let step = at.start(at.activity("work", json!(["for eight seconds"])));
            at.current_cancellation_scope().unwrap().cancel(None)?;
            cleanup(&at, step).await
        });
        return scoped.await.map(|()| Value::Null);
    }
    if input[1] == "activity" {
        let step = ctx.start(ctx.activity("work", json!(["for eight seconds"])));
        cleanup(&ctx, step).await?;
    } else {
        let options = ChildWorkflowOptions::new(input[2].as_str().unwrap());
        let child =
            ParallelOperation::child_workflow("corpus.short-child", options, json!(["later"]));
        let timer = ParallelOperation::timer(Duration::from_secs(1));
        let race = ctx.select(vec![child, timer]).await?;
        cleanup(&ctx, race.handles[0].await_result()).await?;
    }
    ctx.sleep(Duration::from_secs(3600)).await?;
    Ok(Value::Null)
}

async fn cleanup<T>(at: &WorkflowContext, step: impl Future<Output = Result<T>>) -> Result<()> {
    let cleanup = at.cancellation_scope(true, |shielded| async move {
        shielded.sleep(Duration::from_secs(5)).await?;
        step.await.map_err(|error| panic!("{error}")).ok();
        let work = shielded.activity("work", json!(["at once"]));
        work.await.map(drop)
    });
    cleanup.await
}

#[test]
fn no_cancellation_is_delivered_at_a_step_from_outside_a_shielded_scope() {
    for text in [
        include_str!("../../tests/fixtures/replay-regressions/started-activity-awaited-in-a-shielded-scope.json"),
        include_str!("../../tests/fixtures/replay-regressions/loser-awaited-in-a-shielded-scope.json"),
        include_str!("../../tests/fixtures/replay-regressions/activity-of-a-cancelled-scope-awaited-in-a-shielded-one.json"),
    ] {
        let (fixture, history) = recorded(text);
        let (run, name) = (&fixture["history_export"]["workflow"], &fixture["id"]);
        let position = |kind: &str| history.iter().rposition(|event| event["event_type"] == kind);
        let request = history
            .iter()
            .position(|event| event["event_type"] == "CooperativeCancellationRequested");
        let client = Client::new("http://unused.invalid").unwrap();
        let mut worker = Worker::new(client, fixture["workflow"]["task_queue"].as_str().unwrap());
        worker.registered = Arc::new(AtomicBool::new(true));
        let input = fixture["workflow"]["input"].clone();
        worker.register_workflow("corpus.step-that-a-scope-left", move |ctx, _| {
            awaits_in_a_shielded_scope(ctx, input.clone())
        });
        // Every moment from the shielded scope's first wait to the end of its last step.
        let first = position("CancellationScopeOpened").unwrap().max(request.unwrap_or(0)) + 1;
        let last = history
            .iter()
            .position(|event| event["event_type"] == "ActivityScheduled" && event["payload"]["sequence"].as_u64() > Some(3))
            .unwrap();
        for shown in first..=last + 1 {
            let task: WorkflowTask = serde_json::from_value(json!({
                "task_id":"task", "workflow_id":run["instance_id"], "run_id":run["run_id"],
                "workflow_type":"corpus.step-that-a-scope-left", "payload_codec":"avro",
                "task_queue":fixture["workflow"]["task_queue"], "lease_owner":"worker",
                "workflow_task_attempt":1, "history_events":history[..shown],
            }))
            .unwrap();
            let observation = request.map(|at| {
                let mut request = history[at]["payload"]["cancellation"].clone();
                request["history_refresh_page_token"] = json!("page");
                CancellationRequest::from_observation(&request).unwrap()
            });
            let decision = worker
                .execute_workflow_task_decision_with_cancellation(task, observation.as_ref())
                .unwrap();
            assert!(decision.cancellation_delivery.is_none(), "{name} {shown}: {HOLDS}");
            assert!(decision.cancellation_scope_delivery.is_none(), "{name} {shown}: {HOLDS}");
        }
    }
}
