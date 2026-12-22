//! Queries of a run at a step that the replay can't finish: a scope that history
//! doesn't record yet, and cancelled work that is still stopping. The histories
//! are of runs on Server 3.75.0.

use super::*;

const WORKFLOW: &str = "sg";

async fn work(ctx: &WorkflowContext, mode: &str) -> Result<()> {
    let policy = CancellationPolicy::WaitCancellationCompleted;
    if mode.contains("child") {
        let options = ChildWorkflowOptions::new("rust-workers").cancellation_policy(policy);
        ctx.start_child_workflow("kid", options, json!([{"x": 100}]))
            .await?;
    } else {
        let options = ActivityOptions::default()
            .start_to_close_timeout(Duration::from_secs(180))
            .cancellation_policy(policy);
        ctx.activity_with_options("step", options, json!([{"x": 100}]))
            .await?;
    }
    Ok(())
}

fn worker() -> Worker {
    let client = Client::new("http://127.0.0.1:9").expect("client");
    let mut worker = Worker::new(client, "rust-workers").cooperative_cancellation(true);
    worker.cooperative_registration_confirmed = Arc::new(AtomicBool::new(true));
    *worker.cancellation_scopes.lock().unwrap() =
        Some(cancellation_scope_capability::ScopeCapability::native_v1());
    worker.register_replayed_workflow(
        WORKFLOW,
        || "working".to_string(),
        |ctx, input, stage| async move {
            let mode = input[0]["mode"].as_str().unwrap().to_owned();
            let outcome = if mode.contains("scope") {
                let scope = ctx.open_cancellation_scope(false).await?;
                work(scope.context(), &mode).await
            } else {
                work(&ctx, &mode).await
            };
            let Err(error) = outcome else {
                return Ok(json!("missed"));
            };
            stage.update(|stage| *stage = "cleaning".into())?;
            {
                let _shield = ctx.cancellation_shield()?;
                ctx.sleep(Duration::from_secs(3)).await?;
            }
            if mode.contains("scope") {
                ctx.sleep(Duration::from_secs(1)).await?;
            }
            Err(error)
        },
    );
    worker.register_replayed_query::<String, _, _>(WORKFLOW, "stage", |_, stage, _| async move {
        Ok(json!(*stage))
    });
    worker
}

async fn stage(run: &Value, events: &[Value]) -> std::result::Result<Value, String> {
    let task: QueryTask = serde_json::from_value(json!({
        "query_task_id": "query-stage",
        "workflow_id": run["workflow_id"],
        "run_id": run["run_id"],
        "workflow_type": WORKFLOW,
        "query_name": "stage",
        "payload_codec": DEFAULT_CODEC,
        "workflow_arguments": run["workflow_arguments"],
        "query_arguments": encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap(),
        "history_events": events,
        "run_status": "waiting",
    }))
    .expect("query task");
    match worker().execute_query_task(task).await {
        Ok(result) => Ok(result.into_json().expect("query projection")),
        Err(failure) => Err(failure.message),
    }
}

#[tokio::test]
async fn a_query_works_after_every_event_while_cancelled_work_stops() {
    let mut failures = Vec::new();
    for (mode, run) in [
        ("activity", include_str!("fixtures/stopping/activity.json")),
        (
            "activity-scope",
            include_str!("fixtures/stopping/activity-scope.json"),
        ),
        ("child", include_str!("fixtures/stopping/child.json")),
        (
            "child-scope",
            include_str!("fixtures/stopping/child-scope.json"),
        ),
    ] {
        let run: Value = serde_json::from_str(run).unwrap();
        let events = run["history_events"].as_array().unwrap();
        // The workflow hears of the cancellation at its step's delivery.
        let delivered = if mode.contains("scope") {
            "CancellationScopeDelivered"
        } else {
            "CooperativeCancellationDelivered"
        };
        for size in 2..=events.len() {
            let events = &events[..size];
            let cleaning = events.iter().any(|event| event["event_type"] == delivered);
            let expected = if cleaning { "cleaning" } else { "working" };
            let answer = stage(&run, events).await;
            if answer != Ok(json!(expected)) {
                failures.push(format!(
                    "{mode} after {}: {answer:?}, not {expected}",
                    events[size - 1]["event_type"]
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
