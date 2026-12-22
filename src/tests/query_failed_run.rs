//! sdk-rust#656: a run whose workflow returned an error, such as the
//! cancellation request after its cleanup, still has a state to query.

use super::*;

const WORKFLOW: &str = "failing";

fn failing_worker() -> Worker {
    let client = Client::new("http://127.0.0.1:9").expect("client");
    let mut worker = Worker::new(client, "rust-workers").worker_id("observer");
    worker.register_replayed_workflow(WORKFLOW, String::new, |ctx, _input, stage| async move {
        stage.update(|stage| *stage = "waiting".into())?;
        ctx.sleep(Duration::from_secs(1)).await?;
        stage.update(|stage| *stage = "failed".into())?;
        Err(Error::WorkerLoop("the order failed".into()))
    });
    worker.register_replayed_query::<String, _, _>(
        WORKFLOW,
        "stage",
        |_ctx, stage, _| async move { Ok(json!(*stage)) },
    );
    worker
}

async fn stage(history_events: Value, run_status: &str) -> std::result::Result<Value, String> {
    let arguments = encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap();
    let task: QueryTask = serde_json::from_value(json!({
        "query_task_id": "query-stage",
        "workflow_id": "failing-1",
        "run_id": "failing-run",
        "workflow_type": WORKFLOW,
        "query_name": "stage",
        "payload_codec": DEFAULT_CODEC,
        "workflow_arguments": arguments.clone(),
        "query_arguments": arguments,
        "history_events": history_events,
        "run_status": run_status,
    }))
    .expect("query task");
    match failing_worker().execute_query_task(task).await {
        Ok(result) => Ok(result.into_json().expect("query projection")),
        Err(failure) => Err(failure.message),
    }
}

fn timer(kind: &str, sequence: u64) -> Value {
    json!({"event_type": kind, "payload": {
        "sequence": sequence, "timer_id": format!("timer-{sequence}"), "delay_seconds": 1,
    }})
}

#[tokio::test]
async fn a_query_reads_a_run_whose_workflow_returned_an_error() {
    let (scheduled, fired) = (timer("TimerScheduled", 1), timer("TimerFired", 1));
    let failed =
        json!({"event_type": "WorkflowFailed", "payload": {"message": "the order failed"}});

    assert_eq!(
        stage(json!([scheduled]), "waiting").await,
        Ok(json!("waiting"))
    );
    assert_eq!(
        stage(json!([scheduled, fired]), "running").await,
        Ok(json!("failed"))
    );
    assert_eq!(
        stage(json!([scheduled, fired, failed]), "failed").await,
        Ok(json!("failed"))
    );
}

#[tokio::test]
async fn a_returned_error_does_not_hide_unconsumed_history() {
    let history = json!([
        timer("TimerScheduled", 1),
        timer("TimerFired", 1),
        timer("TimerScheduled", 2),
        timer("TimerFired", 2),
    ]);

    let refusal = stage(history, "failed")
        .await
        .expect_err("unmatched history");
    assert!(
        refusal.starts_with("workflow replay failed before query"),
        "{refusal}"
    );
}
