//! Many local activities in one task: the worker records them in between.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.many-steps";

/// The worker's first checkpoint, and how many activities had run by then.
pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let activities = fixture["workflow"]["input"][0]["local_activities"]
        .as_u64()
        .ok_or("the fixture names no number of activities")?;
    let server = FixtureServer::start(
        json!({
            "task_id": "many-steps", "workflow_id": "many-steps", "run_id": "regression-corpus-run",
            "workflow_type": WORKFLOW_TYPE, "payload_codec": DEFAULT_CODEC,
            "arguments": encode_payload(&json!([]), DEFAULT_CODEC).map_err(|error| error.to_string())?,
            "history_events": [], "workflow_task_attempt": 1,
            "lease_owner": "regression-corpus-worker",
        }),
        0,
        None,
    );
    let client = Client::new(server.base_url()).map_err(|error| error.to_string())?;
    let mut worker = Worker::new(client, "regression-corpus")
        .worker_id("regression-corpus-worker")
        .poll_timeout(Duration::from_millis(10));
    worker.register_workflow(WORKFLOW_TYPE, move |ctx, _| async move {
        for _ in 0..activities {
            ctx.local_activity("small", json!([])).await?;
        }
        Ok(Value::Null)
    });
    let ran = Arc::new(AtomicUsize::new(0));
    let count = ran.clone();
    worker.register_activity("small", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(Value::Null) }
    });
    // This server refuses the checkpoint, and the task ends there.
    let _ = worker.run_once().await;
    let requests = server.requests.lock().expect("captured requests").clone();
    let checkpoint = requests
        .iter()
        .find(|request| request.path.ends_with("/checkpoint"))
        .ok_or("the worker recorded nothing in between")?;
    let body: Value = serde_json::from_str(&checkpoint.body).map_err(|error| error.to_string())?;
    let commands = body["commands"].as_array().cloned().unwrap_or_default();
    if commands
        .iter()
        .any(|command| command["type"] != "record_local_activity")
    {
        return Err("the checkpoint has other commands".into());
    }
    let observed = json!({"command_sequence": [{
        "type": "workflow_task_request", "route": "checkpoint",
        "commands": commands.len(), "ran": ran.load(Ordering::SeqCst),
    }]});
    fixture_matches(&fixture["expected"], &observed, "many steps")?;
    Ok(observed)
}
