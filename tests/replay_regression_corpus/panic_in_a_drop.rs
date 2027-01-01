//! A value of the workflow panics when it is dropped at a wait. What the task
//! decided by then still goes to the Server.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.panic-in-a-drop";

struct Receipt(Option<Value>);

impl Drop for Receipt {
    fn drop(&mut self) {
        self.0.take().expect("the receipt is missing");
    }
}

pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let server = FixtureServer::start(
        json!({
            "task_id": "panic-in-a-drop", "workflow_id": "panic-in-a-drop",
            "run_id": "regression-corpus-run", "workflow_type": WORKFLOW_TYPE,
            "payload_codec": DEFAULT_CODEC,
            "arguments": encode_payload(&fixture["workflow"]["input"], DEFAULT_CODEC)
                .map_err(|error| error.to_string())?,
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
    worker.register_workflow(WORKFLOW_TYPE, |ctx, _| async move {
        let mut receipt = Receipt(None);
        let charged = ctx.local_activity("charge", json!([])).await?;
        ctx.sleep(Duration::from_secs(60)).await?;
        receipt.0 = Some(charged);
        Ok(Value::Null)
    });
    worker.register_activity("charge", |_, _| async { Ok(json!("charged")) });
    worker.run_once().await.map_err(|error| error.to_string())?;
    let requests = server.requests.lock().expect("captured requests").clone();
    let completion = requests
        .iter()
        .find(|request| request.path.ends_with("/complete"))
        .ok_or("the worker sent no decision")?;
    let body: Value = serde_json::from_str(&completion.body).map_err(|error| error.to_string())?;
    let commands: Vec<Value> = body["commands"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|command| json!({"type": command["type"]}))
        .collect();
    let observed = json!({"command_sequence": commands});
    fixture_matches(&fixture["expected"], &observed, "panic in a drop")?;
    Ok(observed)
}
