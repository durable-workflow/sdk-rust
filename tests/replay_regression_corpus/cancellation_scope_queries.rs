//! sdk-rust#595: a replayed query on a run with cancellation scopes.
//!
//! The fixture holds Native workflow-task history of a run waiting in a
//! scope. The worker registers as a cooperative worker on a Server that
//! advertises `cancellation_scopes` version 1 and claims one query task over
//! that history. The replayed query rebuilds the run's state through its
//! scope openings, as the workflow task did, and its `QueryContext` names the
//! scope the run waits in.
//!
//! The query runs twice: once over the history as given, with each event's
//! `namespace` (Native after Server #1920), and once without per-event
//! namespaces, as Native 3.65.0 and earlier send query history.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.cancellation-scope-query";

#[derive(Clone, Debug, Default)]
struct Progress {
    scopes: Vec<String>,
    after_scopes: bool,
}

pub(super) fn query_task(task: &Value) -> bool {
    task["workflow_type"] == WORKFLOW_TYPE
        || task["workflow_type"] == query_beside_an_unreadable_signal::WORKFLOW_TYPE
        || task["workflow_type"] == cancelled_run_query::WORKFLOW_TYPE
        || task["workflow_type"] == cancelled_run_query::STOPPING_WORKFLOW_TYPE
}

/// A cooperative registration, in the task's namespace, on a Server that
/// advertises scopes.
pub(super) fn registration(request: &Value, task: &Value) -> String {
    json!({
        "worker_id": request["worker_id"],
        "namespace": task["namespace"],
        "task_queue": request["task_queue"],
        "registered": true,
        "protocol_version": "1.20",
        "heartbeat_interval_seconds": 3600,
        "capabilities": request["capabilities"],
        "server_capabilities": {
            "cooperative_cancellation": true,
            "cancellation_scopes": {
                "supported": true,
                "version": 1,
                "minimum_protocol_version": "1.20",
                "worker_capability": "cooperative_cancellation",
                "request_command": "request_scope_cancellation",
                "routes": ["open", "checkpoint", "prepare", "deliver"],
                "member_kinds": ["activity", "timer", "child_workflow", "local_activity",
                    "signal_wait", "condition_wait"],
                "activity_cancellation_policies": ["try_cancel", "wait_cancellation_completed"],
                "child_cancellation_policies": ["try_cancel", "wait_cancellation_completed",
                    "abandon"],
            },
        },
    })
    .to_string()
}

pub(super) fn envelope(value: &Value) -> Result<Value, String> {
    serde_json::to_value(encode_payload(value, DEFAULT_CODEC).map_err(|error| error.to_string())?)
        .map_err(|error| error.to_string())
}

async fn query(fixture: &Value, history: Value) -> Result<Value, String> {
    let mut task = fixture["worker_task"].clone();
    task["workflow_type"] = json!(WORKFLOW_TYPE);
    task["workflow_arguments"] = envelope(&fixture["workflow"]["input"])?;
    task["query_arguments"] = envelope(&json!([]))?;
    task["history_events"] = history;
    let task_id = task["query_task_id"]
        .as_str()
        .ok_or("the scope query fixture needs query_task_id")?
        .to_string();
    let server = FixtureServer::start(task, 0, None);
    let client = Client::builder(server.base_url())
        .namespace(
            fixture["worker_task"]["namespace"]
                .as_str()
                .ok_or("the scope query fixture names no namespace")?,
        )
        .build()
        .map_err(|error| error.to_string())?;
    let mut worker =
        Worker::new(client, "regression-corpus-queue").worker_id("regression-corpus-worker");
    worker.register_replayed_workflow(
        WORKFLOW_TYPE,
        Progress::default,
        |ctx, _, state| async move {
            let outer = ctx.cancellation_scope(false, kept).await?;
            let inner = outer.context().cancellation_scope(false, kept).await?;
            state.update(|progress| {
                progress.scopes = vec![outer.id().to_string(), inner.id().to_string()];
            })?;
            inner.context().sleep(Duration::from_secs(300)).await?;
            state.update(|progress| progress.after_scopes = true)?;
            ctx.sleep(Duration::from_secs(2)).await?;
            Ok(Value::Null)
        },
    );
    worker.register_replayed_query::<Progress, _, _>(
        WORKFLOW_TYPE,
        "progress",
        |ctx, state, _| async move {
            Ok(json!({
                "scopes": state.scopes,
                "after_scopes": state.after_scopes,
                "waiting_in": ctx.cancellation_scope_id(),
            }))
        },
    );
    outcomes(&server, &worker, &task_id).await
}

/// Registers `worker`, lets it answer the claimed query and returns what it
/// reported.
pub(super) async fn outcomes(
    server: &FixtureServer,
    worker: &Worker,
    task_id: &str,
) -> Result<Value, String> {
    worker.register().await.map_err(|error| error.to_string())?;
    worker.run_once().await.map_err(|error| error.to_string())?;
    let requests = server.requests.lock().expect("captured query requests");
    let prefix = format!("/api/worker/query-tasks/{task_id}/");
    let outcomes: Vec<Value> = requests
        .iter()
        .filter_map(|request| {
            let outcome = request.path.strip_prefix(&prefix)?;
            if outcome.starts_with("status?") {
                return None;
            }
            let body = serde_json::from_str::<Value>(&request.body).unwrap_or(Value::Null);
            Some(match outcome {
                "complete" => {
                    let envelope: PayloadEnvelope =
                        serde_json::from_value(body["result_envelope"].clone()).ok()?;
                    let result: Value = decode_payload(&envelope).ok()?;
                    json!({"outcome": outcome, "result": result})
                }
                _ => json!({"outcome": outcome, "reason": body["failure"]["reason"],
                    "message": body["failure"]["message"]}),
            })
        })
        .collect();
    Ok(json!(outcomes))
}

pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let history = fixture["history"].clone();
    let actual = json!({
        "with_event_namespaces": query(fixture, history).await?,
    });
    let mut expected = fixture["expected"].clone();
    // Recorded when a Server could still leave the namespaces out.
    if let Some(expected) = expected.as_object_mut() {
        expected.remove("without_event_namespaces");
    }
    fixture_matches(&expected, &actual, "replayed scope query")?;
    Ok(actual)
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}
