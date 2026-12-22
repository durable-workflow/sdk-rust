//! sdk-rust#656: a replayed query of a run that closed cancelled after its
//! cleanup. The workflow returned its cancellation request, which is how the
//! run ended and not a failed replay, so the query reads its last state.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.query-of-a-cancelled-run";

pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let mut task = fixture["worker_task"].clone();
    task["workflow_type"] = json!(WORKFLOW_TYPE);
    task["workflow_arguments"] =
        cancellation_scope_queries::envelope(&fixture["workflow"]["input"])?;
    task["query_arguments"] = cancellation_scope_queries::envelope(&json!([]))?;
    task["history_events"] = fixture["history"].clone();
    let task_id = task["query_task_id"]
        .as_str()
        .ok_or("the cancelled run query fixture needs query_task_id")?
        .to_string();
    let task_queue = task["task_queue"]
        .as_str()
        .ok_or("the cancelled run query fixture needs task_queue")?
        .to_string();
    let server = FixtureServer::start(task, 0, None);
    let client = Client::builder(server.base_url())
        .namespace("default")
        .build()
        .map_err(|error| error.to_string())?;
    let mut worker = Worker::new(client, task_queue)
        .worker_id("regression-corpus-worker")
        .cooperative_cancellation(true);
    worker.register_replayed_workflow(WORKFLOW_TYPE, String::new, |ctx, _, stage| async move {
        let mut saga = ctx.saga();
        let reservation = ctx.activity("orders.reserve_inventory", json!([])).await?;
        saga.add_compensation("orders.release_inventory", json!([reservation]))?;
        stage.update(|stage| *stage = "waiting".into())?;
        let waited = ctx
            .next_signal("approval")
            .timeout(Duration::from_secs(8))
            .await;
        let outcome = saga.finish(waited.map(|_| Value::Null)).await;
        if matches!(outcome, Err(Error::CooperativeCancellationRequested(_))) {
            stage.update(|stage| *stage = "cancelled".into())?;
        }
        outcome
    });
    worker.register_replayed_query::<String, _, _>(
        WORKFLOW_TYPE,
        "stage",
        |_, stage, _| async move { Ok(json!(*stage)) },
    );
    let reports = cancellation_scope_queries::outcomes(&server, &worker, &task_id).await?;
    let actual = json!({"reports": reports});
    fixture_matches(&fixture["expected"], &actual, "query of a cancelled run")?;
    Ok(actual)
}
