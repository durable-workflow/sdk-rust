//! A query that doesn't read the arguments of a signal doesn't need to decode
//! them.

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.query-beside-an-unreadable-signal";

pub(super) async fn execute(fixture: &Value) -> Result<Value, String> {
    let mut answers = serde_json::Map::new();
    for name in ["names", "arguments"] {
        let mut task = fixture["worker_task"].clone();
        task["workflow_type"] = json!(WORKFLOW_TYPE);
        task["workflow_arguments"] =
            cancellation_scope_queries::envelope(&fixture["workflow"]["input"])?;
        task["query_arguments"] = cancellation_scope_queries::envelope(&json!([]))?;
        task["query_name"] = json!(name);
        task["history_events"] = fixture["history"].clone();
        let server = FixtureServer::start(task, 0, None);
        let client = Client::builder(server.base_url())
            .namespace("default")
            .build()
            .map_err(|error| error.to_string())?;
        let mut worker =
            Worker::new(client, "regression-corpus-queue").worker_id("regression-corpus-worker");
        worker.register_workflow(WORKFLOW_TYPE, |ctx, _| async move {
            ctx.sleep(Duration::from_secs(300)).await?;
            Ok(Value::Null)
        });
        worker.register_query(WORKFLOW_TYPE, "names", |ctx, _| async move {
            let names: Vec<&str> = ctx
                .signal_events()
                .iter()
                .map(|signal| signal.name.as_str())
                .collect();
            Ok(json!(names))
        });
        worker.register_query(WORKFLOW_TYPE, "arguments", |ctx, _| async move {
            Ok(json!(ctx.signals("adjust")))
        });
        let outcomes =
            cancellation_scope_queries::outcomes(&server, &worker, "signal-query").await?;
        answers.insert(name.into(), outcomes);
    }
    let actual = Value::Object(answers);
    fixture_matches(
        &fixture["expected"],
        &actual,
        "query beside an unreadable signal",
    )?;
    Ok(actual)
}
