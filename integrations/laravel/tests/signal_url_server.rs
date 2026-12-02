//! Signal URLs against a real Durable Workflow Server: posting one URL twice records one signal.
//!
//! ```sh
//! DURABLE_WORKFLOW_RUNTIME_URL=http://127.0.0.1:8080 DURABLE_WORKFLOW_TOKEN=... \
//!   cargo test --test signal_url_server -- --ignored --nocapture
//! ```

use durable_workflow::{Client, Uuid, Value, Worker, json};
use durable_workflow_laravel::{DurableWorkflow, DurableWorkflowServiceProvider, StartOptions};
use laravel::Application;
use laravel::config::Env;
use laravel::testing::MakesHttpRequests;
use laravel::time::ToSpan;

const WORKFLOW: &str = "laravel.signal-url";

fn required(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}"))
}

fn path(url: &str) -> String {
    let after_scheme = url.split_once("://").map_or(url, |(_, rest)| rest);
    after_scheme[after_scheme.find('/').unwrap()..].to_owned()
}

#[laravel::test]
#[ignore = "requires a Durable Workflow Server"]
async fn posting_a_signal_url_twice_records_one_signal() {
    let runtime_url = required("DURABLE_WORKFLOW_RUNTIME_URL");
    let token = required("DURABLE_WORKFLOW_TOKEN");
    let app = Application::configure()
        .with_providers(|providers| {
            providers.add(DurableWorkflowServiceProvider::new());
        })
        .with_routing(|routing, _| {
            routing.api(durable_workflow_laravel::signal_url::routes);
        })
        .replace_env(Env::from_iter([
            ("APP_KEY", "signal-url-server-key"),
            ("DURABLE_WORKFLOW_RUNTIME_URL", runtime_url.as_str()),
            ("DURABLE_WORKFLOW_TOKEN", token.as_str()),
        ]))
        .create();
    let client = Client::builder(&runtime_url)
        .token(Some(token.clone()))
        .build()
        .unwrap();
    let queue = format!("laravel-signal-url-{}", Uuid::new_v4());

    // Declare the signal so the Server records its contract when the run starts. No worker
    // runs: the run stays open while the URL is posted.
    let mut worker = Worker::new(client.clone(), &queue);
    worker.register_workflow(WORKFLOW, |_ctx, _input| async move { Ok(json!(null)) });
    worker
        .declare_workflow_signals(WORKFLOW, &["decide"])
        .unwrap();
    worker.register().await.unwrap();

    let url = app
        .scope(async || {
            let workflows = laravel::resolve::<DurableWorkflow>()
                .await
                .expect("resolved");
            assert!(
                workflows
                    .signal_urls_supported()
                    .await
                    .expect("cluster info")
            );
            let workflow = workflows
                .start_with(WORKFLOW, (), StartOptions::new().queue(queue.clone()))
                .await
                .map_err(|error| laravel::abort_with(500, error.to_string()))?;
            let url = workflows
                .signal_url(
                    workflow.id(),
                    workflow.run_id().expect("the start returns its run"),
                    "decide",
                    "approved",
                    1.hours(),
                )
                .map_err(|error| laravel::abort_with(500, error.to_string()))?
                .build()?;
            Ok::<_, laravel::Error>((
                url,
                workflow.id().to_owned(),
                workflow.run_id().unwrap().to_owned(),
            ))
        })
        .await
        .unwrap();
    let (url, workflow_id, run_id) = url;
    let url = path(&url);

    app.get(&url).await.assert_ok();
    app.post(&url).await.assert_status(202);
    app.post(&url).await.assert_status(202);

    let export = client
        .export_workflow_history(&workflow_id, &run_id)
        .await
        .unwrap();
    let signals: Vec<&Value> = export["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| {
            (event["type"] == "SignalReceived" || event["event_type"] == "SignalReceived")
                && event["payload"]["signal_name"] == "decide"
        })
        .collect();
    assert_eq!(signals.len(), 1, "{export}");
    println!("PASS: Laravel signal URL: GET sent nothing, two POSTs recorded one signal");
}
