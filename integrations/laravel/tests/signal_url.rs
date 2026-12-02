//! Signed signal URLs in a Laravel for Rust application, with the fake standing in for the
//! Server.

use durable_workflow_laravel::{DurableWorkflow, DurableWorkflowServiceProvider};
use laravel::Application;
use laravel::config::Env;
use laravel::testing::MakesHttpRequests;
use laravel::time::ToSpan;

fn app() -> Application {
    Application::configure()
        .with_providers(|providers| {
            providers.add(DurableWorkflowServiceProvider::new());
        })
        .with_routing(|routing, _| {
            routing.api(durable_workflow_laravel::signal_url::routes);
        })
        .replace_env(Env::from_iter([("APP_KEY", "signal-url-test-key")]))
        .create()
}

/// The path and query of an absolute URL, as the test client requests it.
fn path(url: &str) -> String {
    let after_scheme = url.split_once("://").map_or(url, |(_, rest)| rest);
    after_scheme[after_scheme.find('/').unwrap()..].to_owned()
}

#[laravel::test]
async fn a_signal_url_confirms_on_get_sends_on_post_and_refuses_changes() {
    let app = app();
    let workflows = DurableWorkflow::fake(&app);
    let url = app
        .scope(async || {
            let workflows = laravel::resolve::<DurableWorkflow>()
                .await
                .expect("resolved");
            let url = workflows
                .signal_url("expense-7", "run-1", "decide", "approved", 3.days())
                .map_err(|error| laravel::abort_with(500, error.to_string()))?
                .build()?;
            Ok::<_, laravel::Error>(url)
        })
        .await
        .unwrap();
    let url = path(&url);
    assert!(url.starts_with("/api/durable-workflow/signal?"), "{url}");
    for part in [
        "workflow_id=expense-7",
        "run_id=run-1",
        "signal=decide",
        "expires=",
        "signature=",
    ] {
        assert!(url.contains(part), "{url} lacks {part}");
    }

    // A link scanner's GET sends nothing.
    app.get(&url)
        .await
        .assert_ok()
        .assert_see("<form method=\"post\"");
    workflows.assert_signal_not_sent("expense-7", "decide");

    // A changed parameter or a missing signature is refused before anything is sent.
    let changed = url.replace("signal=decide", "signal=cancel");
    app.post(&changed).await.assert_status(403);
    let unsigned = url.split("&signature=").next().unwrap().to_owned();
    app.post(&unsigned).await.assert_status(403);
    workflows.assert_signal_not_sent("expense-7", "cancel");
    workflows.assert_signal_not_sent("expense-7", "decide");

    app.post(&url).await.assert_status(202);
    workflows.assert_signal_sent_with("expense-7", "decide", "approved");
}

#[laravel::test]
async fn signal_url_arguments_have_a_size_limit() {
    let app = app();
    let _workflows = DurableWorkflow::fake(&app);
    let result = app
        .scope(async || {
            let workflows = laravel::resolve::<DurableWorkflow>()
                .await
                .expect("resolved");
            Ok::<_, laravel::Error>(
                workflows
                    .signal_url("expense-7", "run-1", "decide", "x".repeat(4096), 1.hours())
                    .is_err(),
            )
        })
        .await
        .unwrap();
    assert!(result);
}
