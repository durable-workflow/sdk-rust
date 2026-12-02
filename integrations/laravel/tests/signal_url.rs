//! Signed signal URLs in a Laravel for Rust application, with the fake or a loopback stub
//! standing in for the Server.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use durable_workflow_laravel::{DurableWorkflow, DurableWorkflowServiceProvider};
use laravel::Application;
use laravel::axum::http::Method;
use laravel::config::Env;
use laravel::testing::MakesHttpRequests;
use laravel::time::{Moment, ToSpan};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn app() -> Application {
    app_with(&[])
}

fn app_with(env: &[(&str, &str)]) -> Application {
    let mut variables = vec![("APP_KEY", "signal-url-test-key")];
    variables.extend_from_slice(env);
    Application::configure()
        .with_providers(|providers| {
            providers.add(DurableWorkflowServiceProvider::new());
        })
        .with_routing(|routing, _| {
            routing.api(durable_workflow_laravel::signal_url::routes);
        })
        .replace_env(Env::from_iter(variables))
        .create()
}

/// Mint a signal URL inside the application and return its path and query.
async fn mint(app: &Application, expires: impl Into<Moment>) -> String {
    let expires: Moment = expires.into();
    let url = app
        .scope(async move || {
            let workflows = laravel::resolve::<DurableWorkflow>()
                .await
                .expect("resolved");
            let url = workflows
                .signal_url("expense-7", "run-1", "decide", "approved", expires)
                .map_err(|error| laravel::abort_with(500, error.to_string()))?
                .build()?;
            Ok::<_, laravel::Error>(url)
        })
        .await
        .unwrap();
    path(&url)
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

    // A link scanner's GET sends nothing. The page sets its own framing and content policy,
    // and its form posts to the signed path on this origin.
    let page = app.get(&url).await;
    page.assert_ok()
        .assert_see("<form method=\"post\" action=\"/api/durable-workflow/signal?");
    assert_eq!(page.header("x-frame-options"), Some("DENY"));
    assert_eq!(
        page.header("content-security-policy"),
        Some("default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
    );
    assert_eq!(page.header("cache-control"), Some("no-store"));
    assert_eq!(page.header("referrer-policy"), Some("no-referrer"));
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

#[laravel::test]
async fn head_requests_send_nothing() {
    let app = app();
    let workflows = DurableWorkflow::fake(&app);
    let url = mint(&app, 1.hours()).await;

    let response = app.request(Method::HEAD, &url).await;
    assert!(
        response.status().as_u16() < 300 || response.status().as_u16() == 405,
        "{}",
        response.status()
    );
    workflows.assert_signal_not_sent("expense-7", "decide");
}

#[laravel::test]
async fn an_expired_signal_url_is_refused() {
    let app = app();
    let workflows = DurableWorkflow::fake(&app);
    let url = mint(&app, 1.seconds()).await;
    tokio::time::sleep(Duration::from_millis(2100)).await;

    app.get(&url).await.assert_status(403);
    app.post(&url).await.assert_status(403);
    workflows.assert_signal_not_sent("expense-7", "decide");
}

/// A loopback Server whose cluster information lacks `command_request_keys`. It records the
/// request line of everything the SDK client sends.
async fn server_without_request_keys() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&requests);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut raw = Vec::new();
            loop {
                let mut buffer = [0; 4096];
                let count = stream.read(&mut buffer).await.unwrap_or(0);
                raw.extend_from_slice(&buffer[..count]);
                if count == 0 || raw.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let head = String::from_utf8_lossy(&raw);
            observed
                .lock()
                .unwrap()
                .push(head.lines().next().unwrap_or_default().to_owned());
            let reply = r#"{"version":"3.8.0","capabilities":{"command_request_keys":false}}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
                reply.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    (url, requests)
}

#[laravel::test]
async fn delivery_is_refused_when_the_server_does_not_deduplicate_request_ids() {
    let (url, requests) = server_without_request_keys().await;
    let app = app_with(&[
        ("DURABLE_WORKFLOW_RUNTIME_URL", url.as_str()),
        ("DURABLE_WORKFLOW_TOKEN", "stub-token"),
    ]);
    let signal_url = mint(&app, 1.hours()).await;

    app.post(&signal_url)
        .await
        .assert_status(501)
        .assert_see("deduplicates signal request IDs");

    let requests = requests.lock().unwrap().clone();
    assert!(
        requests.iter().all(|line| !line.contains("/signal")),
        "a signal was sent: {requests:?}"
    );
    assert!(
        requests.iter().any(|line| line.contains("/cluster/info")),
        "{requests:?}"
    );
}
