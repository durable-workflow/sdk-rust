//! What a worker says when the Server doesn't take it.
use super::*;

const SENTENCE: &str =
    "Rust SDK 5.10.0 can't complete tasks on this Server. Upgrade to 5.11.1 or later.";

/// The Server's own sentence says what to upgrade to.
#[tokio::test]
async fn a_worker_that_is_too_old_for_the_server_shows_its_sentence() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(|path, _, _| {
            (path == "/api/worker/register").then(|| {
                let refusal =
                    json!({"registered":false, "reason":"worker_sdk_too_old", "message":SENTENCE});
                ("409 Conflict", refusal.to_string())
            })
        }),
        ..Default::default()
    });
    let mut worker = Worker::new(Client::new(server.base_url()).unwrap(), "queue");
    worker.register_activity("work", |_, _| async { Ok(json!(1)) });
    let refused = worker.run_until(std::future::pending::<()>());
    let refused = tokio::time::timeout(Duration::from_secs(20), refused).await;
    let text = refused.unwrap().unwrap_err().to_string();
    assert!(text.contains(SENTENCE), "{text}");
}
