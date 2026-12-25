//! sdk-rust#743: the Server gave a worker's tasks to others, and a request that
//! was open meanwhile fails. The worker registers again and goes on.

use super::*;

/// The registration no longer counts from the second heartbeat of the worker on,
/// which is a second after the start. `open` is on its way until then, and the
/// connection breaks. Its next attempt is refused.
fn open_request(open: &str, path: &str, number: usize) -> Option<(&'static str, String)> {
    let input = encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap();
    let mut task = json!({"task_id": "open", "query_task_id": "open", "workflow_id": "w", "run_id": "r",
        "workflow_type": "open", "activity_type": "open", "activity_execution_id": "e",
        "activity_attempt_id": "a", "attempt_number": 1, "workflow_task_attempt": 1,
        "query_task_attempt": 1, "query_name": "state", "lease_owner": "frozen", "namespace": "default",
        "task_queue": "queue", "lease_expires_at": "2099-01-01T00:00:00Z", "payload_codec": DEFAULT_CODEC,
        "arguments": input, "workflow_arguments": input, "query_arguments": input, "history_events": []});
    if open.ends_with("/heartbeat") {
        task["activity_type"] = json!("beats");
    }
    let path = path.strip_prefix("/api/worker/")?;
    let refusal = |reason: &str| {
        let body =
            json!({"reason": reason, "task_id": "open", "recorded": false, "message": reason});
        Some(("409 Conflict", body.to_string()))
    };
    let answer = match (path, number) {
        ("register", _) => {
            json!({"worker_id": "frozen", "registered": true, "heartbeat_interval_seconds": 1})
        }
        ("heartbeat", 2) => return refusal("worker_registration_superseded"),
        _ if path == open && number == 1 => {
            std::thread::sleep(Duration::from_millis(1_500));
            return Some((
                "503 Service Unavailable",
                json!({"reason": "backend_unavailable"}).to_string(),
            ));
        }
        _ if path == open => return refusal("lease_expired"),
        _ if number == 1 && open.split('/').next() == path.strip_suffix("/poll") => {
            json!({"protocol_version": "1.20", "task": task})
        }
        _ => return None,
    };
    Some(("200 OK", answer.to_string()))
}

#[tokio::test]
async fn a_worker_registers_again_whatever_its_open_requests_end_with() {
    let cases: [(&str, RequestOverride); 4] = [
        ("workflow-tasks/open/complete", |path, _, number| {
            open_request("workflow-tasks/open/complete", path, number)
        }),
        ("activity-tasks/open/complete", |path, _, number| {
            open_request("activity-tasks/open/complete", path, number)
        }),
        ("activity-tasks/open/heartbeat", |path, _, number| {
            open_request("activity-tasks/open/heartbeat", path, number)
        }),
        ("query-tasks/open/complete", |path, _, number| {
            open_request("query-tasks/open/complete", path, number)
        }),
    ];
    let mut ended = Vec::new();
    for (open, replies) in cases {
        let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
            request_override: Some(replies),
            concurrent_requests: true,
            ..MockWorkerBehavior::default()
        });
        let mut worker =
            Worker::new(Client::new(server.base_url()).unwrap(), "queue").worker_id("frozen");
        worker.register_workflow("open", |_, _| async { Ok(json!("done")) });
        worker.register_query("open", "state", |_, _| async { Ok(json!("state")) });
        worker.register_activity("open", |_, _| async { Ok(json!("done")) });
        worker.register_activity("beats", |ctx, _| async move {
            ctx.heartbeat(json!({})).await?;
            Ok(json!("done"))
        });
        let goes_on = tokio::time::sleep(Duration::from_secs(5));
        let result = tokio::time::timeout(Duration::from_secs(20), worker.run_until(goes_on)).await;
        assert!(
            server.request_count(&format!("/api/worker/{open}")) > 0,
            "{open}"
        );
        let registered = server.request_count("/api/worker/register");
        if !matches!(result, Ok(Ok(()))) || registered != 2 {
            ended.push(format!("{open}: {registered} registrations, {result:?}"));
        }
    }
    assert!(ended.is_empty(), "{ended:#?}");
}
