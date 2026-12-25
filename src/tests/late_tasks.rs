//! sdk-rust#741: a worker is asked to stop while it loads the history of a
//! workflow task. It does the task, so that the run doesn't wait for the worker
//! to sign off.

use super::*;

fn server(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    let answer = match (path.strip_prefix("/api/worker/workflow-tasks/")?, number) {
        ("poll", 1) => {
            let input = encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap();
            json!({"protocol_version": "1.20", "task": {"task_id": "late", "workflow_id": "w", "run_id": "r",
                "workflow_type": "late", "workflow_task_attempt": 1, "lease_owner": "stopping",
                "namespace": "default", "lease_expires_at": "2099-01-01T00:00:00Z", "payload_codec": DEFAULT_CODEC,
                "arguments": input, "history_events": [], "next_history_page_token": "rest"}})
        }
        ("late/heartbeat", _) => {
            let sent: Value = serde_json::from_str(body).unwrap();
            json!({"task_id": "late", "workflow_task_attempt": 1, "lease_owner": sent["lease_owner"],
                "renewed": true, "reason": null, "task_status": "leased", "run_status": "running",
                "lease_expires_at": "2099-01-01T00:00:00Z"})
        }
        ("late/history", _) => {
            std::thread::sleep(Duration::from_millis(600));
            json!({"task_id": "late", "workflow_task_attempt": 1, "history_events": [],
                "next_history_page_token": null})
        }
        ("late/complete", _) => json!({"outcome": "completed", "recorded": true}),
        _ => return None,
    };
    Some(("200 OK", answer.to_string()))
}

#[tokio::test]
async fn a_stopping_worker_does_a_task_whose_history_it_still_loads() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(server),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let requests = |path: &str| server.request_count(&format!("/api/worker/{path}"));
    let mut worker =
        Worker::new(Client::new(server.base_url()).unwrap(), "queue").worker_id("stopping");
    worker.register_workflow("late", |_, _| async { Ok(json!("done")) });
    let history = async {
        while requests("workflow-tasks/late/history") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), worker.run_until(history))
        .await
        .expect("the worker ends")
        .unwrap();
    assert_eq!(requests("workflow-tasks/late/complete"), 1);
}
