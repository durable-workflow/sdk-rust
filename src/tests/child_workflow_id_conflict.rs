//! A completion refused with `409 child_workflow_id_unavailable` fails the
//! workflow task and leaves the worker running (sdk-rust#610).
use super::*;

const TASK: &str = "child-id-task";
const WORKER: &str = "child-id-worker";
const COMPLETE: &str = "/api/worker/workflow-tasks/child-id-task/complete";
const FAIL: &str = "/api/worker/workflow-tasks/child-id-task/fail";

fn respond(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path.ends_with("/worker/register") {
        let request: Value = serde_json::from_str(body).unwrap();
        return Some((
            "201 Created",
            json!({
                "registered": true,
                "worker_id": request["worker_id"],
                "namespace": "default",
                "task_queue": request["task_queue"],
                "protocol_version": "1.20",
            })
            .to_string(),
        ));
    }
    if path.ends_with("/worker/workflow-tasks/poll") && number <= 2 {
        let task = json!({
            "task_id": TASK,
            "workflow_id": "parent",
            "run_id": "parent-run",
            "workflow_type": "child-id.parent",
            "payload_codec": DEFAULT_CODEC,
            "arguments": encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap(),
            "history_events": [],
            "workflow_task_attempt": number,
            "lease_owner": WORKER,
        });
        return Some((
            "200 OK",
            json!({"task": task, "server_capabilities": {"child_workflow_explicit_id": true}})
                .to_string(),
        ));
    }
    if path.ends_with("/worker/activity-tasks/poll") {
        return Some(("200 OK", json!({"task": null}).to_string()));
    }
    if path.ends_with(COMPLETE) {
        if number == 1 {
            return Some((
                "409 Conflict",
                json!({"message": "child_workflow_id_unavailable",
                    "reason": "child_workflow_id_unavailable", "task_id": TASK})
                .to_string(),
            ));
        }
        return Some(("200 OK", json!({"recorded": true}).to_string()));
    }
    if path.ends_with(FAIL) {
        return Some(("200 OK", json!({"recorded": true}).to_string()));
    }
    if path.ends_with("/api/cluster/info") {
        return Some((
            "200 OK",
            json!({"limits": {"max_payload_bytes": 1048576}}).to_string(),
        ));
    }
    None
}

#[tokio::test]
async fn a_taken_child_id_fails_the_task_and_the_worker_handles_the_next_attempt() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(respond),
        ..MockWorkerBehavior::default()
    });
    let client = Client::new(server.base_url()).unwrap();
    let mut worker = Worker::new(client, "child-id-queue").worker_id(WORKER);
    worker.register_workflow("child-id.parent", |ctx, _| async move {
        let child = ctx
            .start_child_workflow(
                "child-id.child",
                ChildWorkflowOptions::new("child-id-queue").workflow_id("order-42-shipment"),
                json!([]),
            )
            .await?;
        Ok(child.result)
    });
    worker.register().await.unwrap();
    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert_eq!(worker.run_once().await.unwrap(), 1);

    let reports = server.request_bodies(COMPLETE);
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0]["commands"][0]["type"], "start_child_workflow");
    assert_eq!(
        reports[0]["commands"][0]["workflow_id"],
        "order-42-shipment"
    );
    assert_eq!(server.request_count(FAIL), 1);
    let failure = server.request_body(FAIL);
    assert_eq!(failure["workflow_task_attempt"], 1);
    assert_eq!(failure["lease_owner"], WORKER);
    assert_eq!(
        failure["failure"]["reason"],
        "child_workflow_id_unavailable"
    );
    assert_eq!(failure["failure"]["type"], "ChildWorkflowIdUnavailable");
}
