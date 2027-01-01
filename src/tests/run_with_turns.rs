//! A run with workflow task turns or SDK behavior flags is refused before any
//! workflow code runs: which branch a patch took there can depend on a turn
//! that no event shows.

use super::*;

fn claim(worker: &Worker, has_turns: bool, events: Value) -> CooperativeWorkflowTask {
    CooperativeWorkflowTask {
        lease: None,
        task: serde_json::from_value(json!({
            "task_id":"task", "workflow_id":"workflow", "run_id":"run", "workflow_type":"any",
            "lease_owner":worker.worker_id, "workflow_task_attempt":1,
            "payload_codec":crate::DEFAULT_CODEC, "history_events":events,
        }))
        .unwrap(),
        times: Default::default(),
        cancellation_request: None,
        sticky_snapshot: None,
        verified_payloads: Default::default(),
        has_turns,
    }
}

#[tokio::test]
async fn a_workflow_task_fails_with_the_reason() {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("any", |_, _| async { panic!("workflow code ran") });
    let started = json!({"event_type":"WorkflowStarted", "sequence":1, "payload":{}});
    let flags = json!({"event_type":"SdkBehaviorFlagsActivated", "sequence":2, "payload":{}});
    for claim in [
        claim(&worker, true, json!([started])),
        claim(&worker, false, json!([started, flags])),
    ] {
        let failed = AtomicBool::new(false);
        let Err(error) = worker.replay_workflow_claim(&claim, None, &failed).await else {
            panic!("the run was replayed");
        };
        assert!(error.to_string().contains(crate::HAS_TURNS), "{error}");
        assert!(failed.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn a_query_and_an_update_validation_read_no_history() {
    let client = Client::new("http://127.0.0.1:9").unwrap();
    let mut task = json!({"workflow_task_turns":[{"turn_sequence":1}]});
    let error = client.load_observed_history(&mut task).await.unwrap_err();
    assert!(error.to_string().contains(crate::HAS_TURNS), "{error}");
}
