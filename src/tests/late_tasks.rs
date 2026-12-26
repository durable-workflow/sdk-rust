//! sdk-rust#741: a worker is asked to stop just as the Server gives it a task.
//! It does the task or gives it back, so that nobody waits for the worker to
//! sign off.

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

/// The first poll for an activity gets one that runs for two seconds. A second
/// after that, each poll that is open then gets a task.
fn tasks_for_a_busy_worker(path: &str, _: &str, number: usize) -> Option<(&'static str, String)> {
    busy_worker_answer(path, number, true)
}

/// The Server starts the activity of a worker session with the poll.
fn started_tasks_for_a_busy_worker(
    path: &str,
    _: &str,
    number: usize,
) -> Option<(&'static str, String)> {
    busy_worker_answer(path, number, false)
}

fn busy_worker_answer(path: &str, number: usize, reserved: bool) -> Option<(&'static str, String)> {
    let path = path.strip_prefix("/api/worker/")?;
    if let Some(kind) = path.strip_suffix("-tasks/poll") {
        let mut id = format!("late-{kind}");
        match (kind, number) {
            ("activity", 1) => id = "running".into(),
            ("activity", 2) | (_, 1) => std::thread::sleep(Duration::from_secs(1)),
            _ => return None,
        }
        let input = encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap();
        let task = json!({"task_id": id, "query_task_id": id, "workflow_id": "w", "run_id": "r",
            "workflow_type": "late", "activity_type": if id == "running" { "running" } else { "late" }, "activity_execution_id": "e",
            "activity_attempt_id": "a", "attempt_number": 1, "workflow_task_attempt": 1,
            "query_task_attempt": 1, "query_name": "state", "lease_owner": "stopping", "namespace": "default",
            "task_queue": "queue", "lease_expires_at": "2099-01-01T00:00:00Z", "payload_codec": DEFAULT_CODEC,
            "admission_required": reserved, "arguments": input, "workflow_arguments": input, "query_arguments": input, "history_events": []});
        let answer = json!({"protocol_version": "1.20", "task": task});
        return Some(("200 OK", answer.to_string()));
    }
    let settled = ["/complete", "/release"]
        .iter()
        .any(|end| path.ends_with(end));
    settled.then(|| {
        let answer =
            json!({"outcome": "completed", "completed": true, "recorded": true, "released": true});
        ("200 OK", answer.to_string())
    })
}

#[tokio::test]
async fn a_stopping_worker_keeps_its_polls_while_it_runs_something() {
    // It gives the reserved activity back, and runs the one that the Server has started.
    for (tasks, activity) in [
        (
            tasks_for_a_busy_worker as fn(&str, &str, usize) -> _,
            [0, 1],
        ),
        (started_tasks_for_a_busy_worker, [1, 0]),
    ] {
        keeps_its_polls(tasks, activity).await;
    }
}

async fn keeps_its_polls(
    tasks: fn(&str, &str, usize) -> Option<(&'static str, String)>,
    activity: [usize; 2],
) {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(tasks),
        concurrent_requests: true,
        ..MockWorkerBehavior::default()
    });
    let requests = |path: String| server.request_count(&format!("/api/worker/{path}"));
    let mut worker =
        Worker::new(Client::new(server.base_url()).unwrap(), "queue").worker_id("stopping");
    worker.register_workflow("late", |_, _| async { Ok(json!("done")) });
    worker.register_activity("running", |_, _| async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        Ok(json!("done"))
    });
    worker.register_activity("late", |_, _| async { Ok(json!("done")) });
    worker.register_query("late", "state", |_, _| async { Ok(json!("done")) });
    let opened = [("workflow", 1), ("activity", 2), ("query", 1)];
    let polls = async {
        while opened
            .iter()
            .any(|(kind, count)| requests(format!("{kind}-tasks/poll")) < *count)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    worker.run_until(polls).await.unwrap();
    for (kind, count) in opened {
        assert_eq!(requests(format!("{kind}-tasks/poll")), count, "{kind}");
        let settled =
            ["complete", "release"].map(|end| requests(format!("{kind}-tasks/late-{kind}/{end}")));
        let expected = if kind == "activity" { activity } else { [1, 0] };
        assert_eq!(settled, expected, "{kind}");
    }
    assert_eq!(requests("activity-tasks/running/complete".into()), 1);
}
