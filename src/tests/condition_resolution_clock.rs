//! durable-workflow/.github#525: a signal-resumed workflow task that satisfies
//! a marked condition wait sends the exact physical wait as its confirmation.
use super::*;

const WAIT: &str = "wait-1";
const RESOLVED: &str = "2026-01-01T00:00:04.123457Z";

fn event(kind: &str, payload: Value, sequence: u64) -> HistoryEvent {
    serde_json::from_value(
        json!({"event_type":kind,"payload":payload,"sequence":sequence,
        "recorded_at":format!("2026-01-01T00:00:0{sequence}.000000Z")}),
    )
    .unwrap()
}

fn history() -> Vec<HistoryEvent> {
    let opened = json!({"sequence":1,"condition_wait_id":WAIT,
        "condition_wait_occurrence_id":"rust:condition-wait:0","condition_key":"ready",
        "condition_definition_fingerprint":"sha256:ready-v1",
        "condition_wait_resolution_clock_policy":"task_start_v1"});
    vec![
        event("WorkflowStarted", json!({"workflow_run_id":"run-clock"}), 1),
        event("ConditionWaitOpened", opened, 2),
        event(
            "SignalReceived",
            json!({"workflow_sequence":1,"signal_name":"ready",
                "arguments":fixture_envelope(json!(["go"]))}),
            3,
        ),
    ]
}

fn worker(wire: &Value) -> Worker {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "clock-queue");
    worker.register_workflow("clock", |ctx, _| async move {
        let reads = ctx.clone();
        ctx.wait_condition(
            ConditionWaitOptions::new("ready", "sha256:ready-v1"),
            move || Ok(!reads.signals("ready")?.is_empty()),
        )
        .await?;
        let after = ctx.replay_now().map(|time| time.to_string()).ok();
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(json!(after))
    });
    worker.ordered_condition_claim = condition_input_order::read_claim(wire).unwrap();
    worker
}

fn task() -> WorkflowTask {
    let mut task: WorkflowTask = serde_json::from_value(json!({"task_id":"task-clock",
        "workflow_type":"clock","run_id":"run-clock","payload_codec":"avro",
        "workflow_signal_id":"signal-1","signal_name":"ready"}))
    .unwrap();
    task.history_events = history();
    task.arguments = Some(encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap());
    task
}

#[test]
fn signal_task_confirms_the_marked_wait_and_reads_its_candidate() {
    let wire = json!({"resume_source_kind":"workflow_signal",
        "condition_wait_resolution_clock_authoring":true,
        "condition_wait_resolution_clock":{
            "schema":"durable-workflow.condition-wait-resolution-clock/v1","resolved_at":RESOLVED},
        "condition_wait_resolution_clock_wait_id":WAIT});
    let decision = worker(&wire)
        .execute_workflow_task_decision(task())
        .unwrap();
    assert_eq!(
        decision.condition_resolution_confirmation.as_deref(),
        Some(WAIT)
    );
    assert_eq!(decision.commands.len(), 1);
    assert_eq!(decision.commands[0]["type"], "start_timer");

    // Without authoring the same wake confirms nothing.
    let mut plain = wire.clone();
    plain["condition_wait_resolution_clock_authoring"] = json!(false);
    let decision = worker(&plain)
        .execute_workflow_task_decision(task())
        .unwrap();
    assert_eq!(decision.condition_resolution_confirmation, None);

    // Replay of the recorded object returns the first execution's read.
    let mut replay = task();
    let mut satisfied = replay.history_events[1].payload.clone();
    satisfied["condition_wait_resolution_clock"] = wire["condition_wait_resolution_clock"].clone();
    replay.history_events.extend([
        event("ConditionWaitSatisfied", satisfied, 4),
        event(
            "TimerScheduled",
            json!({"sequence":2,"timer_id":"t","delay_seconds":1}),
            5,
        ),
        event(
            "TimerFired",
            json!({"sequence":2,"timer_id":"t","delay_seconds":1}),
            6,
        ),
    ]);
    replay.workflow_signal_id = None;
    replay.signal_name = None;
    let decision = worker(&json!({}))
        .execute_workflow_task_decision(replay)
        .unwrap();
    assert_eq!(decision.condition_resolution_confirmation, None);
    let result = decision.commands[0]["result"].clone();
    assert_eq!(
        decode_wire_value(&result, DEFAULT_CODEC).unwrap(),
        json!(RESOLVED)
    );
}

fn recorded(path: &str, _body: &str, _request: usize) -> Option<(&'static str, String)> {
    path.ends_with("/complete").then(|| {
        (
            "200 OK",
            json!({"outcome":"completed","recorded":true}).to_string(),
        )
    })
}

#[tokio::test]
async fn completion_carries_the_confirmation_only_when_one_was_made() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(recorded),
        ..MockWorkerBehavior::default()
    });
    let client = Client::builder(server.base_url()).build().unwrap();
    let worker = Worker::new(client, "clock-queue");
    let mut decision = WorkflowTaskDecision::without_message_streams(vec![
        json!({"type":"start_timer","delay_seconds":1}),
    ]);
    decision.condition_resolution_confirmation = Some(WAIT.into());
    worker
        .settle_workflow_task_decision("task-a", "owner", 1, None, Ok(decision), false, None)
        .await
        .unwrap();
    let body = server.request_body("/api/worker/workflow-tasks/task-a/complete");
    assert_eq!(body["condition_wait_resolution_clock_wait_id"], WAIT);
    worker
        .client
        .complete_workflow_task(
            "task-b",
            "owner",
            1,
            vec![json!({"type":"start_timer","delay_seconds":1})],
        )
        .await
        .unwrap();
    let body = server.request_body("/api/worker/workflow-tasks/task-b/complete");
    assert!(body
        .get("condition_wait_resolution_clock_wait_id")
        .is_none());
}

fn refuses_empty(path: &str, _body: &str, _request: usize) -> Option<(&'static str, String)> {
    if path.ends_with("/complete") {
        // Native 7fb06412's request validation, field for field.
        return Some((
            "422 Unprocessable Entity",
            json!({"message":"The commands field is required.","reason":"validation_failed",
                "errors":{"commands":["The commands field is required."]},
                "validation_errors":{"commands":["The commands field is required."]},
                "protocol_version":"1.20"})
            .to_string(),
        ));
    }
    path.ends_with("/fail").then(|| {
        (
            "200 OK",
            json!({"outcome":"failed","recorded":true}).to_string(),
        )
    })
}

/// server#1424 rules 1, 6 and 10: a confirming task with no new command sends
/// a bare confirmation. Until Native accepts it, its 422 `validation_failed`
/// refusal falls back to the typed waiting outcome without failing the loop.
#[tokio::test]
async fn bare_confirmation_completes_or_falls_back_to_waiting() {
    for (behavior, completed) in [(recorded as RequestOverride, true), (refuses_empty, false)] {
        let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
            request_override: Some(behavior),
            ..MockWorkerBehavior::default()
        });
        let client = Client::builder(server.base_url()).build().unwrap();
        let worker = Worker::new(client, "clock-queue");
        let mut decision = WorkflowTaskDecision::without_message_streams(Vec::new());
        decision.condition_resolution_confirmation = Some(WAIT.into());
        worker
            .settle_workflow_task_decision("task-bare", "owner", 1, None, Ok(decision), false, None)
            .await
            .unwrap();
        let body = server.request_body("/api/worker/workflow-tasks/task-bare/complete");
        assert_eq!(body["commands"], json!([]));
        assert_eq!(body["condition_wait_resolution_clock_wait_id"], WAIT);
        assert_eq!(
            server.request_count("/api/worker/workflow-tasks/task-bare/fail"),
            usize::from(!completed)
        );
    }
}

#[test]
fn only_an_empty_commands_refusal_falls_back() {
    let http = |status: u16, body: Value| Error::Http {
        status: reqwest::StatusCode::from_u16(status).unwrap(),
        body: body.to_string(),
    };
    let native = json!({"reason":"validation_failed","errors":{"commands":["The commands field is required."]}});
    assert!(refuses_empty_completion(&http(422, native.clone())));
    assert!(refuses_empty_completion(&http(
        422,
        json!({"reason":"invalid_commands"})
    )));
    assert!(!refuses_empty_completion(&http(409, native)));
    assert!(!refuses_empty_completion(&http(
        422,
        json!({"reason":"validation_failed","errors":{"lease_owner":["required"]}})
    )));
    assert!(!refuses_empty_completion(&http(
        409,
        json!({"reason":"condition_wait_resolution_clock_wait_mismatch"})
    )));
}

fn refuses_clock(path: &str, _body: &str, _request: usize) -> Option<(&'static str, String)> {
    let reason = if path.contains("task-mismatch") {
        "condition_wait_resolution_clock_wait_mismatch"
    } else {
        "condition_wait_resolution_clock_confirmation_required"
    };
    path.ends_with("/complete").then(|| {
        (
            "409 Conflict",
            json!({"reason":reason,"recorded":false}).to_string(),
        )
    })
}

/// A resolution clock refusal concerns one task: the worker abandons that
/// claim and keeps polling rather than ending `run_until`.
#[tokio::test]
async fn resolution_clock_refusals_abandon_only_the_claim() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(refuses_clock),
        ..MockWorkerBehavior::default()
    });
    let client = Client::builder(server.base_url()).build().unwrap();
    let worker = Worker::new(client, "clock-queue");
    for (task, confirmation) in [("task-required", None), ("task-mismatch", Some(WAIT))] {
        let mut decision = WorkflowTaskDecision::without_message_streams(vec![
            json!({"type":"start_timer","delay_seconds":1}),
        ]);
        decision.condition_resolution_confirmation = confirmation.map(str::to_owned);
        let outcome = worker
            .settle_workflow_task_decision(task, "owner", 1, None, Ok(decision), false, None)
            .await
            .unwrap();
        assert!(matches!(outcome, ManagedPollOutcome::Handled), "{task}");
        assert_eq!(
            server.request_count(&format!("/api/worker/workflow-tasks/{task}/fail")),
            0
        );
    }
    let refusal = |status: u16, reason: &str| {
        replay_clock::resolution::refusal(&Error::Http {
            status: reqwest::StatusCode::from_u16(status).unwrap(),
            body: json!({"reason":reason}).to_string(),
        })
    };
    assert_eq!(
        refusal(409, "condition_wait_resolution_clock_requires_completion").as_deref(),
        Some("condition_wait_resolution_clock_requires_completion")
    );
    assert_eq!(refusal(409, "signal_already_applied"), None);
    assert_eq!(
        refusal(503, "condition_wait_resolution_clock_wait_mismatch"),
        None
    );
}

#[test]
fn a_confirmation_with_no_command_settles_before_a_claim_boundary() {
    let decision = |confirmation: Option<&str>, commands: Vec<Value>| {
        let mut decision = WorkflowTaskDecision::without_message_streams(commands);
        decision.condition_resolution_confirmation = confirmation.map(str::to_owned);
        decision.cancellation_scope_opening = Some(cancellation_scope::CancellationScopeOpening {
            sequence: 2,
            parent_scope_id: "root".into(),
            shield_parent: false,
            command_count: 0,
        });
        decision
    };
    assert!(!decision(None, Vec::new()).confirm_before_claim_boundary());
    let mut bare = decision(Some(WAIT), Vec::new());
    assert!(bare.confirm_before_claim_boundary());
    assert!(bare.cancellation_scope_opening.is_none() && bare.commands.is_empty());
    // A task with commands commits them first, as before.
    let mut committed = decision(
        Some(WAIT),
        vec![json!({"type":"start_timer","delay_seconds":1})],
    );
    assert!(!committed.confirm_before_claim_boundary());
    assert!(committed.cancellation_scope_opening.is_some());
}
