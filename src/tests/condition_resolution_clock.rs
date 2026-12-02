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

const ENTRY: &str = "2026-01-01T00:00:00.5Z";
const CANDIDATE: &str = "2026-01-01T00:00:30.654321Z";

/// One history row as the Server delivers it; `task` names the workflow
/// task whose completion wrote it.
fn row(sequence: u64, kind: &str, payload: Value, task: Option<&str>) -> HistoryEvent {
    serde_json::from_value(
        json!({"event_type":kind,"payload":payload,"sequence":sequence,
        "recorded_at":format!("2026-01-01T00:00:{sequence:02}.000000Z"),"workflow_task_id":task}),
    )
    .unwrap()
}

fn marked_opening(sequence: u64, ordinal: u64, key: &str) -> Value {
    json!({"sequence":sequence,"condition_wait_id":format!("wait-{ordinal}"),
        "condition_wait_occurrence_id":format!("rust:condition-wait:{ordinal}"),"condition_key":key,
        "condition_definition_fingerprint":format!("sha256:{key}"),
        "condition_wait_resolution_clock_policy":"task_start_v1"})
}

fn received(sequence: u64, name: &str) -> HistoryEvent {
    row(
        sequence,
        "SignalReceived",
        json!({"signal_name":name,"signal_id":format!("signal-{sequence}"),
            "arguments":fixture_envelope(json!([]))}),
        None,
    )
}

/// An authoring claim, with the candidate bound to `wait` when given.
fn claim(task: &str, candidate: Option<&str>) -> Value {
    let mut wire = json!({"task_id":task,"run_id":"run-clock","resume_source_kind":"workflow_signal",
        "condition_wait_resolution_clock_authoring":true,
        "replay_clock":{"schema":"durable-workflow.worker-replay-clock/v1",
            "workflow_run_id":"run-clock","started_at":"2026-01-01T00:00:00.500000Z",
            "source":"run_started_at"}});
    if let Some(wait) = candidate {
        wire["condition_wait_resolution_clock"] = json!({
            "schema":"durable-workflow.condition-wait-resolution-clock/v1","resolved_at":CANDIDATE});
        wire["condition_wait_resolution_clock_wait_id"] = json!(wait);
    }
    wire
}

fn decide(
    register: impl FnOnce(&mut Worker),
    workflow: &str,
    task_id: &str,
    wire: &Value,
    history: Vec<HistoryEvent>,
) -> WorkflowTaskDecision {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "clock-queue");
    register(&mut worker);
    worker.ordered_condition_claim = condition_input_order::read_claim(wire).unwrap();
    let mut task: WorkflowTask = serde_json::from_value(json!({"task_id":task_id,
        "workflow_type":workflow,"run_id":"run-clock","payload_codec":"avro"}))
    .unwrap();
    task.history_events = history;
    task.arguments = Some(encode_value_envelope(&json!([]), DEFAULT_CODEC).unwrap());
    worker.execute_workflow_task_decision(task).unwrap()
}

fn instant(value: &Value) -> Option<jiff::Timestamp> {
    value.as_str().map(|text| text.parse().unwrap())
}

fn clock_text(ctx: &WorkflowContext) -> Option<String> {
    ctx.replay_now().ok().map(|time| time.to_string())
}

fn register_two_waits(worker: &mut Worker) {
    worker.register_workflow("two-waits", |ctx, _| async move {
        let branch = |key: &'static str, signal: &'static str| {
            let ctx = ctx.clone();
            async move {
                let reads = ctx.clone();
                ctx.wait_condition(
                    ConditionWaitOptions::new(key, format!("sha256:{key}")),
                    move || Ok(!reads.signals(signal)?.is_empty()),
                )
                .await?;
                Ok::<_, Error>(clock_text(&ctx))
            }
        };
        let (first, second) = futures_util::future::join(
            branch("first", "approve"),
            branch("second", "approve-second"),
        )
        .await;
        let (first, second) = (first?, second?);
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(json!([first, second]))
    });
}

/// Two concurrent marked root waits (.github#526 `rust/live/two-waits`):
/// each is confirmed by the task whose new signal completes it, although the
/// other branch's opening is already recorded after it.
#[test]
fn concurrent_marked_waits_are_each_confirmed_by_the_task_that_completes_them() {
    let opened = vec![
        row(
            1,
            "WorkflowStarted",
            json!({"workflow_run_id":"run-clock"}),
            None,
        ),
        row(
            2,
            "ConditionWaitOpened",
            marked_opening(1, 0, "first"),
            Some("task-1"),
        ),
        row(
            3,
            "ConditionWaitOpened",
            marked_opening(2, 1, "second"),
            Some("task-1"),
        ),
    ];
    // Two marked waits are open, so Native offers no candidate.
    let mut approve = opened.clone();
    approve.push(received(4, "approve"));
    let decision = decide(
        register_two_waits,
        "two-waits",
        "task-2",
        &claim("task-2", None),
        approve.clone(),
    );
    assert_eq!(
        decision.condition_resolution_confirmation.as_deref(),
        Some("wait-0")
    );
    assert!(decision
        .commands
        .iter()
        .all(|command| command["type"] == "open_condition_wait"
            && command["condition_wait_occurrence_id"] == "rust:condition-wait:1"));

    // The approve task settled wait 0 without a clock. Wait 1 is now the only
    // open marked wait, and the second signal's task confirms it with its
    // candidate.
    let mut second = approve;
    let mut satisfied = marked_opening(1, 0, "first");
    satisfied
        .as_object_mut()
        .unwrap()
        .remove("condition_wait_resolution_clock_policy");
    second.push(row(5, "ConditionWaitSatisfied", satisfied, Some("task-2")));
    second.push(received(6, "approve-second"));
    let decision = decide(
        register_two_waits,
        "two-waits",
        "task-3",
        &claim("task-3", Some("wait-1")),
        second.clone(),
    );
    assert_eq!(
        decision.condition_resolution_confirmation.as_deref(),
        Some("wait-1")
    );
    assert_eq!(decision.commands[0]["type"], "start_timer");

    // Replay of the settled history reads the same values on every lease.
    let mut settled = marked_opening(2, 1, "second");
    settled
        .as_object_mut()
        .unwrap()
        .remove("condition_wait_resolution_clock_policy");
    settled["condition_wait_resolution_clock"] = json!({
        "schema":"durable-workflow.condition-wait-resolution-clock/v1","resolved_at":CANDIDATE});
    second.push(row(7, "ConditionWaitSatisfied", settled, Some("task-3")));
    second.push(row(
        8,
        "TimerScheduled",
        json!({"sequence":3,"timer_id":"t","delay_seconds":1}),
        Some("task-3"),
    ));
    second.push(row(
        9,
        "TimerFired",
        json!({"sequence":3,"timer_id":"t","delay_seconds":1}),
        None,
    ));
    let decision = decide(
        register_two_waits,
        "two-waits",
        "task-4",
        &claim("task-4", None),
        second,
    );
    assert_eq!(decision.condition_resolution_confirmation, None);
    let result = decode_wire_value(&decision.commands[0]["result"], DEFAULT_CODEC).unwrap();
    assert_eq!(instant(&result[0]), instant(&json!(ENTRY)));
    assert_eq!(instant(&result[1]), instant(&json!(CANDIDATE)));
}

fn register_pass(worker: &mut Worker) {
    worker.register_workflow("pass", |ctx, _| async move {
        let flag = Arc::new(AtomicBool::new(false));
        let (set, seen) = (flag.clone(), flag);
        let pass = {
            let ctx = ctx.clone();
            async move {
                ctx.sleep(Duration::from_secs(1)).await?;
                set.store(true, Ordering::SeqCst);
                Ok::<(), Error>(())
            }
        };
        let wait = {
            let ctx = ctx.clone();
            async move {
                ctx.wait_condition(
                    ConditionWaitOptions::new("passed", "sha256:passed"),
                    move || Ok(seen.load(Ordering::SeqCst)),
                )
                .await?;
                Ok::<_, Error>(clock_text(&ctx))
            }
        };
        let (passed, after) = futures_util::future::join(pass, wait).await;
        passed?;
        let after = after?;
        ctx.sleep(Duration::from_secs(2)).await?;
        Ok(json!(after))
    });
}

/// server#1424 rules 2-4: the timer task that first runs past the wait
/// confirms it. A wait that an earlier task already ran past (it committed
/// the continuation's timer without a confirmation) is never confirmed by a
/// later signal task, which keeps the value that code read.
#[test]
fn a_wait_an_earlier_task_passed_is_never_confirmed_later() {
    let mut fired = vec![
        row(
            1,
            "WorkflowStarted",
            json!({"workflow_run_id":"run-clock"}),
            None,
        ),
        row(
            2,
            "TimerScheduled",
            json!({"sequence":1,"timer_id":"pass","delay_seconds":1}),
            Some("task-1"),
        ),
        row(
            3,
            "ConditionWaitOpened",
            marked_opening(2, 0, "passed"),
            Some("task-1"),
        ),
        row(
            4,
            "TimerFired",
            json!({"sequence":1,"timer_id":"pass","delay_seconds":1}),
            None,
        ),
    ];
    let mut timer = claim("task-2", Some("wait-0"));
    timer["resume_source_kind"] = json!("timer");
    let decision = decide(register_pass, "pass", "task-2", &timer, fired.clone());
    assert_eq!(
        decision.condition_resolution_confirmation.as_deref(),
        Some("wait-0")
    );
    assert_eq!(decision.commands[0]["delay_seconds"], 2);

    // The timer task committed the continuation without confirming.
    fired.push(row(
        5,
        "TimerScheduled",
        json!({"sequence":3,"timer_id":"after","delay_seconds":2}),
        Some("task-2"),
    ));
    fired.push(received(6, "noise"));
    let decision = decide(
        register_pass,
        "pass",
        "task-3",
        &claim("task-3", Some("wait-0")),
        fired,
    );
    assert_eq!(decision.condition_resolution_confirmation, None);
    assert!(decision.commands.is_empty(), "{:?}", decision.commands);
}
