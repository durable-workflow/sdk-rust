//! Where the worker delivers a cancellation that arrived while it held the task
//! in which a condition became true, and what its cleanup sends then. The
//! histories were recorded live. `tests/continued_runs.rs` replays them whole.

use super::*;
use crate::testing::WorkflowHistory;

#[path = "../../tests/continued_runs/mod.rs"]
mod workflows;

/// The task that a worker gets when the history ends at `end`.
fn task(name: &str, end: impl Fn(&[HistoryEvent]) -> usize) -> WorkflowTask {
    let path = format!(
        "{}/tests/fixtures/continued-runs/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let export: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
    let mut task = WorkflowHistory::from_export(export).unwrap().into_task();
    for event in &mut task.history_events {
        // The worker API names each event's namespace; an export doesn't.
        event.raw.insert("namespace".into(), json!("default"));
    }
    task.lease_owner = Some("worker".into());
    task.workflow_task_attempt = 1;
    task.history_events.truncate(end(&task.history_events));
    task
}

fn decide(name: &str, end: impl Fn(&[HistoryEvent]) -> usize) -> WorkflowTaskDecision {
    let task = task(name, end);
    let request = task
        .history_events
        .iter()
        .find(|event| event.event_type == "CooperativeCancellationRequested")
        .unwrap();
    let mut observation = request.payload["cancellation"].clone();
    observation["history_refresh_page_token"] = json!("page");
    let observation = CancellationRequest::from_observation(&observation).unwrap();
    let worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    workflows::register(worker, false)
        .execute_workflow_task_decision_with_cancellation(task, Some(&observation))
        .unwrap()
}

/// The end of the task before the delivery, which also cancels the timers.
fn undelivered(events: &[HistoryEvent]) -> usize {
    let delivery = events.iter().position(|event| {
        matches!(
            event.event_type.as_str(),
            "CooperativeCancellationDelivered" | "CancellationScopeDeliveryPrepared"
        )
    });
    let before = &events[..delivery.unwrap()];
    let last = before
        .iter()
        .rposition(|event| event.event_type != "TimerCancelled");
    last.unwrap() + 1
}

#[test]
fn the_step_after_a_true_condition_takes_the_cancellation() {
    for (name, sequence, kind) in [
        ("held-alone", 2, CancellationCallKind::Timer),
        ("held-race", 3, CancellationCallKind::Timer),
        ("held-scope", 3, CancellationCallKind::Timer),
        ("held-scope-race", 4, CancellationCallKind::Timer),
        ("shielded-race", 5, CancellationCallKind::Timer),
    ] {
        let decision = decide(name, undelivered);
        let delivery = decision.cancellation_delivery.or(decision
            .cancellation_scope_delivery
            .map(|scope| scope.boundary));
        let delivery = delivery.unwrap_or_else(|| panic!("{name}: no delivery"));
        assert_eq!(
            (delivery.sequence, delivery.call_kind),
            (sequence, kind),
            "{name}"
        );
    }
}

/// A history as the history endpoint returns it.
fn recorded(file: &str) -> Vec<HistoryEvent> {
    let path = format!("{}/tests/fixtures/{file}.json", env!("CARGO_MANIFEST_DIR"));
    let recorded = fs::read_to_string(path).unwrap();
    let mut history: Vec<HistoryEvent> = serde_json::from_str(&recorded).unwrap();
    for (event, position) in history.iter_mut().zip(1..) {
        // The worker API has these fields; the history endpoint doesn't.
        let id = format!("{position:026}");
        event.raw.insert("id".into(), json!(id));
        event.raw.insert("namespace".into(), json!("default"));
    }
    history
}

/// The task that a worker gets with this history.
fn task_with(history: Vec<HistoryEvent>) -> WorkflowTask {
    let started = &history[0].payload;
    let field = |name: &str| started[name].as_str().map(str::to_owned);
    let ids = (field("workflow_instance_id"), field("workflow_run_id"));
    let kind = field("workflow_type").unwrap();
    let mut task = workflow_task(&kind, history, DEFAULT_CODEC);
    (task.workflow_id, task.run_id) = ids;
    task.lease_owner = Some("worker".into());
    task.workflow_task_attempt = 1;
    task
}

/// The workflow cancelled its own scope, and an update came before the next
/// task. The scope's wait is in history already, so the worker can't record the
/// answers as steps before it. It delivers the cancellation and answers then.
#[test]
fn an_update_beside_a_scope_cancellation_is_not_checkpointed() {
    let task = task_with(recorded("update-beside-a-scope-cancellation"));
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("matrix.messages", |ctx, _| async move {
        ctx.activity("matrix.step", json!(["step"])).await?;
        let scope = ctx.cancellation_scope(false, crate::tests::kept).await?;
        scope.cancel(Some("given up"))?;
        scope.context().wait_signal("a").await?;
        Ok(Value::Null)
    });
    worker.register_update("matrix.messages", "add", |_, input: Value| async move {
        Ok(input[0].clone())
    });
    let decision = worker.execute_workflow_task_decision(task).unwrap();
    let kinds = decision.commands.iter().map(|command| &command["type"]);
    assert!(kinds.eq(["complete_update"; 2]));
    let delivery = decision.cancellation_scope_delivery.as_ref().unwrap();
    assert_eq!(delivery.boundary.sequence, 4);
    let prefix = crate::cooperative_cancellation::ScopePrefix::before_boundary(&decision);
    assert!(prefix.is_none());
}

/// A run whose cancellation was delivered at its second call, and what the
/// Server records when the cleanup opens a scope and starts an activity in it.
fn cleanup(recorded: usize) -> WorkflowTask {
    let mut task = task("run-cancelled-before-a-true-condition", |events| {
        let delivered = "CooperativeCancellationDelivered";
        let position = events
            .iter()
            .position(|event| event.event_type == delivered);
        position.unwrap() + 1
    });
    let at = task.history_events.last().unwrap().raw["recorded_at"].clone();
    let scope = "cleanup-scope";
    let made = [
        (
            "CancellationScopeOpened",
            json!({"schema": "durable-workflow.cancellation-scope/v1", "sequence": 3,
                "workflow_run_id": task.run_id, "scope_id": scope, "parent_scope_id": "root",
                "shield_parent": false}),
        ),
        (
            "ActivityScheduled",
            json!({"sequence": 4, "activity_type": "refund", "cancellation_scope_id": scope,
                "activity_execution_id": "refund"}),
        ),
        (
            "ActivityCompleted",
            json!({"sequence": 4, "activity_type": "refund", "activity_execution_id": "refund",
                "result": "wwHioz3/VYAiNwoIZG9uZQ==", "payload_codec": "avro"}),
        ),
    ];
    for (kind, payload) in made.into_iter().take(recorded) {
        let sequence = task.history_events.len() + 1;
        task.history_events.push(
            serde_json::from_value(
                json!({"id": format!("made-{sequence}"), "sequence": sequence,
                "event_type": kind, "recorded_at": at, "namespace": "default", "payload": payload}),
            )
            .unwrap(),
        );
    }
    task
}

/// server#2073: a cleanup may open a scope, and the run's cancellation, which it
/// already got, doesn't reach that scope.
#[test]
fn a_cleanup_opens_a_scope_and_works_in_it() {
    for (shielded, shield_parent) in [(false, false), (false, true), (true, false)] {
        let decide = |recorded| {
            let client = Client::new("http://127.0.0.1:9").unwrap();
            let mut worker = Worker::new(client, "queue");
            worker.registered = Arc::new(AtomicBool::new(true));
            worker.register_workflow("true-next", move |ctx, _| async move {
                ctx.sleep(Duration::from_secs(3)).await?;
                let options = ConditionWaitOptions::new("true", "v1");
                let cancelled = ctx.wait_condition(options, || Ok(true)).await;
                assert!(cancelled.unwrap_err().is_cancellation());
                let _shield = match shielded {
                    true => Some(ctx.cancellation_shield()?),
                    false => None,
                };
                let scope = ctx
                    .cancellation_scope(shield_parent, crate::tests::kept)
                    .await?;
                scope.context().activity("refund", json!([])).await
            });
            worker
                .execute_workflow_task_decision(cleanup(recorded))
                .unwrap()
        };
        let case = format!("{shielded}, {shield_parent}");
        let opening = decide(0).cancellation_scope_opening.expect(&case);
        assert_eq!(opening.parent_scope_id, "root", "{case}");
        let commands = decide(1).commands;
        assert_eq!(commands.len(), 1, "{case}");
        assert_eq!(commands[0]["type"], "schedule_activity", "{case}");
        assert_eq!(commands[0]["cancellation_scope_id"], "cleanup-scope");
        assert_eq!(decide(3).commands[0]["type"], "complete_workflow", "{case}");
    }
}
