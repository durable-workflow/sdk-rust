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
    use CancellationCallKind::{Parallel, Timer};
    for (name, sequence, kind) in [
        ("held-alone", 2, Timer),
        ("held-race", 3, Timer),
        ("held-scope", 3, Timer),
        ("held-scope-race", 4, Timer),
        ("reopened-race-held", 4, Timer),
        ("reopened-group-held", 4, Timer),
        ("reopened-scope-race-held", 5, Timer),
        ("reopened-race", 1, Parallel),
        ("reopened-scope-race", 2, Parallel),
        ("shielded-race", 5, Timer),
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

fn observation(history: &[HistoryEvent]) -> CancellationRequest {
    let requested = "CooperativeCancellationRequested";
    let request = history.iter().find(|event| event.event_type == requested);
    let mut observation = request.unwrap().payload["cancellation"].clone();
    observation["history_refresh_page_token"] = json!("page");
    CancellationRequest::from_observation(&observation).unwrap()
}

/// Server 3.76.0 recorded that the wait had its message only together with the
/// timer after it, so the request stands before both.
#[test]
fn a_wait_that_the_workflow_passed_takes_no_cancellation() {
    let history = recorded("passed-wait-3-76");
    for (end, sequence, kind) in [
        (5, 1, CancellationCallKind::Signal),
        (9, 2, CancellationCallKind::Timer),
    ] {
        let observation = observation(&history);
        let task = task_with(history[..end].to_vec());
        let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
        worker.register_workflow("orders.read", |ctx, _| async move {
            ctx.message_stream("other")?.receive_one().await?;
            ctx.sleep(Duration::from_secs(600)).await?;
            Ok(Value::Null)
        });
        let decision = worker
            .execute_workflow_task_decision_with_cancellation(task, Some(&observation))
            .unwrap();
        let delivery = decision.cancellation_delivery.expect("a delivery");
        assert_eq!((delivery.sequence, delivery.call_kind), (sequence, kind));
    }
}

/// The workflow cancelled its own scope, and an update came before the next
/// task. The scope's wait is in history already, so the worker can't record the
/// answers as steps before it. It delivers the cancellation and answers then.
#[test]
fn an_update_beside_a_scope_cancellation_is_not_checkpointed() {
    for (name, signal, updates, sequence) in [
        ("r138", "a", 4, 5),
        ("r479", "b", 3, 4),
        ("r523", "a", 2, 4),
    ] {
        let task = task_with(recorded(&format!("scope-update-gap/{name}")));
        let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
        worker.register_workflow("matrix.messages", move |ctx, _| async move {
            if name == "r138" {
                let state = ctx.clone();
                let options = ConditionWaitOptions::new("opens-1", "v1");
                let opened = move || Ok(!state.signals("open")?.is_empty());
                ctx.wait_condition(options.timeout(Duration::from_secs(1)), opened)
                    .await?;
            }
            ctx.activity("matrix.step", json!(["step"])).await?;
            let scope = ctx.open_cancellation_scope(false).await?;
            scope.cancel(Some("given up"))?;
            scope.context().wait_signal(signal).await?;
            Ok(Value::Null)
        });
        worker.register_update("matrix.messages", "add", |_, input: Value| async move {
            Ok(input[0].clone())
        });
        let decision = worker.execute_workflow_task_decision(task).unwrap();
        let kinds = decision.commands.iter().map(|command| &command["type"]);
        assert!(kinds.eq(vec!["complete_update"; updates]), "{name}");
        let delivery = decision.cancellation_scope_delivery.as_ref().unwrap();
        assert_eq!(delivery.boundary.sequence, sequence, "{name}");
        let prefix = crate::cooperative_cancellation::ScopePrefix::before_boundary(&decision);
        assert!(prefix.is_none(), "{name}");
    }
}

/// Server 3.76.0 opened a race's condition again, so the race took a step more
/// than it has members. After the update, the cancellation is delivered at the
/// next call, and the replay has to find it there.
#[test]
fn a_delivery_after_a_condition_that_opened_again_replays() {
    for name in ["r157", "r167"] {
        let mut history = recorded(&format!("reopened-race-then-cancelled/{name}"));
        // The end of a race names the event that decided it.
        let decided = |event: &HistoryEvent| event.event_type == "SelectionResolved";
        let race = history.iter().position(decided).unwrap();
        let id = history[race].payload["resolution_event_id"].clone();
        history[race - 1].raw.insert("id".into(), id);
        let observation = observation(&history);
        let task = task_with(history);
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seen = cancelled.clone();
        let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
        worker.register_workflow("matrix.messages", move |ctx, _| {
            let seen = seen.clone();
            async move {
                let race = |key: &str| {
                    let options = ConditionWaitOptions::new(key, "v1");
                    let timer = ParallelOperation::timer(Duration::from_secs(1));
                    vec![ParallelOperation::condition(options, || Ok(false)), timer]
                };
                let next = if name == "r157" {
                    ctx.wait_signal("a").await?;
                    ctx.select(race("opens-1")).await?;
                    ctx.message_stream("s")?.receive(2).await.map(drop)
                } else {
                    ctx.select(race("never")).await?;
                    let signals = ["a", "b"].map(ParallelOperation::signal);
                    ctx.select(signals.into()).await.map(drop)
                };
                let error = next.unwrap_err();
                seen.store(error.is_cancellation(), std::sync::atomic::Ordering::SeqCst);
                Err(error)
            }
        });
        let decision =
            worker.execute_workflow_task_decision_with_cancellation(task, Some(&observation));
        assert!(decision.is_ok(), "{name}: {decision:?}");
        assert!(
            cancelled.load(std::sync::atomic::Ordering::SeqCst),
            "{name}"
        );
    }
}

/// The race took three sequences, because Server 3.76.0 opened its condition
/// again. The cleanup counts on from there.
#[test]
fn the_cleanup_counts_on_after_a_condition_that_opened_again() {
    let decision = decide("reopened-race", |events| {
        let delivered = "CooperativeCancellationDelivered";
        let position = events
            .iter()
            .position(|event| event.event_type == delivered);
        position.unwrap() + 1
    });
    assert_eq!(
        decision.commands[1],
        json!({"type":"resolve_condition_wait","sequence":4})
    );
}

/// Server 3.76.0 opened the race's condition five times. Without the four waits
/// that were replaced, the request stands earlier in the history. What the
/// Server records after it must not count as recorded before it.
#[test]
fn a_scope_request_keeps_its_place_when_replaced_waits_are_left_out() {
    let task = task("reopened-scope-race-update", undelivered);
    let before = task.history_events.len();
    let state = WorkflowState::new_with_identity(
        task.history_events,
        task.workflow_id,
        task.run_id,
        "queue".into(),
        DEFAULT_CODEC.into(),
    )
    .unwrap();
    assert!(state.history_events.len() < before);
    let replay = state.scope_delivery.as_ref().unwrap();
    let requests = &replay.canonical.pending_requests;
    assert_eq!(requests.len(), 1);
    for request in requests.values() {
        assert_eq!(
            state.history_events[request.history_index].event_type,
            "CancellationScopeRequested"
        );
    }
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
                let scope = ctx.open_cancellation_scope(shield_parent).await?;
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
