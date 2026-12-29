//! sdk-rust#746: a step is started and not awaited, and the run or its scope is
//! cancelled. The histories were recorded on Server 3.78.0. A case is named
//! STARTED-WAIT-PLACE-CANCEL, and `own` waits for the started step itself.

use super::*;

const LONG: Duration = Duration::from_secs(600);
type Step = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

fn step(at: &WorkflowContext, kind: &str) -> Step {
    let child =
        || ChildWorkflowOptions::new("begun").cancellation_policy(CancellationPolicy::TryCancel);
    match kind {
        "child" => {
            let call = at.start_child_workflow("kid", child(), json!([]));
            Box::pin(async move { call.await.map(|_| ()) })
        }
        "kids" => {
            let kid = || ParallelOperation::child_workflow("kid", child(), json!([]));
            let call = at.parallel(vec![kid(), kid()]);
            Box::pin(async move { call.await.map(|_| ()) })
        }
        "condition" => {
            let never = ConditionWaitOptions::new("never", "v1");
            let call = at.wait_condition(never, || Ok(false));
            Box::pin(async move { call.await.map(|_| ()) })
        }
        _ => Box::pin(at.sleep(LONG)),
    }
}

/// Waits for the steps at `at`, and gives the workflow what comes of it. So a
/// scope around them ends without an error.
async fn waits(
    ctx: &WorkflowContext,
    at: WorkflowContext,
    [started, wait, cancel]: [&str; 3],
) -> Result<Result<()>> {
    if cancel == "late" {
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("nap", json!([])).await?;
    }
    let own = ctx.start(step(&at, started));
    if cancel == "self" {
        ctx.sleep(Duration::from_secs(2)).await?;
        let scope = at.current_cancellation_scope().unwrap();
        scope.cancel(Some("self"))?;
    }
    Ok(match wait {
        "own" => own.await,
        wait => step(&at, wait).await,
    })
}

async fn flow(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let part = |index: usize| input[index].as_str().unwrap();
    let cancel = part(3);
    let parts = [part(0), part(1), cancel];
    let result = match part(2) {
        "in" => {
            ctx.cancellation_scope(false, |at| waits(&ctx, at, parts))
                .await?
        }
        _ => waits(&ctx, ctx.clone(), parts).await?,
    };
    let after = |how: &'static str| {
        let ctx = ctx.clone();
        async move {
            let _shield = ctx.cancellation_shield()?;
            ctx.activity("after", json!([how])).await
        }
    };
    match result {
        Err(error @ Error::CooperativeCancellationRequested(_)) => {
            after("run").await?;
            Err(error)
        }
        Err(Error::CancellationScopeRequested(_)) => {
            after("scope").await?;
            if cancel == "run" {
                let error = ctx.sleep(LONG).await.expect_err("the run is cancelled");
                after("then run").await?;
                return Err(error);
            }
            Ok(json!("scope"))
        }
        other => panic!("{other:?}"),
    }
}

pub(super) fn recorded(name: &str) -> Vec<Value> {
    let histories: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/started-steps.json")).unwrap();
    let mut events = histories[name].as_array().unwrap().clone();
    for event in &mut events {
        event["namespace"] = json!("default");
    }
    events
}

/// A task with these events, and the cancellation that the Server shows beside it.
pub(super) fn task(name: &str, events: &[Value]) -> (WorkflowTask, Option<CancellationRequest>) {
    let start = &events[0]["payload"];
    let (instance, run) = (&start["workflow_instance_id"], &start["workflow_run_id"]);
    let history = serde_json::from_value(json!(events)).unwrap();
    let mut task = workflow_task("flow", history, DEFAULT_CODEC);
    task.workflow_id = instance.as_str().map(Into::into);
    task.run_id = run.as_str().map(Into::into);
    let case = name.rsplit(' ').next().unwrap();
    let input: Vec<&str> = case.split('-').collect();
    task.arguments = Some(encode_value_envelope(&json!(input), DEFAULT_CODEC).unwrap());

    let asked = events
        .iter()
        .find(|event| event["type"] == "CooperativeCancellationRequested")
        .map(|event| {
            let request = &event["payload"]["cancellation"];
            CancellationRequest {
                request_id: request["request_id"].as_str().unwrap().into(),
                requested_at: request["requested_at"].as_str().unwrap().into(),
                cleanup_deadline_at: request["cleanup_deadline_at"].as_str().unwrap().into(),
                history_refresh_page_token: Some("page".into()),
                context: None,
            }
        });
    (task, asked)
}

fn decide(name: &str, events: &[Value]) -> WorkflowTaskDecision {
    let (task, asked) = task(name, events);
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "begun");
    worker.register_workflow("flow", flow);
    worker.register_update("flow", "stop", |ctx, _| async move {
        let _ = ctx;
        Ok(json!("asked"))
    });
    worker
        .execute_workflow_task_decision_with_cancellation(task, asked.as_ref())
        .unwrap_or_else(|error| panic!("{name}: {error}"))
}

/// What the task decides that finds the cancellation: nothing about its
/// delivery is recorded yet.
fn delivered_at(name: &str) -> (u64, CancellationCallKind, u64, usize) {
    let events = recorded(name);
    let end = events
        .iter()
        .position(|event| {
            let kind = event["type"].as_str().unwrap();
            kind == "CancellationScopeDeliveryPrepared"
                || kind == "CooperativeCancellationDelivered"
                || kind.ends_with("Cancelled")
                || kind == "ChildCancellationRequested"
        })
        .unwrap();
    let decision = decide(name, &events[..end]);
    let boundary = decision
        .cancellation_delivery
        .or(decision
            .cancellation_scope_delivery
            .map(|intent| intent.boundary))
        .unwrap_or_else(|| panic!("{name}: no delivery"));
    (
        boundary.sequence,
        boundary.call_kind,
        boundary.sequence_span,
        decision.commands.len(),
    )
}

#[test]
fn a_cancellation_arrives_where_the_workflow_waits() {
    use CancellationCallKind::{Condition, Timer};
    assert_eq!(delivered_at("child-timer-out-run"), (2, Timer, 1, 0));
    assert_eq!(delivered_at("child-timer-in-update"), (3, Timer, 1, 0));
    assert_eq!(delivered_at("timer-timer-in-run"), (3, Timer, 1, 0));
    assert_eq!(delivered_at("kids-condition-out-run"), (3, Condition, 1, 0));
}

#[test]
fn a_started_step_that_is_awaited_takes_the_cancellation() {
    use CancellationCallKind::{Child, Parallel};
    assert_eq!(delivered_at("child-own-in-self"), (2, Child, 1, 0));
    assert_eq!(delivered_at("kids-own-in-self"), (2, Parallel, 2, 0));
}

/// The run was cancelled before the step started. The step still starts.
#[test]
fn a_step_that_starts_in_a_cancelled_run_runs_on() {
    let events = recorded("child-timer-out-late");
    let end = events
        .iter()
        .position(|event| event["type"] == "ChildWorkflowScheduled")
        .unwrap();
    let decision = decide("child-timer-out-late", &events[..end]);
    assert_eq!(decision.commands.len(), 1);
    assert_eq!(decision.commands[0]["type"], "start_child_workflow");
    assert_eq!(decision.cancellation_delivery.unwrap().sequence, 3);
}

/// A step that is awaited before the Server knows it never starts.
#[test]
fn an_unsent_step_that_is_awaited_in_a_cancelled_run_does_not_start() {
    let events = recorded("child-timer-out-late");
    let end = events
        .iter()
        .position(|event| event["type"] == "ChildWorkflowScheduled")
        .unwrap();
    for (case, kind, span) in [
        ("child-own-out-late", CancellationCallKind::Child, 1),
        ("kids-own-out-late", CancellationCallKind::Parallel, 2),
    ] {
        let decision = decide(case, &events[..end]);
        assert!(decision.commands.is_empty(), "{case}");
        let boundary = decision.cancellation_delivery.expect(case);
        assert_eq!(
            (
                boundary.sequence,
                boundary.call_kind,
                boundary.sequence_span
            ),
            (2, kind, span),
            "{case}"
        );
    }
}

#[test]
fn finished_runs_replay() {
    for name in [
        "child-timer-out-run",
        "child-timer-in-update",
        "timer-timer-in-run",
        "child-own-in-self",
        "kids-own-in-self",
        "kids-condition-out-run",
        "child-timer-out-late",
    ] {
        let events = recorded(name);
        let decision = decide(name, &events[..events.len() - 1]);
        assert_eq!(decision.commands.len(), 1, "{name}");
        let last = events.last().unwrap()["type"].as_str().unwrap();
        let ended = match last {
            "WorkflowCompleted" => "complete_workflow",
            "WorkflowCancelled" => "fail_workflow",
            other => panic!("{name}: {other}"),
        };
        assert_eq!(decision.commands[0]["type"], ended, "{name}");
    }
}

/// 6.17.0 recorded the delivery at the started step. The run keeps it.
#[test]
fn runs_that_6_17_0_left_standing_replay_as_recorded() {
    for name in [
        "6.17.0 child-timer-out-run",
        "6.17.0 child-timer-in-run",
        "6.17.0 timer-timer-out-run",
    ] {
        let decision = decide(name, &recorded(name));
        assert!(decision.commands.is_empty(), "{name}");
        assert!(decision.cancellation_delivery.is_none(), "{name}");
        assert!(decision.cancellation_scope_delivery.is_none(), "{name}");
    }
}

fn scope_request_context_for(
    workflow_id: &str,
    run_id: &str,
    scope_id: &str,
    request_id: &str,
) -> Value {
    json!({
        "schema": "durable-workflow.scoped-cancellation-context/v1",
        "lineage": [{
            "workflow_instance_id": workflow_id,
            "workflow_run_id": run_id,
            "scope_id": scope_id,
            "request_id": request_id,
            "cleanup_deadline_at": "2026-12-28T00:05:30.000000Z",
        }],
        "root_context": {
            "schema": "durable-workflow.cancellation-context/v1",
            "request_id": request_id,
            "root_request_id": request_id,
            "parent_request_id": null,
            "root_workflow_instance_id": workflow_id,
            "root_workflow_run_id": run_id,
            "source": "workflow",
            "reason": "stop",
            "requested_at": "2026-12-28T00:05:00.000000Z",
            "cleanup_deadline_at": "2026-12-28T00:05:30.000000Z",
            "requester": {"type": "workflow", "id": workflow_id, "label": "Workflow"},
            "lineage": [{
                "request_id": request_id,
                "workflow_instance_id": workflow_id,
                "workflow_run_id": run_id,
            }],
        },
    })
}

fn scope_request_context(scope_id: &str, request_id: &str) -> Value {
    scope_request_context_for("wf-shield-764", "run-shield-764", scope_id, request_id)
}

fn shield_764_prefix(scope_id: &str, request_id: &str, context: &Value) -> Vec<Value> {
    vec![
        json!({"id": "01SHIELD764EVT000000000001", "namespace": "default", "sequence": 1, "recorded_at": "2026-12-28T00:05:00.000000Z", "type": "WorkflowStarted", "payload": {
            "workflow_instance_id": "wf-shield-764", "workflow_run_id": "run-shield-764",
            "workflow_type": "shielded-started",
        }}),
        json!({"id": "01SHIELD764EVT000000000002", "namespace": "default", "sequence": 2, "recorded_at": "2026-12-28T00:05:00.100000Z", "type": "CancellationScopeOpened", "payload": {
            "schema": "durable-workflow.cancellation-scope/v1",
            "workflow_run_id": "run-shield-764",
            "scope_id": scope_id,
            "parent_scope_id": "root",
            "shield_parent": false,
            "sequence": 1,
        }}),
        json!({"id": "01SHIELD764EVT000000000003", "namespace": "default", "sequence": 3, "recorded_at": "2026-12-28T00:05:00.200000Z", "type": "TimerScheduled", "payload": {
            "sequence": 2,
            "cancellation_scope_id": scope_id,
            "timer_id": "01SHIELD764TMR000000000001",
            "delay_seconds": 600,
            "fire_at": "2026-12-28T00:15:00.200000Z",
        }}),
        json!({"id": "01SHIELD764EVT000000000004", "namespace": "default", "sequence": 4, "recorded_at": "2026-12-28T00:05:00.300000Z", "type": "ActivityScheduled", "payload": {
            "sequence": 3,
            "cancellation_scope_id": scope_id,
            "activity_type": "shielded-work",
            "activity_execution_id": "01SHIELD764ACT000000000001",
            "cancellation_policy": "try_cancel",
            "activity": {
                "id": "01SHIELD764ACT000000000001",
                "cancellation_scope_id": scope_id,
                "cancellation_policy": "try_cancel",
            },
        }}),
        json!({"id": "01SHIELD764EVT000000000005", "namespace": "default", "sequence": 5, "recorded_at": "2026-12-28T00:05:00.400000Z", "type": "CancellationScopeRequested", "payload": {
            "schema": "durable-workflow.cancellation-scope-request/v1",
            "workflow_run_id": "run-shield-764",
            "scope_id": scope_id,
            "parent_scope_id": null,
            "request_id": request_id,
            "cancellation": context,
        }}),
    ]
}

/// sdk-rust#764: waiting inside a cancellation shield holds back delivery even
/// when an earlier open step in the same scope was started outside the shield.
#[test]
fn shielded_wait_beside_open_started_step_holds_scope_delivery() {
    let scope_id = "01MAHYZNDBGRYYJXTYA4ZWC764";
    let request_id = "01MAHZ04BP96YTY1DNGJEFJ764";
    let context = scope_request_context(scope_id, request_id);
    let history =
        serde_json::from_value(json!(shield_764_prefix(scope_id, request_id, &context))).unwrap();
    let mut task = workflow_task("shielded-started", history, DEFAULT_CODEC);
    task.workflow_id = Some("wf-shield-764".into());
    task.run_id = Some("run-shield-764".into());

    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "begun");
    worker.register_workflow("shielded-started", |ctx, _input| async move {
        ctx.cancellation_scope(false, |scope| async move {
            let one = scope.start(scope.sleep(LONG));
            let _shield = scope.cancellation_shield()?;
            let two = scope.start(scope.activity("shielded-work", json!([])));
            two.await?;
            drop(_shield);
            one.await?;
            Ok(())
        })
        .await?;
        Ok(json!("done"))
    });
    let decision = worker
        .execute_workflow_task_decision(task)
        .expect("shielded wait replays without error");
    assert!(
        decision.cancellation_scope_delivery.is_none(),
        "active shield must hold back scope delivery for earlier started step: {:?}",
        decision.cancellation_scope_delivery
    );
    assert!(decision.commands.is_empty(), "{:?}", decision.commands);
}

/// sdk-rust#764: once a scope's cancellation has been delivered at an earlier
/// started step, replaying a later step recorded inside that scope under a
/// shield keeps its recorded scope instead of raising
/// cancellation_scope_membership_changed, while a new shielded cleanup step
/// still leaves the cancelled scope.
#[test]
fn recorded_shielded_step_keeps_scope_membership_after_delivery() {
    let scope_id = "01MAHYZNDBGRYYJXTYA4ZWC764";
    let request_id = "01MAHZ04BP96YTY1DNGJEFJ764";
    let context = scope_request_context(scope_id, request_id);
    let mut events = shield_764_prefix(scope_id, request_id, &context);
    events[0]["payload"]["workflow_type"] = json!("shielded-replay");
    let prefix_events: Vec<HistoryEvent> = serde_json::from_value(json!(events)).unwrap();
    let timer_members = crate::cancellation_scope_history::members_from_prefix(
        "timer_members",
        &prefix_events,
        scope_id,
        "run-shield-764",
    )
    .unwrap();
    let activity_members = crate::cancellation_scope_history::members_from_prefix(
        "activity_members",
        &prefix_events,
        scope_id,
        "run-shield-764",
    )
    .unwrap();
    events.extend([
        json!({"id": "01SHIELD764EVT000000000006", "namespace": "default", "sequence": 6, "recorded_at": "2026-12-28T00:05:00.500000Z", "type": "CancellationScopeDeliveryPrepared", "payload": {
            "schema": "durable-workflow.cancellation-scope-preparation/v5",
            "workflow_run_id": "run-shield-764",
            "scope_id": scope_id,
            "request_id": request_id,
            "sequence": 2,
            "call_kind": "timer",
            "sequence_span": 1,
            "operation_sequence": null,
            "operation_sequence_span": 1,
            "authority_deadline_at": "2026-12-28T00:05:30.000000Z",
            "cancellation": context.clone(),
            "activity_members": activity_members,
            "child_members": [],
            "descendant_members": [],
            "timer_members": timer_members,
            "wait_members": [],
        }}),
        json!({"id": "01SHIELD764EVT000000000007", "namespace": "default", "sequence": 7, "recorded_at": "2026-12-28T00:05:00.600000Z", "type": "TimerCancelled", "payload": {
            "sequence": 2,
            "timer_id": "01SHIELD764TMR000000000001",
            "cancellation_scope": {
                "schema": "durable-workflow.scoped-timer-cancellation/v1",
                "workflow_run_id": "run-shield-764",
                "scope_id": scope_id,
                "request_id": request_id,
                "request_history_event_id": "01SHIELD764EVT000000000005",
                "preparation_history_event_id": "01SHIELD764EVT000000000006",
                "authority_deadline_at": "2026-12-28T00:05:30.000000Z",
                "cancellation": context.clone(),
            },
        }}),
        json!({"id": "01SHIELD764EVT000000000008", "namespace": "default", "sequence": 8, "recorded_at": "2026-12-28T00:05:00.700000Z", "type": "ActivityCancelled", "payload": {
            "sequence": 3,
            "activity_execution_id": "01SHIELD764ACT000000000001",
            "cancellation_scope": {
                "schema": "durable-workflow.scoped-activity-cancellation/v1",
                "workflow_run_id": "run-shield-764",
                "scope_id": scope_id,
                "request_id": request_id,
                "request_history_event_id": "01SHIELD764EVT000000000005",
                "preparation_history_event_id": "01SHIELD764EVT000000000006",
                "authority_deadline_at": "2026-12-28T00:05:30.000000Z",
                "cancellation": context.clone(),
            },
        }}),
        json!({"id": "01SHIELD764EVT000000000009", "namespace": "default", "sequence": 9, "recorded_at": "2026-12-28T00:05:00.800000Z", "type": "CancellationScopeDelivered", "payload": {
            "schema": "durable-workflow.cancellation-scope-delivery/v1",
            "workflow_run_id": "run-shield-764",
            "scope_id": scope_id,
            "request_id": request_id,
            "preparation_history_event_id": "01SHIELD764EVT000000000006",
            "sequence": 2,
            "call_kind": "timer",
            "sequence_span": 1,
            "operation_sequence": null,
            "operation_sequence_span": 1,
            "authority_deadline_at": "2026-12-28T00:05:30.000000Z",
            "cancellation": context,
        }}),
    ]);
    let history = serde_json::from_value(json!(events)).unwrap();
    let mut task = workflow_task("shielded-replay", history, DEFAULT_CODEC);
    task.workflow_id = Some("wf-shield-764".into());
    task.run_id = Some("run-shield-764".into());

    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "begun");
    worker.register_workflow("shielded-replay", |ctx, _input| async move {
        let ((one, two), _scope) = ctx
            .cancellation_scope(false, |scope| async move {
                let one = scope.start(scope.sleep(LONG));
                let _shield = scope.cancellation_shield()?;
                let two = scope.start(scope.activity("shielded-work", json!([])));
                Ok(((one, two), scope.current_cancellation_scope().unwrap()))
            })
            .await?;
        assert!(matches!(
            one.await,
            Err(Error::CancellationScopeRequested(_))
        ));
        assert!(matches!(
            two.await,
            Err(Error::ActivityFailed(ref failure))
                if failure.kind == ActivityFailureKind::Cancelled
        ));
        let _shield = ctx.cancellation_shield()?;
        ctx.activity("cleanup", json!([])).await?;
        Ok(json!("cleaned"))
    });
    let decision = worker
        .execute_workflow_task_decision(task)
        .expect("recorded shielded step replays cleanly");
    assert_eq!(decision.commands.len(), 1, "{:?}", decision.commands);
    assert_eq!(decision.commands[0]["type"], "schedule_activity");
    assert_eq!(decision.commands[0]["activity_type"], "cleanup");
    assert!(decision.commands[0].get("cancellation_scope_id").is_none());
}

fn ended_itself_prefix(
    scope_id: &str,
    request_id: &str,
    context: &Value,
    step: &str,
) -> (Vec<Value>, u64, CancellationCallKind, u64) {
    let mut events = vec![
        json!({"id": "01SELF747EVT00000000000001", "namespace": "default", "sequence": 1, "recorded_at": "2026-12-28T00:05:00.000000Z", "workflow_task_id": null, "type": "WorkflowStarted", "payload": {
            "workflow_instance_id": "wf-self-747", "workflow_run_id": "run-self-747",
            "workflow_type": "ended-itself-747",
        }}),
        json!({"id": "01SELF747EVT00000000000002", "namespace": "default", "sequence": 2, "recorded_at": "2026-12-28T00:05:00.100000Z", "workflow_task_id": "task-1", "type": "CancellationScopeOpened", "payload": {
            "schema": "durable-workflow.cancellation-scope/v1",
            "workflow_run_id": "run-self-747",
            "scope_id": scope_id,
            "parent_scope_id": "root",
            "shield_parent": false,
            "sequence": 1,
        }}),
    ];
    let (next_seq, kind, span) = match step {
        "activity" | "shielded_activity" => {
            events.push(json!({"id": "01SELF747EVT00000000000003", "namespace": "default", "sequence": 3, "recorded_at": "2026-12-28T00:05:00.200000Z", "workflow_task_id": "task-2", "type": "ActivityScheduled", "payload": {
                "sequence": 2,
                "cancellation_scope_id": scope_id,
                "activity_type": "matrix.refund",
                "activity_execution_id": "01SELF747ACT00000000000001",
                "cancellation_policy": "try_cancel",
                "activity": {
                    "id": "01SELF747ACT00000000000001",
                    "cancellation_scope_id": scope_id,
                    "cancellation_policy": "try_cancel",
                },
            }}));
            (3, CancellationCallKind::Activity, 1)
        }
        "activities" => {
            let group_id = "parallel-activities:2:2";
            for (offset, seq, act_id) in [
                (0u64, 2u64, "01SELF747ACT00000000000001"),
                (1u64, 3u64, "01SELF747ACT00000000000002"),
            ] {
                events.push(json!({"id": format!("01SELF747EVT0000000000000{}", 3 + offset), "namespace": "default", "sequence": 3 + offset, "recorded_at": "2026-12-28T00:05:00.200000Z", "workflow_task_id": "task-2", "type": "ActivityScheduled", "payload": {
                    "sequence": seq,
                    "cancellation_scope_id": scope_id,
                    "activity_type": "matrix.refund",
                    "activity_execution_id": act_id,
                    "cancellation_policy": "try_cancel",
                    "parallel_group_id": group_id,
                    "parallel_group_kind": "activity",
                    "parallel_group_base_sequence": 2,
                    "parallel_group_size": 2,
                    "parallel_group_index": offset,
                    "parallel_group_path": [{
                        "parallel_group_id": group_id,
                        "parallel_group_kind": "activity",
                        "parallel_group_base_sequence": 2,
                        "parallel_group_size": 2,
                        "parallel_group_index": offset,
                    }],
                    "activity": {
                        "id": act_id,
                        "cancellation_scope_id": scope_id,
                        "cancellation_policy": "try_cancel",
                    },
                }}));
            }
            (4, CancellationCallKind::Parallel, 2)
        }
        "child" => {
            events.push(json!({"id": "01SELF747EVT00000000000003", "namespace": "default", "sequence": 3, "recorded_at": "2026-12-28T00:05:00.200000Z", "workflow_task_id": "task-2", "type": "ChildWorkflowScheduled", "payload": {
                "sequence": 2,
                "cancellation_scope_id": scope_id,
                "child_workflow_type": "matrix.sleeper",
                "child_workflow_instance_id": "wf-self-747-child",
                "child_workflow_run_id": "run-self-747-child",
                "child_call_id": "01SELF747CHD00000000000001",
                "parent_close_policy": "abandon",
                "cancellation_policy": "try_cancel",
            }}));
            (3, CancellationCallKind::Child, 1)
        }
        other => panic!("unexpected step {other}"),
    };
    let mut hseq = events.len() as u64 + 1;
    let mut push = |task_id: Option<&str>, kind: &str, payload: Value| {
        events.push(json!({
            "id": format!("01SELF747EVT{hseq:014}"),
            "namespace": "default",
            "sequence": hseq,
            "recorded_at": "2026-12-28T00:05:01.000000Z",
            "workflow_task_id": task_id,
            "type": kind,
            "payload": payload,
        }));
        hseq += 1;
    };
    push(
        Some("task-2"),
        "TimerScheduled",
        json!({
            "sequence": next_seq,
            "timer_id": "01SELF747TMR00000000000001",
            "delay_seconds": 1,
            "fire_at": "2026-12-28T00:05:02.000000Z",
        }),
    );
    push(
        None,
        "TimerFired",
        json!({
            "sequence": next_seq,
            "timer_id": "01SELF747TMR00000000000001",
            "delay_seconds": 1,
        }),
    );
    push(
        Some("task-3"),
        "CancellationScopeRequested",
        json!({
            "schema": "durable-workflow.cancellation-scope-request/v1",
            "workflow_run_id": "run-self-747",
            "scope_id": scope_id,
            "parent_scope_id": null,
            "request_id": request_id,
            "cancellation": context,
        }),
    );
    push(
        Some("task-3"),
        "ScopeCancellationRequested",
        json!({
            "schema": "durable-workflow.scope-cancellation-request/v1",
            "workflow_run_id": "run-self-747",
            "scope_id": scope_id,
            "request_id": request_id,
            "sequence": next_seq + 1,
            "request_outcome": "accepted",
        }),
    );
    push(
        Some("task-3"),
        "TimerScheduled",
        json!({
            "sequence": next_seq + 2,
            "timer_id": "01SELF747TMR00000000000002",
            "delay_seconds": 10,
            "fire_at": "2026-12-28T00:05:11.000000Z",
        }),
    );
    (events, next_seq, kind, span)
}

fn ended_itself_worker() -> Worker {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "begun");
    worker.register_workflow("ended-itself-747", |ctx, input: Value| async move {
        let step = input[0].as_str().unwrap().to_owned();
        let scope = ctx.cancellation_scope(false, kept).await?;
        let at = scope.context();
        let _started = match step.as_str() {
            "activity" => Some(at.start(at.activity("matrix.refund", json!(["1", 5])))),
            "shielded_activity" => {
                let _shield = at.cancellation_shield()?;
                Some(at.start(at.activity("matrix.refund", json!(["1", 5]))))
            }
            _ => None,
        };
        let _group = (step == "activities").then(|| {
            at.start(at.parallel(vec![
                ParallelOperation::activity("matrix.refund", json!(["1", 5])),
                ParallelOperation::activity("matrix.refund", json!(["2", 5])),
            ]))
        });
        let _child = (step == "child").then(|| {
            let options = ChildWorkflowOptions::new("begun")
                .cancellation_policy(CancellationPolicy::TryCancel);
            at.start(at.start_child_workflow("matrix.sleeper", options, json!([])))
        });
        ctx.sleep(Duration::from_secs(1)).await?;
        scope.cancel(Some("stop"))?;
        let shield = (input[1] != Value::Null).then(|| ctx.cancellation_shield());
        ctx.sleep(Duration::from_secs(10)).await?;
        if input[1] == "await" {
            drop(shield);
            let _other = ctx.start(ctx.sleep(Duration::from_secs(20)));
            return _started.unwrap().await;
        }
        ctx.activity("matrix.step", json!(["after"])).await?;
        if shield.transpose()?.is_some() {
            ctx.sleep(Duration::from_secs(20)).await?;
        }
        Ok(json!("went on"))
    });
    worker
}

/// sdk-rust#747: workflow-authored `scope.cancel()` delivers cancellation to
/// started activities, parallel groups, and child workflows even when the
/// workflow waits outside the scope; a step started inside a shield runs on.
#[test]
fn workflow_scope_cancel_delivers_to_started_steps_when_waiting_outside() {
    let scope_id = "01MAHYZNDBGRYYJXTYA4ZWC747";
    let request_id = "01MAHZ04BP96YTY1DNGJEFJ747";
    let context = scope_request_context_for("wf-self-747", "run-self-747", scope_id, request_id);
    let worker = ended_itself_worker();

    for step in ["activity", "activities", "child"] {
        let (events, _, kind, span) = ended_itself_prefix(scope_id, request_id, &context, step);
        let history = serde_json::from_value(json!(events)).unwrap();
        let mut task = workflow_task("ended-itself-747", history, DEFAULT_CODEC);
        task.workflow_id = Some("wf-self-747".into());
        task.run_id = Some("run-self-747".into());
        task.arguments = Some(encode_value_envelope(&json!([step]), DEFAULT_CODEC).unwrap());

        let decision = worker
            .execute_workflow_task_decision(task)
            .unwrap_or_else(|error| panic!("{step}: {error}"));
        let intent = decision
            .cancellation_scope_delivery
            .unwrap_or_else(|| panic!("{step}: expected scope delivery"));
        assert_eq!(
            (
                intent.boundary.sequence,
                intent.boundary.call_kind,
                intent.boundary.sequence_span
            ),
            (2, kind, span),
            "{step}"
        );
        assert!(
            decision.commands.is_empty(),
            "{step}: {:?}",
            decision.commands
        );
    }

    // A step started inside a cancellation shield runs on.
    let (events, _, _, _) =
        ended_itself_prefix(scope_id, request_id, &context, "shielded_activity");
    let history = serde_json::from_value(json!(events)).unwrap();
    let mut task = workflow_task("ended-itself-747", history, DEFAULT_CODEC);
    task.workflow_id = Some("wf-self-747".into());
    task.run_id = Some("run-self-747".into());
    task.arguments =
        Some(encode_value_envelope(&json!(["shielded_activity"]), DEFAULT_CODEC).unwrap());
    let decision = worker
        .execute_workflow_task_decision(task)
        .expect("shielded started step replays cleanly");
    assert!(
        decision.cancellation_scope_delivery.is_none(),
        "shielded step must not receive scope delivery"
    );
    assert!(decision.commands.is_empty(), "{:?}", decision.commands);
}

/// sdk-rust#747: once `scope.cancel()` is delivered at the started step,
/// replaying past the outer timer completes the workflow cleanly without
/// cancelling the outer wait.
#[test]
fn workflow_scope_cancel_delivered_at_started_step_replays_to_completion() {
    let scope_id = "01MAHYZNDBGRYYJXTYA4ZWC747";
    let request_id = "01MAHZ04BP96YTY1DNGJEFJ747";
    let context = scope_request_context_for("wf-self-747", "run-self-747", scope_id, request_id);
    let (mut events, next_seq, _, _) =
        ended_itself_prefix(scope_id, request_id, &context, "activity");
    let prefix_events: Vec<HistoryEvent> = serde_json::from_value(json!(events)).unwrap();
    let activity_members = crate::cancellation_scope_history::members_from_prefix(
        "activity_members",
        &prefix_events,
        scope_id,
        "run-self-747",
    )
    .unwrap();
    let req_event_id = events
        .iter()
        .find(|event| event["type"] == "CancellationScopeRequested")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut hseq = events.len() as u64 + 1;
    let prep_id = format!("01SELF747EVT{hseq:014}");
    events.extend([
        json!({"id": prep_id.clone(), "namespace": "default", "sequence": hseq, "recorded_at": "2026-12-28T00:05:01.200000Z", "workflow_task_id": "task-4", "type": "CancellationScopeDeliveryPrepared", "payload": {
            "schema": "durable-workflow.cancellation-scope-preparation/v5",
            "workflow_run_id": "run-self-747",
            "scope_id": scope_id,
            "request_id": request_id,
            "sequence": 2,
            "call_kind": "activity",
            "sequence_span": 1,
            "operation_sequence": null,
            "operation_sequence_span": 1,
            "authority_deadline_at": "2026-12-28T00:05:30.000000Z",
            "cancellation": context.clone(),
            "activity_members": activity_members,
            "child_members": [],
            "descendant_members": [],
            "timer_members": [],
            "wait_members": [],
        }}),
        json!({"id": format!("01SELF747EVT{:014}", hseq + 1), "namespace": "default", "sequence": hseq + 1, "recorded_at": "2026-12-28T00:05:01.300000Z", "workflow_task_id": "task-4", "type": "ActivityCancelled", "payload": {
            "sequence": 2,
            "activity_execution_id": "01SELF747ACT00000000000001",
            "cancellation_scope": {
                "schema": "durable-workflow.scoped-activity-cancellation/v1",
                "workflow_run_id": "run-self-747",
                "scope_id": scope_id,
                "request_id": request_id,
                "request_history_event_id": req_event_id,
                "preparation_history_event_id": prep_id.clone(),
                "authority_deadline_at": "2026-12-28T00:05:30.000000Z",
                "cancellation": context.clone(),
            },
        }}),
        json!({"id": format!("01SELF747EVT{:014}", hseq + 2), "namespace": "default", "sequence": hseq + 2, "recorded_at": "2026-12-28T00:05:01.400000Z", "workflow_task_id": "task-4", "type": "CancellationScopeDelivered", "payload": {
            "schema": "durable-workflow.cancellation-scope-delivery/v1",
            "workflow_run_id": "run-self-747",
            "scope_id": scope_id,
            "request_id": request_id,
            "preparation_history_event_id": prep_id,
            "sequence": 2,
            "call_kind": "activity",
            "sequence_span": 1,
            "operation_sequence": null,
            "operation_sequence_span": 1,
            "authority_deadline_at": "2026-12-28T00:05:30.000000Z",
            "cancellation": context,
        }}),
        json!({"id": format!("01SELF747EVT{:014}", hseq + 3), "namespace": "default", "sequence": hseq + 3, "recorded_at": "2026-12-28T00:05:11.000000Z", "workflow_task_id": null, "type": "TimerFired", "payload": {
            "sequence": next_seq + 2,
            "timer_id": "01SELF747TMR00000000000002",
            "delay_seconds": 10,
        }}),
    ]);
    hseq += 4;
    let worker = ended_itself_worker();
    let history = serde_json::from_value(json!(events)).unwrap();
    let mut task = workflow_task("ended-itself-747", history, DEFAULT_CODEC);
    task.workflow_id = Some("wf-self-747".into());
    task.run_id = Some("run-self-747".into());
    task.arguments = Some(encode_value_envelope(&json!(["activity"]), DEFAULT_CODEC).unwrap());
    let decision = worker
        .execute_workflow_task_decision(task)
        .expect("replays cleanly past outer timer");
    assert!(decision.cancellation_scope_delivery.is_none());
    assert_eq!(decision.commands.len(), 1, "{:?}", decision.commands);
    assert_eq!(decision.commands[0]["type"], "schedule_activity");
    assert_eq!(decision.commands[0]["activity_type"], "matrix.step");

    // Once the trailing activity completes, the workflow completes cleanly.
    events.extend([
        json!({"id": format!("01SELF747EVT{hseq:014}"), "namespace": "default", "sequence": hseq, "recorded_at": "2026-12-28T00:05:12.000000Z", "workflow_task_id": "task-5", "type": "ActivityScheduled", "payload": {
            "sequence": next_seq + 3,
            "activity_type": "matrix.step",
            "activity_execution_id": "01SELF747ACT00000000000099",
        }}),
        json!({"id": format!("01SELF747EVT{:014}", hseq + 1), "namespace": "default", "sequence": hseq + 1, "recorded_at": "2026-12-28T00:05:12.500000Z", "workflow_task_id": null, "type": "ActivityCompleted", "payload": {
            "sequence": next_seq + 3,
            "activity_execution_id": "01SELF747ACT00000000000099",
            "result": encode_value_envelope(&json!("ok"), DEFAULT_CODEC).unwrap(),
        }}),
    ]);
    let history = serde_json::from_value(json!(events)).unwrap();
    let mut task = workflow_task("ended-itself-747", history, DEFAULT_CODEC);
    task.workflow_id = Some("wf-self-747".into());
    task.run_id = Some("run-self-747".into());
    task.arguments = Some(encode_value_envelope(&json!(["activity"]), DEFAULT_CODEC).unwrap());
    let decision = worker
        .execute_workflow_task_decision(task)
        .expect("completes cleanly");
    assert_eq!(decision.commands.len(), 1, "{:?}", decision.commands);
    assert_eq!(decision.commands[0]["type"], "complete_workflow");
}

/// The workflow starts another step, then awaits the open step of a cancelled
/// scope. The other step starts only after the delivery.
#[test]
fn a_step_started_before_an_await_waits_for_the_delivery() {
    let scope_id = "01MAHYZNDBGRYYJXTYA4ZWC747";
    let request_id = "01MAHZ04BP96YTY1DNGJEFJ747";
    let context = scope_request_context_for("wf-self-747", "run-self-747", scope_id, request_id);
    let (mut events, next_seq, kind, span) =
        ended_itself_prefix(scope_id, request_id, &context, "activity");
    let sequence = events.len() as u64 + 1;
    events.push(json!({
        "id": format!("01SELF747EVT{sequence:014}"), "namespace": "default",
        "sequence": sequence, "recorded_at": "2026-12-28T00:05:11.000000Z",
        "workflow_task_id": null, "type": "TimerFired",
        "payload": {"sequence": next_seq + 2, "timer_id": "01SELF747TMR00000000000002", "delay_seconds": 10},
    }));
    let history = serde_json::from_value(json!(events)).unwrap();
    let mut task = workflow_task("ended-itself-747", history, DEFAULT_CODEC);
    task.workflow_id = Some("wf-self-747".into());
    task.run_id = Some("run-self-747".into());
    let input = json!(["activity", "await"]);
    task.arguments = Some(encode_value_envelope(&input, DEFAULT_CODEC).unwrap());
    let worker = ended_itself_worker();
    let decision = worker.execute_workflow_task_decision(task).unwrap();
    assert!(decision.commands.is_empty(), "{:?}", decision.commands);
    let intent = decision.cancellation_scope_delivery.unwrap();
    assert_eq!(intent.commands_end, Some(next_seq + 3));
    let at = intent.boundary;
    assert_eq!(
        (at.sequence, at.call_kind, at.sequence_span),
        (2, kind, span)
    );
}

/// The workflow cancels a scope and goes on in a shield for several tasks. The
/// open step in the scope still gets the cancellation when the shield ends.
#[test]
fn a_shield_after_scope_cancel_only_delays_the_delivery() {
    let scope_id = "01MAHYZNDBGRYYJXTYA4ZWC747";
    let request_id = "01MAHZ04BP96YTY1DNGJEFJ747";
    let context = scope_request_context_for("wf-self-747", "run-self-747", scope_id, request_id);
    let (mut events, next_seq, kind, span) =
        ended_itself_prefix(scope_id, request_id, &context, "activity");
    let worker = ended_itself_worker();
    let mut push = |task: Option<&str>, kind: &str, payload: Value| {
        let sequence = events.len() as u64 + 1;
        events.push(json!({
            "id": format!("01SELF747EVT{sequence:014}"), "namespace": "default",
            "sequence": sequence, "recorded_at": "2026-12-28T00:05:11.000000Z",
            "workflow_task_id": task, "type": kind, "payload": payload,
        }));
        let history = serde_json::from_value(json!(events)).unwrap();
        let mut task = workflow_task("ended-itself-747", history, DEFAULT_CODEC);
        task.workflow_id = Some("wf-self-747".into());
        task.run_id = Some("run-self-747".into());
        let input = json!(["activity", "shield"]);
        task.arguments = Some(encode_value_envelope(&input, DEFAULT_CODEC).unwrap());
        worker.execute_workflow_task_decision(task).unwrap()
    };

    let timer = json!({"sequence": next_seq + 2, "timer_id": "01SELF747TMR00000000000002", "delay_seconds": 10});
    let shielded = push(None, "TimerFired", timer);
    assert!(shielded.cancellation_scope_delivery.is_none());
    let step = json!({"sequence": next_seq + 3, "activity_type": "matrix.step", "activity_execution_id": "01SELF747ACT00000000000099"});
    let shielded = push(Some("task-5"), "ActivityScheduled", step.clone());
    assert!(shielded.cancellation_scope_delivery.is_none());

    let mut done = step;
    done["result"] = encode_value_envelope(&json!("ok"), DEFAULT_CODEC).unwrap();
    let after = push(None, "ActivityCompleted", done);
    // The workflow starts its next timer only after the delivery.
    assert!(after.commands.is_empty(), "{:?}", after.commands);
    let boundary = after.cancellation_scope_delivery.unwrap().boundary;
    assert_eq!(
        (
            boundary.sequence,
            boundary.call_kind,
            boundary.sequence_span
        ),
        (2, kind, span)
    );
}
