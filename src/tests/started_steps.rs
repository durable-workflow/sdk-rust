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

fn recorded(name: &str) -> Vec<Value> {
    let histories: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/started-steps.json")).unwrap();
    let mut events = histories[name].as_array().unwrap().clone();
    for event in &mut events {
        event["namespace"] = json!("default");
    }
    events
}

fn decide(name: &str, events: &[Value]) -> WorkflowTaskDecision {
    let start = &events[0]["payload"];
    let (instance, run) = (&start["workflow_instance_id"], &start["workflow_run_id"]);
    let history = serde_json::from_value(json!(events)).unwrap();
    let mut task = workflow_task("flow", history, DEFAULT_CODEC);
    task.workflow_id = instance.as_str().map(Into::into);
    task.run_id = run.as_str().map(Into::into);
    let case = name.rsplit(' ').next().unwrap();
    let input: Vec<&str> = case.split('-').collect();
    task.arguments = Some(encode_value_envelope(&json!(input), DEFAULT_CODEC).unwrap());

    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "begun");
    worker.register_workflow("flow", flow);
    worker.register_update("flow", "stop", |ctx, _| async move {
        let _ = ctx;
        Ok(json!("asked"))
    });
    // The Server shows the run's cancellation beside the task.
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
