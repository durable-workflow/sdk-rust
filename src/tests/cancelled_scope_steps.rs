//! .github#916: steps in a scope after the workflow received its cancellation.
//! .github#917: steps that this worker can't run.
//! The history was recorded live.

use super::*;
use std::sync::Mutex as StdMutex;

type Seen = Arc<StdMutex<Vec<String>>>;

fn recorded() -> WorkflowTask {
    let text = include_str!(
        "../../tests/fixtures/replay-regressions/step-after-scope-delivery-native-v1.json"
    );
    let fixture: Value = serde_json::from_str(text).unwrap();
    let run = &fixture["history_export"]["workflow"];
    let history: Vec<Value> = fixture["history"]
        .as_array()
        .unwrap()
        .iter()
        .cloned()
        .map(|mut event| {
            let kind = event.as_object_mut().unwrap().remove("type").unwrap();
            event["event_type"] = kind;
            event["namespace"] = json!("default");
            event
        })
        .collect();
    serde_json::from_value(json!({
        "task_id": "task", "workflow_id": run["instance_id"], "run_id": run["run_id"],
        "workflow_type": "late", "task_queue": "late-7957201-b", "payload_codec": "avro",
        "lease_owner": "worker", "workflow_task_attempt": 1, "history_events": history
    }))
    .expect("workflow task")
}

/// A worker whose workflow runs `after` in the scope once its cancellation
/// arrived.
fn worker<F, Fut>(after: F) -> Worker
where
    F: Fn(WorkflowContext) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let client = Client::new("http://unused.invalid").unwrap();
    let mut worker = Worker::new(client, "late-7957201-b").cooperative_cancellation(true);
    worker.cooperative_registration_confirmed = Arc::new(AtomicBool::new(true));
    *worker.cancellation_scopes.lock().unwrap() =
        Some(cancellation_scope_capability::ScopeCapability::native_v1());
    worker.register_workflow("late", move |ctx, _| {
        let after = after.clone();
        async move {
            let scope = ctx.open_cancellation_scope(false).await?;
            let options = ActivityOptions::default()
                .task_queue("late-7957201-work")
                .start_to_close_timeout(Duration::from_secs(180))
                .schedule_to_close_timeout(Duration::from_secs(300))
                .cancellation_policy(CancellationPolicy::TryCancel);
            let first = scope
                .context()
                .activity_with_options("step", options, json!([{"x": 22, "fail": false}]))
                .await;
            assert!(matches!(first, Err(Error::CancellationScopeRequested(_))));
            after(scope.context().clone()).await?;
            ctx.sleep(Duration::from_secs(4)).await?;
            Ok(json!("done"))
        }
    });
    worker
}

fn after_the_scope() -> Vec<Value> {
    vec![json!({"type": "start_timer", "delay_seconds": 4})]
}

fn condition(holds: bool) -> (ConditionWaitOptions, impl Fn() -> Result<bool> + Clone) {
    (
        ConditionWaitOptions::new("ready", "sha256:ready"),
        move || Ok(holds),
    )
}

/// Run one step of `kind` in `ctx`'s scope.
async fn step(ctx: WorkflowContext, kind: &'static str) -> Result<()> {
    let (options, never) = condition(false);
    match kind {
        "activity" => ctx.activity("next", json!([])).await.map(|_| ()),
        "local activity" => ctx.local_activity("next", json!([])).await.map(|_| ()),
        "timer" => ctx.sleep(Duration::from_secs(1)).await,
        "child" => ctx
            .start_child_workflow("next", ChildWorkflowOptions::new("queue"), json!([]))
            .await
            .map(|_| ()),
        "signal" => ctx.wait_signal("go").await.map(|_| ()),
        "condition" => ctx.wait_condition(options, never).await.map(|_| ()),
        "group" => ctx
            .parallel(vec![
                ParallelOperation::activity("next", json!([])),
                ParallelOperation::timer(Duration::from_secs(1)),
            ])
            .await
            .map(|_| ()),
        "selection" => ctx
            .select(vec![
                ParallelOperation::activity("next", json!([])),
                ParallelOperation::timer(Duration::from_secs(1)),
            ])
            .await
            .map(|_| ()),
        "scope" => ctx.open_cancellation_scope(false).await.map(|_| ()),
        _ => unreachable!(),
    }
}

const KINDS: [&str; 9] = [
    "activity",
    "local activity",
    "timer",
    "child",
    "signal",
    "condition",
    "group",
    "selection",
    "scope",
];

#[test]
fn a_new_step_in_a_cancelled_scope_returns_its_cancellation() {
    for kind in KINDS {
        let seen = Seen::default();
        let noted = Arc::clone(&seen);
        let commands = worker(move |scope| {
            let noted = Arc::clone(&noted);
            async move {
                for _ in 0..2 {
                    match step(scope.clone(), kind).await {
                        Err(Error::CancellationScopeRequested(_)) => {
                            noted.lock().unwrap().push("cancelled".into())
                        }
                        other => panic!("{kind}: {other:?}"),
                    }
                }
                noted.lock().unwrap().push("after".into());
                Ok(())
            }
        })
        .execute_workflow_task(recorded())
        .unwrap();
        // Nothing is sent for the steps. The run goes on after the scope.
        assert_eq!(commands, after_the_scope(), "{kind}");
        assert_eq!(
            *seen.lock().unwrap(),
            ["cancelled", "cancelled", "after"],
            "{kind}"
        );
    }
}

#[test]
fn a_condition_that_holds_passes_in_a_cancelled_scope() {
    let commands = worker(|scope| async move {
        let (options, held) = condition(true);
        assert!(matches!(
            scope.wait_condition(options, held).await,
            Ok(ConditionWaitResult::Satisfied)
        ));
        Ok(())
    })
    .execute_workflow_task(recorded())
    .unwrap();
    assert_eq!(commands, after_the_scope());
}

#[test]
fn shielded_cleanup_after_the_delivery_leaves_the_cancelled_scope() {
    for kind in KINDS {
        if matches!(kind, "local activity" | "scope") {
            continue;
        }
        let commands = worker(move |scope| async move {
            let _shield = scope.cancellation_shield()?;
            step(scope.clone(), kind).await
        })
        .execute_workflow_task(recorded())
        .unwrap();
        assert!(!commands.is_empty(), "{kind}");
        for command in commands {
            // The Server takes a timer in the cancelled scope as cleanup.
            // Other steps belong to the run.
            let timer = command["type"] == "start_timer";
            assert_eq!(command.get("cancellation_scope_id").is_some(), timer);
            assert_eq!(command.get("cancellation_cleanup").is_some(), timer);
        }
    }
}

#[test]
fn a_shielded_scope_opens_outside_the_cancelled_one() {
    let decision = worker(|scope| async move {
        let inner = scope.open_cancellation_scope(true).await?;
        inner.context().sleep(Duration::from_secs(1)).await
    })
    .execute_workflow_task_decision(recorded())
    .unwrap();
    let opening = decision
        .cancellation_scope_opening
        .expect("a scope opening");
    assert_eq!(opening.parent_scope_id, "root");
    assert!(opening.shield_parent);
}

#[test]
fn a_loop_in_a_cancelled_scope_fails_the_task() {
    let error = worker(|scope| async move {
        loop {
            let _ = scope.sleep(Duration::from_secs(1)).await;
        }
    })
    .execute_workflow_task(recorded())
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("more than 1000 steps in the cancelled scope"),
        "{error}"
    );
}

/// The workflow's code never sees the refusal: no error path runs, and the
/// task fails with it.
#[test]
fn a_refused_step_fails_the_task_and_not_the_workflow() {
    for (kind, scopes) in [("local activity", true), ("nexus", true), ("scope", false)] {
        let seen = Seen::default();
        let noted = Arc::clone(&seen);
        let client = Client::new("http://unused.invalid").unwrap();
        let mut worker = Worker::new(client, "queue").cooperative_cancellation(scopes);
        if scopes {
            worker.cooperative_registration_confirmed = Arc::new(AtomicBool::new(true));
            *worker.cancellation_scopes.lock().unwrap() =
                Some(cancellation_scope_capability::ScopeCapability::native_v1());
        }
        worker.register_workflow("refused", move |ctx, _| {
            let noted = Arc::clone(&noted);
            async move {
                let mut saga = ctx.saga();
                saga.add_compensation("undo", json!([]))?;
                let refused = async {
                    match kind {
                        "scope" => step(ctx.clone(), kind).await,
                        "nexus" => {
                            let scope = ctx.open_cancellation_scope(false).await?;
                            scope
                                .context()
                                .call_nexus_service("payments", "billing", "charge", json!([]))
                                .await
                                .map(|_| ())
                        }
                        _ => {
                            let scope = ctx.open_cancellation_scope(false).await?;
                            step(scope.context().clone(), kind).await
                        }
                    }
                }
                .await;
                noted.lock().unwrap().push(format!("{refused:?}"));
                saga.finish(refused.map(|()| json!("done"))).await
            }
        });
        let mut history = vec![json!({
            "id": "e1", "sequence": 1, "namespace": "default", "event_type": "WorkflowStarted",
            "payload": {"workflow_run_id": "run-one"}
        })];
        if scopes {
            history.push(json!({
                "id": "e2", "sequence": 2, "namespace": "default",
                "event_type": "CancellationScopeOpened",
                "payload": {
                    "schema": "durable-workflow.cancellation-scope/v1", "workflow_run_id": "run-one",
                    "sequence": 1, "scope_id": "scope-one", "parent_scope_id": "root",
                    "shield_parent": false
                }
            }));
        }
        let task: WorkflowTask = serde_json::from_value(json!({
            "task_id": "task", "workflow_id": "refused", "run_id": "run-one",
            "workflow_type": "refused", "task_queue": "queue", "payload_codec": "avro",
            "lease_owner": "worker", "workflow_task_attempt": 1, "history_events": history
        }))
        .unwrap();
        let error = worker.execute_workflow_task(task).unwrap_err();
        assert!(
            matches!(
                error,
                Error::CancellationScopeMemberRefused(_)
                    | Error::CancellationScopeExecutionUnavailable
            ),
            "{kind}: {error}"
        );
        assert!(seen.lock().unwrap().is_empty(), "{kind}");
    }
}
