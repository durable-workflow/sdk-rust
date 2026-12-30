//! Undeclared signal waits and reads fail the workflow task (.github#986).

use super::*;

fn task_with_history(workflow_type: &str, history_events: Vec<Value>) -> WorkflowTask {
    serde_json::from_value(json!({
        "task_id": "task-1",
        "workflow_id": "wf-1",
        "run_id": "run-1",
        "workflow_type": workflow_type,
        "task_queue": "orders",
        "payload_codec": DEFAULT_CODEC,
        "lease_owner": "worker-1",
        "workflow_task_attempt": 1,
        "history_events": history_events,
    }))
    .expect("workflow task")
}

fn fresh_task(workflow_type: &str) -> WorkflowTask {
    task_with_history(
        workflow_type,
        vec![json!({
            "sequence": 1,
            "event_type": "WorkflowStarted",
            "payload": {},
        })],
    )
}

fn new_worker() -> Worker {
    Worker::new(Client::new("http://unused.invalid").unwrap(), "orders")
}

#[test]
fn wait_signal_fails_task_when_signal_is_undeclared() {
    let mut worker = new_worker();
    worker.register_workflow("orders", |ctx, _| async move {
        ctx.wait_signal("approve").await?;
        Ok(json!("ok"))
    });
    let error = worker
        .execute_workflow_task(fresh_task("orders"))
        .unwrap_err();
    assert!(matches!(error, Error::UndeclaredSignal { .. }), "{error}");
    assert!(workflow_task_integrity_error(&error));
    let message = error.to_string();
    assert!(message.contains("approve"), "{message}");
    assert!(message.contains("declare_workflow_signal"), "{message}");

    worker
        .declare_workflow_signal::<Vec<Value>>("orders", "approve")
        .unwrap();
    let commands = worker.execute_workflow_task(fresh_task("orders")).unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "open_signal_wait");
    assert_eq!(commands[0]["signal_name"], "approve");
}

#[test]
fn next_signal_fails_task_when_signal_is_undeclared() {
    let mut worker = new_worker();
    worker.register_workflow("orders", |ctx, _| async move {
        ctx.next_signal("vote").await?;
        Ok(json!("ok"))
    });
    let error = worker
        .execute_workflow_task(fresh_task("orders"))
        .unwrap_err();
    assert!(matches!(error, Error::UndeclaredSignal { .. }), "{error}");
    assert!(error.to_string().contains("vote"));

    worker
        .declare_workflow_signal::<Vec<Value>>("orders", "vote")
        .unwrap();
    let commands = worker.execute_workflow_task(fresh_task("orders")).unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "open_condition_wait");
}

#[test]
fn signals_read_inside_new_condition_fails_task_when_signal_is_undeclared() {
    let mut worker = new_worker();
    worker.register_workflow("orders", |ctx, _| async move {
        let reader = ctx.clone();
        ctx.wait_condition(
            ConditionWaitOptions::new("approved", "sha256:approved"),
            move || Ok(!reader.signals("approve")?.is_empty()),
        )
        .await?;
        Ok(json!("ok"))
    });
    let error = worker
        .execute_workflow_task(fresh_task("orders"))
        .unwrap_err();
    assert!(matches!(error, Error::UndeclaredSignal { .. }), "{error}");
    assert!(error.to_string().contains("approve"));

    worker
        .declare_workflow_signal::<Vec<Value>>("orders", "approve")
        .unwrap();
    let commands = worker.execute_workflow_task(fresh_task("orders")).unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "open_condition_wait");
}

#[test]
fn signal_in_select_fails_task_when_signal_is_undeclared() {
    let mut worker = new_worker();
    worker.register_workflow("orders", |ctx, _| async move {
        ctx.select(vec![
            ParallelOperation::signal("done"),
            ParallelOperation::signal("approve"),
        ])
        .await?;
        Ok(json!("ok"))
    });
    worker
        .declare_workflow_signal::<Vec<Value>>("orders", "done")
        .unwrap();
    let error = worker
        .execute_workflow_task(fresh_task("orders"))
        .unwrap_err();
    assert!(matches!(error, Error::UndeclaredSignal { .. }), "{error}");
    assert!(error.to_string().contains("approve"));

    for name in ["done", "approve"] {
        worker
            .declare_workflow_signal::<Vec<Value>>("orders", name)
            .unwrap();
    }
    let commands = worker.execute_workflow_task(fresh_task("orders")).unwrap();
    assert_eq!(commands.len(), 2);
}

#[test]
fn replaying_already_recorded_wait_for_undeclared_signal_still_succeeds() {
    let mut worker = new_worker();
    worker.register_workflow("orders", |ctx, _| async move {
        ctx.wait_signal("approve").await?;
        Ok(json!("ok"))
    });
    let value = encode_typed_envelope(&AvroValue::Array(vec![]), DEFAULT_CODEC).unwrap();
    let history = vec![
        json!({
            "sequence": 1,
            "event_type": "WorkflowStarted",
            "payload": {},
        }),
        json!({
            "sequence": 2,
            "event_type": "SignalWaitOpened",
            "payload": {
                "sequence": 1,
                "signal_name": "approve",
                "signal_wait_id": "wait-1",
            },
        }),
        json!({
            "sequence": 3,
            "event_type": "SignalReceived",
            "payload": {
                "signal_id": "sig-1",
                "signal_name": "approve",
                "arguments": value,
            },
        }),
        json!({
            "sequence": 4,
            "event_type": "SignalApplied",
            "payload": {
                "sequence": 1,
                "signal_id": "sig-1",
                "signal_name": "approve",
            },
        }),
    ];
    let commands = worker
        .execute_workflow_task(task_with_history("orders", history))
        .unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "complete_workflow");
}

#[test]
fn replaying_recorded_condition_wait_reading_undeclared_signal_still_succeeds() {
    let mut worker = new_worker();
    worker.register_workflow("orders", |ctx, _| async move {
        let reader = ctx.clone();
        ctx.wait_condition(
            ConditionWaitOptions::new("approved", "sha256:approved"),
            move || Ok(!reader.signals("approve")?.is_empty()),
        )
        .await?;
        Ok(json!("ok"))
    });
    let history = vec![
        json!({
            "sequence": 1,
            "event_type": "WorkflowStarted",
            "payload": {},
        }),
        json!({
            "sequence": 2,
            "event_type": "ConditionWaitOpened",
            "payload": {
                "sequence": 1,
                "condition_wait_id": "cw-1",
                "condition_key": "approved",
                "condition_definition_fingerprint": "sha256:approved",
            },
        }),
    ];
    let commands = worker
        .execute_workflow_task(task_with_history("orders", history))
        .unwrap();
    assert!(commands.is_empty());
}

#[test]
fn message_stream_receive_works_without_signal_declaration() {
    let mut worker = new_worker();
    worker.register_workflow("orders", |ctx, _| async move {
        let _ = ctx.message_stream("chat")?.receive(1).await?;
        Ok(json!("ok"))
    });
    let commands = worker.execute_workflow_task(fresh_task("orders")).unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "open_signal_wait");
    assert_eq!(commands[0]["signal_name"], MESSAGE_STREAM_SIGNAL);
}

/// Code that handles every error would compensate although nothing failed.
#[test]
fn handling_the_error_does_not_let_the_run_go_on() {
    for how in [
        "wait_signal",
        "next_signal",
        "signals",
        "condition",
        "select",
    ] {
        let mut worker = new_worker();
        worker.register_workflow("orders", move |ctx, _| async move {
            let reads = ctx.clone();
            let approved = match how {
                "wait_signal" => ctx.wait_signal("approve").await.is_ok(),
                "next_signal" => ctx.next_signal("approve").await.is_ok(),
                "signals" => ctx.signals("approve").is_ok(),
                "condition" => ctx
                    .wait_condition(
                        ConditionWaitOptions::new("approved", "sha256:v1"),
                        move || Ok(!reads.signals("approve")?.is_empty()),
                    )
                    .await
                    .is_ok(),
                _ => {
                    let race = vec![ParallelOperation::signal("approve")];
                    ctx.select(race).await.is_ok()
                }
            };
            assert!(!approved);
            ctx.activity("refund", json!([])).await
        });
        let error = worker
            .execute_workflow_task(fresh_task("orders"))
            .expect_err(how);
        assert!(
            matches!(error, Error::UndeclaredSignal { .. }),
            "{how}: {error}"
        );
    }
}

/// Otherwise each new try of the failed task would run the activity again.
#[tokio::test]
async fn a_local_activity_before_the_refused_wait_is_recorded_first() {
    let (_server, mut worker, task) = local_activity::setup("slow");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        ctx.local_activity("charge", json!([])).await?;
        ctx.wait_signal("approve").await?;
        Ok(json!("ok"))
    });
    worker.register_activity("charge", |_, _| async { Ok(json!("done")) });
    let turn = worker
        .execute_workflow_turn(task.clone(), None, None)
        .await
        .unwrap();
    let crate::local_activity::WorkflowTurn::Decided(decision) = turn else {
        panic!("the outcome was dropped");
    };
    assert_eq!(decision.commands.len(), 1);
    assert_eq!(decision.commands[0]["type"], "record_local_activity");

    let mut next = task;
    next.history_events = local_activity::committed_local_history(&decision.commands[0]);
    let error = worker.execute_workflow_turn(next, None, None).await;
    assert!(matches!(error, Err(Error::UndeclaredSignal { .. })));
}
