//! Runs that began before Server 3.77.1 are refused before any workflow code
//! runs, and the run stays open for a worker on the SDK that can read it.

use super::*;

fn refusal(history: Vec<HistoryEvent>) -> Option<String> {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    let ran = Arc::new(AtomicBool::new(false));
    let code = Arc::clone(&ran);
    worker.register_workflow("older", move |_, _| {
        code.store(true, Ordering::SeqCst);
        async { Ok(Value::Null) }
    });
    let decision = worker.execute_workflow_task(workflow_task("older", history, DEFAULT_CODEC));
    match decision {
        Err(error @ Error::RunFromAnOlderRelease) => {
            assert!(!ran.load(Ordering::SeqCst));
            Some(error.to_string())
        }
        _ => None,
    }
}

#[test]
fn a_run_that_an_older_server_began_is_refused() {
    let signal = |extra: Value| {
        let mut payload = json!({"signal_id": "s", "signal_name": "go"});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        history_event("SignalApplied", payload)
    };
    let cursor = |stream: &str| {
        let payload = json!({"stream_key": stream, "new_position": 1});
        history_event("MessageCursorAdvanced", payload)
    };
    let wait = |extra: (&str, Value)| {
        let mut payload = json!({"sequence": 1, "condition_wait_id": "w", "condition_key": "k",
            "condition_definition_fingerprint": "v1"});
        payload[extra.0] = extra.1;
        history_event("ConditionWaitOpened", payload)
    };
    let update = |extra: (&str, Value)| {
        let mut payload = json!({"update_id": "u", "update_name": "edit",
            "arguments": fixture_envelope(json!([]))});
        payload[extra.0] = extra.1;
        history_event("UpdateAccepted", payload)
    };
    let child = |policy: &str| {
        let payload =
            json!({"sequence": 1, "child_workflow_type": "c", "parent_close_policy": policy});
        history_event("ChildWorkflowScheduled", payload)
    };
    for (older, current) in [
        (
            vec![signal(json!({"value": fixture_envelope(json!([]))}))],
            vec![signal(json!({}))],
        ),
        (
            vec![wait((
                "condition_wait_occurrence_id",
                json!("rust:condition-wait:0"),
            ))],
            vec![wait(("condition_wait_occurrence_id", Value::Null))],
        ),
        (
            vec![update(("ordering_state", json!({})))],
            vec![update(("ordering_state", Value::Null))],
        ),
        // A read of a stream without an applied message.
        (vec![cursor("orders")], vec![cursor("instance:run")]),
        (
            vec![cursor("orders")],
            vec![signal(json!({})), cursor("orders")],
        ),
        (
            vec![child("request_cancel")],
            vec![child("request_cancellation")],
        ),
    ] {
        let error = refusal(older).expect("an older run");
        assert!(
            error.contains("Your workflow's code isn't the reason"),
            "{error}"
        );
        assert_eq!(refusal(current), None);
    }
}
