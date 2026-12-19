//! sdk-rust#600: replay of the Native 3.67.0 exports of the selection pairs
//! Server #1808 added (`server_capabilities.selection_member_pairs`): a
//! timer racing a child, a group of children or a condition wait, including
//! a timer racing a receipt-ordered condition (`SelectionCandidateReady`).
//! Rust leaves the pair check to the Server. Replay refuses a changed
//! workflow or an edited history.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    decode_payload, json, ChildWorkflowOptions, Client, ConditionWaitOptions, ParallelOperation,
    PayloadEnvelope, Value, Worker,
};
use std::time::Duration;

#[path = "selection_pair_support/mod.rs"]
mod support;

fn fixture(pair: &str) -> Value {
    let path = format!(
        "{}/tests/fixtures/replay-regressions/selection-pair-{pair}-native-v1.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn export(fixture: &Value) -> Value {
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    export
}

fn queue(fixture: &Value) -> &str {
    fixture["workflow"]["task_queue"].as_str().unwrap()
}

fn replay(worker: Worker, export: Value) -> durable_workflow::Result<Value> {
    let history = WorkflowHistory::from_export(export)?;
    let report = WorkflowEnvironment::from_worker(worker).replay(&history)?;
    assert!(report.completed, "{report:?}");
    let envelope: PayloadEnvelope =
        serde_json::from_value(report.commands.last().unwrap()["result"].clone())?;
    decode_payload(&envelope)
}

fn offline() -> Client {
    Client::new("http://127.0.0.1:9").unwrap()
}

/// The first `kind` event, mutably.
fn event<'a>(export: &'a mut Value, kind: &str) -> &'a mut Value {
    export["history_events"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|event| event["type"] == kind)
        .unwrap_or_else(|| panic!("{kind}"))
}

fn refused(pair: &str, edit: impl FnOnce(&mut Value)) -> String {
    let fixture = fixture(pair);
    let mut export = export(&fixture);
    edit(&mut export);
    match replay(support::pair_worker(&offline(), queue(&fixture)), export) {
        Ok(result) => panic!("an edited {pair} history replayed: {result}"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn native_selection_pair_exports_replay() {
    for pair in support::PAIRS {
        let fixture = fixture(pair);
        let result = replay(
            support::pair_worker(&offline(), queue(&fixture)),
            export(&fixture),
        )
        .unwrap_or_else(|error| panic!("{pair}: {error}"));
        assert_eq!(
            result, fixture["expected"]["replay"]["commands"][0]["result"],
            "{pair}"
        );
    }
}

#[test]
fn each_export_records_the_pair_it_names() {
    for (pair, winner, candidate) in [
        ("child-beats-timer", "child", false),
        ("timer-beats-child", "timer", false),
        ("group-beats-timer", "group", false),
        ("timer-beats-condition", "timer", false),
        ("condition-beats-timer", "condition", false),
        ("ordered-condition-beats-timer", "condition", true),
        ("timer-beats-ordered-condition", "timer", true),
    ] {
        let fixture = fixture(pair);
        let mut export = export(&fixture);
        assert_eq!(
            event(&mut export, "SelectionResolved")["payload"]["operation_kind"],
            winner,
            "{pair}"
        );
        let candidates: Vec<_> = export["history_events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["type"] == "SelectionCandidateReady")
            .collect();
        assert_eq!(candidates.len(), usize::from(candidate), "{pair}");
        if candidate {
            assert_eq!(
                candidates[0]["payload"]["operation_kind"], "timer",
                "{pair}"
            );
        }
    }
}

/// The same selection with its two members in the other order.
fn swapped_worker(queue: &str) -> Worker {
    let mut worker = Worker::new(offline(), queue);
    let child_queue = queue.to_owned();
    worker.register_workflow(support::PAIR, move |ctx, input| {
        let queue = child_queue.clone();
        async move {
            let child = |seconds: u64| {
                ParallelOperation::child_workflow(
                    support::CHILD,
                    ChildWorkflowOptions::new(queue.clone()),
                    json!([seconds]),
                )
            };
            let condition = |timeout: Option<u64>| {
                let mut options = ConditionWaitOptions::new("approval", "sha256:approve-received");
                if let Some(timeout) = timeout {
                    options = options.timeout(Duration::from_secs(timeout));
                }
                let reads = ctx.clone();
                ParallelOperation::condition(options, move || {
                    Ok(!reads.signals("approve")?.is_empty())
                })
            };
            let timer = |seconds| ParallelOperation::timer(Duration::from_secs(seconds));
            let members = match input[0].as_str().unwrap() {
                "child-beats-timer" => vec![("timer", timer(60)), ("child", child(0))],
                "timer-beats-child" => vec![("timer", timer(1)), ("child", child(3))],
                "group-beats-timer" => vec![
                    ("timer", timer(60)),
                    (
                        "children",
                        ParallelOperation::group(vec![child(0), child(2)]),
                    ),
                ],
                "timer-beats-condition" => {
                    vec![("approval", condition(None)), ("timer", timer(1))]
                }
                "condition-beats-timer" => {
                    vec![("approval", condition(None)), ("timer", timer(60))]
                }
                "ordered-condition-beats-timer" => {
                    vec![("approval", condition(Some(240))), ("timer", timer(4))]
                }
                _ => vec![("approval", condition(Some(240))), ("timer", timer(1))],
            };
            ctx.select_keyed(members).await?;
            Ok(Value::Null)
        }
    });
    worker
        .declare_workflow_signals(support::PAIR, &["approve"])
        .unwrap();
    worker.register_workflow(support::CHILD, |_, _| async { Ok(Value::Null) });
    worker
}

#[test]
fn replay_refuses_each_selection_with_its_members_swapped() {
    for pair in support::PAIRS {
        let fixture = fixture(pair);
        let error = replay(swapped_worker(queue(&fixture)), export(&fixture))
            .expect_err(pair)
            .to_string();
        assert!(!error.is_empty(), "{pair}");
    }
}

#[test]
fn replay_refuses_a_changed_loser_or_winner() {
    // The group's timer loser is at the selection's last sequence, 3.
    let error = refused("group-beats-timer", |export| {
        event(export, "SelectionOperationCancelled")["payload"]["member_base_sequence"] = json!(2);
    });
    assert!(error.contains("selection_cancellation"), "{error}");
    // The group winner spans its two children.
    let error = refused("group-beats-timer", |export| {
        event(export, "SelectionResolved")["payload"]["member_size"] = json!(1);
    });
    assert!(error.contains("selection"), "{error}");
    // A timer winner names its own TimerFired.
    let error = refused("timer-beats-condition", |export| {
        event(export, "SelectionResolved")["payload"]["resolution_event_type"] =
            json!("ConditionWaitSatisfied");
    });
    assert!(error.contains("selection"), "{error}");
}

#[test]
fn replay_refuses_a_changed_selection_candidate() {
    for pair in [
        "ordered-condition-beats-timer",
        "timer-beats-ordered-condition",
    ] {
        let error = refused(pair, |export| {
            event(export, "SelectionCandidateReady")["payload"]["resolution_event_id"] =
                json!("01OTHERTIMERFIRE");
        });
        assert!(
            error.contains("ordered selection candidate"),
            "{pair}: {error}"
        );
    }
}
