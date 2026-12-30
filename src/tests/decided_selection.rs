//! A selection with a member that is decided when it begins (.github#942).

use std::sync::atomic::{AtomicBool, Ordering};

use super::early_signal::{applied, received};
use super::*;

fn poll<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    Pin::new(future).poll(&mut TaskContext::from_waker(noop_waker_ref()))
}

fn child() -> ParallelOperation {
    ParallelOperation::child_workflow("kid", ChildWorkflowOptions::new("q"), json!([]))
}

fn condition(key: &str, holds: bool) -> ParallelOperation {
    ParallelOperation::condition(ConditionWaitOptions::new(key, "v1"), move || Ok(holds))
}

fn select(ctx: &WorkflowContext, operations: Vec<ParallelOperation>) -> SelectionResult {
    match poll(&mut ctx.select(operations)) {
        Poll::Ready(Ok(result)) => result,
        other => panic!("expected a decided selection, got {other:?}"),
    }
}

fn commands(ctx: &WorkflowContext) -> Vec<String> {
    let commands = ctx.take_commands().unwrap();
    let kind = |command: &Value| command["type"].as_str().unwrap().to_owned();
    commands.iter().map(kind).collect()
}

const HELD: [&str; 2] = ["open_condition_wait", "resolve_condition_wait"];

#[test]
fn the_first_decided_member_wins_and_nothing_starts() {
    let ctx = workflow_context(vec![received(1, "a"), applied(2, "a", "t1")]);
    let result = select(
        &ctx,
        vec![
            child(),
            condition("no", false),
            ParallelOperation::signal("go"),
            condition("yes", true),
        ],
    );
    assert_eq!((result.index, result.kind.as_str()), (2, "signal"));
    assert_eq!(result.value, Some(ParallelResult::Signal(vec![json!("a")])));
    let result = select(&ctx, vec![child(), condition("yes", true)]);
    assert_eq!(
        result.value,
        Some(ParallelResult::Condition(ConditionWaitResult::Satisfied))
    );
    assert_eq!(
        commands(&ctx),
        [&["record_side_effect"][..], &HELD].concat()
    );
}

#[test]
fn a_group_is_decided_when_all_its_conditions_hold() {
    let group =
        |second| ParallelOperation::group(vec![condition("one", true), condition("two", second)]);
    let ctx = workflow_context(Vec::new());
    let satisfied = || ParallelResult::Condition(ConditionWaitResult::Satisfied);
    assert_eq!(
        select(&ctx, vec![child(), group(true)]).value,
        Some(ParallelResult::Group(vec![satisfied(), satisfied()]))
    );
    assert!(poll(&mut ctx.select(vec![child(), group(false)])).is_pending());
    assert_eq!(
        commands(&ctx),
        [
            &HELD[..],
            &HELD,
            &["start_child_workflow"],
            &HELD,
            &["open_condition_wait"],
        ]
        .concat()
    );
}

#[test]
fn a_signal_that_the_server_has_not_applied_is_waited_for_alone() {
    let ctx = workflow_context(vec![received(1, "a")]);
    let mut race = ctx.select(vec![child(), ParallelOperation::signal("go")]);
    assert!(poll(&mut race).is_pending());
    let commands = ctx.take_commands().unwrap();
    assert_eq!(
        commands,
        [json!({"type": "open_signal_wait", "signal_name": "go"})]
    );
}

#[test]
fn only_an_activity_and_a_timer_can_be_cancelled_by_their_handle() {
    let ctx = workflow_context(Vec::new());
    let result = select(
        &ctx,
        vec![
            condition("yes", true),
            child(),
            ParallelOperation::group(vec![child(), child()]),
            ParallelOperation::signal("go"),
            ParallelOperation::activity("work", json!([])),
        ],
    );
    let cancelled = |index: usize| poll(&mut result.handles[index].cancel());
    for (index, expected) in [(1, "child"), (2, "group"), (3, "signal")] {
        let Poll::Ready(Err(Error::SelectionMemberNotCancellable { kind })) = cancelled(index)
        else {
            panic!("{expected} was cancelled");
        };
        assert_eq!(kind, expected);
    }
    for index in [0, 4] {
        assert!(matches!(cancelled(index), Poll::Ready(Ok(()))));
    }
}

#[test]
fn a_member_that_never_started_starts_when_it_is_awaited() {
    let opened = Arc::new(AtomicBool::new(false));
    let later = opened.clone();
    let ctx = workflow_context(Vec::new());
    let result = select(
        &ctx,
        vec![
            condition("yes", true),
            child(),
            ParallelOperation::timer(Duration::from_secs(5)),
            ParallelOperation::condition(ConditionWaitOptions::new("later", "v1"), move || {
                Ok(later.load(Ordering::Relaxed))
            }),
        ],
    );
    assert_eq!(commands(&ctx), HELD);

    // Cancelled before it started, the timer never starts.
    assert!(matches!(
        poll(&mut result.handles[2].cancel()),
        Poll::Ready(Ok(()))
    ));
    for _ in 0..2 {
        assert!(matches!(
            poll(&mut result.handles[2].await_result()),
            Poll::Ready(Err(Error::DurableOperationCancelled(_)))
        ));
    }
    assert!(commands(&ctx).is_empty());

    assert!(poll(&mut result.handles[1].await_result()).is_pending());
    assert!(poll(&mut result.handles[1].await_result()).is_pending());
    assert_eq!(commands(&ctx), ["start_child_workflow"]);

    opened.store(true, Ordering::Relaxed);
    for handle in [&result.handles[3], &result.winner] {
        for _ in 0..2 {
            assert!(matches!(
                poll(&mut handle.await_result()),
                Poll::Ready(Ok(ParallelResult::Condition(
                    ConditionWaitResult::Satisfied
                )))
            ));
        }
    }
    assert_eq!(commands(&ctx), HELD);
}

fn race_signal_event(
    position: u64,
    kind: &str,
    sequence: u64,
    name: &str,
    index: usize,
    extra: Value,
) -> HistoryEvent {
    let path = vec![selection_group_entry(
        1,
        2,
        index,
        "signal",
        &SelectionMemberMetadata {
            key: SelectionKey::Index(index),
            index,
            base_sequence: sequence,
            size: 1,
            kind: "signal".to_string(),
        },
    )];
    let mut event = parallel_history_event(kind, sequence, "signal_name", name, path, None);
    event.payload["signal_wait_id"] = json!(format!("wait-{sequence}"));
    if let Value::Object(map) = extra {
        for (key, value) in map {
            event.payload[key] = value;
        }
    }
    event.raw.insert("sequence".into(), json!(position));
    event
}

fn received_named(position: u64, name: &str, id: &str) -> HistoryEvent {
    let mut event = history_event(
        "SignalReceived",
        json!({
            "signal_name": name,
            "signal_id": id,
            "arguments": fixture_envelope(json!([id])),
        }),
    );
    event.raw.insert("sequence".into(), json!(position));
    event
}

#[test]
fn a_losing_signal_handle_of_a_decided_race_takes_no_more_signals() {
    let mut resolved = history_event(
        "SelectionResolved",
        json!({
            "selection_group_id": "select-calls:1:2",
            "selection_group_base_sequence": 1,
            "selection_group_size": 2,
            "member_key": 1,
            "member_index": 1,
            "member_base_sequence": 2,
            "member_size": 1,
            "operation_kind": "signal",
            "operation_identity": "wait-2",
            "outcome": "completed",
            "resolution_event_id": "evt-reject",
            "resolution_event_type": "SignalApplied",
        }),
    );
    resolved.raw.insert("sequence".into(), json!(5));
    let mut reject_applied = race_signal_event(
        4,
        "SignalApplied",
        2,
        "reject",
        1,
        json!({"signal_id": "sig-reject"}),
    );
    reject_applied.raw.insert("id".into(), json!("evt-reject"));
    let approve_applied = race_signal_event(
        7,
        "SignalApplied",
        1,
        "approve",
        0,
        json!({"signal_id": "sig-approve"}),
    );
    let ctx = workflow_context(vec![
        race_signal_event(1, "SignalWaitOpened", 1, "approve", 0, json!({})),
        race_signal_event(2, "SignalWaitOpened", 2, "reject", 1, json!({})),
        received_named(3, "reject", "sig-reject"),
        reject_applied,
        resolved,
        received_named(6, "approve", "sig-approve"),
        approve_applied,
    ]);

    let race = select(
        &ctx,
        vec![
            ParallelOperation::signal("approve"),
            ParallelOperation::signal("reject"),
        ],
    );
    assert_eq!(race.index, 1);
    assert_eq!(
        race.value,
        Some(ParallelResult::Signal(vec![json!("sig-reject")]))
    );

    assert!(matches!(
        poll(&mut race.handles[0].await_result()),
        Poll::Ready(Err(Error::DurableOperationCancelled(_)))
    ));
    assert_eq!(
        poll(&mut ctx.wait_signal("approve")).map(|r| r.unwrap()),
        Poll::Ready(vec![json!("sig-approve")])
    );
    assert!(poll(&mut ctx.wait_signal("approve")).is_pending());
}

#[test]
fn a_losing_signal_handle_does_not_wait_when_signal_has_no_wait() {
    let mut resolved = history_event(
        "SelectionResolved",
        json!({
            "selection_group_id": "select-calls:1:2",
            "selection_group_base_sequence": 1,
            "selection_group_size": 2,
            "member_key": 1,
            "member_index": 1,
            "member_base_sequence": 2,
            "member_size": 1,
            "operation_kind": "signal",
            "operation_identity": "wait-2",
            "outcome": "completed",
            "resolution_event_id": "evt-reject",
            "resolution_event_type": "SignalApplied",
        }),
    );
    resolved.raw.insert("sequence".into(), json!(5));
    let mut reject_applied = race_signal_event(
        4,
        "SignalApplied",
        2,
        "reject",
        1,
        json!({"signal_id": "sig-reject"}),
    );
    reject_applied.raw.insert("id".into(), json!("evt-reject"));
    let mut approve_applied = history_event(
        "SignalApplied",
        json!({
            "signal_name": "approve",
            "signal_id": "sig-approve",
            "signal_wait_id": "signal-command:sig-approve",
        }),
    );
    approve_applied.raw.insert("sequence".into(), json!(7));
    let ctx = workflow_context(vec![
        race_signal_event(1, "SignalWaitOpened", 1, "approve", 0, json!({})),
        race_signal_event(2, "SignalWaitOpened", 2, "reject", 1, json!({})),
        received_named(3, "reject", "sig-reject"),
        reject_applied,
        resolved,
        received_named(6, "approve", "sig-approve"),
        approve_applied,
    ]);

    let race = select(
        &ctx,
        vec![
            ParallelOperation::signal("approve"),
            ParallelOperation::signal("reject"),
        ],
    );
    assert!(matches!(
        poll(&mut race.handles[0].await_result()),
        Poll::Ready(Err(Error::DurableOperationCancelled(_)))
    ));
    assert_eq!(
        poll(&mut ctx.wait_signal("approve")).map(|r| r.unwrap()),
        Poll::Ready(vec![json!("sig-approve")])
    );
}

#[test]
fn a_losing_signal_handle_of_an_immediately_decided_race_takes_no_more_signals() {
    let mut reject_applied = history_event(
        "SignalApplied",
        json!({
            "signal_name": "reject",
            "signal_id": "sig-reject",
            "signal_wait_id": "signal-command:sig-reject",
        }),
    );
    reject_applied.raw.insert("sequence".into(), json!(2));
    let mut approve_applied = history_event(
        "SignalApplied",
        json!({
            "signal_name": "approve",
            "signal_id": "sig-approve",
            "signal_wait_id": "signal-command:sig-approve",
        }),
    );
    approve_applied.raw.insert("sequence".into(), json!(4));
    let ctx = workflow_context(vec![
        received_named(1, "reject", "sig-reject"),
        reject_applied,
        received_named(3, "approve", "sig-approve"),
        approve_applied,
    ]);

    let race = select(
        &ctx,
        vec![
            ParallelOperation::signal("reject"),
            ParallelOperation::signal("approve"),
        ],
    );
    assert_eq!(race.index, 0);
    assert_eq!(
        race.value,
        Some(ParallelResult::Signal(vec![json!("sig-reject")]))
    );
    assert!(matches!(
        poll(&mut race.handles[1].await_result()),
        Poll::Ready(Err(Error::DurableOperationCancelled(_)))
    ));
    assert_eq!(
        poll(&mut ctx.wait_signal("approve")).map(|r| r.unwrap()),
        Poll::Ready(vec![json!("sig-approve")])
    );
}

#[test]
fn a_signal_applied_to_a_losing_wait_before_selection_resolved_reaches_wait_signal() {
    let mut resolved = history_event(
        "SelectionResolved",
        json!({
            "selection_group_id": "select-calls:1:2",
            "selection_group_base_sequence": 1,
            "selection_group_size": 2,
            "member_key": 1,
            "member_index": 1,
            "member_base_sequence": 2,
            "member_size": 1,
            "operation_kind": "signal",
            "operation_identity": "wait-2",
            "outcome": "completed",
            "resolution_event_id": "evt-reject",
            "resolution_event_type": "SignalApplied",
        }),
    );
    resolved.raw.insert("sequence".into(), json!(7));
    let mut reject_applied = race_signal_event(
        6,
        "SignalApplied",
        2,
        "reject",
        1,
        json!({"signal_id": "sig-reject"}),
    );
    reject_applied.raw.insert("id".into(), json!("evt-reject"));
    let approve_applied = race_signal_event(
        5,
        "SignalApplied",
        1,
        "approve",
        0,
        json!({"signal_id": "sig-approve"}),
    );
    let ctx = workflow_context(vec![
        race_signal_event(1, "SignalWaitOpened", 1, "approve", 0, json!({})),
        race_signal_event(2, "SignalWaitOpened", 2, "reject", 1, json!({})),
        received_named(3, "approve", "sig-approve"),
        received_named(4, "reject", "sig-reject"),
        approve_applied,
        reject_applied,
        resolved,
    ]);

    let race = select(
        &ctx,
        vec![
            ParallelOperation::signal("approve"),
            ParallelOperation::signal("reject"),
        ],
    );
    assert_eq!(race.index, 1);
    assert!(matches!(
        poll(&mut race.handles[0].await_result()),
        Poll::Ready(Err(Error::DurableOperationCancelled(_)))
    ));
    assert_eq!(
        poll(&mut ctx.wait_signal("approve")).map(|r| r.unwrap()),
        Poll::Ready(vec![json!("sig-approve")])
    );
}
