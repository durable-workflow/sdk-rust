//! A selection with a member that is decided when it begins (.github#942).

use std::sync::atomic::{AtomicBool, Ordering};

use super::early_signal::{applied, encode_fixture, event, received, resumed_by, step};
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

/// The types of the commands, and the wait number of each condition.
fn commands(ctx: &WorkflowContext) -> Vec<String> {
    ctx.take_commands()
        .unwrap()
        .iter()
        .map(|command| {
            let kind = command["type"].as_str().unwrap();
            match command["condition_wait_occurrence_id"].as_str() {
                Some(id) => format!("{kind} {id}"),
                None => kind.to_owned(),
            }
        })
        .collect()
}

fn decided(position: u64, sequence: u64, winner: i64, signal: Option<&str>) -> HistoryEvent {
    let mut record = BTreeMap::from([(
        "durable_workflow.selection_winner".to_owned(),
        AvroValue::Long(winner),
    )]);
    if let Some(id) = signal {
        record.insert("signal_id".to_owned(), AvroValue::String(id.to_owned()));
    }
    let result = json!({"codec": "avro", "blob": encode_fixture(AvroValue::Map(record))});
    event(
        position,
        "SideEffectRecorded",
        "",
        json!({"sequence": sequence, "result": result}),
    )
}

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
    assert_eq!(commands(&ctx), ["record_side_effect", "record_side_effect"]);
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
            "record_side_effect",
            "start_child_workflow",
            "open_condition_wait rust:condition-wait:2",
            "open_condition_wait rust:condition-wait:3",
        ]
    );
}

#[test]
fn a_selection_waits_for_the_delivery_of_its_signal() {
    let ctx = workflow_context(vec![received(1, "a")]);
    let race = || vec![child(), ParallelOperation::signal("go")];
    assert!(poll(&mut ctx.select(race())).is_pending());
    assert!(ctx.state.lock().unwrap().matched_recorded_pending);
    assert!(commands(&ctx).is_empty());

    // The task that delivers the signal.
    let ctx = workflow_context(vec![received(1, "a")]);
    resumed_by(&ctx, "a", 1);
    assert_eq!(select(&ctx, race()).index, 1);
    assert_eq!(commands(&ctx), ["record_side_effect"]);
}

#[test]
fn replay_returns_the_recorded_winner() {
    // Both hold on replay, but the first one didn't when the selection began.
    let ctx = workflow_context(vec![decided(1, 1, 1, None), step(2, 2, "t2")]);
    let race = || vec![condition("late", true), condition("early", true)];
    assert_eq!(select(&ctx, race()).index, 1);
    assert_eq!(ctx.state.lock().unwrap().command_cursor, 1);
    assert!(commands(&ctx).is_empty());

    let ctx = workflow_context(vec![
        received(1, "a"),
        received(2, "b"),
        applied(3, "a", "t1"),
        applied(4, "b", "t2"),
        decided(5, 1, 1, Some("a")),
    ]);
    let race = || vec![child(), ParallelOperation::signal("go")];
    let value = |id| Some(ParallelResult::Signal(vec![json!(id)]));
    assert_eq!(select(&ctx, race()).value, value("a"));
    assert_eq!(select(&ctx, race()).value, value("b"));
}

#[test]
fn a_changed_selection_is_refused() {
    for (winner, signal) in [(0, None), (1, Some("a")), (1, None), (7, None)] {
        let ctx = workflow_context(vec![decided(1, 1, winner, signal)]);
        let race = vec![child(), ParallelOperation::signal("go")];
        assert!(
            matches!(
                poll(&mut ctx.select(race)),
                Poll::Ready(Err(Error::NonDeterministicReplay(_)))
            ),
            "{winner} {signal:?}"
        );
    }
    let ctx = workflow_context(vec![decided(1, 1, 0, None)]);
    assert!(ctx.side_effect(|| json!(1)).is_err());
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
    assert_eq!(commands(&ctx), ["record_side_effect"]);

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
    assert!(commands(&ctx).is_empty());
}
