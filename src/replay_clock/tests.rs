use super::*;
use crate::wire_time::Rfc3339Micros as _;
use crate::{
    apply_parallel_group_path, encode_typed_envelope, json, parallel_descriptors, AvroValue,
    ChildWorkflowOptions, ConditionWaitOptions, ConditionWaitResult, ParallelOperation, Worker,
    WorkflowFuture, DEFAULT_CODEC,
};
use std::{task::Poll, time::Duration};

mod resolution;

const RUN: &str = "clock-run";
const START: &str = "2026-01-01T00:00:00.123456Z";

fn event(kind: &str, payload: Value, time: &str) -> HistoryEvent {
    serde_json::from_value(json!({"event_type":kind,"payload":payload,"recorded_at":time})).unwrap()
}

fn at(second: u32) -> String {
    format!("2026-01-01T00:00:{second:02}.654321Z")
}

fn start() -> HistoryEvent {
    event("WorkflowStarted", json!({}), START)
}

fn context(history: Vec<HistoryEvent>) -> WorkflowContext {
    WorkflowContext {
        state: Arc::new(Mutex::new(
            WorkflowState::new(history, "clock-tests".into(), DEFAULT_CODEC.into(), None).unwrap(),
        )),
        cancellation_scope_id: "root".into(),
    }
}

fn read(context: &WorkflowContext) -> String {
    context.replay_now().unwrap().to_rfc3339_micros()
}

fn ready(context: &WorkflowContext, mut future: WorkflowFuture) -> AvroValue {
    match Worker::poll_workflow_future(context, &mut future).unwrap() {
        Poll::Ready(result) => result.unwrap(),
        Poll::Pending => panic!("expected ready replay"),
    }
}

/// A finished step: its schedule and its result, at a second of the run.
fn step(kind: &str, sequence: u64, second: u32) -> Vec<HistoryEvent> {
    let mut payload = json!({"sequence":sequence,"activity_type":"a","timer_id":"t","delay_seconds":1,
        "child_call_id":"c","child_workflow_instance_id":"i","child_workflow_run_id":"r","child_workflow_type":"c"});
    let scheduled = match kind {
        "TimerFired" => "TimerScheduled",
        kind if kind.starts_with("Child") => "ChildWorkflowScheduled",
        _ => "ActivityScheduled",
    };
    let mut events = vec![event(scheduled, payload.clone(), START)];
    if kind.ends_with("Completed") {
        payload["result"] = encode_typed_envelope(&AvroValue::Null, DEFAULT_CODEC).unwrap();
    } else {
        payload["message"] = json!("failed");
    }
    events.push(event(kind, payload, &at(second)));
    events
}

async fn take(context: &WorkflowContext, kind: &str) {
    let failed = match kind {
        "TimerFired" => context.sleep(Duration::from_secs(1)).await.is_err(),
        kind if kind.starts_with("Child") => context
            .start_child_workflow("c", ChildWorkflowOptions::new("q"), json!([]))
            .await
            .is_err(),
        _ => context.activity("a", json!([])).await.is_err(),
    };
    assert_eq!(failed, is_failure(kind), "{kind}");
}

#[test]
fn a_run_starts_at_its_recorded_start() {
    let first = |start: HistoryEvent, entry: Option<Timestamp>| {
        let ctx = context(vec![start]);
        ctx.state.lock().unwrap().adopt_replay_entry(entry);
        let _guard = Guard::enter(&ctx);
        read(&ctx)
    };
    assert_eq!(first(start(), None), START);
    // The task names the start more exactly than the history does.
    let task = |run: &str, schema: &str| {
        json!({"run_id":RUN,"replay_clock":{"schema":schema,"workflow_run_id":run,
            "started_at":"2026-01-01T00:00:00.120000Z","source":"run_started_at"}})
    };
    let named = entry(&task(RUN, ENTRY_SCHEMA));
    assert_eq!(first(start(), named), "2026-01-01T00:00:00.120000Z");
    assert_eq!(entry(&task("other", ENTRY_SCHEMA)), None);
    assert_eq!(entry(&task(RUN, "another")), None);
    // A redriven run keeps the start of the first one.
    let redriven = event(
        "WorkflowStarted",
        json!({"replayed_started_at":START}),
        &at(9),
    );
    assert_eq!(first(redriven, None), START);
}

#[test]
fn a_step_moves_the_time_to_its_result() {
    for kind in [
        "TimerFired",
        "ActivityCompleted",
        "ActivityFailed",
        "ActivityTimedOut",
        "ChildRunCompleted",
        "ChildRunFailed",
        "ChildRunTerminated",
    ] {
        let mut history = vec![start()];
        history.extend(step(kind, 1, 5));
        // An earlier time never sets the clock back, a later step isn't seen yet.
        history.extend(step("TimerFired", 2, 3));
        history.extend(step("TimerFired", 3, 9));
        let ctx = context(history);
        let inner = ctx.clone();
        ready(
            &ctx,
            Box::pin(async move {
                assert_eq!(read(&inner), START);
                take(&inner, kind).await;
                assert_eq!(read(&inner), at(5), "{kind}");
                inner.sleep(Duration::from_secs(1)).await?;
                assert_eq!(read(&inner), at(5), "{kind}");
                inner.sleep(Duration::from_secs(1)).await?;
                assert_eq!(read(&inner), at(9), "{kind}");
                Ok(AvroValue::Null)
            }),
        );
        assert!(ctx.take_commands().unwrap().is_empty());
        assert!(matches!(
            ctx.replay_now(),
            Err(Error::ReplayClockUnavailable)
        ));
    }
}

#[test]
fn a_step_taken_over_by_a_redrive_keeps_its_time() {
    let mut history = vec![start()];
    history.extend(step("ActivityCompleted", 1, 50));
    history[2].payload["reused_recorded_at"] = json!(at(5));
    let ctx = context(history);
    let inner = ctx.clone();
    ready(
        &ctx,
        Box::pin(async move {
            take(&inner, "ActivityCompleted").await;
            assert_eq!(read(&inner), at(5));
            Ok(AvroValue::Null)
        }),
    );
}

#[test]
fn work_inside_the_workflow_leaves_the_time_alone() {
    let mut local = step("ActivityCompleted", 1, 5);
    for event in &mut local {
        event.payload["execution_mode"] = json!("local");
    }
    let mut history = vec![start()];
    history.extend(local);
    let ctx = context(history);
    let inner = ctx.clone();
    ready(
        &ctx,
        Box::pin(async move {
            inner.local_activity("a", json!([])).await?;
            assert_eq!(read(&inner), START);
            inner.side_effect(|| 1)?;
            inner.get_version("change", -1, 1)?;
            assert_eq!(read(&inner), START);
            Ok(AvroValue::Null)
        }),
    );
}

/// The time after a group of two activities with these results.
fn after_group(results: [(&str, u32); 2]) -> String {
    let operations = || ["a", "a"].map(|name| ParallelOperation::activity(name, json!([])));
    let mut scheduled = vec![start()];
    let mut ended = Vec::new();
    for (index, descriptor) in parallel_descriptors(operations().into(), 1)
        .unwrap()
        .iter()
        .enumerate()
    {
        let (kind, second) = results[index];
        let mut events = step(kind, index as u64 + 1, second);
        for event in &mut events {
            apply_parallel_group_path(
                event.payload.as_object_mut().unwrap(),
                &descriptor.group_path,
            );
        }
        ended.push((second, events.pop().unwrap()));
        scheduled.append(&mut events);
    }
    ended.sort_by_key(|(second, _)| *second);
    scheduled.extend(ended.into_iter().map(|(_, event)| event));
    let ctx = context(scheduled);
    let inner = ctx.clone();
    let time = ready(
        &ctx,
        Box::pin(async move {
            let _ = inner.parallel(operations().into()).await;
            AvroValue::from_serialize(&read(&inner))
        }),
    );
    time.into_json().unwrap().as_str().unwrap().to_owned()
}

#[test]
fn a_group_ends_with_its_last_member_or_its_failure() {
    let (done, failed) = ("ActivityCompleted", "ActivityFailed");
    assert_eq!(after_group([(done, 7), (done, 5)]), at(7));
    assert_eq!(after_group([(done, 5), (done, 7)]), at(7));
    assert_eq!(after_group([(done, 5), (failed, 7)]), at(7));
    // What happened after the failure isn't part of the result.
    assert_eq!(after_group([(failed, 5), (done, 7)]), at(5));
}

#[test]
fn a_condition_that_times_out_ends_with_its_timer() {
    let wait = json!({"sequence":1,"condition_wait_id":"w","condition_wait_occurrence_id":"rust:condition-wait:0",
        "condition_key":"ready","condition_definition_fingerprint":"v1","timeout_seconds":5});
    let mut timer = wait.clone();
    timer["timer_id"] = json!("t");
    timer["timer_kind"] = json!("condition_timeout");
    timer["delay_seconds"] = json!(5);
    let ctx = context(vec![
        start(),
        event("ConditionWaitOpened", wait.clone(), START),
        event("TimerScheduled", timer.clone(), START),
        event("TimerFired", timer, &at(5)),
        event("ConditionWaitTimedOut", wait, &at(6)),
    ]);
    let inner = ctx.clone();
    ready(
        &ctx,
        Box::pin(async move {
            let options = ConditionWaitOptions::new("ready", "v1").timeout(Duration::from_secs(5));
            let result = inner.wait_condition(options, || Ok(false)).await?;
            assert_eq!(result, ConditionWaitResult::TimedOut);
            assert_eq!(read(&inner), at(5));
            Ok(AvroValue::Null)
        }),
    );
}

#[test]
fn a_predicate_has_no_time() {
    let ctx = context(vec![start()]);
    let (inner, predicate) = (ctx.clone(), ctx.clone());
    ready(
        &ctx,
        Box::pin(async move {
            let options = ConditionWaitOptions::new("ready", "v1");
            inner
                .wait_condition(options, move || Ok(predicate.replay_now().is_err()))
                .await?;
            assert_eq!(read(&inner), START);
            Ok(AvroValue::Null)
        }),
    );
    assert!(ctx.take_commands().unwrap().is_empty());
}

#[test]
fn interleaved_workflows_read_their_own_time() {
    let (outer, inner) = (context(vec![start()]), context(vec![start()]));
    let _outer = Guard::enter(&outer);
    {
        let _inner = Guard::enter(&inner);
        assert!(outer.replay_now().is_err());
        assert_eq!(read(&inner), START);
        let _none = Guard::unavailable();
        assert!(inner.replay_now().is_err());
    }
    assert!(inner.replay_now().is_err());
    assert_eq!(read(&outer), START);
}

#[test]
fn a_query_and_an_update_read_recorded_times() {
    let mut history = vec![start()];
    assert_eq!(snapshot_time(&history), START.parse().ok());
    history.extend(step("ActivityCompleted", 1, 5));
    history.push(event("UpdateAccepted", json!({"update_id":"u"}), &at(7)));
    assert_eq!(snapshot_time(&history), at(5).parse().ok());
    assert_eq!(update_time(&history, "u"), at(7).parse().ok());
    assert_eq!(update_time(&history, "other"), None);
}

#[test]
fn a_cancellation_starts_its_budget_at_its_delivery() {
    let ctx = context(vec![start()]);
    let mut state = ctx.state.lock().unwrap();
    assert!(state.cancellation_time().is_err());
    let delivered = event("CooperativeCancellationDelivered", json!({}), &at(5));
    state.observe_cancellation_delivery(Some(&delivered));
    assert_eq!(state.cancellation_time().unwrap(), at(5).parse().unwrap());
}
