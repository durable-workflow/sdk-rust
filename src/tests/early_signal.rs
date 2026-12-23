//! `wait_signal` with a signal that the run already has (sdk-rust#680).

use super::*;

pub(super) fn event(position: u64, kind: &str, task: &str, payload: Value) -> HistoryEvent {
    let mut payload = payload;
    if !task.is_empty() {
        payload["task"] = json!({"id": task});
    }
    let mut event = history_event(kind, payload);
    event.raw.insert("sequence".into(), json!(position));
    event
}

pub(super) fn received(position: u64, id: &str) -> HistoryEvent {
    let arguments = fixture_envelope(json!([id]));
    event(
        position,
        "SignalReceived",
        "",
        json!({"signal_name": "go", "signal_id": id, "arguments": arguments}),
    )
}

pub(super) fn applied(position: u64, id: &str, task: &str) -> HistoryEvent {
    let wait = format!("signal-command:{id}");
    event(
        position,
        "SignalApplied",
        task,
        json!({"signal_name": "go", "signal_id": id, "signal_wait_id": wait}),
    )
}

pub(super) fn step(position: u64, sequence: u64, task: &str) -> HistoryEvent {
    event(
        position,
        "ActivityScheduled",
        task,
        json!({"sequence": sequence, "activity_type": "work"}),
    )
}

fn wait_opened(position: u64, sequence: u64, task: &str) -> HistoryEvent {
    event(
        position,
        "SignalWaitOpened",
        task,
        json!({"sequence": sequence, "signal_name": "go", "signal_wait_id": "wait"}),
    )
}

fn taken(position: u64, sequence: u64, id: &str) -> HistoryEvent {
    let result = json!({"codec": "avro", "blob": encode_fixture(crate::early_signal::record(id))});
    event(
        position,
        "SideEffectRecorded",
        "",
        json!({"sequence": sequence, "result": result}),
    )
}

pub(super) fn encode_fixture(value: AvroValue) -> String {
    encode_typed_envelope(&value, DEFAULT_CODEC).unwrap()["blob"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn wait(ctx: &WorkflowContext) -> Poll<Result<Vec<Value>>> {
    let mut context = TaskContext::from_waker(noop_waker_ref());
    Box::pin(ctx.wait_signal("go")).as_mut().poll(&mut context)
}

fn returns(ctx: &WorkflowContext, id: &str) {
    match wait(ctx) {
        Poll::Ready(Ok(values)) => assert_eq!(values, vec![json!(id)]),
        other => panic!("expected signal {id}, got {other:?}"),
    }
}

pub(super) fn resumed_by(ctx: &WorkflowContext, id: &str, position: u64) {
    ctx.state.lock().unwrap().resume_signal = Some(ResumeSignal {
        signal_name: "go".into(),
        arguments: SignalArguments {
            values: vec![AvroValue::String(id.into())],
            history_sequence: Some(position),
        },
        wait_id: None,
    });
}

fn records(ctx: &WorkflowContext) -> Vec<String> {
    ctx.take_commands()
        .unwrap()
        .iter()
        .map(|command| {
            if command["type"] != "record_side_effect" {
                return command["type"].as_str().unwrap().to_owned();
            }
            let value = decode_wire_avro_value(&command["result"], DEFAULT_CODEC).unwrap();
            crate::early_signal::taken_id(&value).unwrap().to_owned()
        })
        .collect()
}

#[test]
fn a_signal_applied_during_an_earlier_step_is_returned_and_recorded() {
    let ctx = workflow_context(vec![received(1, "a"), applied(2, "a", "t1")]);
    returns(&ctx, "a");
    assert!(wait(&ctx).is_pending());
    assert_eq!(records(&ctx), ["a", "open_signal_wait"]);
}

#[test]
fn signals_come_in_the_order_the_run_received_them() {
    let ctx = workflow_context(vec![
        received(1, "a"),
        received(2, "b"),
        applied(3, "a", "t1"),
        received(4, "c"),
        applied(5, "b", "t2"),
    ]);
    resumed_by(&ctx, "c", 4);
    returns(&ctx, "a");
    returns(&ctx, "b");
    returns(&ctx, "c");
    assert!(wait(&ctx).is_pending());
    assert_eq!(records(&ctx), ["a", "b", "c", "open_signal_wait"]);
}

#[test]
fn a_signal_that_the_server_has_not_applied_gets_a_wait() {
    let ctx = workflow_context(vec![received(1, "a")]);
    assert!(wait(&ctx).is_pending());
    assert_eq!(records(&ctx), ["open_signal_wait"]);
}

#[test]
fn replay_returns_the_recorded_signal() {
    let ctx = workflow_context(vec![
        received(1, "a"),
        applied(2, "a", "t1"),
        taken(3, 1, "a"),
        wait_opened(4, 2, "t2"),
        received(5, "b"),
    ]);
    returns(&ctx, "a");
    assert!(wait(&ctx).is_pending());
    assert_eq!(records(&ctx), Vec::<String>::new());
}

#[test]
fn a_run_of_an_earlier_release_that_recorded_nothing_goes_on() {
    // The first event has the position that the step has as its number.
    let ctx = workflow_context(vec![
        event(1, "WorkflowStarted", "", json!({})),
        received(2, "a"),
        applied(3, "a", "t1"),
        step(4, 1, "t1"),
    ]);
    returns(&ctx, "a");
    assert_eq!(ctx.state.lock().unwrap().command_cursor, 0);
}

#[test]
fn a_step_recorded_by_another_task_is_still_a_changed_workflow() {
    let ctx = workflow_context(vec![
        received(1, "a"),
        applied(2, "a", "t1"),
        step(3, 1, "t2"),
    ]);
    assert!(matches!(
        wait(&ctx),
        Poll::Ready(Err(Error::NonDeterministicReplay(_)))
    ));
}

#[test]
fn a_wait_that_an_earlier_release_opened_stays_as_recorded() {
    let mut answer = applied(5, "b", "t3");
    answer.payload["sequence"] = json!(1);
    answer.payload["arguments"] = fixture_envelope(json!(["b"]));
    let history = vec![
        received(1, "a"),
        applied(2, "a", "t1"),
        wait_opened(3, 1, "t2"),
        received(4, "b"),
        answer,
    ];
    let open = workflow_context(history[..3].to_vec());
    assert!(wait(&open).is_pending());
    assert_eq!(records(&open), Vec::<String>::new());

    let answered = workflow_context(history);
    returns(&answered, "b");
    // The skipped signal is older than the returned one. It doesn't come back.
    assert!(wait(&answered).is_pending());
    assert_eq!(records(&answered), ["open_signal_wait"]);
}

#[test]
fn a_closed_run_of_an_earlier_release_replays_without_a_new_step() {
    let ctx = workflow_context(vec![
        received(1, "a"),
        applied(2, "a", "t1"),
        event(3, "WorkflowCompleted", "t1", json!({})),
    ]);
    returns(&ctx, "a");
    assert_eq!(records(&ctx), Vec::<String>::new());
}

#[test]
fn the_record_is_not_the_result_of_a_side_effect() {
    let ctx = workflow_context(vec![
        received(1, "a"),
        applied(2, "a", "t1"),
        taken(3, 1, "a"),
    ]);
    assert!(matches!(
        ctx.side_effect(|| json!(1)),
        Err(Error::NonDeterministicReplay(_))
    ));
}

#[test]
fn two_workers_of_one_process_have_different_ids() {
    let ids: BTreeSet<_> = (0..100).map(|_| default_worker_id()).collect();
    assert_eq!(ids.len(), 100);
}
