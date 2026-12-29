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
    let result =
        json!({"codec": "avro", "blob": encode_fixture(crate::applied_messages::take_record(id))});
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

fn records(ctx: &WorkflowContext) -> Vec<String> {
    ctx.take_commands()
        .unwrap()
        .iter()
        .map(|command| {
            if command["type"] != "record_side_effect" {
                return command["type"].as_str().unwrap().to_owned();
            }
            let value = decode_wire_avro_value(&command["result"], DEFAULT_CODEC).unwrap();
            crate::applied_messages::taken_id(&value)
                .unwrap()
                .to_owned()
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
        applied(6, "c", "t3"),
    ]);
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
fn a_recorded_wait_returns_the_oldest_unread_signal() {
    let mut answer = applied(5, "b", "t3");
    answer.payload["sequence"] = json!(1);
    let history = vec![
        received(1, "a"),
        applied(2, "a", "t1"),
        wait_opened(3, 1, "t2"),
        received(4, "b"),
        answer,
    ];
    let open = workflow_context(history[..3].to_vec());
    returns(&open, "a");
    assert_eq!(records(&open), Vec::<String>::new());

    let answered = workflow_context(history);
    returns(&answered, "a");
    returns(&answered, "b");
    assert_eq!(records(&answered), ["b"]);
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

#[test]
fn signal_and_update_count_and_at_match_full_lists_and_skip_refused_updates() {
    let accepted = |pos: u64, id: &str, arg: &str| {
        event(
            pos,
            "UpdateAccepted",
            "",
            json!({
                "update_id": id,
                "update_name": "set",
                "arguments": fixture_envelope(json!([arg])),
            }),
        )
    };
    let applied_update = |pos: u64, id: &str| {
        event(
            pos,
            "UpdateApplied",
            "t1",
            json!({"update_id": id, "update_name": "set"}),
        )
    };
    let decode_refused = |pos: u64, id: &str| {
        event(
            pos,
            "UpdateCompleted",
            "",
            json!({
                "update_id": id,
                "update_name": "set",
                "failure_id": "f1",
                "exception_type": "update_argument_decode_failed",
            }),
        )
    };
    let ctx = workflow_context(vec![
        received(1, "a"),
        applied(2, "a", "t1"),
        received(3, "b"),
        applied(4, "b", "t1"),
        accepted(5, "u1", "first"),
        applied_update(6, "u1"),
        accepted(7, "u2", "bad"),
        applied_update(8, "u2"),
        decode_refused(9, "u2"),
        accepted(10, "u3", "second"),
        applied_update(11, "u3"),
    ]);

    assert_eq!(
        ctx.signal_count("go").unwrap(),
        ctx.signals("go").unwrap().len()
    );
    assert_eq!(ctx.signal_count("go").unwrap(), 2);
    assert_eq!(ctx.signal_count("other").unwrap(), 0);
    assert_eq!(ctx.signal_at("go", 0).unwrap(), Some(vec![json!("a")]));
    assert_eq!(ctx.signal_at("go", 1).unwrap(), Some(vec![json!("b")]));
    assert_eq!(ctx.signal_at("go", 2).unwrap(), None);
    assert_eq!(ctx.signal_at("other", 0).unwrap(), None);

    assert_eq!(
        ctx.update_count("set").unwrap(),
        ctx.updates("set").unwrap().len()
    );
    assert_eq!(ctx.update_count("set").unwrap(), 2);
    assert_eq!(ctx.update_count("other").unwrap(), 0);
    assert_eq!(ctx.update_at("set", 0).unwrap(), Some(vec![json!("first")]));
    assert_eq!(
        ctx.update_at("set", 1).unwrap(),
        Some(vec![json!("second")])
    );
    assert_eq!(ctx.update_at("set", 2).unwrap(), None);
    assert_eq!(ctx.update_at("other", 0).unwrap(), None);
}

fn next_signal_history(count: usize) -> Vec<HistoryEvent> {
    let mut history = Vec::with_capacity(count * 4);
    let mut pos = 1_u64;
    for i in 0..count {
        let seq = (i + 1) as u64;
        let wait_id = format!("cw-{seq}");
        let mut digest = Sha256::new();
        digest.update(b"durable-workflow-rust.next-signal.v1\0");
        digest.update(b"go\0");
        digest.update(i.to_string().as_bytes());
        let fp = format!("sha256:{:x}", digest.finalize());
        history.push(event(
            pos,
            "ConditionWaitOpened",
            "",
            json!({
                "sequence": seq,
                "condition_wait_id": wait_id,
                "condition_key": "next_signal:go",
                "condition_definition_fingerprint": fp,
            }),
        ));
        pos += 1;
        let id = format!("sig-{seq}");
        history.push(received(pos, &id));
        pos += 1;
        history.push(applied(pos, &id, "t"));
        pos += 1;
        history.push(event(
            pos,
            "ConditionWaitSatisfied",
            "",
            json!({
                "sequence": seq,
                "condition_wait_id": wait_id,
                "condition_key": "next_signal:go",
                "resolved_at": "2026-12-28T00:00:00Z",
            }),
        ));
        pos += 1;
    }
    history
}

#[test]
fn replaying_many_condition_waits_with_next_signal_scales_linearly() {
    let run = |count: usize| {
        let history = next_signal_history(count);
        let started = Instant::now();
        let ctx = workflow_context(history);
        let mut waker = TaskContext::from_waker(noop_waker_ref());
        for i in 0..count {
            let mut call = Box::pin(ctx.next_signal("go"));
            match call.as_mut().poll(&mut waker) {
                Poll::Ready(Ok(values)) => {
                    assert_eq!(values, vec![json!(format!("sig-{}", i + 1))])
                }
                other => panic!("step {i}: {other:?}"),
            }
        }
        started.elapsed()
    };
    let small = run(400);
    let large = run(1_600);
    // 4x the messages used to take 14-16x (O(N^2)); linear replay stays well under 10x.
    assert!(
        large <= small.saturating_mul(10) + Duration::from_millis(50),
        "expected linear scaling for 4x condition waits, got 400={small:?}, 1600={large:?}"
    );
}
