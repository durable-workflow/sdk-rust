//! Which messages a workflow has read (.github: conformance/message-delivery.md).

use super::*;

fn numbered(events: Vec<HistoryEvent>) -> Vec<HistoryEvent> {
    let number = |(mut event, position): (HistoryEvent, u64)| {
        event.raw.insert("sequence".into(), json!(position));
        event
    };
    events.into_iter().zip(1..).map(number).collect()
}

fn event(kind: &str, name: &str, id: u64, extra: Value) -> HistoryEvent {
    let mut payload = json!({"signal_name": name, "signal_id": format!("s{id}")});
    for (field, value) in extra.as_object().unwrap() {
        payload[field] = value.clone();
    }
    history_event(kind, payload)
}

fn message(id: u64, blob: Option<&str>) -> HistoryEvent {
    let mut payload = fixture_envelope(json!([id]));
    if let Some(blob) = blob {
        payload["blob"] = json!(blob);
    }
    let delivery = json!({
        "schema": MESSAGE_STREAM_SCHEMA,
        "stream_name": "inbox",
        "message_id": format!("m{id}"),
        "position": id,
        "payload_envelope": payload,
    });
    let arguments = json!({"arguments": fixture_envelope(json!([delivery]))});
    event("SignalReceived", MESSAGE_STREAM_SIGNAL, id, arguments)
}

fn message_applied(id: u64, extra: Value) -> HistoryEvent {
    event("SignalApplied", MESSAGE_STREAM_SIGNAL, id, extra)
}

fn message_wait(step: u64) -> HistoryEvent {
    let extra = json!({"sequence": step});
    event("SignalWaitOpened", MESSAGE_STREAM_SIGNAL, 100 + step, extra)
}

/// The Server takes one position per stream from each task.
fn cursor(stream: &str, position: u64, task: &str) -> HistoryEvent {
    let payload = json!({
        "stream_key": stream,
        "new_position": position,
        "task": {"id": task},
    });
    history_event("MessageCursorAdvanced", payload)
}

fn timer(step: u64) -> HistoryEvent {
    let payload = json!({"sequence": step, "timer_id": "timer", "delay_seconds": 1});
    history_event("TimerScheduled", payload)
}

fn receive(ctx: &WorkflowContext, max: usize) -> Poll<Vec<u64>> {
    let stream = ctx.message_stream("inbox").unwrap();
    let mut read = Box::pin(async move { stream.receive(max).await.unwrap() });
    let read = read.as_mut();
    read.poll(&mut TaskContext::from_waker(noop_waker_ref()))
        .map(|batch| batch.iter().map(|message| message.position).collect())
}

#[test]
fn a_read_has_every_message_up_to_the_last_applied_one() {
    let ctx = workflow_context(numbered(vec![
        message(1, None),
        message(2, None),
        message(3, None),
        message_applied(2, json!({})),
    ]));
    assert_eq!(receive(&ctx, 10), Poll::Ready(vec![1, 2]));
    assert!(receive(&ctx, 10).is_pending());
}

#[test]
fn a_batch_keeps_its_size_on_replay() {
    let ctx = workflow_context(numbered(vec![
        message(1, None),
        message_applied(1, json!({})),
        message(2, None),
        timer(1),
        message_applied(2, json!({})),
    ]));
    assert_eq!(receive(&ctx, 10), Poll::Ready(vec![1]));
}

#[test]
fn a_recorded_wait_returns_a_message_that_names_no_wait() {
    // One was applied before the wait opened, the other one after it.
    for before in [true, false] {
        let mut history = vec![message(1, None), message_wait(1)];
        let at = if before { 1 } else { 2 };
        history.insert(at, message_applied(1, json!({})));
        let ctx = workflow_context(numbered(history));
        assert_eq!(receive(&ctx, 1), Poll::Ready(vec![1]), "{before}");
        assert_eq!(ctx.state.lock().unwrap().command_cursor, 1);
        assert!(ctx.take_commands().unwrap().is_empty());
    }
}

#[test]
fn a_task_that_read_two_batches_waits_where_it_did() {
    let wait = |step: u64, task: &str| {
        let mut wait = message_wait(step);
        wait.payload["task"] = json!({"id": task});
        wait
    };
    let ctx = workflow_context(numbered(vec![
        message(1, None),
        message(2, None),
        message(3, None),
        message(4, None),
        message_applied(1, json!({})),
        message_applied(2, json!({})),
        message_applied(3, json!({})),
        wait(1, "first"),
        cursor("inbox", 3, "first"),
        message_applied(4, json!({"sequence": 1})),
        wait(2, "second"),
        cursor("inbox", 4, "second"),
    ]));
    assert_eq!(receive(&ctx, 1), Poll::Ready(vec![1]));
    assert_eq!(receive(&ctx, 10), Poll::Ready(vec![2, 3]));
    assert_eq!(ctx.state.lock().unwrap().command_cursor, 0);
    assert_eq!(receive(&ctx, 10), Poll::Ready(vec![4]));
    assert_eq!(ctx.state.lock().unwrap().command_cursor, 1);
    assert!(receive(&ctx, 10).is_pending());
    assert!(ctx.take_commands().unwrap().is_empty());
}

/// Server 3.76.0 handed a message over while the workflow waited for something
/// else, and recorded only how many of the run's messages it had handed over.
#[test]
fn a_message_from_before_the_upgrade_is_read_after_it() {
    let placed = |id: u64, place: u64| {
        let mut message = message(id, None);
        message.payload["command"] = json!({"message_sequence": place});
        message
    };
    let ctx = workflow_context(numbered(vec![
        placed(1, 1),
        placed(2, 3),
        placed(3, 4),
        cursor("instance:run", 3, "old"),
        received(9),
        applied(9, json!({})),
        // From here on, this position says nothing.
        cursor("instance:run", 5, "new"),
    ]));
    assert_eq!(receive(&ctx, 10), Poll::Ready(vec![1, 2]));
    assert!(receive(&ctx, 10).is_pending());
}

#[test]
fn a_message_that_cannot_be_decoded_does_not_hold_back_an_earlier_one() {
    let ctx = workflow_context(numbered(vec![
        message(1, None),
        message(2, Some("AAAA")),
        message_applied(1, json!({})),
        message_applied(2, json!({})),
    ]));
    assert_eq!(receive(&ctx, 10), Poll::Ready(vec![1]));
    assert!(receive(&ctx, 10).is_pending());
}

fn received(id: u64) -> HistoryEvent {
    let arguments = json!({"arguments": fixture_envelope(json!([id]))});
    event("SignalReceived", "go", id, arguments)
}

fn applied(id: u64, extra: Value) -> HistoryEvent {
    event("SignalApplied", "go", id, extra)
}

fn opened(step: u64, name: &str, race: Option<u64>) -> HistoryEvent {
    let mut extra = json!({"sequence": step});
    if let Some(index) = race {
        extra["parallel_group_base_sequence"] = json!(1);
        extra["parallel_group_path"] = json!([{
            "parallel_group_id": "select-calls:1:2",
            "parallel_group_kind": "signal",
            "parallel_group_mode": "select",
            "parallel_group_base_sequence": 1,
            "parallel_group_size": 2,
            "parallel_group_index": index,
            "selection_member_key": index,
            "selection_member_index": index,
            "selection_member_base_sequence": 1 + index,
            "selection_member_size": 1,
            "selection_member_kind": "signal",
        }]);
    }
    event("SignalWaitOpened", name, 100 + step, extra)
}

fn wait(ctx: &WorkflowContext) -> Poll<Vec<Value>> {
    let mut call = Box::pin(ctx.wait_signal("go"));
    let call = call.as_mut();
    call.poll(&mut TaskContext::from_waker(noop_waker_ref()))
        .map(Result::unwrap)
}

#[test]
fn signals_are_read_in_order_whichever_wait_they_name() {
    let race = json!({"sequence": 1, "parallel_group_base_sequence": 1});
    let decided = json!({"selection_group_base_sequence": 1});
    let history = numbered(vec![
        opened(1, "go", Some(0)),
        opened(2, "stop", Some(1)),
        history_event("SelectionResolved", decided),
        received(1),
        received(2),
        received(3),
        opened(3, "go", None),
        applied(1, race),
        applied(2, json!({"sequence": 3})),
        applied(3, json!({})),
    ]);
    let commands = ["go", "stop", "go"].into_iter().zip(1..);
    let commands = commands.map(|(name, sequence)| RecordedCommand::SignalWait {
        sequence,
        signal_name: name.into(),
        value: None,
        parallel_group_path: None,
    });
    let ctx = workflow_context(Vec::new());
    {
        let mut state = ctx.state.lock().unwrap();
        state.recorded_commands = commands.collect();
        let commands = &state.recorded_commands;
        state.messages = applied_messages::Messages::read(&history, commands, false);
        state.history_events = Arc::new(history);
        // The race is over.
        state.command_cursor = 2;
    }
    for id in 1..=3 {
        assert_eq!(wait(&ctx), Poll::Ready(vec![json!(id)]));
    }
    assert!(wait(&ctx).is_pending());
}
