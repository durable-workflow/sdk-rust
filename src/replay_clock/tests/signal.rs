use super::*;
use crate::{ResumeSignal, SignalArguments};

const SIGNAL_TIME: &str = "2026-01-01T00:00:05.654321Z";

fn signal(sequence: u64, time: &str) -> Vec<HistoryEvent> {
    let identity = json!({"sequence":sequence,"signal_name":"ready","signal_wait_id":format!("wait-{sequence}")});
    let mut applied = identity.clone();
    applied["workflow_command_id"] = json!(format!("signal-command-{sequence}"));
    applied["value"] = encode_typed_envelope(
        &AvroValue::Array(vec![AvroValue::String(format!("delivery-{sequence}"))]),
        DEFAULT_CODEC,
    )
    .unwrap();
    vec![
        event("SignalWaitOpened", identity, START),
        event("SignalApplied", applied, time),
    ]
}

fn time(ctx: &WorkflowContext) -> Option<String> {
    ctx.replay_now().ok().map(|time| time.to_rfc3339_micros())
}

/// Replay one signal wait after a redrive entry whose start is `START`.
fn observe(mut history: Vec<HistoryEvent>) -> Value {
    if !history
        .iter()
        .any(|event| event.event_type == "WorkflowStarted")
    {
        history.insert(0, start());
    }
    let ctx = context(history);
    let inner = ctx.clone();
    let output = ready(
        &ctx,
        Box::pin(async move {
            let arguments = inner.wait_signal("ready").await?;
            let observed = time(&inner);
            assert_eq!(observed, time(&inner));
            AvroValue::from_serialize(&json!({"arguments":arguments,"time":observed}))
        }),
    )
    .into_json()
    .unwrap();
    assert!(ctx.take_commands().unwrap().is_empty());
    assert!(ctx.replay_now().is_err());
    output
}

#[test]
fn replay_now_signal_deliveries_keep_the_prior_value_on_cold_and_repeated_replay() {
    for last in ["2025-12-31T23:59:59.123456Z", SIGNAL_TIME] {
        let mut history = vec![start()];
        history.extend(signal(1, SIGNAL_TIME));
        history.extend(signal(2, last));
        let execute = || {
            let ctx = context(history.clone());
            let inner = ctx.clone();
            let result = ready(
                &ctx,
                Box::pin(async move {
                    assert_eq!(read(&inner), START);
                    assert_eq!(inner.wait_signal("ready").await?, vec![json!("delivery-1")]);
                    assert_eq!(read(&inner), START);
                    assert_eq!(read(&inner), read(&inner));
                    assert_eq!(inner.wait_signal("ready").await?, vec![json!("delivery-2")]);
                    AvroValue::from_serialize(&time(&inner))
                }),
            )
            .into_json()
            .unwrap();
            assert_eq!(ctx.state.lock().unwrap().command_cursor, 2);
            assert!(ctx.take_commands().unwrap().is_empty());
            assert!(ctx.replay_now().is_err());
            result
        };
        assert_eq!(execute(), json!(START));
        assert_eq!(execute(), execute());
    }
}

#[test]
fn replay_now_signal_future_and_buffered_rows_are_not_consumption() {
    let received = event(
        "SignalReceived",
        json!({"signal_name":"ready","signal_wait_id":"unconsumed","arguments":encode_typed_envelope(&AvroValue::String("buffered".into()),DEFAULT_CODEC).unwrap()}),
        "2099-01-01T00:00:00Z",
    );
    let mut buffered = signal(3, "2099-01-01T00:00:00Z").remove(1);
    buffered.payload.as_object_mut().unwrap().remove("sequence");
    buffered.payload["signal_wait_id"] = json!("signal-command:buffered");
    // Its outer history order must not become an authored wait sequence.
    buffered.raw.insert("sequence".into(), json!(1));
    let ctx = context(vec![start(), received.clone(), buffered.clone()]);
    let inner = ctx.clone();
    let mut future: WorkflowFuture = Box::pin(async move {
        inner.wait_signal("ready").await?;
        panic!("unapplied receipt is not a committed wait result")
    });
    assert!(Worker::poll_workflow_future(&ctx, &mut future)
        .unwrap()
        .is_pending());
    {
        let _guard = Guard::enter(&ctx);
        assert_eq!(read(&ctx), START);
    }
    assert_eq!(ctx.take_commands().unwrap()[0]["type"], "open_signal_wait");
    let mut history = vec![start(), received, buffered];
    history.extend(signal(1, SIGNAL_TIME));
    history.extend(signal(2, "2099-01-01T00:00:00Z"));
    let ctx = context(history);
    let inner = ctx.clone();
    let mut future: WorkflowFuture = Box::pin(async move {
        inner.wait_signal("ready").await?;
        assert_eq!(read(&inner), START);
        std::future::pending().await
    });
    assert!(Worker::poll_workflow_future(&ctx, &mut future)
        .unwrap()
        .is_pending());
    assert_eq!(ctx.state.lock().unwrap().command_cursor, 1);
    assert!(ctx.replay_now().is_err());
}

#[test]
fn replay_now_signal_identity_and_explicit_counter_are_required_without_changing_results() {
    for index in 0..2 {
        for replacement in [
            None,
            Some(Value::Null),
            Some(json!("")),
            Some(json!(17)),
            Some(json!("other-wait")),
        ] {
            let mut history = signal(1, SIGNAL_TIME);
            match replacement {
                Some(value) => {
                    history[index].payload["signal_wait_id"] = value;
                }
                None => {
                    history[index]
                        .payload
                        .as_object_mut()
                        .unwrap()
                        .remove("signal_wait_id");
                }
            }
            let output = observe(history);
            assert_eq!(output["arguments"], json!(["delivery-1"]));
            assert_eq!(output["time"], json!(START));
        }
        let mut history = signal(1, SIGNAL_TIME);
        history[index]
            .payload
            .as_object_mut()
            .unwrap()
            .remove("sequence");
        history[index].raw.insert("sequence".into(), json!(1));
        assert_eq!(observe(history)["time"], json!(START));
        let mut history = signal(1, SIGNAL_TIME);
        history[index].payload["workflow_sequence"] = json!(2);
        assert_eq!(observe(history)["time"], json!(START));
        let mut history = signal(1, SIGNAL_TIME);
        history[index]
            .payload
            .as_object_mut()
            .unwrap()
            .remove("signal_name");
        history[index]
            .raw
            .insert("signal_name".into(), json!("ready"));
        assert_eq!(observe(history)["time"], json!(START));
    }
}

#[test]
fn replay_now_signal_never_reads_applied_time_or_reuse() {
    for bad in [
        None,
        Some(Value::Null),
        Some(json!("invalid")),
        Some(json!(42)),
        Some(json!("2099-01-01T00:00:00Z")),
    ] {
        let mut history = vec![start()];
        history.extend(signal(1, SIGNAL_TIME));
        match bad {
            Some(value) => {
                history[2].raw.insert("recorded_at".into(), value);
            }
            None => {
                history[2].raw.remove("recorded_at");
            }
        }
        assert_eq!(observe(history)["time"], json!(START));
    }
    let mut history = signal(1, SIGNAL_TIME);
    history[1].payload["reused_recorded_at"] = json!("2025-12-01T00:00:00.123456Z");
    assert_eq!(observe(history.clone())["time"], json!(START));
    // Snapshot queries keep their existing rule for the final boundary.
    assert_eq!(
        crate::wire_time::format_micros(snapshot_time(&history, DEFAULT_CODEC).unwrap()),
        "2025-12-01T00:00:00.123456Z"
    );
    let output = observe(signal(1, SIGNAL_TIME));
    assert_eq!(output["arguments"], json!(["delivery-1"]));
    assert_eq!(output["time"], json!(START));
    // Without a prior value the clock stays unavailable.
    let ctx = context(signal(1, SIGNAL_TIME));
    let inner = ctx.clone();
    ready(
        &ctx,
        Box::pin(async move {
            inner.wait_signal("ready").await?;
            assert!(inner.replay_now().is_err());
            Ok(AvroValue::Null)
        }),
    );
}

/// .github#215: the Server records `SignalApplied` when the resuming task
/// completes, so a first execution (delivery on the task) and a replay of the
/// recorded `SignalApplied` both keep the value readable before the wait.
#[test]
fn replay_now_signal_first_run_equals_replay_of_the_applied_record() {
    const PRIOR: &str = "2026-01-01T00:00:01.250001Z";
    let mut prefix = vec![start()];
    prefix.extend(timer(1, PRIOR));
    let [opened, applied]: [HistoryEvent; 2] = signal(2, SIGNAL_TIME).try_into().unwrap();
    let received = event(
        "SignalReceived",
        json!({"signal_name":"ready","workflow_command_id":"signal-command-2",
            "arguments":applied.payload["value"].clone()}),
        "2026-01-01T00:00:04.000001Z",
    );
    let run = |history: Vec<HistoryEvent>, resume: bool| {
        let ctx = context(history);
        if resume {
            ctx.state.lock().unwrap().resume_signal = Some(ResumeSignal {
                signal_name: "ready".into(),
                arguments: SignalArguments {
                    values: vec![AvroValue::String("delivery-2".into())],
                    history_sequence: None,
                },
                wait_id: None,
            });
        }
        let inner = ctx.clone();
        let output = ready(
            &ctx,
            Box::pin(async move {
                inner.sleep(Duration::from_secs(1)).await?;
                let before = time(&inner);
                let arguments = inner.wait_signal("ready").await?;
                let after = time(&inner);
                assert_eq!(after, time(&inner));
                AvroValue::from_serialize(&json!([before, after, arguments]))
            }),
        )
        .into_json()
        .unwrap();
        assert!(ctx.take_commands().unwrap().is_empty());
        output
    };
    let expected = json!([PRIOR, PRIOR, ["delivery-2"]]);
    // First execution: the wait opened earlier, the delivery is on this task.
    let mut first = prefix.clone();
    first.push(opened.clone());
    assert_eq!(run(first.clone(), true), expected);
    // A delivery on the task before the wait opened.
    assert_eq!(run(prefix.clone(), true), expected);
    // Replay after the resuming task's completion wrote `SignalApplied`.
    let mut replayed = first;
    replayed.extend([received, applied]);
    assert_eq!(run(replayed.clone(), false), expected);
    assert_eq!(run(replayed.clone(), false), run(replayed, false));
}

#[test]
fn replay_now_signal_ambiguous_order_payload_and_invalid_timeout_are_unavailable() {
    let mut history = signal(1, SIGNAL_TIME);
    history.swap(0, 1);
    assert_eq!(observe(history)["time"], json!(START));
    for kind in ["TimerScheduled", "TimerFired", "TimerCancelled"] {
        let mut history = signal(1, SIGNAL_TIME);
        history.push(event(kind,json!({"sequence":1,"timer_kind":"signal_timeout","signal_wait_id":"wait-1","timer_id":"signal-timeout"}),"2099-01-01T00:00:00Z"));
        assert_eq!(observe(history)["time"], json!(START));
    }
    let mut history = signal(1, SIGNAL_TIME);
    history[0].payload["timeout_seconds"] = json!("5");
    assert_eq!(observe(history)["time"], json!(START));
    let mut history = signal(1, SIGNAL_TIME);
    history[1].payload.as_object_mut().unwrap().remove("value");
    let result = observe(history);
    assert_eq!(result["arguments"], json!([]));
    assert_eq!(result["time"], json!(START));
    for duplicate in [0, 1] {
        let mut history = signal(1, SIGNAL_TIME);
        history.push(history[duplicate].clone());
        assert!(
            WorkflowState::new(history, "clock-tests".into(), DEFAULT_CODEC.into(), None).is_err()
        );
    }
    let mut history = signal(1, SIGNAL_TIME);
    history[1].payload["signal_name"] = json!("different");
    assert!(WorkflowState::new(history, "clock-tests".into(), DEFAULT_CODEC.into(), None).is_err());
}

#[test]
fn replay_now_signal_task_resume_without_applied_record_keeps_the_prior_value() {
    for opened in [false, true] {
        let mut history = vec![start()];
        if opened {
            history.push(signal(1, SIGNAL_TIME).remove(0));
        }
        let ctx = context(history);
        ctx.state.lock().unwrap().resume_signal = Some(ResumeSignal {
            signal_name: "ready".into(),
            arguments: SignalArguments {
                values: vec![AvroValue::String("task-delivery".into())],
                history_sequence: None,
            },
            wait_id: None,
        });
        let inner = ctx.clone();
        ready(
            &ctx,
            Box::pin(async move {
                assert_eq!(
                    inner.wait_signal("ready").await?,
                    vec![json!("task-delivery")]
                );
                assert_eq!(read(&inner), START);
                Ok(AvroValue::Null)
            }),
        );
    }
}

#[test]
fn replay_now_signal_interleaved_error_polls_restore_the_outer_scope() {
    let outer = context(vec![start()]);
    let _guard = Guard::enter(&outer);
    let mut tasks = vec![];
    for expected in [SIGNAL_TIME, "2026-01-01T00:00:02.123456Z"] {
        let mut history = timer(1, expected);
        history.extend(signal(2, "2099-01-01T00:00:00Z"));
        let ctx = context(history);
        let inner = ctx.clone();
        let future: WorkflowFuture = Box::pin(async move {
            inner.sleep(Duration::from_secs(1)).await?;
            inner.wait_signal("ready").await?;
            assert_eq!(read(&inner), expected);
            tokio::task::yield_now().await;
            assert_eq!(read(&inner), expected);
            Err(Error::WorkerLoop("expected error after signal".into()))
        });
        tasks.push((ctx, future));
    }
    for (ctx, future) in &mut tasks {
        assert!(Worker::poll_workflow_future(ctx, future)
            .unwrap()
            .is_pending());
        assert!(ctx.replay_now().is_err());
        assert_eq!(read(&outer), START);
    }
    for (ctx, future) in &mut tasks {
        assert!(matches!(
            Worker::poll_workflow_future(ctx, future).unwrap(),
            Poll::Ready(Err(Error::WorkerLoop(_)))
        ));
        assert!(ctx.replay_now().is_err());
        assert_eq!(read(&outer), START);
    }
}

#[tokio::test]
async fn replay_now_signal_queries_keep_snapshot_rules_and_rebuild_the_prior_value() {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:8080").unwrap(), "clock-tests");
    worker.register_replayed_workflow(
        "signal-clock",
        || 0_u64,
        |ctx, _, _| async move {
            ctx.sleep(Duration::from_secs(1)).await?;
            ctx.wait_signal("ready").await?;
            ctx.wait_signal("ready").await?;
            Ok(Value::Null)
        },
    );
    worker.register_query("signal-clock", "snapshot", |ctx, _| async move {
        Ok(json!(ctx.replay_now()?.to_rfc3339_micros()))
    });
    worker.register_replayed_query::<u64, _, _>(
        "signal-clock",
        "reconstructed",
        |ctx, _, _| async move { Ok(json!(ctx.replay_now()?.to_rfc3339_micros())) },
    );
    const PRIOR: &str = "2026-01-01T00:00:01.250001Z";
    let mut history = vec![start()];
    history.extend(timer(1, PRIOR));
    history.extend(signal(2, SIGNAL_TIME));
    for (query, expected) in [("snapshot", SIGNAL_TIME), ("reconstructed", PRIOR)] {
        if query == "reconstructed" {
            history.push(signal(3, "2099-01-01T00:00:00Z").remove(0));
        }
        let task:QueryTask=serde_json::from_value(json!({"query_task_id":"signal-q","workflow_type":"signal-clock","query_name":query,"payload_codec":DEFAULT_CODEC,"history_events":history})).unwrap();
        assert_eq!(
            worker
                .execute_query_task(task)
                .await
                .unwrap()
                .into_json()
                .unwrap(),
            json!(expected),
            "{query}"
        );
    }
    assert!(snapshot_time(&history, DEFAULT_CODEC).is_none());
}

mod timed;
