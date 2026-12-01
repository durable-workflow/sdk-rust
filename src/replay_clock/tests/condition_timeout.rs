use super::*;

const FIRED: &str = "2026-01-01T00:00:05.654321Z";

fn options(seconds: u64) -> ConditionWaitOptions {
    ConditionWaitOptions::new("ready", "sha256:ready-v1").timeout(Duration::from_secs(seconds))
}

fn timeout(sequence: u64, ordinal: u64, seconds: u64, time: &str) -> Vec<HistoryEvent> {
    let mut payload = json!({"sequence":sequence,"condition_wait_id":format!("wait-{sequence}"),"condition_wait_occurrence_id":format!("rust:condition-wait:{ordinal}"),"condition_key":"ready","condition_definition_fingerprint":"sha256:ready-v1","timeout_seconds":seconds});
    let opened = event("ConditionWaitOpened", payload.clone(), START);
    payload.as_object_mut().unwrap().remove("timeout_seconds");
    payload["timer_id"] = json!(format!("timeout-{sequence}"));
    payload["timer_kind"] = json!("condition_timeout");
    payload["delay_seconds"] = json!(seconds);
    payload["fire_at"] = json!("2026-01-01T00:00:30Z");
    let scheduled = event("TimerScheduled", payload.clone(), START);
    if seconds == 0 {
        payload.as_object_mut().unwrap().remove("fire_at");
    }
    payload["fired_at"] = json!("2099-01-01T00:00:00Z");
    vec![opened, scheduled, event("TimerFired", payload, time)]
}

fn observe(history: Vec<HistoryEvent>, seconds: u64) -> Value {
    let ctx = context(history);
    let inner = ctx.clone();
    let output = ready(
        &ctx,
        Box::pin(async move {
            let result = inner
                .wait_condition(options(seconds), || {
                    panic!("persisted timeout must not evaluate a predicate")
                })
                .await?;
            assert_eq!(result, ConditionWaitResult::TimedOut);
            let time = inner.replay_now().ok();
            assert_eq!(time, inner.replay_now().ok());
            AvroValue::from_serialize(&json!(
                time.map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
            ))
        }),
    )
    .into_json()
    .unwrap();
    assert!(ctx.take_commands().unwrap().is_empty());
    assert!(ctx.replay_now().is_err());
    output
}

#[test]
fn replay_now_condition_fired_only_consumes_exact_event_with_cold_equal_and_backward_time() {
    for seconds in [0, 30] {
        for time in [START, FIRED, "2025-12-31T23:59:59.123456Z"] {
            let mut history = vec![start()];
            history.extend(timeout(1, 0, seconds, time));
            assert_eq!(observe(history.clone(), seconds), json!(time));
            assert_eq!(observe(history.clone(), seconds), observe(history, seconds));
        }
    }
}

#[test]
fn replay_now_condition_timeout_ignores_payload_reuse_deadline_and_unconsumed_future_times() {
    let mut history = timeout(1, 0, 30, FIRED);
    history[2].payload["reused_recorded_at"] = json!("2099-01-01T00:00:00Z");
    history[2]
        .raw
        .insert("timestamp".into(), json!("2099-01-01T00:00:00Z"));
    history.extend(timeout(2, 1, 30, "2099-01-01T00:00:00Z"));
    assert_eq!(observe(history, 30), json!(FIRED));
    for time in [None, Some(Value::Null), Some(json!("bad")), Some(json!(42))] {
        let mut history = timeout(1, 0, 30, FIRED);
        let absent = time.is_none();
        match time {
            Some(value) => {
                history[2].raw.insert("recorded_at".into(), value);
            }
            None => {
                history[2].raw.remove("recorded_at");
            }
        }
        history[2].raw.insert("created_at".into(), json!(FIRED));
        assert!(observe(history.clone(), 30).is_null());
        // Only an absent `recorded_at` takes the public history's `timestamp`.
        history[2].raw.insert("timestamp".into(), json!(FIRED));
        if absent {
            assert_eq!(observe(history, 30), json!(FIRED));
        } else {
            assert!(observe(history, 30).is_null());
        }
    }
}

#[test]
fn replay_now_condition_timeout_requires_matching_native_definition_and_explicit_counters() {
    let original = timeout(1, 0, 30, FIRED);
    for index in [1, 2] {
        for field in [
            "condition_wait_occurrence_id",
            "condition_key",
            "condition_definition_fingerprint",
        ] {
            for replacement in [None, Some(json!("foreign")), Some(Value::Null)] {
                let mut history = original.clone();
                let omitted = replacement.is_none();
                match replacement {
                    Some(value) => {
                        history[index].payload[field] = value;
                    }
                    None => {
                        history[index]
                            .payload
                            .as_object_mut()
                            .unwrap()
                            .remove(field);
                    }
                }
                // Native timer rows need not repeat the wait's definition;
                // one they carry must match it.
                if omitted {
                    assert_eq!(observe(history, 30), json!(FIRED));
                } else {
                    assert!(observe(history, 30).is_null());
                }
            }
        }
        for sequence in [json!("1"), json!(2)] {
            let mut history = original.clone();
            history[index].payload["sequence"] = sequence;
            assert!(observe(history, 30).is_null());
        }
        let mut history = original.clone();
        history[index].payload["workflow_sequence"] = json!(2);
        assert!(observe(history, 30).is_null());
    }
    let mut history = original;
    history[0].payload["sequence"] = json!("1");
    assert!(observe(history, 30).is_null());
}

#[test]
fn replay_now_condition_timeout_preserves_legacy_timer_identity_and_duplicate_refusals() {
    for mutation in ["duplicate", "timer_id", "delay"] {
        let mut history = timeout(1, 0, 30, FIRED);
        match mutation {
            "duplicate" => history.push(history[2].clone()),
            "timer_id" => history[2].payload["timer_id"] = json!("foreign"),
            "delay" => history[2].payload["delay_seconds"] = json!(31),
            _ => unreachable!(),
        }
        assert!(matches!(
            WorkflowState::new(history, "clock-tests".into(), DEFAULT_CODEC.into(), None),
            Err(Error::NonDeterministicReplay(_))
        ));
    }
}

#[test]
fn replay_now_condition_timeout_refuses_cancelled_aliased_and_out_of_order_evidence() {
    let original = timeout(1, 0, 30, FIRED);
    let mut history = original.clone();
    let mut cancel = history[2].clone();
    cancel.event_type = "TimerCancelled".into();
    history.push(cancel);
    assert!(observe(history, 30).is_null());
    let mut history = original.clone();
    let mut alias = history[2].clone();
    alias.payload["condition_wait_id"] = json!("foreign");
    history.push(alias);
    assert!(observe(history, 30).is_null());
    let mut history = original.clone();
    history.swap(1, 2);
    assert!(observe(history, 30).is_null());
    let mut history = original;
    let mut other = history[0].clone();
    other.payload["sequence"] = json!(2);
    other.payload["condition_wait_occurrence_id"] = json!("rust:condition-wait:1");
    history.push(other);
    assert!(observe(history, 30).is_null());
}

#[test]
fn replay_now_condition_timeout_uses_final_physical_wait_not_an_orphaned_early_timeout() {
    let first = timeout(1, 0, 30, "2099-01-01T00:00:00Z");
    let second = timeout(2, 0, 20, FIRED);
    let history = vec![
        first[0].clone(),
        first[1].clone(),
        second[0].clone(),
        first[2].clone(),
        second[1].clone(),
        second[2].clone(),
    ];
    assert_eq!(observe(history.clone(), 30), json!(FIRED));
    let ctx = context(history[..4].to_vec());
    let inner = ctx.clone();
    let mut future: WorkflowFuture = Box::pin(async move {
        inner.wait_condition(options(30), || Ok(false)).await?;
        Ok(AvroValue::Null)
    });
    assert!(Worker::poll_workflow_future(&ctx, &mut future)
        .unwrap()
        .is_pending());
    let _guard = Guard::enter(&ctx);
    assert!(ctx.replay_now().is_err());
}

#[test]
fn replay_now_condition_timeout_group_stays_unavailable_after_actual_consumption() {
    let mut history = timeout(1, 0, 30, FIRED);
    for event in &mut history {
        crate::apply_parallel_group_path(
            event.payload.as_object_mut().unwrap(),
            &[crate::parallel_group_entry(1, 1, 0, "condition")],
        );
    }
    let ctx = context(history);
    let inner = ctx.clone();
    ready(
        &ctx,
        Box::pin(async move {
            inner
                .parallel(vec![crate::ParallelOperation::condition(
                    options(30),
                    || Ok(false),
                )])
                .await?;
            assert!(inner.replay_now().is_err());
            Ok(AvroValue::Null)
        }),
    );
}

#[tokio::test]
async fn replay_now_condition_fired_only_does_not_grant_snapshot_or_reconstructed_query_time() {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:8080").unwrap(), "clock-tests");
    worker.register_replayed_workflow(
        "timeout-clock",
        || 0_u64,
        |ctx, _, _| async move {
            ctx.wait_condition(options(30), || Ok(false)).await?;
            assert!(ctx.replay_now().is_err());
            Ok(Value::Null)
        },
    );
    worker.register_query("timeout-clock", "snapshot", |ctx, _| async move {
        Ok(json!(ctx.replay_now().is_err()))
    });
    worker.register_replayed_query::<u64, _, _>(
        "timeout-clock",
        "reconstructed",
        |ctx, _, _| async move { Ok(json!(ctx.replay_now().is_err())) },
    );
    for query in ["snapshot", "reconstructed"] {
        let task:QueryTask=serde_json::from_value(json!({"query_task_id":"timeout-q","workflow_type":"timeout-clock","query_name":query,"payload_codec":DEFAULT_CODEC,"history_events":timeout(1,0,30,FIRED)})).unwrap();
        assert_eq!(
            worker
                .execute_query_task(task)
                .await
                .unwrap()
                .into_json()
                .unwrap(),
            json!(true)
        );
    }
    assert_eq!(observe(timeout(1, 0, 30, FIRED), 30), json!(FIRED));
}

/// Rule T: Native records only the condition-timeout fire, before the resuming
/// workflow task, so the first execution and every replay read that row.
#[test]
fn replay_now_condition_timeout_reads_the_fire_on_first_run_and_replay() {
    for prior in [false, true] {
        let mut history = vec![start()];
        if prior {
            history.extend(timer(1, "2026-01-01T00:00:01.5Z"));
        }
        let sequence = history.len() as u64 / 2 + 1;
        history.extend(timeout(sequence, 0, 30, FIRED));
        let run = || {
            let ctx = context(history.clone());
            let inner = ctx.clone();
            ready(
                &ctx,
                Box::pin(async move {
                    if prior {
                        inner.sleep(Duration::from_secs(1)).await?;
                    }
                    let result = inner.wait_condition(options(30), || Ok(false)).await?;
                    assert_eq!(result, ConditionWaitResult::TimedOut);
                    AvroValue::from_serialize(&read(&inner))
                }),
            )
            .into_json()
            .unwrap()
        };
        assert_eq!(run(), json!(FIRED));
        assert_eq!(run(), run());
    }
}

/// Rule K: the SDK writes an ordered-input timeout when the resuming task
/// completes, so neither execution can read a new time for it.
#[test]
fn replay_now_ordered_input_condition_timeout_keeps_the_prior_value() {
    let mut identity = json!({"sequence":2,"condition_wait_id":"wait-2",
        "condition_wait_occurrence_id":"rust:condition-wait:0","condition_key":"ready",
        "condition_definition_fingerprint":"sha256:ready-v1",
        "condition_wait_input_order":"durable_receipt_order"});
    let mut opened = identity.clone();
    opened["timeout_seconds"] = json!(30);
    let mut timer_payload = identity.clone();
    timer_payload["timer_kind"] = json!("condition_timeout");
    timer_payload["timer_id"] = json!("timeout-2");
    timer_payload["delay_seconds"] = json!(30);
    let numbered = |sequence: u64, kind: &str, payload: Value, time: &str| {
        let mut event = event(kind, payload, time);
        event.raw.insert("sequence".into(), json!(sequence));
        event
    };
    let mut prefix = vec![numbered(
        1,
        "WorkflowStarted",
        json!({"recovery_kind":"redrive","replayed_started_at":START}),
        "2026-02-01T00:00:00Z",
    )];
    for (offset, step) in timer(1, "2026-01-01T00:00:01.5Z").into_iter().enumerate() {
        prefix.push(numbered(
            2 + offset as u64,
            &step.event_type.clone(),
            step.payload,
            "2026-01-01T00:00:01.5Z",
        ));
    }
    let mut first = prefix.clone();
    first.push(numbered(4, "ConditionWaitOpened", opened, START));
    first.push(numbered(5, "TimerScheduled", timer_payload.clone(), START));
    first.push(numbered(6, "TimerFired", timer_payload, FIRED));
    identity["timeout_seconds"] = json!(30);
    identity["timer_fired_sequence"] = json!(6);
    identity["timer_id"] = json!("timeout-2");
    let mut replayed = first.clone();
    replayed.push(numbered(
        7,
        "ConditionWaitTimedOut",
        identity,
        "2026-01-01T00:00:06.000001Z",
    ));
    let run = |history: Vec<HistoryEvent>, live: bool| {
        let ctx = context(history);
        {
            let mut state = ctx.state.lock().unwrap();
            state.condition_input_order_supported = true;
            state.condition_wait_pending_input_sequence = Some(None);
        }
        let inner = ctx.clone();
        let output = ready(
            &ctx,
            Box::pin(async move {
                inner.sleep(Duration::from_secs(1)).await?;
                let before = read(&inner);
                let result = inner.wait_condition(options(30), || Ok(false)).await?;
                assert_eq!(result, ConditionWaitResult::TimedOut);
                assert_eq!(read(&inner), before);
                AvroValue::from_serialize(&read(&inner))
            }),
        )
        .into_json()
        .unwrap();
        let commands = ctx.take_commands().unwrap();
        assert_eq!(commands.len(), usize::from(live), "{commands:?}");
        if live {
            assert_eq!(commands[0]["type"], "resolve_condition_wait");
            assert_eq!(commands[0]["satisfied"], false);
        }
        output
    };
    assert_eq!(run(first, true), json!("2026-01-01T00:00:01.500000Z"));
    assert_eq!(
        run(replayed.clone(), false),
        json!("2026-01-01T00:00:01.500000Z")
    );
    assert_eq!(run(replayed.clone(), false), run(replayed, false));
}

#[test]
fn replay_now_condition_reopen_chain_ending_in_timeout_reads_the_terminal_fire() {
    let first = timeout(2, 0, 30, "2099-01-01T00:00:00Z");
    let second = timeout(3, 0, 20, FIRED);
    let mut history = vec![start()];
    history.extend(timer(1, "2026-01-01T00:00:01.5Z"));
    history.extend([
        first[0].clone(),
        first[1].clone(),
        second[0].clone(),
        first[2].clone(),
        second[1].clone(),
        second[2].clone(),
    ]);
    let ctx = context(history);
    let inner = ctx.clone();
    let output = ready(
        &ctx,
        Box::pin(async move {
            inner.sleep(Duration::from_secs(1)).await?;
            let result = inner.wait_condition(options(30), || Ok(false)).await?;
            assert_eq!(result, ConditionWaitResult::TimedOut);
            AvroValue::from_serialize(&read(&inner))
        }),
    )
    .into_json()
    .unwrap();
    assert_eq!(output, json!(FIRED));
}

/// The ordinary Native shape: timer rows carry the wait ID, counter, timer ID,
/// kind and delay, but not the wait's key, fingerprint or occurrence.
#[test]
fn replay_now_condition_timeout_reads_a_native_fire_without_definition_fields() {
    let mut history = vec![start()];
    history.extend(timeout(1, 0, 30, FIRED));
    for event in &mut history[2..] {
        let payload = event.payload.as_object_mut().unwrap();
        for field in [
            "condition_wait_occurrence_id",
            "condition_key",
            "condition_definition_fingerprint",
            "fire_at",
            "fired_at",
        ] {
            payload.remove(field);
        }
    }
    assert_eq!(observe(history.clone(), 30), json!(FIRED));
    let mut resolution = history[1].clone();
    resolution.event_type = "ConditionWaitTimedOut".into();
    resolution.raw.insert("recorded_at".into(), json!(FIRED));
    history.push(resolution);
    assert_eq!(observe(history.clone(), 30), json!(FIRED));
    history[4]
        .raw
        .insert("recorded_at".into(), json!("2026-01-01T00:00:05.654322Z"));
    assert_eq!(observe(history, 30), json!(START));
}
