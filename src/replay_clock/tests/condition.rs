//! Scalar condition results and the replay clock (.github#215 rule S): a
//! satisfied wait keeps the value readable before it, on the first execution
//! (live predicate re-evaluation) and on every replay of the recorded result.
use super::*;

const RESOLVED: &str = "2026-01-01T00:00:05.654321Z";
const STEP: &str = "2026-01-01T00:00:01.250001Z";
const RUN: &str = "condition-clock-run";
const ENTRY: &str = "2026-01-01T00:00:00.500001Z";

fn identity(sequence: u64, ordinal: u64) -> Value {
    json!({"sequence":sequence,"condition_wait_id":format!("wait-{sequence}"),
        "condition_wait_occurrence_id":format!("rust:condition-wait:{ordinal}"),
        "condition_key":"ready","condition_definition_fingerprint":"sha256:ready-v1"})
}

fn condition(sequence: u64, ordinal: u64, timed_out: bool, time: &str) -> Vec<HistoryEvent> {
    let mut payload = identity(sequence, ordinal);
    if timed_out {
        payload["timeout_seconds"] = json!(30);
    }
    vec![
        event("ConditionWaitOpened", payload.clone(), START),
        event(
            if timed_out {
                "ConditionWaitTimedOut"
            } else {
                "ConditionWaitSatisfied"
            },
            payload,
            time,
        ),
    ]
}

fn options(timed_out: bool) -> ConditionWaitOptions {
    let options = ConditionWaitOptions::new("ready", "sha256:ready-v1");
    if timed_out {
        options.timeout(Duration::from_secs(30))
    } else {
        options
    }
}

fn observe(history: Vec<HistoryEvent>, timed_out: bool) -> Value {
    let ctx = context(history);
    let inner = ctx.clone();
    let result = ready(&ctx, Box::pin(async move {
        let result = inner.wait_condition(options(timed_out), || panic!("persisted outcome must not evaluate a predicate")).await?;
        AvroValue::from_serialize(&json!({"result":format!("{result:?}"),"time":inner.replay_now().ok().map(|t|t.to_rfc3339_opts(chrono::SecondsFormat::Micros,true))}))
    })).into_json().unwrap();
    assert!(ctx.take_commands().unwrap().is_empty());
    assert!(ctx.replay_now().is_err());
    result
}

fn text(time: Result<DateTime<Utc>>) -> Option<String> {
    time.ok()
        .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
}

/// The durable step, if any, whose value the wait must keep.
#[derive(Clone, Copy, Debug)]
enum Prior {
    EntryCarrier,
    RedriveEntry,
    Timer,
    Activity,
    Unavailable,
}

impl Prior {
    const ALL: [Self; 5] = [
        Self::EntryCarrier,
        Self::RedriveEntry,
        Self::Timer,
        Self::Activity,
        Self::Unavailable,
    ];

    fn history(self) -> Vec<HistoryEvent> {
        let ordinary = event(
            "WorkflowStarted",
            json!({"workflow_run_id":RUN}),
            "2026-01-01T00:00:00.9Z",
        );
        match self {
            Self::EntryCarrier | Self::Unavailable => vec![ordinary],
            Self::RedriveEntry => vec![start()],
            Self::Timer => {
                let mut history = vec![ordinary];
                history.extend(timer(1, STEP));
                history
            }
            Self::Activity => {
                let result =
                    encode_typed_envelope(&AvroValue::String("done".into()), DEFAULT_CODEC)
                        .unwrap();
                vec![
                    ordinary,
                    event(
                        "ActivityCompleted",
                        json!({"sequence":1,"activity_type":"a","result":result}),
                        STEP,
                    ),
                ]
            }
        }
    }

    fn expected(self) -> Option<&'static str> {
        match self {
            Self::EntryCarrier => Some(ENTRY),
            Self::RedriveEntry => Some(START),
            Self::Timer | Self::Activity => Some(STEP),
            Self::Unavailable => None,
        }
    }

    fn next_sequence(self) -> u64 {
        match self {
            Self::Timer | Self::Activity => 2,
            _ => 1,
        }
    }

    fn context(self, history: Vec<HistoryEvent>) -> WorkflowContext {
        let ctx = context(history);
        if matches!(self, Self::EntryCarrier) {
            let task = json!({"run_id":RUN,"replay_clock":{
                "schema":"durable-workflow.worker-replay-clock/v1","workflow_run_id":RUN,
                "started_at":ENTRY,"source":"run_started_at"}});
            ctx.state.lock().unwrap().adopt_replay_entry(entry(&task));
        }
        ctx
    }
}

/// Run `before -> wait_condition -> after` and return both reads.
fn satisfied_reads(prior: Prior, history: Vec<HistoryEvent>) -> (Option<String>, Option<String>) {
    let ctx = prior.context(history);
    let inner = ctx.clone();
    let predicate = ctx.clone();
    let output = ready(
        &ctx,
        Box::pin(async move {
            match prior {
                Prior::Timer => inner.sleep(Duration::from_secs(1)).await?,
                Prior::Activity => {
                    inner.activity("a", json!([])).await?;
                }
                _ => {}
            }
            let before = text(inner.replay_now());
            let result = inner
                .wait_condition(options(false), move || {
                    assert!(predicate.replay_now().is_err());
                    Ok(!predicate.signals("ready")?.is_empty())
                })
                .await?;
            assert_eq!(result, ConditionWaitResult::Satisfied);
            let after = text(inner.replay_now());
            assert_eq!(after, text(inner.replay_now()));
            AvroValue::from_serialize(&json!([before, after]))
        }),
    )
    .into_json()
    .unwrap();
    assert!(ctx.take_commands().unwrap().is_empty());
    serde_json::from_value(output).unwrap()
}

#[test]
fn replay_now_satisfied_condition_keeps_the_prior_value_on_first_run_and_replay() {
    for prior in Prior::ALL {
        let expected = prior.expected().map(str::to_owned);
        let sequence = prior.next_sequence();
        let mut live = prior.history();
        live.push(event("ConditionWaitOpened", identity(sequence, 0), START));
        let arguments = crate::encode_value_envelope(&json!(["go"]), DEFAULT_CODEC).unwrap();
        live.push(event(
            "SignalReceived",
            json!({"workflow_sequence":sequence,"signal_name":"ready","arguments":arguments}),
            "2026-01-01T00:00:04.1Z",
        ));
        // Native writes the resolution later, when the resuming task completes.
        let mut replayed = live.clone();
        replayed.push(event(
            "ConditionWaitSatisfied",
            identity(sequence, 0),
            RESOLVED,
        ));
        let first = satisfied_reads(prior, live);
        let replay = satisfied_reads(prior, replayed.clone());
        assert_eq!(first, (expected.clone(), expected.clone()), "{prior:?}");
        assert_eq!(replay, first, "{prior:?}");
        assert_eq!(satisfied_reads(prior, replayed), replay, "{prior:?}");

        // An immediately true predicate opens no wait and keeps the value too.
        let immediate = satisfied_reads(prior, {
            let mut history = prior.history();
            history.push(event(
                "SignalReceived",
                json!({"signal_name":"ready","arguments":arguments}),
                "2026-01-01T00:00:04.1Z",
            ));
            history
        });
        assert_eq!(immediate, (expected.clone(), expected), "{prior:?}");
    }
}

#[test]
fn replay_now_satisfied_condition_never_reads_or_validates_its_resolution_time() {
    for value in [
        None,
        Some(Value::Null),
        Some(json!("invalid")),
        Some(json!(42)),
        Some(json!("2099-01-01T00:00:00Z")),
    ] {
        let mut history = vec![start()];
        history.extend(condition(1, 0, false, RESOLVED));
        match value {
            Some(value) => {
                history[2].raw.insert("recorded_at".into(), value);
            }
            None => {
                history[2].raw.remove("recorded_at");
            }
        }
        history[2]
            .raw
            .insert("timestamp".into(), json!("2099-01-01T00:00:00Z"));
        history[2].payload["reused_recorded_at"] = json!("2099-01-01T00:00:00Z");
        assert_eq!(observe(history, false)["time"], json!(START));
    }
    // Incomplete identity or counters cannot supply time either; the prior
    // value is kept rather than replaced.
    for index in [1, 2] {
        let mut history = vec![start()];
        history.extend(condition(1, 0, false, RESOLVED));
        history[index].payload["workflow_sequence"] = json!(2);
        assert_eq!(observe(history, false)["time"], json!(START));
    }
    for field in ["condition_key", "condition_definition_fingerprint"] {
        let mut history = vec![start()];
        history.extend(condition(1, 0, false, RESOLVED));
        history[2].payload.as_object_mut().unwrap().remove(field);
        assert_eq!(observe(history, false)["time"], json!(START));
    }
}

#[test]
fn replay_now_satisfied_condition_keeps_an_unavailable_value_unavailable() {
    let output = observe(condition(1, 0, false, RESOLVED), false);
    assert_eq!(output["result"], json!("Satisfied"));
    assert!(output["time"].is_null());
}

#[test]
fn replay_now_condition_timeout_without_timer_evidence_is_unavailable() {
    // Rule U: a resolution alone is not a condition-timeout fire.
    for time in [RESOLVED, START] {
        let mut history = vec![start()];
        history.extend(condition(1, 0, true, time));
        let output = observe(history, true);
        assert_eq!(output["result"], json!("TimedOut"));
        assert!(output["time"].is_null());
    }
}

#[test]
fn replay_now_core_condition_timeout_reads_only_an_equal_fire_time() {
    const FIRED: &str = "2026-01-01T00:00:02.999999Z";
    let timer = |kind: &str, time: &str| {
        let mut payload = identity(1, 0);
        payload["timer_kind"] = json!("condition_timeout");
        payload["timer_id"] = json!("timeout-1");
        payload["delay_seconds"] = json!(30);
        event(kind, payload, time)
    };
    for (resolution, expected) in [
        (FIRED, FIRED),
        ("2026-01-01T00:00:03.000000Z", START),
        ("2026-01-01T00:00:02.999998Z", START),
    ] {
        let resolved = condition(1, 0, true, resolution);
        let history = vec![
            start(),
            resolved[0].clone(),
            timer("TimerScheduled", START),
            timer("TimerFired", FIRED),
            resolved[1].clone(),
        ];
        assert_eq!(observe(history.clone(), true)["time"], json!(expected));
        // Snapshot queries keep their existing resolution-time rule.
        assert_eq!(
            text(snapshot_time(&history, DEFAULT_CODEC).ok_or(Error::ReplayClockUnavailable)),
            Some(resolution.to_owned())
        );
        // The first execution saw the fire without Core's resolution.
        assert_eq!(observe(history[..4].to_vec(), true)["time"], json!(FIRED));
    }
    // A resolution that does not match the fired wait cannot be correlated.
    let mut history = vec![start()];
    let resolved = condition(1, 0, true, FIRED);
    history.extend([
        resolved[0].clone(),
        timer("TimerScheduled", START),
        timer("TimerFired", FIRED),
        resolved[1].clone(),
    ]);
    history[4].payload["workflow_sequence"] = json!(2);
    assert!(observe(history, true)["time"].is_null());
}

#[test]
fn replay_now_condition_invalid_identity_and_duplicate_results_keep_legacy_refusal() {
    for field in [
        "condition_wait_id",
        "condition_wait_occurrence_id",
        "condition_key",
        "condition_definition_fingerprint",
    ] {
        let mut history = condition(1, 0, false, RESOLVED);
        history[1].payload[field] = json!("foreign");
        assert!(
            WorkflowState::new(history, "clock-tests".into(), DEFAULT_CODEC.into(), None).is_err()
        );
    }
    let mut history = condition(1, 0, false, RESOLVED);
    history.push(history[1].clone());
    assert!(WorkflowState::new(history, "clock-tests".into(), DEFAULT_CODEC.into(), None).is_err());
    let mut history = vec![start()];
    history.extend(condition(1, 0, false, RESOLVED));
    history.swap(1, 2);
    assert_eq!(observe(history, false)["time"], json!(START));
}

#[test]
fn replay_now_condition_reopen_chain_ending_satisfied_keeps_the_prior_value() {
    let mut history = vec![start()];
    history.extend(timer(1, STEP));
    history.push(event("ConditionWaitOpened", identity(2, 0), START));
    history.extend(condition(3, 0, false, RESOLVED));
    let ctx = context(history.clone());
    let inner = ctx.clone();
    let output = ready(
        &ctx,
        Box::pin(async move {
            inner.sleep(Duration::from_secs(1)).await?;
            inner.wait_condition(options(false), || Ok(false)).await?;
            AvroValue::from_serialize(&text(inner.replay_now()))
        }),
    )
    .into_json()
    .unwrap();
    assert_eq!(output, json!(STEP));

    // An orphaned earlier timeout fire in the chain does not move the clock.
    let mut first = identity(1, 0);
    first["timeout_seconds"] = json!(30);
    let mut timer = identity(1, 0);
    timer["timer_kind"] = json!("condition_timeout");
    timer["timer_id"] = json!("timeout-1");
    timer["delay_seconds"] = json!(30);
    let mut second = identity(2, 0);
    second["timeout_seconds"] = json!(20);
    let history = vec![
        start(),
        event("ConditionWaitOpened", first, START),
        event("TimerScheduled", timer.clone(), START),
        event("ConditionWaitOpened", second.clone(), START),
        event("TimerFired", timer, "2099-01-01T00:00:00Z"),
        event("ConditionWaitSatisfied", second, RESOLVED),
    ];
    let ctx = context(history);
    let inner = ctx.clone();
    let output = ready(
        &ctx,
        Box::pin(async move {
            let result = inner.wait_condition(options(true), || Ok(false)).await?;
            assert_eq!(result, ConditionWaitResult::Satisfied);
            AvroValue::from_serialize(&text(inner.replay_now()))
        }),
    )
    .into_json()
    .unwrap();
    assert_eq!(output, json!(START));
}

#[test]
fn replay_now_condition_pending_predicate_and_inline_paths_keep_the_prior_prefix() {
    let mut history = vec![start()];
    history.push(condition(1, 0, false, RESOLVED).remove(0));
    let ctx = context(history);
    let inner = ctx.clone();
    let predicate = ctx.clone();
    let mut future: WorkflowFuture = Box::pin(async move {
        inner
            .wait_condition(options(false), move || {
                assert!(predicate.replay_now().is_err());
                Ok(false)
            })
            .await?;
        panic!("an open condition without a result is pending")
    });
    assert!(Worker::poll_workflow_future(&ctx, &mut future)
        .unwrap()
        .is_pending());
    let _guard = Guard::enter(&ctx);
    assert_eq!(read(&ctx), START);
    drop(_guard);
    for zero in [false, true] {
        let ctx = context(vec![start()]);
        let inner = ctx.clone();
        let predicate = ctx.clone();
        ready(
            &ctx,
            Box::pin(async move {
                let options = if zero {
                    options(false).timeout(Duration::ZERO)
                } else {
                    options(false)
                };
                inner
                    .wait_condition(options, move || {
                        assert!(predicate.replay_now().is_err());
                        Ok(!zero)
                    })
                    .await?;
                assert_eq!(
                    read(&inner),
                    START,
                    "a local result supplies no new committed boundary"
                );
                Ok(AvroValue::Null)
            }),
        );
        assert!(ctx.take_commands().unwrap().is_empty());
    }
}

#[test]
fn replay_now_grouped_condition_remains_unavailable_after_actual_result() {
    let mut history = vec![start()];
    let mut recorded = condition(1, 0, false, RESOLVED);
    for event in &mut recorded {
        crate::apply_parallel_group_path(
            event.payload.as_object_mut().unwrap(),
            &[crate::parallel_group_entry(1, 1, 0, "condition")],
        );
    }
    history.extend(recorded);
    let ctx = context(history);
    let inner = ctx.clone();
    ready(
        &ctx,
        Box::pin(async move {
            inner
                .parallel(vec![crate::ParallelOperation::condition(
                    options(false),
                    || Ok(false),
                )])
                .await?;
            assert!(inner.replay_now().is_err());
            Ok(AvroValue::Null)
        }),
    );
    assert!(ctx.take_commands().unwrap().is_empty());
}

#[tokio::test]
async fn replay_now_condition_queries_keep_snapshot_rules_and_rebuild_the_prior_value() {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:8080").unwrap(), "clock-tests");
    worker.register_replayed_workflow(
        "condition-clock",
        || 0_u64,
        |ctx, _, _| async move {
            ctx.sleep(Duration::from_secs(1)).await?;
            ctx.wait_condition(options(false), || Ok(false)).await?;
            ctx.sleep(Duration::from_secs(1)).await?;
            Ok(Value::Null)
        },
    );
    worker.register_query("condition-clock", "snapshot", |ctx, _| async move {
        Ok(json!(ctx
            .replay_now()?
            .to_rfc3339_opts(chrono::SecondsFormat::Micros, true)))
    });
    worker.register_replayed_query::<u64, _, _>(
        "condition-clock",
        "reconstructed",
        |ctx, _, _| async move {
            Ok(json!(ctx
                .replay_now()?
                .to_rfc3339_opts(chrono::SecondsFormat::Micros, true)))
        },
    );
    let mut history = vec![start()];
    history.extend(timer(1, STEP));
    history.extend(condition(2, 0, false, RESOLVED));
    for (query, expected) in [("snapshot", RESOLVED), ("reconstructed", STEP)] {
        if query == "reconstructed" {
            history.push(event(
                "TimerScheduled",
                json!({"sequence":3,"timer_id":"future-timer","delay_seconds":1}),
                "2099-01-01T00:00:00Z",
            ));
        }
        let task: QueryTask = serde_json::from_value(json!({"query_task_id":"condition-q","workflow_type":"condition-clock","query_name":query,"payload_codec":DEFAULT_CODEC,"history_events":history})).unwrap();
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
