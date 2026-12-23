//! The condition wait resolution clock (.github#525): a confirmed marked wait
//! reads the task's candidate on the first execution and the recorded object
//! on replay. An absent object keeps the prior value.
use super::*;
use crate::replay_clock::resolution::{
    self, read_claim, CAPABILITY, POLICY, POLICY_FIELD, WAIT_ID,
};

const ENTRY: &str = "2026-01-01T00:00:00.500001Z";
const OPENED: &str = "2026-01-01T00:00:01.000000Z";
const RESOLVED: &str = "2026-01-01T00:00:04.123457Z";
const WAIT: &str = "wait-1";

fn sequenced(kind: &str, payload: Value, time: &str, sequence: u64) -> HistoryEvent {
    let mut event = event(kind, payload, time);
    event.raw.insert("sequence".into(), json!(sequence));
    event
}

fn identity(marked: bool) -> Value {
    let mut payload = json!({"sequence":1,"condition_wait_id":WAIT,
        "condition_wait_occurrence_id":"rust:condition-wait:0",
        "condition_key":"ready","condition_definition_fingerprint":"sha256:ready-v1"});
    if marked {
        payload[POLICY_FIELD] = json!(POLICY);
    }
    payload
}

fn clock(resolved_at: &str) -> Value {
    json!({"schema":"durable-workflow.condition-wait-resolution-clock/v1","resolved_at":resolved_at})
}

/// The history a signal-resumed task replays: the run, the marked opening
/// and the signal that wakes it.
fn live(marked: bool) -> Vec<HistoryEvent> {
    let arguments = crate::encode_value_envelope(&json!(["go"]), DEFAULT_CODEC).unwrap();
    vec![
        sequenced(
            "WorkflowStarted",
            json!({"workflow_run_id":RUN}),
            "2026-01-01T00:00:00.9Z",
            1,
        ),
        sequenced("ConditionWaitOpened", identity(marked), OPENED, 2),
        sequenced(
            "SignalReceived",
            json!({"workflow_sequence":1,"signal_name":"ready","arguments":arguments}),
            "2026-01-01T00:00:04.0Z",
            3,
        ),
    ]
}

/// The same history after the Server recorded the satisfaction.
fn replayed(marked: bool, recorded: Option<Value>) -> Vec<HistoryEvent> {
    let mut history = live(marked);
    let mut payload = identity(marked);
    if let Some(recorded) = recorded {
        payload["condition_wait_resolution_clock"] = recorded;
    }
    history.push(sequenced(
        "ConditionWaitSatisfied",
        payload,
        "2026-01-01T00:00:05.0Z",
        4,
    ));
    history
}

fn signal_task(candidate: Option<Value>) -> Value {
    let mut task = json!({"run_id":RUN,"resume_source_kind":"workflow_signal",
        "workflow_signal_id":"signal-1","signal_name":"ready",
        "condition_wait_resolution_clock_authoring":true,
        "replay_clock":{"schema":"durable-workflow.worker-replay-clock/v1",
            "workflow_run_id":RUN,"started_at":ENTRY,"source":"run_started_at"}});
    if let Some(candidate) = candidate {
        task["condition_wait_resolution_clock"] = candidate;
        task[WAIT_ID] = json!(WAIT);
    }
    task
}

struct Execution {
    before: Option<String>,
    after: Option<String>,
    confirmation: Option<String>,
    commands: Vec<Value>,
}

/// Run `before -> wait_condition -> after` under one claim.
fn execute(history: Vec<HistoryEvent>, task: &Value) -> Execution {
    let ctx = context(history);
    {
        let mut state = ctx.state.lock().unwrap();
        state.adopt_replay_entry(entry(task));
        state.condition_resolution_claim = read_claim(task);
    }
    let inner = ctx.clone();
    let predicate = ctx.clone();
    let output = ready(
        &ctx,
        Box::pin(async move {
            let before = text(inner.replay_now());
            let result = inner
                .wait_condition(
                    ConditionWaitOptions::new("ready", "sha256:ready-v1"),
                    move || Ok(!predicate.signals("ready")?.is_empty()),
                )
                .await?;
            assert_eq!(result, ConditionWaitResult::Satisfied);
            let after = text(inner.replay_now());
            assert_eq!(after, text(inner.replay_now()));
            AvroValue::from_serialize(&json!([before, after]))
        }),
    )
    .into_json()
    .unwrap();
    let [before, after]: [Option<String>; 2] = serde_json::from_value(output).unwrap();
    let confirmation = ctx
        .state
        .lock()
        .unwrap()
        .condition_resolution_confirmation
        .clone();
    Execution {
        before,
        after,
        confirmation,
        commands: ctx.take_commands().unwrap(),
    }
}

fn text(time: Result<Timestamp>) -> Option<String> {
    time.ok().map(|time| time.to_rfc3339_micros())
}

#[test]
fn claim_reads_authoring_and_a_bound_candidate() {
    let claim = read_claim(&signal_task(Some(clock(RESOLVED))));
    assert!(claim.authoring);
    let opening = &live(true)[1];
    assert_eq!(
        resolution::first_execution(&claim, opening),
        Some(RESOLVED.parse().unwrap())
    );
    // A candidate with no wait, or a wait with no candidate, offers nothing.
    let mut unbound = signal_task(Some(clock(RESOLVED)));
    unbound.as_object_mut().unwrap().remove(WAIT_ID);
    assert_eq!(
        resolution::first_execution(&read_claim(&unbound), opening),
        None
    );
    let mut bare = signal_task(None);
    bare[WAIT_ID] = json!(WAIT);
    assert_eq!(
        resolution::first_execution(&read_claim(&bare), opening),
        None
    );
    // Another physical wait's candidate is not this wait's.
    let mut other = signal_task(Some(clock(RESOLVED)));
    other[WAIT_ID] = json!("wait-2");
    assert_eq!(
        resolution::first_execution(&read_claim(&other), opening),
        None
    );
    for authoring in [json!(false), json!("true"), Value::Null] {
        let mut task = signal_task(None);
        task["condition_wait_resolution_clock_authoring"] = authoring;
        assert!(!read_claim(&task).authoring);
    }
    assert_eq!(CAPABILITY, "condition_wait_resolution_clock");
}

#[test]
fn confirmed_marked_wait_reads_the_candidate_on_first_run_and_replay() {
    let task = signal_task(Some(clock(RESOLVED)));
    let first = execute(live(true), &task);
    assert_eq!(first.before.as_deref(), Some(ENTRY));
    assert_eq!(first.after.as_deref(), Some(RESOLVED));
    assert_eq!(first.confirmation.as_deref(), Some(WAIT));
    assert!(first.commands.is_empty());

    // A later task (or a cold worker) replays the recorded object, whatever
    // its own claim carries.
    for later in [
        json!({"run_id":RUN,"replay_clock":task["replay_clock"]}),
        task,
    ] {
        let replay = execute(replayed(true, Some(clock(RESOLVED))), &later);
        assert_eq!(
            (replay.before, replay.after),
            (first.before.clone(), first.after.clone())
        );
        assert_eq!(replay.confirmation, None);
    }
}

#[test]
fn omitted_candidate_still_confirms_and_keeps_the_prior_value() {
    let task = signal_task(None);
    let first = execute(live(true), &task);
    assert_eq!(first.confirmation.as_deref(), Some(WAIT));
    assert_eq!(first.after.as_deref(), Some(ENTRY));
    let replay = execute(replayed(true, None), &task);
    assert_eq!((replay.before, replay.after), (first.before, first.after));
}

#[test]
fn the_first_task_past_a_marked_wait_confirms_it_whatever_resumed_the_run() {
    // server#1424 rule 2: a timer, update or activity task that first runs
    // past the satisfied wait confirms it, and reads only a bound candidate.
    for kind in ["timer", "workflow_update", "activity"] {
        let mut task = signal_task(Some(clock(RESOLVED)));
        task["resume_source_kind"] = json!(kind);
        let first = execute(live(true), &task);
        assert_eq!(first.confirmation.as_deref(), Some(WAIT), "{kind}");
        assert_eq!(first.after.as_deref(), Some(RESOLVED), "{kind}");
        task.as_object_mut().unwrap().remove(WAIT_ID);
        let first = execute(live(true), &task);
        assert_eq!(first.confirmation.as_deref(), Some(WAIT), "{kind}");
        assert_eq!(first.after.as_deref(), Some(ENTRY), "{kind}");
    }
    let mut unauthorized = signal_task(Some(clock(RESOLVED)));
    unauthorized["condition_wait_resolution_clock_authoring"] = json!(false);
    let first = execute(live(true), &unauthorized);
    assert_eq!(first.confirmation, None);
    assert_eq!(first.after.as_deref(), Some(ENTRY));
    // An unmarked wait has no confirmation and keeps the prior value.
    let first = execute(live(false), &signal_task(Some(clock(RESOLVED))));
    assert_eq!(first.confirmation, None);
    assert_eq!(first.after.as_deref(), Some(ENTRY));
}

#[test]
fn absent_recorded_clock_keeps_the_prior_value_on_replay() {
    for marked in [true, false] {
        let replay = execute(replayed(marked, None), &signal_task(None));
        assert_eq!(replay.after.as_deref(), Some(ENTRY));
    }
}

#[test]
fn authoring_lease_marks_new_root_waits_and_reopens_keep_the_recorded_policy() {
    let open = |history: Vec<HistoryEvent>, task: &Value| {
        let ctx = context(history);
        ctx.state.lock().unwrap().condition_resolution_claim = read_claim(task);
        let inner = ctx.clone();
        let mut future: WorkflowFuture = Box::pin(async move {
            inner
                .wait_condition(
                    ConditionWaitOptions::new("ready", "sha256:ready-v1"),
                    || Ok(false),
                )
                .await?;
            Ok(AvroValue::Null)
        });
        assert!(Worker::poll_workflow_future(&ctx, &mut future)
            .unwrap()
            .is_pending());
        // A false wake or a new wait confirms nothing.
        assert!(ctx
            .state
            .lock()
            .unwrap()
            .condition_resolution_confirmation
            .is_none());
        let commands = ctx.take_commands().unwrap();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0]["type"], "open_condition_wait");
        commands[0].get(POLICY_FIELD).cloned()
    };
    let start = || live(true)[..1].to_vec();
    let authoring = signal_task(None);
    let plain = json!({"run_id":RUN});
    assert_eq!(open(start(), &authoring), Some(json!(POLICY)));
    assert_eq!(open(start(), &plain), None);
    // A false wake reopens the same occurrence with its recorded choice,
    // whatever this lease may author.
    for task in [&authoring, &plain] {
        assert_eq!(open(live(true)[..2].to_vec(), task), Some(json!(POLICY)));
        assert_eq!(open(live(false)[..2].to_vec(), task), None);
    }
}

#[test]
fn receipt_ordered_marked_wait_reads_the_candidate_of_its_explicit_resolution() {
    let mut identity = identity(true);
    identity["condition_wait_input_order"] = json!("durable_receipt_order");
    let mut opened = identity.clone();
    opened["timeout_seconds"] = json!(30);
    let mut timer = identity.clone();
    timer["timer_kind"] = json!("condition_timeout");
    timer["timer_id"] = json!("timer");
    timer["delay_seconds"] = json!(30);
    let arguments = crate::encode_value_envelope(&json!([true]), DEFAULT_CODEC).unwrap();
    let mut history = live(true)[..1].to_vec();
    history.extend([
        sequenced("ConditionWaitOpened", opened, OPENED, 2),
        sequenced("TimerScheduled", timer, OPENED, 3),
        sequenced(
            "SignalReceived",
            json!({"workflow_command_id":"approve","signal_name":"ready","arguments":arguments}),
            "2026-01-01T00:00:03.0Z",
            4,
        ),
        sequenced(
            "SignalApplied",
            json!({"workflow_command_id":"approve","signal_wait_id":"signal-command:approve"}),
            "2026-01-01T00:00:03.5Z",
            5,
        ),
    ]);
    let run = |history: Vec<HistoryEvent>, task: &Value| {
        let ctx = context(history);
        {
            let mut state = ctx.state.lock().unwrap();
            state.adopt_replay_entry(entry(task));
            state.condition_resolution_claim = read_claim(task);
            state.condition_input_order_supported = true;
            state.condition_wait_pending_input_sequence = Some(None);
        }
        let inner = ctx.clone();
        let predicate = ctx.clone();
        let after = ready(
            &ctx,
            Box::pin(async move {
                let options = ConditionWaitOptions::new("ready", "sha256:ready-v1")
                    .timeout(Duration::from_secs(30));
                let result = inner
                    .wait_condition(options, move || Ok(!predicate.signals("ready")?.is_empty()))
                    .await?;
                assert_eq!(result, ConditionWaitResult::Satisfied);
                AvroValue::from_serialize(&text(inner.replay_now()))
            }),
        )
        .into_json()
        .unwrap();
        let state = ctx.state.lock().unwrap();
        // The explicit resolution is the decision; nothing else confirms it.
        assert_eq!(state.condition_resolution_confirmation, None);
        drop(state);
        (after, ctx.take_commands().unwrap())
    };
    let mut update = signal_task(Some(clock(RESOLVED)));
    update["resume_source_kind"] = json!("workflow_update");
    let (first, commands) = run(history.clone(), &update);
    assert_eq!(first, json!(RESOLVED));
    assert_eq!(
        commands,
        [
            json!({"type":"resolve_condition_wait","condition_wait_id":WAIT,"satisfied":true,
            "input_receipt_sequence":4})
        ]
    );
    let (without, _) = run(history.clone(), &signal_task(None));
    assert_eq!(without, json!(ENTRY));

    let mut outcome = identity;
    outcome["input_receipt_sequence"] = json!(4);
    outcome["condition_wait_resolution_clock"] = clock(RESOLVED);
    history.push(sequenced(
        "ConditionWaitSatisfied",
        outcome,
        "2026-01-01T00:00:05.0Z",
        6,
    ));
    let (replay, commands) = run(history, &signal_task(None));
    assert_eq!(replay, first);
    assert!(commands.is_empty());
}

/// Run `wait_condition -> replay_now -> sleep(1s)` and return the read after
/// the wait, the confirmation, and the new commands.
fn execute_with_continuation(
    history: Vec<HistoryEvent>,
    claim: resolution::Claim,
    passed: bool,
) -> (Option<String>, Option<String>, Vec<Value>) {
    let ctx = context(history);
    {
        let mut state = ctx.state.lock().unwrap();
        state.adopt_replay_entry(entry(&signal_task(None)));
        state.condition_resolution_claim = claim;
        if passed {
            state.condition_resolution_passed.insert(WAIT.into());
        }
    }
    let inner = ctx.clone();
    let predicate = ctx.clone();
    let after = Arc::new(Mutex::new(None));
    let read = Arc::clone(&after);
    let mut future: WorkflowFuture = Box::pin(async move {
        inner
            .wait_condition(
                ConditionWaitOptions::new("ready", "sha256:ready-v1"),
                move || Ok(!predicate.signals("ready")?.is_empty()),
            )
            .await?;
        *read.lock().unwrap() = Some(text(inner.replay_now()));
        inner.sleep(Duration::from_secs(1)).await?;
        Ok(AvroValue::Null)
    });
    assert!(Worker::poll_workflow_future(&ctx, &mut future)
        .unwrap()
        .is_pending());
    let after = after.lock().unwrap().clone().unwrap();
    let confirmation = ctx
        .state
        .lock()
        .unwrap()
        .condition_resolution_confirmation
        .clone();
    (after, confirmation, ctx.take_commands().unwrap())
}

#[test]
fn a_passed_wait_is_never_confirmed_unless_this_claim_confirmed_it() {
    let task = signal_task(Some(clock(RESOLVED)));
    // The first task past the wait authors its continuation and confirms.
    let (after, confirmation, commands) =
        execute_with_continuation(live(true), read_claim(&task), false);
    assert_eq!(after.as_deref(), Some(RESOLVED));
    assert_eq!(confirmation.as_deref(), Some(WAIT));
    assert_eq!(commands[0]["type"], "start_timer");

    // The claim's probe found that an earlier task already completed it.
    let (after, confirmation, _) = execute_with_continuation(live(true), read_claim(&task), true);
    assert_eq!(after.as_deref(), Some(ENTRY));
    assert_eq!(confirmation, None);

    // Work this same claim committed after confirming is its own continuation.
    let claim = read_claim(&task);
    claim.remember_confirmation(WAIT);
    let (after, confirmation, _) = execute_with_continuation(live(true), claim, true);
    assert_eq!(after.as_deref(), Some(RESOLVED));
    assert_eq!(confirmation.as_deref(), Some(WAIT));

    // A probe replay records the wait instead of confirming it.
    let mut probe = read_claim(&task);
    probe.probe = true;
    let (after, confirmation, _) = execute_with_continuation(live(true), probe, false);
    assert_eq!(after.as_deref(), Some(ENTRY));
    assert_eq!(confirmation, None);
}

#[test]
fn a_reopen_of_the_same_occurrence_is_not_continuation() {
    // Core records each reopen; the latest physical wait is the one confirmed.
    let mut history = live(true);
    let mut reopened = identity(true);
    reopened["sequence"] = json!(2);
    reopened["condition_wait_id"] = json!("wait-2");
    history.insert(2, sequenced("ConditionWaitOpened", reopened, OPENED, 3));
    history[3].raw.insert("sequence".into(), json!(4));
    let mut task = signal_task(Some(clock(RESOLVED)));
    task[WAIT_ID] = json!("wait-2");
    let (after, confirmation, _) = execute_with_continuation(history, read_claim(&task), false);
    assert_eq!(confirmation.as_deref(), Some("wait-2"));
    assert_eq!(after.as_deref(), Some(RESOLVED));
}
