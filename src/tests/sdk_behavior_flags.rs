//! sdk-rust#520: activation parsing, effective sets, replay and offline refusal.

use super::*;
use crate::sdk_behavior_flags::{self as flags, register_known_for_test};
use crate::tracked_history::{
    Observation, StagedWorkflowPatchState, TrackedWorkflowTaskHistory, WorkflowTaskInput,
    WorkflowTaskTurn,
};
use crate::workflow_turn_replay::Replay;

const UNKNOWN: &str = "rust.fixture-future-order";
const KNOWN: &str = "rust.test-known-order";

fn event(sequence: u64, kind: &str, payload: Value) -> HistoryEvent {
    let mut event = HistoryEvent {
        event_type: kind.to_string(),
        payload,
        raw: HashMap::new(),
    };
    event.raw.insert("sequence".into(), json!(sequence));
    event
}

fn activation(sequence: u64, turn: u64, ids: &[&str]) -> HistoryEvent {
    event(
        sequence,
        flags::ACTIVATED,
        json!({"schema_version":1,"turn_sequence":turn,
            "effective_history_sequence":sequence,"added_sdk_behavior_flags":ids}),
    )
}

fn turn(sequence: u64, start: u64, end: Option<u64>) -> WorkflowTaskTurn {
    WorkflowTaskTurn {
        turn_sequence: sequence,
        history_start_sequence: start,
        history_end_sequence: end,
    }
}

/// `sdkq.flags.timer` as Native records it: turn 1 starts a timer and its
/// completion activates `ids`; turn 2 is claimed after the timer fires.
fn flagged_events(ids: &[&str]) -> Vec<HistoryEvent> {
    vec![
        event(1, "StartAccepted", json!({})),
        event(2, "WorkflowStarted", json!({})),
        event(
            3,
            "TimerScheduled",
            json!({"sequence":1,"timer_id":"timer","delay_seconds":1}),
        ),
        activation(4, 1, ids),
        event(
            5,
            "TimerFired",
            json!({"sequence":1,"timer_id":"timer","delay_seconds":1}),
        ),
    ]
}

fn claim(ids: &[&str], claimed: &[&str]) -> TrackedWorkflowTaskHistory {
    let current = turn(2, 5, None);
    TrackedWorkflowTaskHistory {
        task_id: "task".into(),
        workflow_task_attempt: 1,
        last_history_sequence: 5,
        current_turn: current,
        events: flagged_events(ids),
        turns: vec![turn(1, 2, Some(4)), current],
        applications: Vec::new(),
        pending_input: Some(WorkflowTaskInput {
            history_sequence: 5,
            turn_sequence: 2,
        }),
        pending_group_inputs: Vec::new(),
        staged_patch_state: Some(StagedWorkflowPatchState {
            turn_sequence: 2,
            states: BTreeMap::new(),
        }),
        effective_sdk_behavior_flags: claimed.iter().map(|id| (*id).to_owned()).collect(),
    }
}

fn history_fault(result: Result<impl std::fmt::Debug>) -> String {
    match result {
        Err(Error::NonDeterministicReplay(failure))
            if failure.reason == "invalid_sdk_behavior_flag_history" =>
        {
            failure.message
        }
        other => panic!("expected a flag history fault, got {other:?}"),
    }
}

#[test]
fn activation_validation_refuses_every_malformed_boundary() {
    let turns = [turn(1, 2, Some(4)), turn(2, 5, None)];
    let valid = flagged_events(&[UNKNOWN]);
    assert_eq!(flags::activations(&valid, &turns).unwrap().len(), 1);
    let mutate = |change: &dyn Fn(&mut Value)| {
        let mut events = valid.clone();
        change(&mut events[3].payload);
        flags::activations(&events, &turns)
    };
    for (name, change) in [
        (
            "schema",
            &(|p: &mut Value| p["schema_version"] = json!(2)) as &dyn Fn(&mut Value),
        ),
        ("turn zero", &|p| p["turn_sequence"] = json!(0)),
        ("unrecorded turn", &|p| p["turn_sequence"] = json!(3)),
        ("open emitter", &|p| p["turn_sequence"] = json!(2)),
        ("other position", &|p| {
            p["effective_history_sequence"] = json!(3)
        }),
        ("no additions", &|p| {
            p["added_sdk_behavior_flags"] = json!([])
        }),
        ("blank ID", &|p| p["added_sdk_behavior_flags"] = json!([""])),
        ("padded ID", &|p| {
            p["added_sdk_behavior_flags"] = json!([" rust.x"])
        }),
        ("repeated ID", &|p| {
            p["added_sdk_behavior_flags"] = json!(["rust.x", "rust.x"])
        }),
        ("not a string", &|p| {
            p["added_sdk_behavior_flags"] = json!([7])
        }),
    ] {
        let message = history_fault(mutate(change));
        assert!(!message.is_empty(), "{name}");
    }
    // The activation must lie inside its emitting turn.
    for emitter in [turn(1, 4, Some(4)), turn(1, 2, Some(3))] {
        let mut turns = turns;
        turns[0] = emitter;
        turns[1].history_start_sequence = 5;
        assert!(history_fault(flags::activations(&valid, &turns)).contains("outside"));
    }
    // A later turn that starts before the activation contradicts it.
    let early = [turn(1, 2, Some(4)), turn(2, 3, None)];
    assert!(history_fault(flags::activations(&valid, &early)).contains("inconsistent"));
    // An ID is activated once per run.
    let mut twice = valid.clone();
    twice.push(activation(6, 2, &[UNKNOWN]));
    let three = [turn(1, 2, Some(4)), turn(2, 5, Some(6)), turn(3, 7, None)];
    assert!(history_fault(flags::activations(&twice, &three)).contains("twice"));
    // No turns: nothing accounts for the activation.
    assert!(history_fault(flags::activations(&valid, &[])).contains("turns"));
    assert!(history_fault(flags::require_tracked(&valid, false)).contains("turns"));
    flags::require_tracked(&valid, true).unwrap();
}

#[test]
fn the_effective_set_must_match_the_claim() {
    let _known = register_known_for_test(KNOWN);
    Replay::from_claim(&claim(&[KNOWN], &[KNOWN]), &BTreeSet::new(), true).unwrap();
    for claimed in [&[][..], &[KNOWN, KNOWN][..], &[KNOWN, "rust.other"][..]] {
        assert!(history_fault(Replay::from_claim(
            &claim(&[KNOWN], claimed),
            &BTreeSet::new(),
            true
        ))
        .contains("do not match"));
    }
    // The emitting turn's own claim inherits nothing.
    let mut emitter = claim(&[], &[]);
    emitter.events.truncate(3);
    emitter.last_history_sequence = 3;
    emitter.current_turn = turn(1, 2, None);
    emitter.turns = vec![emitter.current_turn];
    emitter.pending_input = None;
    emitter.staged_patch_state.as_mut().unwrap().turn_sequence = 1;
    emitter.effective_sdk_behavior_flags = vec![KNOWN.into()];
    assert!(
        history_fault(Replay::from_claim(&emitter, &BTreeSet::new(), true))
            .contains("do not match")
    );
}

#[test]
fn a_worker_that_is_not_a_reader_refuses_flag_history() {
    let _known = register_known_for_test(KNOWN);
    assert!(history_fault(Replay::from_claim(
        &claim(&[KNOWN], &[KNOWN]),
        &BTreeSet::new(),
        false
    ))
    .contains("did not negotiate"));
    // A claim that names an effective flag is just as invalid for it.
    let mut unflagged = claim(&[KNOWN], &[KNOWN]);
    unflagged.events[3] = event(4, "SideEffectRecorded", json!({"sequence":2}));
    assert!(
        history_fault(Replay::from_claim(&unflagged, &BTreeSet::new(), false))
            .contains("did not negotiate")
    );
    unflagged.effective_sdk_behavior_flags.clear();
    Replay::from_claim(&unflagged, &BTreeSet::new(), false).unwrap();
}

#[test]
fn an_unknown_effective_flag_stops_the_claim_before_replay() {
    assert!(matches!(
        Replay::from_claim(&claim(&[UNKNOWN], &[UNKNOWN]), &BTreeSet::new(), true),
        Err(Error::UnsupportedSdkBehaviorFlag { flag_id, turn_sequence: 2 }) if flag_id == UNKNOWN
    ));
    // Even a malformed staged state comes after the flag check.
    let mut stale = claim(&[UNKNOWN], &[UNKNOWN]);
    stale.staged_patch_state.as_mut().unwrap().turn_sequence = 1;
    assert!(matches!(
        Replay::from_claim(&stale, &BTreeSet::new(), true),
        Err(Error::UnsupportedSdkBehaviorFlag { .. })
    ));
}

fn flag_probe_worker(calls: Arc<std::sync::atomic::AtomicUsize>) -> Worker {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:1").unwrap(), "queue");
    worker.register_workflow("flags", move |ctx, _| {
        let calls = Arc::clone(&calls);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            let before = ctx.sdk_behavior_flag(KNOWN)?;
            ctx.sleep(std::time::Duration::from_secs(1)).await?;
            let after = ctx.sdk_behavior_flag(KNOWN)?;
            Ok(json!([before, after]))
        }
    });
    worker
}

#[test]
fn a_known_flag_applies_only_after_its_activation() {
    let _known = register_known_for_test(KNOWN);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut worker = flag_probe_worker(Arc::clone(&calls));
    let claim = claim(&[KNOWN], &[KNOWN]);
    let replay = Replay::from_claim(&claim, &BTreeSet::new(), true).unwrap();
    worker.tracked_replay = Some(Arc::new(replay));
    // The activation occupies no command position: the timer replays at
    // sequence 1 and the turn-2 code sees the flag.
    let commands = worker
        .execute_workflow_task(workflow_task("flags", claim.events.clone(), DEFAULT_CODEC))
        .unwrap();
    assert_eq!(commands.len(), 1, "{commands:?}");
    assert_eq!(commands[0]["type"], "complete_workflow");
    assert_eq!(
        decode_wire_value(&commands[0]["result"], DEFAULT_CODEC).unwrap(),
        json!([false, true])
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // An unregistered flag in the same history never reaches workflow code.
    drop(_known);
    assert!(matches!(
        Replay::from_claim(&claim, &BTreeSet::new(), true),
        Err(Error::UnsupportedSdkBehaviorFlag { .. })
    ));
}

#[test]
fn untracked_live_history_with_an_activation_never_runs_workflow_code() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let worker = flag_probe_worker(Arc::clone(&calls));
    let result = worker.execute_workflow_task(workflow_task(
        "flags",
        flagged_events(&[UNKNOWN]),
        DEFAULT_CODEC,
    ));
    assert!(history_fault(result).contains("turns"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

fn observation(turns: Value, last: u64) -> Observation {
    serde_json::from_value(json!({"last_history_sequence":last,
        "workflow_task_turns":turns,"workflow_task_turn_inputs":[]}))
    .unwrap()
}

#[test]
fn an_emitter_only_prefix_replays_and_a_successor_is_refused() {
    let events = flagged_events(&[UNKNOWN]);
    let prefix = observation(
        json!([{"turn_sequence":1,"history_start_sequence":2,"history_end_sequence":4}]),
        4,
    );
    let replay = Replay::from_observation(&events[..4], &prefix, &BTreeSet::new(), true).unwrap();
    assert!(!replay.has_behavior_flag(UNKNOWN));

    let successor = observation(
        json!([{"turn_sequence":1,"history_start_sequence":2,"history_end_sequence":4},
               {"turn_sequence":2,"history_start_sequence":5,"history_end_sequence":null}]),
        5,
    );
    assert!(matches!(
        Replay::from_observation(&events, &successor, &BTreeSet::new(), true),
        Err(Error::UnsupportedSdkBehaviorFlag { flag_id, turn_sequence: 2 }) if flag_id == UNKNOWN
    ));
    assert!(history_fault(Replay::from_observation(
        &events,
        &successor,
        &BTreeSet::new(),
        false
    ))
    .contains("did not negotiate"));
    let _known = register_known_for_test(UNKNOWN);
    let known = Replay::from_observation(&events, &successor, &BTreeSet::new(), true).unwrap();
    assert!(!known.has_behavior_flag(UNKNOWN), "turn 1 is current");
}

fn export(ids: &[&str], through_turn: u64) -> Value {
    let input = encode_payload(&json!([]), DEFAULT_CODEC).unwrap();
    let mut events: Vec<Value> = flagged_events(ids)
        .into_iter()
        .map(|event| {
            json!({"sequence":event.raw["sequence"],"type":event.event_type,
                "payload":event.payload})
        })
        .collect();
    let mut turns =
        vec![json!({"turn_sequence":1,"history_start_sequence":2,"history_end_sequence":4})];
    let mut inputs = vec![];
    if through_turn == 1 {
        events.truncate(4);
    } else {
        let output = encode_payload(&json!([false, true]), DEFAULT_CODEC).unwrap();
        events.push(json!({"sequence":6,"type":"WorkflowCompleted",
            "payload":{"output":output.blob}}));
        turns.push(json!({"turn_sequence":2,"history_start_sequence":5,"history_end_sequence":6}));
        inputs.push(json!({"history_sequence":5,"turn_sequence":2}));
    }
    let last = events.len();
    json!({
        "schema":"durable-workflow.v2.history-export", "schema_version":3,
        "workflow":{"workflow_type":"flags","last_history_sequence":last},
        "payloads":{"codec":DEFAULT_CODEC,"arguments":{"data":input.blob}},
        "history_events":events,
        "workflow_task_turns":turns,
        "workflow_task_turn_inputs":inputs,
    })
}

#[test]
fn offline_replay_refuses_an_unknown_flag_before_workflow_code() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let environment =
        crate::testing::WorkflowEnvironment::from_worker(flag_probe_worker(Arc::clone(&calls)));
    match crate::testing::WorkflowHistory::from_tracked_export(export(&[UNKNOWN], 2), &[]) {
        Err(Error::UnsupportedSdkBehaviorFlag {
            flag_id,
            turn_sequence,
        }) => {
            assert_eq!(flag_id, UNKNOWN);
            assert_eq!(turn_sequence, 2);
        }
        other => panic!("expected the typed refusal, got {:?}", other.map(|_| ())),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(Error::UnsupportedSdkBehaviorFlag {
        flag_id: UNKNOWN.into(),
        turn_sequence: 2
    }
    .to_string()
    .starts_with(flags::UNSUPPORTED_REASON));

    // The emitter-only prefix replays: the flag is not yet effective.
    let prefix =
        crate::testing::WorkflowHistory::from_tracked_export(export(&[UNKNOWN], 1), &[]).unwrap();
    let replay = environment.replay(&prefix).unwrap();
    assert!(!replay.completed);
    assert!(replay.commands.is_empty(), "{:?}", replay.commands);

    // A known flag replays the whole run, applying it to turn 2.
    let _known = register_known_for_test(KNOWN);
    let known =
        crate::testing::WorkflowHistory::from_tracked_export(export(&[KNOWN], 2), &[]).unwrap();
    let replay = environment.replay(&known).unwrap();
    assert!(replay.completed, "{:?}", replay.commands);

    // Untracked offline entry points refuse flag history outright.
    let mut untracked = export(&[UNKNOWN], 2);
    untracked["schema_version"] = json!(2);
    for field in ["workflow_task_turns", "workflow_task_turn_inputs"] {
        untracked.as_object_mut().unwrap().remove(field);
    }
    for refused in [
        crate::testing::WorkflowHistory::from_export(untracked.clone()).map(|_| ()),
        crate::testing::WorkflowHistory::from_history("flags", json!([]), untracked).map(|_| ()),
    ] {
        assert!(
            matches!(&refused, Err(Error::Testing(crate::testing::TestingError::InvalidHistory(reason))) if reason.contains("requires recorded workflow turns")),
            "{refused:?}"
        );
    }
}
