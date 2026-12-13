//! sdk-rust#520: live-recorded SDK behavior flag histories replayed offline.
//!
//! Each fixture holds a revision-3 history export of `sdkq.flags.timer`
//! recorded on Native 3.55.0: turn 1 starts a one-second timer, turn 2
//! returns `"done"`. The ordinary run replays to completion. The flagged run
//! recorded `SdkBehaviorFlagsActivated` while turn 1 completed: it refuses
//! with the typed unsupported-flag error before any workflow code runs,
//! while its prefix that ends at the emitting turn still replays.

use super::*;
use durable_workflow::testing::WorkflowEnvironment;

pub(super) const WORKFLOW_TYPE: &str = "corpus.sdk-behavior-flags";

fn environment(recorded_type: &str, calls: Arc<AtomicUsize>) -> WorkflowEnvironment {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "corpus");
    worker.register_workflow(recorded_type, move |ctx, _| {
        let calls = Arc::clone(&calls);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            ctx.sleep(Duration::from_secs(1)).await?;
            Ok(json!("done"))
        }
    });
    WorkflowEnvironment::from_worker(worker)
}

fn replay(environment: &WorkflowEnvironment, export: Value) -> Result<Value, String> {
    let history =
        WorkflowHistory::from_tracked_export(export, &[]).map_err(|error| error.to_string())?;
    let replay = environment
        .replay(&history)
        .map_err(|error| error.to_string())?;
    let mut commands: Vec<Value> = Vec::new();
    for command in &replay.commands {
        let command = normalize_command(command)?;
        commands.push(json!({"type": command["type"], "result": command["result"]}));
    }
    Ok(json!({"completed": replay.completed, "commands": commands}))
}

/// The export truncated after the turn that recorded the first activation.
fn emitter_prefix(export: &Value) -> Result<Value, String> {
    let events = export["history_events"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let emitting_turn = events
        .iter()
        .find(|event| event["type"] == "SdkBehaviorFlagsActivated")
        .and_then(|event| event["payload"]["turn_sequence"].as_u64())
        .ok_or("the flagged fixture records no activation")?;
    let turns: Vec<Value> = export["workflow_task_turns"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|turn| turn["turn_sequence"].as_u64() <= Some(emitting_turn))
        .collect();
    let end = turns
        .last()
        .and_then(|turn| turn["history_end_sequence"].as_u64())
        .ok_or("the emitting turn is not closed")?;
    let mut prefix = export.clone();
    prefix["history_events"] = Value::Array(
        events
            .into_iter()
            .filter(|event| event["sequence"].as_u64() <= Some(end))
            .collect(),
    );
    prefix["workflow_task_turns"] = Value::Array(turns);
    prefix["workflow_task_turn_inputs"] = json!([]);
    prefix["workflow"]["last_history_sequence"] = json!(end);
    Ok(prefix)
}

pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    let recorded_type = fixture["workflow"]["recorded_type"]
        .as_str()
        .ok_or("the flag fixture names no recorded workflow type")?;
    let mut export = fixture["history_export"].clone();
    export["history_events"] = fixture["history"].clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let environment = environment(recorded_type, Arc::clone(&calls));

    let actual = match WorkflowHistory::from_tracked_export(export.clone(), &[]) {
        Err(Error::UnsupportedSdkBehaviorFlag {
            flag_id,
            turn_sequence,
        }) => {
            let refused_before_code = calls.load(Ordering::SeqCst) == 0;
            json!({
                "refusal": {
                    "flag_id": flag_id,
                    "turn_sequence": turn_sequence,
                    "workflow_code_ran": !refused_before_code,
                },
                "emitter_prefix": replay(&environment, emitter_prefix(&export)?)?,
            })
        }
        Err(error) => return Err(error.to_string()),
        Ok(_) => json!({"replay": replay(&environment, export)?}),
    };
    fixture_matches(&fixture["expected"], &actual, "SDK behavior flag history")?;
    Ok(actual)
}
