use super::*;
use ::tokio::time::Duration;

const FLOW: &str = "test.unfit";

fn at(sequence: u64, kind: &str, payload: Value) -> HistoryEvent {
    let mut event = history_event(kind, payload);
    event.raw.insert("sequence".into(), json!(sequence));
    event
}

fn received(sequence: u64, id: &str, arguments: Value) -> [HistoryEvent; 2] {
    let payload = json!({"signal_id": id, "signal_name": "go", "arguments": arguments});
    let applied = json!({"signal_id": id, "signal_name": "go"});
    [
        at(sequence, "SignalReceived", payload),
        at(sequence + 1, "SignalApplied", applied),
    ]
}

fn text() -> Value {
    encode_typed_envelope(
        &AvroValue::Array(vec![AvroValue::String("secret".into())]),
        DEFAULT_CODEC,
    )
    .unwrap()
}

fn number() -> Value {
    encode_typed_envelope(&AvroValue::Array(vec![AvroValue::Long(7)]), DEFAULT_CODEC).unwrap()
}

/// The workflow waits for a condition over all signals with one number.
fn run(history: Vec<HistoryEvent>) -> Result<Vec<Value>> {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "fixture");
    worker.register_workflow(FLOW, |ctx, _| async move {
        let reads = ctx.clone();
        let options = ConditionWaitOptions::new("got", "v1");
        ctx.wait_condition(options, move || {
            Ok(!reads.signals_as::<(i64,)>("go")?.is_empty())
        })
        .await?;
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(json!(ctx.signals_as::<(i64,)>("go")?[0].0))
    });
    worker
        .declare_workflow_signal::<Vec<Value>>(FLOW, "go")
        .unwrap();
    worker.execute_workflow_task(workflow_task(FLOW, history, DEFAULT_CODEC))
}

#[test]
fn a_new_signal_of_another_type_is_reported_without_its_arguments() {
    let Err(Error::UnfitSignal(unfit)) = run(received(4, "signal-1", text()).into()) else {
        panic!("the signal has to be reported");
    };
    let failure = unfit.task_failure();
    assert_eq!(failure["type"], "InvalidSignalArguments");
    assert_eq!(failure["reason"], "invalid_signal_arguments");
    assert_eq!(failure["sequence"], 4);
    assert!(!failure.to_string().contains("secret"));
}

#[test]
fn a_frame_that_cannot_be_decoded_is_reported_before_the_workflow_runs() {
    let torn = json!({"codec": DEFAULT_CODEC, "blob": "invalid"});
    let result = run(received(4, "signal-1", torn).into());
    assert!(
        matches!(&result, Err(Error::UnfitSignal(unfit)) if unfit.sequence == 4),
        "{result:?}"
    );
}

#[test]
fn a_signal_that_a_recorded_step_follows_stays() {
    let mut history = Vec::from(received(4, "signal-1", text()));
    history.push(at(
        6,
        "TimerScheduled",
        json!({"sequence": 2, "timer_id": "timer-2", "delay_seconds": 1}),
    ));
    let result = run(history);
    assert!(
        !matches!(result, Ok(_) | Err(Error::UnfitSignal(_))),
        "{result:?}"
    );
}

#[test]
fn replay_leaves_out_a_withdrawn_signal() {
    let mut history = Vec::from(received(4, "signal-1", text()));
    history.push(at(
        6,
        "SignalRejected",
        json!({"signal_id": "signal-1", "signal_name": "go",
            "reason": "invalid_signal_arguments", "withdrawn_history_sequences": [4, 5]}),
    ));
    let waiting = run(history.clone()).unwrap();
    assert!(
        waiting
            .iter()
            .all(|command| command["type"] != "start_timer"),
        "{waiting:?}"
    );
    history.extend(received(7, "signal-2", number()));
    let woken = run(history).unwrap();
    assert!(
        woken.iter().any(|command| command["type"] == "start_timer"),
        "{woken:?}"
    );
}

/// Nothing reads the signal, and it's reported before the workflow runs.
#[test]
fn a_new_signal_that_does_not_fit_its_declaration_is_reported_without_a_read() {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "fixture");
    worker.register_workflow(FLOW, |ctx, _| async move {
        ctx.sleep(Duration::from_secs(1)).await?;
        Ok(json!(ctx.wait_signal_as::<(i64,)>("go").await?.0))
    });
    worker
        .declare_workflow_signal::<(i64,)>(FLOW, "go")
        .unwrap();
    let run = |history: Vec<HistoryEvent>| {
        worker.execute_workflow_task(workflow_task(FLOW, history, DEFAULT_CODEC))
    };
    let result = run(received(4, "signal-1", text()).into());
    assert!(
        matches!(&result, Err(Error::UnfitSignal(unfit)) if unfit.sequence == 4),
        "{result:?}"
    );
    let result = run(received(4, "signal-1", number()).into());
    assert!(result.is_ok(), "{result:?}");
}
