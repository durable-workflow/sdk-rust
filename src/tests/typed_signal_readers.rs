use super::*;

const WORKFLOW: &str = "test.typed-signal";
const SIGNAL: &str = "adjust";

fn sequenced_event(kind: &str, sequence: u64, payload: Value) -> HistoryEvent {
    let mut event = history_event(kind, payload);
    event.raw.insert("sequence".into(), json!(sequence));
    event
}

fn reader() -> Worker {
    let client = Client::new("http://127.0.0.1:9").unwrap();
    Worker::new(client, "fixture")
}

fn check_fault(result: Result<Vec<Value>>) {
    let Err(Error::SignalReplayFault {
        sequence: Some(4), ..
    }) = result
    else {
        panic!("the worker must fault the recorded signal at sequence 4");
    };
    let failure = signal_replay_task_failure(Some(4));
    assert_eq!(failure["reason"], PAYLOAD_TYPE_MISMATCH);
    assert_eq!(failure["sequence"], 4);
}

#[test]
fn typed_wait_uses_the_selected_signal_sequence_in_both_delivery_paths() {
    let arguments =
        encode_typed_envelope(&AvroValue::Array(vec![AvroValue::Long(42)]), DEFAULT_CODEC).unwrap();
    let open = sequenced_event(
        "SignalWaitOpened",
        2,
        json!({"sequence":1, "signal_name":SIGNAL}),
    );
    let received = sequenced_event(
        "SignalReceived",
        4,
        json!({"signal_id":"selected", "signal_name":SIGNAL, "arguments":arguments}),
    );
    for applied in [true, false] {
        let mut task = workflow_task(
            WORKFLOW,
            vec![open.clone(), received.clone()],
            DEFAULT_CODEC,
        );
        if applied {
            task.history_events.push(sequenced_event(
                "SignalApplied",
                5,
                json!({
                    "sequence":1, "signal_id":"selected", "signal_name":SIGNAL,
                    "value":arguments,
                }),
            ));
        } else {
            task.workflow_signal_id = Some("selected".into());
            task.signal_name = Some(SIGNAL.into());
            task.signal_arguments = Some(arguments.clone());
        }

        let mut incompatible = reader();
        incompatible.register_workflow(WORKFLOW, |context, _| async move {
            let error = context
                .wait_signal_as::<(String,)>(SIGNAL)
                .await
                .expect_err("the recorded value is an Avro long");
            assert!(matches!(error, Error::SignalReplayFault { .. }));
            Ok(json!("handled"))
        });
        check_fault(incompatible.execute_workflow_task(task.clone()));

        let mut compatible = reader();
        compatible.register_workflow(WORKFLOW, |context, _| async move {
            let (number,) = context.wait_signal_as::<(i64,)>(SIGNAL).await?;
            Ok(json!(number))
        });
        let commands = compatible.execute_workflow_task(task).unwrap();
        assert_eq!(commands[0]["type"], "complete_workflow");
        assert_eq!(
            decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC).unwrap(),
            AvroValue::Long(42)
        );
    }
}

#[test]
fn typed_history_reader_preserves_the_condition_signal_view_on_replay() {
    let arguments = encode_typed_envelope(
        &AvroValue::Array(vec![AvroValue::Array(vec![AvroValue::Long(42)])]),
        DEFAULT_CODEC,
    )
    .unwrap();
    let task = workflow_task(
        WORKFLOW,
        vec![sequenced_event(
            "SignalReceived",
            4,
            json!({"signal_id":"selected", "signal_name":SIGNAL, "arguments":arguments}),
        )],
        DEFAULT_CODEC,
    );

    let mut incompatible = reader();
    incompatible.register_workflow(WORKFLOW, |context, _| async move {
        let reads = context.clone();
        let error = context
            .wait_condition(
                ConditionWaitOptions::new("adjusted", "typed-signal-history-v1"),
                move || Ok(!reads.signals_as::<(Vec<String>,)>(SIGNAL)?.is_empty()),
            )
            .await
            .expect_err("the recorded list contains an Avro long");
        assert!(matches!(error, Error::SignalReplayFault { .. }));
        Ok(json!("handled"))
    });
    check_fault(incompatible.execute_workflow_task(task.clone()));

    let mut compatible = reader();
    compatible.register_workflow(WORKFLOW, |context, _| async move {
        let reads = context.clone();
        context
            .wait_condition(
                ConditionWaitOptions::new("adjusted", "typed-signal-history-v1"),
                move || Ok(!reads.signals_as::<(Vec<i64>,)>(SIGNAL)?.is_empty()),
            )
            .await?;
        Ok(json!(context.signals_as::<(Vec<i64>,)>(SIGNAL)?))
    });
    let commands = compatible.execute_workflow_task(task).unwrap();
    assert_eq!(commands[0]["type"], "complete_workflow");
    assert_eq!(
        decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC)
            .unwrap()
            .into_json()
            .unwrap(),
        json!([[[42]]])
    );
}
