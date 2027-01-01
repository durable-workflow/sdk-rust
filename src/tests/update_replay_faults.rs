use super::*;

const WORKFLOW: &str = "test.update-recovery";

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/update-argument-decode-recovery-v1.json"
    ))
    .unwrap()
}

fn update_event(kind: &str, sequence: u64, payload: Value) -> HistoryEvent {
    let mut event = history_event(kind, payload);
    event.raw.insert("sequence".into(), json!(sequence));
    event
}

fn test_worker() -> Worker {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "test-queue");
    worker.register_workflow(WORKFLOW, |ctx, _| async move {
        let recorded = ctx.updates_avro_value("record")?;
        Ok(json!(recorded.len()))
    });
    worker
}

fn long_max() -> AvroValue {
    AvroValue::Map([("Value".into(), AvroValue::Long(i64::MAX))].into())
}

#[test]
fn an_update_with_unreadable_arguments_is_refused_without_poisoning_later_tasks() {
    let fixture = fixture();
    let update_id = fixture["input"]["bad_input_update"].as_str().unwrap();
    let expected = &fixture["expected"]["claimed_input"];
    let mut worker = test_worker();
    worker.register_update_avro_value(WORKFLOW, "record", |_, arguments| async move {
        arguments
            .deserialize::<Vec<BTreeMap<String, BTreeMap<String, i64>>>>()
            .map_err(|_| Error::UpdateArgumentDecode)?;
        Ok(AvroValue::Null)
    });
    for arguments in [
        json!({"codec":"avro", "blob":"synthetic invalid frame"}),
        json!({"codec":"synthetic-unsupported", "blob":"AA=="}),
        encode_typed_envelope(&AvroValue::Array(vec![long_max()]), DEFAULT_CODEC).unwrap(),
    ] {
        let applied = update_event(
            "UpdateApplied",
            4,
            json!({
                "update_id": update_id, "update_name":"record", "arguments":arguments,
            }),
        );
        let task = workflow_task(WORKFLOW, vec![applied.clone()], DEFAULT_CODEC);
        let commands = worker.execute_workflow_task(task).unwrap();
        assert_eq!(
            commands[0],
            update_replay::argument_decode_failure(update_id)
        );
        assert_eq!(commands[1]["type"], "complete_workflow");
        assert_eq!(commands[0]["type"], expected["command"]);
        assert_eq!(commands[0]["exception_type"], expected["exception_type"]);

        let failed = update_event(
            "UpdateCompleted",
            5,
            json!({
                "update_id": update_id, "update_name":"record", "failure_id":"failure-1",
                "exception_type":"update_argument_decode_failed",
            }),
        );
        let ordinary_task = workflow_task(WORKFLOW, vec![applied, failed], DEFAULT_CODEC);
        let commands = worker.execute_workflow_task(ordinary_task).unwrap();
        assert_eq!(commands[0]["type"], "complete_workflow");
        assert_eq!(
            decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC).unwrap(),
            AvroValue::Long(0)
        );
    }
}

#[test]
fn replay_keeps_the_readable_arguments_of_an_application_update_failure() {
    let events = vec![
        update_event(
            "UpdateApplied",
            4,
            json!({
                "update_id":"application-failure", "update_name":"record",
                "arguments":encode_typed_envelope(&AvroValue::Array(vec![long_max()]), DEFAULT_CODEC).unwrap(),
            }),
        ),
        update_event(
            "UpdateCompleted",
            5,
            json!({
                "update_id":"application-failure", "update_name":"record",
                "failure_id":"failure-1", "exception_type":"UpdateFailed",
            }),
        ),
    ];
    let task = workflow_task(WORKFLOW, events, DEFAULT_CODEC);
    let commands = test_worker().execute_workflow_task(task).unwrap();
    assert_eq!(
        decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC).unwrap(),
        AvroValue::Long(1)
    );
}

#[test]
fn an_update_handler_sees_the_signals_applied_before_its_update() {
    let empty = encode_typed_envelope(&AvroValue::Array(vec![]), DEFAULT_CODEC).unwrap();
    let signal = |text: &str| {
        encode_typed_envelope(
            &AvroValue::Array(vec![AvroValue::String(text.into())]),
            DEFAULT_CODEC,
        )
        .unwrap()
    };
    let events = vec![
        update_event(
            "SignalReceived",
            4,
            json!({"signal_id":"first", "signal_name":"changed", "arguments":signal("before")}),
        ),
        update_event(
            "UpdateAccepted",
            5,
            json!({"update_id":"update", "update_name":"record", "arguments":empty}),
        ),
        update_event(
            "SignalReceived",
            6,
            json!({"signal_id":"second", "signal_name":"changed", "arguments":signal("after")}),
        ),
        update_event(
            "SignalApplied",
            7,
            json!({"signal_id":"first", "signal_name":"changed"}),
        ),
        update_event(
            "UpdateApplied",
            8,
            json!({"update_id":"update", "update_name":"record", "arguments":empty}),
        ),
        update_event(
            "SignalApplied",
            9,
            json!({"signal_id":"second", "signal_name":"changed"}),
        ),
    ];
    let task = workflow_task(WORKFLOW, events, DEFAULT_CODEC);
    let mut worker = test_worker();
    worker.register_update(WORKFLOW, "record", |context, _| async move {
        Ok(json!(context.signals("changed")))
    });

    let commands = worker.execute_workflow_task(task).unwrap();
    assert_eq!(commands[0]["type"], "complete_update");
    assert_eq!(
        decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC)
            .unwrap()
            .into_json()
            .unwrap(),
        json!([["before"]])
    );
}

/// The Server refuses the whole task over a blank message, and the run stood still.
#[test]
fn an_update_that_fails_without_a_message_is_answered() {
    let arguments = encode_typed_envelope(&AvroValue::Array(vec![]), DEFAULT_CODEC).unwrap();
    let update = json!({"update_id":"a", "update_name":"record", "arguments":arguments});
    let events = vec![
        update_event("UpdateAccepted", 1, update.clone()),
        update_event("UpdateApplied", 2, update),
    ];
    let mut worker = test_worker();
    worker.register_update(WORKFLOW, "record", |_, _| async {
        Err::<Value, _>(ActivityError::new("shop.out_of_stock", " ").into())
    });
    let commands = worker
        .execute_workflow_task(workflow_task(WORKFLOW, events, DEFAULT_CODEC))
        .unwrap();
    assert_eq!(commands[0]["type"], "fail_update");
    assert_eq!(
        commands[0]["message"],
        "shop.out_of_stock was returned without a message."
    );
}

#[test]
fn an_update_handler_sees_the_updates_before_its_own() {
    let update = |kind: &str, sequence: u64, id: &str| {
        let arguments = encode_typed_envelope(&AvroValue::Array(vec![]), DEFAULT_CODEC).unwrap();
        let mut event = update_event(
            kind,
            sequence,
            json!({"update_id":id, "update_name":"record", "arguments":arguments}),
        );
        let time = format!("2026-12-23T12:00:0{sequence}Z");
        event.raw.insert("recorded_at".into(), json!(time));
        event
    };
    let mut worker = test_worker();
    worker.register_update(WORKFLOW, "record", |context, _| async move {
        let applied: Vec<_> = context
            .history_events()
            .iter()
            .filter(|event| event.event_type == "UpdateApplied")
            .map(|event| event.payload["update_id"].clone())
            .collect();
        Ok(json!([applied, context.replay_now()?.to_string()]))
    });
    let answers = |events: Vec<HistoryEvent>| -> Vec<Value> {
        worker
            .execute_workflow_task(workflow_task(WORKFLOW, events, DEFAULT_CODEC))
            .unwrap()
            .iter()
            .filter(|command| command["type"] == "complete_update")
            .map(|command| {
                let result = decode_wire_avro_value(&command["result"], DEFAULT_CODEC);
                result.unwrap().into_json().unwrap()
            })
            .collect()
    };

    let one = vec![
        update("UpdateAccepted", 1, "a"),
        update("UpdateApplied", 2, "a"),
    ];
    assert_eq!(answers(one), [json!([[], "2026-12-23T12:00:01Z"])]);

    let two = vec![
        update("UpdateAccepted", 1, "a"),
        update("UpdateAccepted", 2, "b"),
        update("UpdateApplied", 3, "a"),
        update("UpdateApplied", 4, "b"),
    ];
    assert_eq!(
        answers(two),
        [
            json!([[], "2026-12-23T12:00:01Z"]),
            json!([["a"], "2026-12-23T12:00:02Z"]),
        ]
    );
}

#[test]
fn replay_reads_committed_update_payloads_without_calling_the_handler() {
    let fixture = fixture();
    let id = fixture["input"]["committed_update"].as_str().unwrap();
    let sequence = fixture["expected"]["committed_history"]["failure"]["sequence"]
        .as_u64()
        .unwrap();
    let accepted = update_event(
        "UpdateAccepted",
        sequence,
        json!({
            "update_id":id, "update_name":"record", "workflow_sequence":1,
            "arguments":encode_typed_envelope(&AvroValue::Array(vec![long_max()]), DEFAULT_CODEC).unwrap(),
        }),
    );
    let applied = update_event("UpdateApplied", sequence + 1, accepted.payload.clone());
    let completed = update_event(
        "UpdateCompleted",
        sequence + 2,
        json!({
            "update_id":id, "update_name":"record",
            "result":encode_typed_envelope(&AvroValue::Long(i64::MAX), DEFAULT_CODEC).unwrap(),
        }),
    );
    let task = workflow_task(WORKFLOW, vec![accepted, applied, completed], DEFAULT_CODEC);

    for register in [false, true] {
        let mut worker = test_worker();
        if register {
            worker.register_update_avro_value(WORKFLOW, "record", |_, _| async {
                panic!("a committed update's handler must not run on workflow replay")
            });
        }
        let commands = worker.execute_workflow_task(task.clone()).unwrap();
        assert_eq!(commands[0]["type"], "complete_workflow");
        assert_eq!(
            decode_wire_avro_value(&commands[0]["result"], DEFAULT_CODEC).unwrap(),
            AvroValue::Long(1)
        );
    }

    for (index, field, envelope) in [
        (
            0,
            "arguments",
            Some(json!({"codec":"synthetic-unsupported", "blob":"AA=="})),
        ),
        (0, "arguments", None),
        (2, "result", Some(json!({"codec":"avro", "blob":"AA=="}))),
        (2, "result", None),
    ] {
        let mut incompatible = task.clone();
        let payload = incompatible.history_events[index]
            .payload
            .as_object_mut()
            .unwrap();
        if let Some(envelope) = envelope {
            payload.insert(field.into(), envelope);
        } else {
            payload.remove(field);
        }
        let Err(Error::UpdateReplayFault {
            sequence: recorded, ..
        }) = test_worker().execute_workflow_task(incompatible)
        else {
            panic!("expected a structured fault for the unreadable committed update payload");
        };
        assert_eq!(recorded, Some(sequence + index as u64));
        let fault = update_replay::task_failure(recorded);
        assert_eq!(fault["reason"], PAYLOAD_TYPE_MISMATCH);
        assert_eq!(
            fault["message"],
            format!(
                "The worker could not decode the recorded update payload at history sequence {}.",
                sequence + index as u64
            )
        );
    }
}
