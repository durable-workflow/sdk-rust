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
fn a_claimed_update_refuses_bad_arguments_without_poisoning_later_tasks() {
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
        let accepted = update_event(
            "UpdateAccepted",
            4,
            json!({
                "update_id": update_id, "update_name":"record", "arguments":arguments,
            }),
        );
        let mut task = workflow_task(WORKFLOW, vec![accepted.clone()], DEFAULT_CODEC);
        task.workflow_update_id = Some(update_id.to_owned());
        let commands = worker.execute_workflow_task(task).unwrap();
        assert_eq!(
            commands,
            [update_replay::argument_decode_failure(update_id)]
        );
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
        let ordinary_task = workflow_task(WORKFLOW, vec![accepted, failed], DEFAULT_CODEC);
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
            "UpdateAccepted",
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

#[derive(Clone, Copy)]
enum HandlerBehavior {
    Compatible,
    Incompatible,
    HandlerError,
    Panic,
    InvalidResult,
    Missing,
}

#[test]
fn a_recorded_success_checks_input_and_outcome_at_the_admission_boundary() {
    let fixture = fixture();
    let id = fixture["input"]["committed_update"].as_str().unwrap();
    let accepted_sequence = fixture["expected"]["committed_history"]["failure"]["sequence"]
        .as_u64()
        .unwrap();
    let accepted = update_event(
        "UpdateAccepted",
        accepted_sequence,
        json!({
            "update_id":id, "update_name":"record", "workflow_sequence":1,
            "arguments":encode_typed_envelope(&AvroValue::Array(vec![long_max()]), DEFAULT_CODEC).unwrap(),
        }),
    );
    let applied = update_event(
        "UpdateApplied",
        accepted_sequence + 1,
        accepted.payload.clone(),
    );
    let completed = update_event(
        "UpdateCompleted",
        accepted_sequence + 2,
        json!({
            "update_id":id, "update_name":"record",
            "result":encode_typed_envelope(&AvroValue::Long(i64::MAX), DEFAULT_CODEC).unwrap(),
        }),
    );
    let task = workflow_task(WORKFLOW, vec![accepted, applied, completed], DEFAULT_CODEC);

    for (index, field) in [(0, "arguments"), (2, "result")] {
        let mut incompatible = task.clone();
        incompatible.history_events[index].payload[field]["codec"] = json!("synthetic-unsupported");
        let Err(Error::UpdateReplayFault { reason, sequence }) =
            test_worker().execute_workflow_task(incompatible)
        else {
            panic!("expected an unsupported update codec to fault the recorded event");
        };
        assert_eq!(reason, PAYLOAD_TYPE_MISMATCH);
        assert_eq!(sequence, Some(accepted_sequence + index as u64));
        assert!(!update_replay::task_failure(reason, sequence)
            .to_string()
            .contains("synthetic-unsupported"));
    }

    for (behavior, expected) in [
        (HandlerBehavior::Compatible, None),
        (HandlerBehavior::Incompatible, Some(PAYLOAD_TYPE_MISMATCH)),
        (
            HandlerBehavior::HandlerError,
            Some(update_replay::RECORDED_DETAIL_MISMATCH),
        ),
        (
            HandlerBehavior::Panic,
            Some(update_replay::RECORDED_DETAIL_MISMATCH),
        ),
        (
            HandlerBehavior::InvalidResult,
            Some(update_replay::RECORDED_DETAIL_MISMATCH),
        ),
        (
            HandlerBehavior::Missing,
            Some(update_replay::HANDLER_UNAVAILABLE),
        ),
    ] {
        let mut worker = test_worker();
        if !matches!(behavior, HandlerBehavior::Missing) {
            worker.register_update_avro_value(
                WORKFLOW,
                "record",
                move |context, arguments| async move {
                    assert_eq!(
                        context.history_events.last().unwrap().event_type,
                        "UpdateAccepted"
                    );
                    match behavior {
                        HandlerBehavior::Compatible => {
                            let fields = arguments
                                .deserialize::<Vec<BTreeMap<String, i64>>>()
                                .map_err(|_| Error::UpdateArgumentDecode)?;
                            Ok(AvroValue::Long(fields[0]["Value"]))
                        }
                        HandlerBehavior::Incompatible => {
                            arguments
                                .deserialize::<Vec<BTreeMap<String, BTreeMap<String, i64>>>>()
                                .map_err(|_| Error::UpdateArgumentDecode)?;
                            Ok(AvroValue::Null)
                        }
                        HandlerBehavior::HandlerError => {
                            Err(Error::Codec("synthetic handler detail".into()))
                        }
                        HandlerBehavior::Panic => panic!("synthetic panic"),
                        HandlerBehavior::InvalidResult => Ok(AvroValue::Double(f64::INFINITY)),
                        HandlerBehavior::Missing => unreachable!(),
                    }
                },
            );
        }
        let result = worker.execute_workflow_task(task.clone());
        if let Some(expected) = expected {
            let Err(Error::UpdateReplayFault { reason, sequence }) = result else {
                panic!("expected a typed replay fault for {expected}");
            };
            assert_eq!(reason, expected);
            let wire = update_replay::task_failure(reason, sequence);
            assert_eq!(wire["sequence"], accepted_sequence);
            assert_eq!(wire["reason"], expected);
            assert!(!wire.to_string().contains("synthetic"));
        } else {
            assert_eq!(result.unwrap()[0]["type"], "complete_workflow");
        }
    }
}
