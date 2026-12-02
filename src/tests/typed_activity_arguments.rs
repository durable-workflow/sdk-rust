use super::*;

#[tokio::test]
async fn typed_activity_handler_reads_the_complete_positional_argument_list() {
    let client = Client::new("http://127.0.0.1:9").unwrap();
    let mut worker = Worker::new(client, "orders");
    worker.register_typed_activity_args(
        "orders.charge",
        |_ctx, (order, cents): (String, u64)| async move { Ok(format!("{order}:{cents}")) },
    );
    worker.register_typed_activity_args("orders.total", |_ctx, (cents,): (Vec<u64>,)| async move {
        Ok(cents.into_iter().sum::<u64>())
    });
    worker.register_typed_activity_args("orders.sum_args", |_ctx, cents: Vec<u64>| async move {
        Ok(cents.into_iter().sum::<u64>())
    });
    worker.register_typed_activity(
        "orders.total_single_request",
        |_ctx, cents: Vec<u64>| async move { Ok(cents.into_iter().sum::<u64>()) },
    );
    for (activity_type, arguments, expected) in [
        (
            "orders.charge",
            json!(["order-42", 500]),
            json!("order-42:500"),
        ),
        ("orders.total", json!([[12, 34]]), json!(46)),
        ("orders.total", json!([[]]), json!(0)),
        ("orders.sum_args", json!([12, 34]), json!(46)),
        ("orders.total_single_request", json!([[12, 34]]), json!(46)),
    ] {
        let task: ActivityTask = serde_json::from_value(json!({
            "task_id": "activity-positional",
            "activity_type": activity_type,
            "payload_codec": DEFAULT_CODEC,
            "arguments": fixture_envelope(arguments),
        }))
        .unwrap();
        assert_eq!(
            worker
                .execute_activity_task(task)
                .await
                .unwrap()
                .into_json()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn positional_activity_calls_replay_the_original_argument_vector() {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "orders");
    worker.register_typed_workflow("checkout", |ctx, (): ()| async move {
        ctx.activity_typed::<_, String>("orders.charge", ("order-42", 500_u64))
            .await
    });
    worker.register_typed_workflow("total", |ctx, (): ()| async move {
        ctx.activity_typed::<_, u64>("orders.total", (vec![12_u64, 34],))
            .await
    });
    worker.register_typed_workflow("no_args", |ctx, (): ()| async move {
        ctx.activity_typed::<_, Value>("orders.total", ()).await
    });
    worker.register_typed_workflow("one_null", |ctx, (): ()| async move {
        ctx.activity_typed::<_, Value>("orders.total", ((),)).await
    });

    for (workflow, activity, expected) in [
        ("checkout", "orders.charge", json!(["order-42", 500])),
        ("total", "orders.total", json!([[12, 34]])),
        ("no_args", "orders.total", json!([])),
        ("one_null", "orders.total", json!([null])),
    ] {
        let commands = worker
            .execute_workflow_task(workflow_task(workflow, Vec::new(), DEFAULT_CODEC))
            .unwrap();
        assert_eq!(commands[0]["type"], "schedule_activity");
        assert_eq!(commands[0]["activity_type"], activity);
        assert_eq!(
            decode_wire_value(&commands[0]["arguments"], DEFAULT_CODEC).unwrap(),
            expected
        );
    }

    // This is the array shape written by `activity_typed` before the
    // positional registration API existed.
    let history = vec![
        history_event(
            "ActivityScheduled",
            json!({"sequence":1,"activity_type":"orders.charge",
            "arguments":fixture_envelope(json!(["order-42", 500]))}),
        ),
        history_event(
            "ActivityCompleted",
            json!({"sequence":1,"activity_type":"orders.charge",
            "result":fixture_envelope(json!("captured"))}),
        ),
    ];
    let commands = worker
        .execute_workflow_task(workflow_task("checkout", history, DEFAULT_CODEC))
        .unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "complete_workflow");
    assert_eq!(
        decode_wire_value(&commands[0]["result"], DEFAULT_CODEC).unwrap(),
        json!("captured")
    );
}
