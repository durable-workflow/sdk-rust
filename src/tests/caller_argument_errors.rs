use super::*;

fn assert_argument_error(error: Error, expected_operation: &str, expected_name: &str) {
    let rendered = error.to_string();
    let Error::ArgumentEncoding {
        operation,
        name,
        source,
    } = error
    else {
        panic!("expected an argument encoding error, got {rendered}");
    };
    assert_eq!(operation, expected_operation);
    assert_eq!(name, expected_name);
    assert!(
        matches!(source.as_ref(), Error::Codec(reason) if reason.starts_with("integer_overflow:"))
    );
    assert!(rendered.contains(&format!(
        "could not encode arguments for {operation} {name:?}"
    )));
}

#[test]
fn workflow_callers_own_activity_and_child_argument_overflow() {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "orders");
    worker.register_workflow("arguments", |ctx, _| async move {
        assert_argument_error(
            ctx.activity_typed::<_, Value>("orders.charge", u64::MAX)
                .await
                .unwrap_err(),
            "activity",
            "orders.charge",
        );
        assert_argument_error(
            ctx.start_child_workflow("child", ChildWorkflowOptions::new("orders"), u64::MAX)
                .await
                .unwrap_err(),
            "child workflow",
            "child",
        );
        Ok(Value::Null)
    });
    let task = workflow_task("arguments", Vec::new(), DEFAULT_CODEC);
    let commands = worker.execute_workflow_task(task).unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["type"], "complete_workflow");
}

#[tokio::test]
async fn signal_and_update_callers_own_argument_overflow() {
    let client = Client::new("http://127.0.0.1:9").unwrap();
    assert_argument_error(
        client
            .signal_workflow("order-42", "approve", u64::MAX)
            .await
            .unwrap_err(),
        "signal",
        "approve",
    );
    assert_argument_error(
        client
            .update_workflow("order-42", "amend", u64::MAX, None)
            .await
            .unwrap_err(),
        "update",
        "amend",
    );
}
