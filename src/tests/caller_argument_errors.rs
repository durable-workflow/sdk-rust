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
fn a_failed_task_names_the_step_whose_argument_overflows() {
    for (kind, name) in [
        ("activity", "orders.charge"),
        ("activity", "orders.local_charge"),
        ("child workflow", "child"),
    ] {
        let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "orders");
        worker.register_workflow("arguments", move |ctx, _| async move {
            match name {
                "orders.charge" => ctx.activity_typed(name, u64::MAX).await,
                "orders.local_charge" => ctx.local_activity_typed(name, u64::MAX).await,
                _ => ctx
                    .start_child_workflow(name, ChildWorkflowOptions::new("orders"), u64::MAX)
                    .await
                    .map(|_| Value::Null),
            }
        });
        let task = workflow_task("arguments", Vec::new(), DEFAULT_CODEC);
        let error = worker.execute_workflow_task(task).unwrap_err().to_string();
        assert!(
            error.contains(&format!("could not encode arguments for {kind} {name:?}"))
                && error.contains("integer_overflow:"),
            "{error}"
        );
    }
}

#[test]
fn grouped_activity_and_child_serialize_arguments_at_the_call_site() {
    let ParallelOperation::Activity { arguments, .. } =
        ParallelOperation::activity("orders.charge", u64::MAX)
    else {
        panic!("expected an activity operation");
    };
    assert_argument_error(arguments.unwrap_err(), "activity", "orders.charge");

    let ParallelOperation::ChildWorkflow { arguments, .. } =
        ParallelOperation::child_workflow("child", ChildWorkflowOptions::new("orders"), u64::MAX)
    else {
        panic!("expected a child workflow operation");
    };
    assert_argument_error(arguments.unwrap_err(), "child workflow", "child");
}

#[test]
fn typed_result_errors_name_the_requested_type() {
    let error = decode_caller_result::<u64>(
        AvroValue::String("result".into()),
        HandlerKind::Activity,
        "orders.charge",
    )
    .unwrap_err();
    assert!(matches!(
        &error,
        Error::ResultDecoding {
            operation: HandlerKind::Activity,
            name,
            rust_type: "u64",
            source,
        } if name == "orders.charge" && matches!(source.as_ref(), Error::Codec(_))
    ));
    assert!(error
        .to_string()
        .contains("could not decode the result from activity \"orders.charge\" as u64"));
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
