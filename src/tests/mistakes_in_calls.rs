//! A mistake in a call of the workflow's code fails the workflow task, whatever
//! the code does with the error, and the report names the call and the value.

use super::*;

fn run(case: &'static str) -> Result<Vec<Value>> {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("mistaken", move |ctx, _| async move {
        // Every error is dropped.
        match case {
            "activity name" => drop(ctx.activity("a\0b", json!([])).await),
            "child queue" => drop(
                ctx.start_child_workflow("child", ChildWorkflowOptions::new("a\0b"), json!([]))
                    .await,
            ),
            "attribute" => {
                drop(ctx.upsert_search_attributes(
                    SearchAttributeUpdate::new().keyword("Color", "a\0b")?,
                ));
            }
            "change ID" => drop(ctx.get_version("xa\0bx", 1, 1)),
            "memo key" => drop(ctx.upsert_memo(json!({"a b": 1}))),
            "stream name" => drop(ctx.close_workflow_stream("", None)),
            "message stream name" => drop(ctx.message_stream("a b")),
            "batch size" => drop(ctx.message_stream("inbox")?.receive(101).await),
            "compensation" => {
                let options = ActivityOptions::new().task_queue(" ");
                drop(
                    ctx.saga()
                        .add_compensation_with_options("undo", options, json!([])),
                );
            }
            _ => unreachable!("{case}"),
        }
        Ok(json!("went on"))
    });
    worker.execute_workflow_task(workflow_task("mistaken", Vec::new(), DEFAULT_CODEC))
}

#[test]
fn a_workflow_that_drops_the_error_of_a_mistake_fails_its_task() {
    for (case, rule, value) in [
        (
            "activity name",
            "activity_type of schedule_activity",
            r#""a\0b""#,
        ),
        ("child queue", "queue of start_child_workflow", r#""a\0b""#),
        (
            "attribute",
            "attributes.Color of upsert_search_attributes",
            r#""a\0b""#,
        ),
        (
            "change ID",
            "change_id of record_version_marker",
            r#""xa\0bx""#,
        ),
        ("memo key", "keys must match", r#""a b""#),
        ("stream name", "stream name must not be empty", ""),
        (
            "message stream name",
            "message stream names must contain",
            r#""a b""#,
        ),
        ("batch size", "max_items must be between", "101"),
        (
            "compensation",
            r#"activity "undo": task_queue must not be empty"#,
            r#"Some(" ")"#,
        ),
    ] {
        let error = run(case).expect_err(case);
        let whole = reportable_error_message(&error, false);
        assert!(
            whole.contains(rule) && whole.ends_with(value),
            "{case}: {whole}"
        );
        let withheld = reportable_error_message(&error, true);
        assert!(withheld.contains(rule), "{case}: {withheld}");
        assert!(
            value.is_empty() || !withheld.contains(value),
            "{case}: {withheld}"
        );
    }
}

#[test]
fn payloads_and_reports_can_hold_any_text() {
    let any = json!([
        {"type": "complete_workflow", "result": {"codec": "avro", "blob": "\0"}},
        {"type": "fail_workflow", "message": "\0", "exception": {"trace": ["\0"]}},
        {"type": "upsert_memo", "entries": {"codec": "avro", "blob": "\0"}},
    ]);
    wrong_calls::check_texts(any.as_array().unwrap()).unwrap();
}

#[test]
fn a_streams_error_reason_is_repaired() {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("failing-stream", |ctx, _| async move {
        ctx.error_workflow_stream("out", "a\0b", None)?;
        Ok(json!("went on"))
    });
    let commands = worker
        .execute_workflow_task(workflow_task("failing-stream", Vec::new(), DEFAULT_CODEC))
        .unwrap();
    assert_eq!(
        commands[0]["workflow_stream"]["error_reason"],
        "a\u{fffd}b"
    );
}
