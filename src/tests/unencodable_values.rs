//! A value that no payload can hold is a mistake in the code. It fails the
//! workflow task, whatever the workflow does with the error.

use super::*;

/// Avro's integers have 64 bits and a sign.
const BAD: u64 = u64::MAX;

type Step = for<'a> fn(&'a WorkflowContext) -> futures_util::future::BoxFuture<'a, Result<()>>;

const STEPS: [(&str, Step); 14] = [
    ("activity", |ctx| {
        Box::pin(async { ctx.activity("step", (BAD,)).await.map(drop) })
    }),
    ("typed activity", |ctx| {
        Box::pin(async { ctx.activity_typed::<_, Value>("step", BAD).await.map(drop) })
    }),
    ("local activity", |ctx| {
        Box::pin(async { ctx.local_activity("step", (BAD,)).await.map(drop) })
    }),
    ("not awaited", |ctx| {
        Box::pin(async {
            drop(ctx.activity("step", (BAD,)));
            Ok(())
        })
    }),
    ("child", |ctx| {
        Box::pin(async {
            let options = ChildWorkflowOptions::new("orders");
            ctx.start_child_workflow("child", options, (BAD,))
                .await
                .map(drop)
        })
    }),
    ("side effect", |ctx| {
        Box::pin(async { ctx.side_effect(|| BAD).map(drop) })
    }),
    ("signal", |ctx| {
        Box::pin(async {
            ctx.signal_external_workflow("other", "note", (BAD,))
                .await
                .map(drop)
        })
    }),
    ("service operation", |ctx| {
        Box::pin(async {
            ctx.call_nexus_service("pay", "invoices", "create", (BAD,))
                .await
                .map(drop)
        })
    }),
    ("continue as new", |ctx| {
        Box::pin(async { ctx.continue_as_new((BAD,)).map(drop) })
    }),
    ("memo", |ctx| {
        Box::pin(async { ctx.upsert_memo(json!({ "note": BAD })) })
    }),
    ("stream", |ctx| {
        Box::pin(async {
            let items = [WorkflowStreamAppendItem::new(BAD)?];
            ctx.append_workflow_stream("news", &items, None)
        })
    }),
    ("compensation", |ctx| {
        Box::pin(async { ctx.saga().add_compensation("undo", (BAD,)).map(drop) })
    }),
    ("group", |ctx| {
        Box::pin(async {
            let members = vec![
                ParallelOperation::activity("step", (1,)),
                ParallelOperation::group(vec![ParallelOperation::activity("step", (BAD,))]),
            ];
            ctx.parallel(members).await.map(drop)
        })
    }),
    ("race", |ctx| {
        Box::pin(async {
            let members = vec![
                ParallelOperation::activity("step", (BAD,)),
                ParallelOperation::timer(Duration::from_secs(1)),
            ];
            ctx.select(members).await.map(drop)
        })
    }),
];

fn run(
    history: Vec<Value>,
    code: impl Fn(WorkflowContext) -> WorkflowFuture + Send + Sync + 'static,
) -> Error {
    let mut worker = Worker::new(Client::new("http://unused.invalid").unwrap(), "orders");
    worker.register_workflow_avro_value("flow", move |ctx, _| code(ctx));
    let task = serde_json::from_value(json!({
        "task_id": "task-1", "workflow_id": "wf-1", "run_id": "run-1", "workflow_type": "flow",
        "task_queue": "orders", "payload_codec": DEFAULT_CODEC, "lease_owner": "worker-1",
        "workflow_task_attempt": 1, "history_events": history,
    }))
    .unwrap();
    worker.execute_workflow_task(task).unwrap_err()
}

fn assert_encode_failure(name: &str, error: &Error) {
    let failure = unencodable::task_failure(error, false)
        .unwrap_or_else(|| panic!("{name} failed the task with {error}"));
    assert_eq!(failure["reason"], "payload_encode_failed", "{name}");
}

#[test]
fn a_step_with_such_a_value_fails_the_task_even_if_the_workflow_ignores_it() {
    for (name, step) in STEPS {
        let error = run(Vec::new(), move |ctx| {
            Box::pin(async move {
                let _ = step(&ctx).await;
                ctx.activity("step", ("after",)).await?;
                Ok(AvroValue::Null)
            })
        });
        assert_encode_failure(name, &error);
        let error = run(Vec::new(), move |ctx| {
            Box::pin(async move { step(&ctx).await.map(|()| AvroValue::Null) })
        });
        assert_encode_failure(name, &error);
    }
}

/// The next step's record was taken for this one's, and the next step ran again.
#[test]
fn it_never_takes_the_record_of_the_next_step() {
    let scheduled = json!({"sequence": 1, "activity_type": "step", "activity_execution_id": "a-1"});
    let error = run(
        vec![
            json!({"sequence": 1, "event_type": "WorkflowStarted", "payload": {}}),
            json!({"sequence": 2, "event_type": "ActivityScheduled", "payload": scheduled}),
        ],
        |ctx| {
            Box::pin(async move {
                let _ = ctx.activity("step", (BAD,)).await;
                ctx.activity("step", ("after",)).await?;
                Ok(AvroValue::Null)
            })
        },
    );
    assert_encode_failure("replay", &error);
}

#[test]
fn a_result_with_such_a_value_fails_the_task() {
    let mut worker = Worker::new(Client::new("http://unused.invalid").unwrap(), "orders");
    worker.register_workflow("untyped", |_, _| async { Ok(json!(BAD)) });
    worker.register_typed_workflow("typed", |_, (): ()| async { Ok(BAD) });
    for workflow_type in ["untyped", "typed"] {
        let task = serde_json::from_value(json!({
            "task_id": "task-1", "workflow_id": "wf-1", "run_id": "run-1", "workflow_type": workflow_type,
            "task_queue": "orders", "payload_codec": DEFAULT_CODEC, "lease_owner": "worker-1",
            "workflow_task_attempt": 1, "history_events": [],
        }))
        .unwrap();
        assert_encode_failure(
            workflow_type,
            &worker.execute_workflow_task(task).unwrap_err(),
        );
    }
}
