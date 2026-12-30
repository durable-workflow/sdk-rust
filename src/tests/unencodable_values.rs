//! A value that no payload can hold is a mistake in the code. It fails the
//! workflow task, whatever the workflow does with the error.

use super::*;

/// Maps within maps, `levels` deep.
fn nested(levels: usize) -> Value {
    (0..levels).fold(Value::Null, |inner, _| json!({ "in": inner }))
}

/// Avro's integers have 64 bits and a sign, and no SDK reads a value that is
/// nested more deeply than `MAX_DEPTH`.
fn bad_values() -> [Value; 2] {
    [json!(u64::MAX), nested(AvroDecodeLimits::MAX_DEPTH + 1)]
}

type Step =
    for<'a> fn(&'a WorkflowContext, Value) -> futures_util::future::BoxFuture<'a, Result<()>>;

const STEPS: [(&str, Step); 15] = [
    ("activity", |ctx, bad| {
        Box::pin(async move { ctx.activity("step", (bad,)).await.map(drop) })
    }),
    ("typed activity", |ctx, bad| {
        Box::pin(async move { ctx.activity_typed::<_, Value>("step", bad).await.map(drop) })
    }),
    ("local activity", |ctx, bad| {
        Box::pin(async move { ctx.local_activity("step", (bad,)).await.map(drop) })
    }),
    ("not awaited", |ctx, bad| {
        Box::pin(async move {
            drop(ctx.activity("step", (bad,)));
            Ok(())
        })
    }),
    ("child", |ctx, bad| {
        Box::pin(async move {
            let options = ChildWorkflowOptions::new("orders");
            ctx.start_child_workflow("child", options, (bad,))
                .await
                .map(drop)
        })
    }),
    ("side effect", |ctx, bad| {
        Box::pin(async move { ctx.side_effect(move || bad).map(drop) })
    }),
    ("side effect that isn't finite", |ctx, _| {
        Box::pin(async move {
            ctx.side_effect_avro_value(|| AvroValue::Double(f64::NAN))
                .map(drop)
        })
    }),
    ("signal", |ctx, bad| {
        Box::pin(async move {
            ctx.signal_external_workflow("other", "note", (bad,))
                .await
                .map(drop)
        })
    }),
    ("service operation", |ctx, bad| {
        Box::pin(async move {
            ctx.call_nexus_service("pay", "invoices", "create", (bad,))
                .await
                .map(drop)
        })
    }),
    ("continue as new", |ctx, bad| {
        Box::pin(async move { ctx.continue_as_new((bad,)).map(drop) })
    }),
    ("memo", |ctx, bad| {
        Box::pin(async move { ctx.upsert_memo(json!({ "note": bad })) })
    }),
    ("stream", |ctx, bad| {
        Box::pin(async move {
            let items = [WorkflowStreamAppendItem::new(bad)?];
            ctx.append_workflow_stream("news", &items, None)
        })
    }),
    ("compensation", |ctx, bad| {
        Box::pin(async move { ctx.saga().add_compensation("undo", (bad,)).map(drop) })
    }),
    ("group", |ctx, bad| {
        Box::pin(async move {
            let members = vec![
                ParallelOperation::activity("step", (1,)),
                ParallelOperation::group(vec![ParallelOperation::activity("step", (bad,))]),
            ];
            ctx.parallel(members).await.map(drop)
        })
    }),
    ("race", |ctx, bad| {
        Box::pin(async move {
            let members = vec![
                ParallelOperation::activity("step", (bad,)),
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

/// The conversion of the deepest value succeeds. The list of arguments is one
/// level too many.
const ONLY_ARGUMENT: [(&str, Step); 7] = [
    ("activity", |ctx, value| {
        Box::pin(async move { ctx.activity("step", value).await.map(drop) })
    }),
    ("local activity", |ctx, value| {
        Box::pin(async move { ctx.local_activity("step", value).await.map(drop) })
    }),
    ("child", |ctx, value| {
        Box::pin(async move {
            let options = ChildWorkflowOptions::new("orders");
            ctx.start_child_workflow("child", options, value)
                .await
                .map(drop)
        })
    }),
    ("signal", |ctx, value| {
        Box::pin(async move {
            ctx.signal_external_workflow("other", "note", value)
                .await
                .map(drop)
        })
    }),
    ("continue as new", |ctx, value| {
        Box::pin(async move { ctx.continue_as_new(value).map(drop) })
    }),
    ("compensation", |ctx, value| {
        Box::pin(async move { ctx.saga().add_compensation("undo", value).map(drop) })
    }),
    ("group", |ctx, value| {
        Box::pin(async move {
            let members = vec![ParallelOperation::activity("step", value)];
            ctx.parallel(members).await.map(drop)
        })
    }),
];

fn assert_fails_the_task(name: &str, step: Step, bad: &Value) {
    let ignored = bad.clone();
    let error = run(Vec::new(), move |ctx| {
        let bad = ignored.clone();
        Box::pin(async move {
            let _ = step(&ctx, bad).await;
            ctx.activity("step", ("after",)).await?;
            Ok(AvroValue::Null)
        })
    });
    assert_encode_failure(name, &error);
    let returned = bad.clone();
    let error = run(Vec::new(), move |ctx| {
        let bad = returned.clone();
        Box::pin(async move { step(&ctx, bad).await.map(|()| AvroValue::Null) })
    });
    assert_encode_failure(name, &error);
}

#[test]
fn a_step_with_such_a_value_fails_the_task_even_if_the_workflow_ignores_it() {
    for (name, step) in STEPS {
        for bad in bad_values() {
            assert_fails_the_task(name, step, &bad);
        }
    }
    for (name, step) in ONLY_ARGUMENT {
        assert_fails_the_task(name, step, &nested(AvroDecodeLimits::MAX_DEPTH));
    }
}

/// The next step's record was taken for this one's, and the next step ran again.
#[test]
fn it_never_takes_the_record_of_the_next_step() {
    let scheduled = json!({"sequence": 1, "activity_type": "step", "activity_execution_id": "a-1"});
    let history = vec![
        json!({"sequence": 1, "event_type": "WorkflowStarted", "payload": {}}),
        json!({"sequence": 2, "event_type": "ActivityScheduled", "payload": scheduled}),
    ];
    let only_argument = nested(AvroDecodeLimits::MAX_DEPTH);
    for arguments in bad_values().into_iter().chain([only_argument]) {
        let error = run(history.clone(), move |ctx| {
            let arguments = arguments.clone();
            Box::pin(async move {
                let _ = ctx.activity("step", arguments).await;
                ctx.activity("step", ("after",)).await?;
                Ok(AvroValue::Null)
            })
        });
        assert_encode_failure("replay", &error);
    }
}

#[test]
fn a_result_with_such_a_value_fails_the_task() {
    let mut worker = Worker::new(Client::new("http://unused.invalid").unwrap(), "orders");
    let [large, deep] = bad_values();
    for (name, bad) in [("large", large), ("deep", deep)] {
        let result = bad.clone();
        worker.register_workflow(name, move |_, _| {
            let result = result.clone();
            async { Ok(result) }
        });
        worker.register_typed_workflow(format!("typed {name}"), move |_, (): ()| {
            let result = bad.clone();
            async { Ok(result) }
        });
    }
    worker.register_workflow_avro_value("not finite", |_, _| async {
        Ok(AvroValue::Double(f64::NAN))
    });
    for name in ["large", "deep", "typed large", "typed deep", "not finite"] {
        let task = serde_json::from_value(json!({
            "task_id": "task-1", "workflow_id": "wf-1", "run_id": "run-1", "workflow_type": name,
            "task_queue": "orders", "payload_codec": DEFAULT_CODEC, "lease_owner": "worker-1",
            "workflow_task_attempt": 1, "history_events": [],
        }))
        .unwrap();
        assert_encode_failure(name, &worker.execute_workflow_task(task).unwrap_err());
    }
}
