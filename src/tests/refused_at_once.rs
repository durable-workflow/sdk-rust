//! What no Server accepts is refused before the worker looks at the history. A
//! workflow that catches the error and goes on replays (.github#989).

use super::*;

/// The last two have a character that `str::trim` leaves.
const NAMES: [&str; 7] = [
    "",
    "  ",
    " order",
    "order ",
    "order\n",
    "order\u{200b}",
    "\u{feff}order",
];

/// Every step that names something, with that name.
async fn step(ctx: WorkflowContext, step: &str, name: &str) -> Result<()> {
    let service = |endpoint: &str, service: &str, operation: &str| {
        ctx.call_nexus_service(endpoint, service, operation, json!([]))
    };
    let child = |options| ctx.start_child_workflow("child", options, json!([]));
    let options = || ChildWorkflowOptions::new("queue");
    let zero = |options: ChildWorkflowOptions| {
        ParallelOperation::child_workflow("child", options, json!([]))
    };
    match step {
        "activity type" => ctx.activity(name, json!([])).await.map(drop),
        "local activity type" => ctx.local_activity(name, json!([])).await.map(drop),
        "grouped activity type" => ctx
            .parallel(vec![ParallelOperation::activity(name, json!([]))])
            .await
            .map(drop),
        "raced activity type" => ctx
            .select(vec![
                ParallelOperation::activity(name, json!([])),
                ParallelOperation::timer(Duration::from_secs(1)),
            ])
            .await
            .map(drop),
        "child workflow type" => ctx
            .start_child_workflow(name, options(), json!([]))
            .await
            .map(drop),
        "grouped child workflow type" => ctx
            .parallel(vec![ParallelOperation::child_workflow(
                name,
                options(),
                json!([]),
            )])
            .await
            .map(drop),
        "change ID" => ctx.get_version(name, 0, 1).map(drop),
        "patched change ID" => ctx.patched(name).map(drop),
        "retired change ID" => ctx.deprecate_patch(name),
        "signal name" => ctx.wait_signal(name).await.map(drop),
        "raced signal name" => ctx
            .select(vec![
                ParallelOperation::signal(name),
                ParallelOperation::signal("other"),
            ])
            .await
            .map(drop),
        "signal_name" => ctx
            .signal_external_workflow("order", name, json!([]))
            .await
            .map(drop),
        "workflow_id" => ctx
            .signal_external_workflow(name, "go", json!([]))
            .await
            .map(drop),
        "service endpoint" => service(name, "service", "operation").await.map(drop),
        "service name" => service("endpoint", name, "operation").await.map(drop),
        "service operation" => service("endpoint", "service", name).await.map(drop),
        "execution_timeout_seconds" => child(options().execution_timeout_seconds(0))
            .await
            .map(drop),
        "run_timeout_seconds" => child(options().run_timeout_seconds(0)).await.map(drop),
        "retry_policy.max_attempts" => {
            let mut options = options();
            options.retry_policy = Some(ChildWorkflowRetryPolicy {
                max_attempts: Some(0),
                ..Default::default()
            });
            child(options).await.map(drop)
        }
        "grouped run_timeout_seconds" => ctx
            .parallel(vec![zero(options().run_timeout_seconds(0))])
            .await
            .map(drop),
        other => panic!("{other}"),
    }
}

fn worker(kind: &'static str, name: &'static str, caught: bool) -> Worker {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("refused", move |ctx, _| async move {
        let refused = step(ctx.clone(), kind, name).await;
        if !caught {
            return refused.map(|()| Value::Null);
        }
        let error = refused.unwrap_err().to_string();
        let first = ["local ", "grouped ", "raced ", "patched ", "retired "];
        let field = first.iter().find_map(|first| kind.strip_prefix(first));
        let field = field.unwrap_or(kind);
        // An empty name in a race is refused with the race's own words.
        let field = field.replace("signal name", "signal");
        assert!(error.contains(&field), "{kind}: {error}");
        Ok(json!(ctx.side_effect(|| 1)?))
    });
    worker
}

#[test]
fn what_no_server_accepts_is_refused_before_the_history() {
    let names = [
        "activity type",
        "local activity type",
        "grouped activity type",
        "raced activity type",
        "child workflow type",
        "grouped child workflow type",
        "signal name",
        "raced signal name",
        "signal_name",
        "workflow_id",
        "service endpoint",
        "service name",
        "service operation",
    ];
    let limits = [
        "execution_timeout_seconds",
        "run_timeout_seconds",
        "retry_policy.max_attempts",
        "grouped run_timeout_seconds",
    ];
    let names = names
        .into_iter()
        .flat_map(|kind| NAMES.map(|name| (kind, name)));
    let recorded = json!({"sequence": 1, "result": fixture_envelope(json!(1))});
    let recorded = history_event("SideEffectRecorded", recorded);
    for (kind, name) in names.chain(limits.map(|kind| (kind, ""))) {
        let run = |caught, history| {
            worker(kind, name, caught)
                .execute_workflow_task(workflow_task("refused", history, DEFAULT_CODEC))
                .unwrap_or_else(|error| panic!("{kind} {name:?}: {error}"))
        };
        let types = |commands: Vec<Value>| {
            commands
                .into_iter()
                .map(|command| command["type"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        // Nobody catches it: the run fails, and says why.
        assert_eq!(
            types(run(false, Vec::new())),
            ["fail_workflow"],
            "{kind} {name:?}"
        );
        let went_on = types(run(true, Vec::new()));
        assert_eq!(
            went_on,
            ["record_side_effect", "complete_workflow"],
            "{kind} {name:?}"
        );
        let replayed = types(run(true, vec![recorded.clone()]));
        assert_eq!(replayed, ["complete_workflow"], "{kind} {name:?}");
    }
}

/// A change ID that is refused ends the run, also if the workflow catches the
/// error. A replay with a later step there would take the version for one that
/// was added to a running workflow, as it does today.
#[test]
fn a_change_id_that_no_server_accepts_ends_the_run_at_a_new_step_only() {
    let later = json!({"sequence": 1, "result": fixture_envelope(json!(1))});
    let later = history_event("SideEffectRecorded", later);
    for kind in ["change ID", "patched change ID", "retired change ID"] {
        for name in NAMES {
            for caught in [false, true] {
                let mut worker = worker(kind, name, caught);
                worker.register_workflow("ignored", move |ctx, _| async move {
                    let version = step(ctx.clone(), kind, name).await;
                    Ok(json!([version.is_ok(), ctx.side_effect(|| 1)?]))
                });
                let run = |workflow, history| {
                    let task = workflow_task(workflow, history, DEFAULT_CODEC);
                    worker.execute_workflow_task(task)
                };
                let commands = run("refused", Vec::new()).unwrap();
                assert_eq!(commands.len(), 1, "{kind} {name:?} {commands:?}");
                assert_eq!(commands[0]["type"], "fail_workflow", "{kind} {name:?}");
                let message = commands[0]["message"].as_str().unwrap();
                assert!(message.starts_with("invalid change ID"), "{message}");
                // A later step: the version from before the change, if the call
                // allows it. No ID gives an error, and so does a range from 0.
                let commands = run("ignored", vec![later.clone()]).unwrap();
                let result = decode_wire_value(&commands[0]["result"], DEFAULT_CODEC).unwrap();
                let older = !name.trim().is_empty() && kind != "change ID";
                assert_eq!(result, json!([older, 1]), "{kind} {name:?}");
            }
        }
    }
}

/// The options of a recorded child apply, whatever the code says now.
#[test]
fn a_recorded_child_keeps_its_own_limits() {
    for kind in ["run_timeout_seconds", "retry_policy.max_attempts"] {
        let scheduled = json!({"sequence": 1, "child_call_id": "call",
            "child_workflow_instance_id": "id", "child_workflow_run_id": "run",
            "child_workflow_type": "child"});
        let scheduled = history_event("ChildWorkflowScheduled", scheduled);
        let task = workflow_task("refused", vec![scheduled], DEFAULT_CODEC);
        let commands = worker(kind, "", false).execute_workflow_task(task).unwrap();
        assert!(commands.is_empty(), "{kind}: {commands:?}");
    }
}

/// The Server takes the characters from the ends of these, too. The SDK does the
/// same, so the replay finds the condition again.
#[test]
fn a_condition_is_known_by_the_key_that_the_server_records() {
    let opened = json!({"sequence": 1, "condition_wait_id": "wait", "condition_key": "paid",
        "condition_definition_fingerprint": "v1"});
    for key in [" paid ", "paid\u{200b}", "\u{feff}paid\n"] {
        let ctx = workflow_context(vec![history_event("ConditionWaitOpened", opened.clone())]);
        let options = ConditionWaitOptions::new(key, "v1\u{200b}");
        let mut wait = Box::pin(ctx.wait_condition(options, || Ok(false)));
        let mut cx = TaskContext::from_waker(noop_waker_ref());
        assert!(wait.as_mut().poll(&mut cx).is_pending(), "{key:?}");
        assert!(ctx.take_commands().unwrap().is_empty(), "{key:?}");
    }
}

/// A handler with such a name would never get a task that it can do.
#[tokio::test]
async fn a_worker_with_such_a_handler_does_not_start() {
    for name in NAMES {
        for kind in ["workflow type", "activity type"] {
            let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
            if kind == "workflow type" {
                worker.register_workflow(name, |_, _| async { Ok(json!(1)) });
            } else {
                worker.register_activity(name, |_, input| async move { Ok(input) });
            }
            let error = worker.register().await.unwrap_err();
            let refused = matches!(&error, Error::InvalidName { field, .. } if *field == kind);
            assert!(refused, "{kind} {name:?}: {error}");
        }
    }
}
