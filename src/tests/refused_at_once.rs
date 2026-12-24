//! What no Server accepts is refused before the worker looks at the history. A
//! workflow that catches the error and goes on replays (.github#989).

use super::*;

const NAMES: [&str; 5] = ["", "  ", " order", "order ", "order\n"];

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
        "change ID",
        "patched change ID",
        "retired change ID",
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

#[tokio::test]
async fn a_start_with_such_a_workflow_type_sends_nothing() {
    let client = Client::new("http://127.0.0.1:9").unwrap();
    for name in NAMES {
        let started = client.start_workflow(name, "queue", "id", json!([])).await;
        assert!(
            matches!(
                started,
                Err(Error::InvalidName {
                    field: "workflow type",
                    ..
                })
            ),
            "{name:?}"
        );
    }
}
