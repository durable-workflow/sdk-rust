//! sdk-rust#610: a parent gives its child workflow an explicit workflow ID
//! (`ChildWorkflowOptions::workflow_id`) on an isolated native Server that
//! advertises `child_workflow_explicit_id`.
//!
//! Covers a single child that continues as new under the same ID, two children
//! of a parallel group, the recorded `requested_child_id`, cold replay of the
//! parent's export (and its refusal when the ID changes), and an ID that
//! already names a closed workflow, which the Server refuses with
//! `child_workflow_id_unavailable` without recording anything.
//!
//! Run with `DURABLE_WORKFLOW_LOCAL_ISOLATED=1`,
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN`, then
//! `cargo test --test child_workflow_id_server -- --ignored`.
use durable_workflow::{
    json, testing::WorkflowEnvironment, testing::WorkflowHistory, ChildWorkflowOptions, Client,
    ParallelOperation, ParallelResult, Value, Worker, WorkflowCommandOptions,
    WorkflowResultOptions,
};
use std::time::Duration;

fn events<'a>(history: &'a Value, kind: &'a str) -> Vec<&'a Value> {
    history["history_events"]
        .as_array()
        .expect("exported history")
        .iter()
        .filter(|event| event["type"] == kind || event["event_type"] == kind)
        .collect()
}

/// `id_suffix` lets the replay check run the parent with a changed ID.
fn register(worker: &mut Worker, queue: &str, id_suffix: &'static str) {
    let child_queue = queue.to_string();
    worker.register_workflow("child-id.parent", move |ctx, input| {
        let queue = child_queue.clone();
        async move {
            let id = format!("{}{id_suffix}", input[0].as_str().unwrap());
            let child = ctx
                .start_child_workflow(
                    "child-id.child",
                    ChildWorkflowOptions::new(queue).workflow_id(id),
                    json!([0]),
                )
                .await?;
            Ok(json!({
                "child_workflow_id": child.child.workflow_id,
                "child_run_id": child.child.run_id,
                "result": child.result,
            }))
        }
    });
    let group_queue = queue.to_string();
    worker.register_workflow("child-id.group", move |ctx, input| {
        let queue = group_queue.clone();
        async move {
            let ids = input.as_array().unwrap().clone();
            let results = ctx
                .parallel(
                    ids.iter()
                        .map(|id| {
                            ParallelOperation::child_workflow(
                                "child-id.child",
                                ChildWorkflowOptions::new(queue.clone())
                                    .workflow_id(id.as_str().unwrap()),
                                json!([1]),
                            )
                        })
                        .collect(),
                )
                .await?;
            Ok(json!(results
                .into_iter()
                .map(|result| match result {
                    ParallelResult::ChildWorkflow(child) => json!(child.child.workflow_id),
                    other => json!(format!("{other:?}")),
                })
                .collect::<Vec<_>>()))
        }
    });
    // The child continues as new once, keeping its workflow ID.
    worker.register_workflow("child-id.child", |ctx, input| async move {
        if input[0] == 0 {
            return ctx.continue_as_new(json!([1]));
        }
        Ok(json!("shipped"))
    });
}

#[tokio::test]
#[ignore = "requires an isolated native Server that advertises child_workflow_explicit_id"]
async fn a_parent_names_its_child_workflow() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let origin = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let client = Client::builder(origin)
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let info = client.cluster_info().await.unwrap();
    assert_eq!(
        info["capabilities"]["child_workflow_explicit_id"], true,
        "{info}"
    );

    let queue = format!("child-id-{}", durable_workflow::Uuid::new_v4().simple());
    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(10));
    register(&mut worker, &queue, "");
    worker.register().await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut running = tokio::spawn(async move {
        worker
            .run_until(async {
                let _ = stopped.await;
            })
            .await
    });
    let options = WorkflowResultOptions::new().timeout(Duration::from_secs(60));
    macro_rules! result {
        ($handle:expr) => {
            tokio::select! {
                result = $handle.result(options) => result.unwrap(),
                exit = &mut running => panic!("worker stopped: {exit:?}"),
            }
        };
    }

    // One child, named by the parent, that continues as new.
    let child_id = format!("{queue}:order-42.shipment_1");
    let parent = client
        .start_workflow(
            "child-id.parent",
            &queue,
            &format!("{queue}-parent"),
            json!([child_id]),
        )
        .await
        .unwrap();
    let outcome = result!(parent);
    assert_eq!(outcome["child_workflow_id"], child_id.as_str(), "{outcome}");
    assert_eq!(outcome["result"], "shipped");
    let child = client.describe_workflow(&child_id).await.unwrap();
    assert_eq!(
        child.status.as_deref(),
        Some("completed"),
        "{:?}",
        child.raw
    );
    assert_eq!(child.workflow_type.as_deref(), Some("child-id.child"));
    assert_eq!(child.run_id.as_deref(), outcome["child_run_id"].as_str());

    let export = client
        .export_workflow_history(&parent.workflow_id, parent.run_id.as_deref().unwrap())
        .await
        .unwrap();
    let scheduled = events(&export, "ChildWorkflowScheduled");
    assert_eq!(scheduled.len(), 1, "{export}");
    assert_eq!(
        scheduled[0]["payload"]["requested_child_id"],
        child_id.as_str()
    );
    let started = events(&export, "ChildRunStarted");
    assert_eq!(
        started[0]["payload"]["child_workflow_instance_id"],
        child_id.as_str()
    );
    assert!(started[0]["payload"].get("requested_child_id").is_none());

    // Two children of a parallel group.
    let group_ids = json!([format!("{queue}-first"), format!("{queue}-second")]);
    let group = client
        .start_workflow(
            "child-id.group",
            &queue,
            &format!("{queue}-group"),
            group_ids.clone(),
        )
        .await
        .unwrap();
    assert_eq!(result!(group), group_ids);
    for id in group_ids.as_array().unwrap() {
        let child = client
            .describe_workflow(id.as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(child.status.as_deref(), Some("completed"));
    }
    let group_export = client
        .export_workflow_history(&group.workflow_id, group.run_id.as_deref().unwrap())
        .await
        .unwrap();
    let requested: Vec<_> = events(&group_export, "ChildWorkflowScheduled")
        .iter()
        .map(|event| event["payload"]["requested_child_id"].clone())
        .collect();
    assert_eq!(json!(requested), group_ids, "{group_export}");

    // An ID that already names a (closed) workflow: the Server refuses the
    // whole completion and records nothing; the worker fails the task and
    // keeps running, and the parent stays running with no child.
    let taken = client
        .start_workflow(
            "child-id.parent",
            &queue,
            &format!("{queue}-taken"),
            json!([format!("{queue}-first")]),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    if running.is_finished() {
        panic!("the worker stopped: {:?}", (&mut running).await);
    }
    let description = taken.describe().await.unwrap();
    assert!(
        matches!(description.status.as_deref(), Some("pending" | "running")),
        "the parent stays open: {:?}",
        description.raw
    );
    let taken_export = client
        .export_workflow_history(&taken.workflow_id, taken.run_id.as_deref().unwrap())
        .await
        .unwrap();
    assert!(
        events(&taken_export, "ChildWorkflowScheduled").is_empty(),
        "{taken_export}"
    );
    assert!(events(&taken_export, "ChildRunStarted").is_empty());
    client
        .terminate_workflow(
            &taken.workflow_id,
            WorkflowCommandOptions::new().reason("test cleanup"),
        )
        .await
        .unwrap();

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Cold replay of the parent's export submits nothing new; the same code
    // with a different child ID is refused.
    let mut offline = Worker::new(client.clone(), &queue);
    register(&mut offline, &queue, "");
    let report = WorkflowEnvironment::from_worker(offline)
        .replay(&WorkflowHistory::from_export(export.clone()).unwrap())
        .unwrap();
    assert!(report.completed);
    assert_eq!(report.commands.len(), 1, "{:?}", report.commands);
    assert_eq!(report.commands[0]["type"], "complete_workflow");
    let mut offline = Worker::new(client.clone(), &queue);
    register(&mut offline, &queue, "-changed");
    let refused = WorkflowEnvironment::from_worker(offline)
        .replay(&WorkflowHistory::from_export(export).unwrap())
        .unwrap_err()
        .to_string();
    assert!(refused.contains("child_workflow_id_changed"), "{refused}");
    let mut offline = Worker::new(client.clone(), &queue);
    register(&mut offline, &queue, "");
    let report = WorkflowEnvironment::from_worker(offline)
        .replay(&WorkflowHistory::from_export(group_export).unwrap())
        .unwrap();
    assert!(report.completed);
    println!("PASS: explicit child IDs for a single child (kept across continue-as-new) and a parallel group, recorded as requested_child_id and replayed; a changed ID is refused on replay; a taken ID is refused with nothing recorded");
}
