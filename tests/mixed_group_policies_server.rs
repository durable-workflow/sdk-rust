//! Groups with a failure policy that have a child workflow beside other steps,
//! or in a nested group (sdk-rust#830).

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    json, ActivityOptions, ActivityRetryPolicy, ChildWorkflowOptions, Client, Error,
    ParallelOperation, Result, Value, Worker, WorkflowContext, WorkflowResultOptions,
};
use std::time::Duration;
use tokio::time::sleep;

async fn group(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let text = |index: usize| input[index].as_str().unwrap();
    let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
    let act = ParallelOperation::activity_with_options("act", once, json!([text(2)]));
    let options = ChildWorkflowOptions::new(text(4));
    let child = ParallelOperation::child_workflow("child", options, json!([text(3)]));
    let timer = ParallelOperation::timer(Duration::from_secs(1));
    let steps = match text(1) {
        "flat" => vec![act, child, timer],
        "child-first" => vec![child, act],
        "nested" => vec![ParallelOperation::group(vec![child, act]), timer],
        _ => vec![ParallelOperation::group(vec![child]), act],
    };
    let outcome = match text(0) {
        "settle" => return Ok(json!(format!("{:?}", ctx.parallel_settled(steps).await?))),
        "cancel" => ctx.parallel_cancel_remaining(steps).await,
        _ => ctx.parallel_propagate(steps).await,
    };
    match outcome {
        Ok(results) => Ok(json!(format!("{results:?}"))),
        Err(Error::ParallelFailed(failed)) => Ok(json!(format!("failed: {}", failed.cause))),
        Err(error) => Err(error),
    }
}

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow("group", group);
    worker.register_workflow("child", |ctx, input| async move {
        match input[0].as_str() {
            Some("fails") => Err(Error::WorkerLoop("the child failed".into())),
            Some("slow") => {
                ctx.sleep(Duration::from_secs(60)).await?;
                Ok(json!("too late"))
            }
            _ => Ok(json!("child ok")),
        }
    });
    worker.register_activity("act", |_, input| async move {
        // So long that the first worker stops before it ends.
        sleep(Duration::from_secs(2)).await;
        match input[0].as_str() {
            Some("fails") => Err(Error::WorkerLoop("the activity failed".into())),
            _ => Ok(json!("act ok")),
        }
    });
    worker
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_group_with_a_policy_takes_a_child_beside_other_steps() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok())
        .build()
        .unwrap();
    let queue = format!("mixed-groups-{}", durable_workflow::Uuid::new_v4());
    let mut runs = Vec::new();
    for policy in ["settle", "cancel", "propagate"] {
        for shape in ["flat", "child-first", "nested", "nested-child"] {
            for (act, child) in [("ok", "ok"), ("fails", "slow"), ("ok", "fails")] {
                // It waits for the slow child until that ends.
                if policy == "settle" && child == "slow" {
                    continue;
                }
                let id = format!("{policy}-{shape}-{act}-{child}-{queue}");
                let input = json!([policy, shape, act, child, queue]);
                let run = client.start_workflow("group", &queue, &id, input).await;
                runs.push((id, policy, act, child, run.unwrap()));
            }
        }
    }
    // The first worker starts the groups, and another one goes on with them.
    let first = worker(client.clone(), &queue);
    first
        .run_until(sleep(Duration::from_secs(1)))
        .await
        .unwrap();
    let second = worker(client.clone(), &queue);
    let checks = async {
        for (id, policy, act, child, run) in &runs {
            let options = WorkflowResultOptions::new().timeout(Duration::from_secs(40));
            let result = run.result(options).await.unwrap();
            let said = result.as_str().unwrap();
            let expected = match (*act, *child) {
                ("fails", _) => vec!["the activity failed"],
                (_, "fails") if *policy == "settle" => vec!["act ok", "the child failed"],
                (_, "fails") => vec!["the child failed"],
                _ => vec!["act ok", "child ok"],
            };
            for part in expected {
                assert!(said.contains(part), "{id}: {said}");
            }
            let run_id = run.run_id.as_deref().unwrap();
            let export = client.export_workflow_history(id, run_id).await.unwrap();
            if *child == "slow" {
                let events = export["history_events"].as_array().unwrap();
                let started = events
                    .iter()
                    .find(|event| event["type"] == "ChildRunStarted");
                let started = &started.unwrap()["payload"];
                let child_id = started["child_workflow_instance_id"].as_str().unwrap();
                let child = client.workflow_handle(child_id.to_owned(), None);
                // A cancelled child ends in a task of its own, after the group.
                if *policy == "cancel" {
                    let limit = WorkflowResultOptions::new().timeout(Duration::from_secs(10));
                    let ended = child.result(limit).await;
                    assert!(
                        matches!(ended, Err(Error::WorkflowCancelled(_))),
                        "{id}: the child ended with {ended:?}"
                    );
                } else {
                    let status = child.describe().await.unwrap().status;
                    assert_ne!(status.as_deref(), Some("cancelled"), "{id}");
                }
            }
            let history = WorkflowHistory::from_export(export).unwrap();
            let offline = worker(Client::new("http://127.0.0.1:9").unwrap(), &queue);
            let replay = WorkflowEnvironment::from_worker(offline).replay(&history);
            assert!(replay.unwrap().completed, "{id}");
        }
    };
    second.run_until(checks).await.unwrap();
}
