//! A condition that a shield keeps from a cancellation goes on waiting, and the
//! cancellation arrives after the shield.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::*;
use std::time::Duration;

const HOUR: Duration = Duration::from_secs(3600);

#[allow(deprecated)]
async fn shielded(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let how = input[0].as_str().unwrap().to_owned();
    let scope = ctx.open_cancellation_scope(false).await?;
    let at = if how.contains("run") {
        ctx.clone()
    } else {
        scope.context().clone()
    };
    {
        let _shield = at.cancellation_shield()?;
        let reads = ctx.clone();
        let vote = move || Ok(!reads.signals("vote")?.is_empty());
        let options = ConditionWaitOptions::new("vote", "v1").timeout(Duration::from_secs(20));
        let votes = ParallelOperation::condition(options.clone(), vote.clone());
        if how.contains("race") {
            at.select(vec![ParallelOperation::timer(HOUR), votes])
                .await?;
        } else if how.contains("group") {
            let second = ParallelOperation::timer(Duration::from_secs(1));
            at.parallel(vec![second, votes]).await?;
        } else {
            at.wait_condition(options, vote).await?;
        }
        if ctx.signals("vote")?.is_empty() {
            return Ok(json!("no vote"));
        }
        at.activity("work", json!([1])).await?;
    }
    if at.sleep(HOUR).await.is_ok() {
        return Ok(json!("no cancellation"));
    }
    let _shield = ctx.cancellation_shield()?;
    ctx.activity("work", json!([2])).await?;
    Ok(json!("done"))
}

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow("shielded", shielded);
    worker
        .declare_workflow_signal::<Vec<Value>>("shielded", "vote")
        .unwrap();
    worker.register_update("shielded", "stop", |ctx, _: Value| async move {
        let events = ctx.history_events();
        let opened = events
            .iter()
            .find(|event| event.event_type == "CancellationScopeOpened");
        let scope = opened.unwrap().payload["scope_id"].as_str().unwrap();
        ctx.request_scope_cancellation(scope, None)?;
        Ok(Value::Null)
    });
    worker.register_activity("work", |_, input| async move { Ok(input) });
    worker
}

async fn stop(name: &str, run: &WorkflowHandle) {
    if name.contains("run") {
        run.cancel(CancelOptions::new()).await.unwrap();
    } else {
        run.update("stop", json!([]), None).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_condition_in_a_shield_goes_on_beside_a_cancellation() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok())
        .build()
        .unwrap();
    let queue = format!("shielded-waits-{}", Uuid::new_v4());
    let checks = async {
        let mut runs = Vec::new();
        for how in ["race", "group", "alone"] {
            for cancelled in ["scope", "run"] {
                for vote in ["before", "after"] {
                    let name = format!("{how} {cancelled} {vote}");
                    let id = format!("{}-{}", name.replace(' ', "-"), Uuid::new_v4());
                    let run = client.start_workflow("shielded", &queue, &id, json!([name]));
                    runs.push((name, run.await.unwrap()));
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        for (name, run) in &runs {
            if name.contains("before") {
                run.signal("vote", json!([1])).await.unwrap();
            } else {
                stop(name, run).await;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        for (name, run) in &runs {
            if name.contains("before") {
                stop(name, run).await;
            } else {
                run.signal("vote", json!([1])).await.unwrap();
            }
        }
        let mut wrong = Vec::new();
        for (name, run) in &runs {
            let options = WorkflowResultOptions::new().timeout(Duration::from_secs(30));
            let result: Result<Value> = run.result(options).await;
            // A cancelled run keeps its cancellation as its outcome after the cleanup.
            let ended = match &result {
                Err(Error::WorkflowCancelled(_)) => name.contains("run"),
                Ok(result) => name.contains("scope") && *result == json!("done"),
                _ => false,
            };
            let run_id = run.run_id.as_ref().unwrap();
            let export = client.export_workflow_history(&run.workflow_id, run_id);
            let export = export.await.unwrap();
            let events = export["history_events"].as_array().unwrap();
            let worked = events
                .iter()
                .filter(|event| event["type"] == "ActivityCompleted")
                .count();
            if !ended || worked != 2 {
                wrong.push(format!(
                    "{name}: {worked} activities, {:.400}",
                    format!("{result:?}")
                ));
                continue;
            }
            let history = WorkflowHistory::from_export(export).unwrap();
            let offline = worker(Client::new("http://127.0.0.1:9").unwrap(), &queue);
            let replay = WorkflowEnvironment::from_worker(offline).replay(&history);
            assert!(replay.unwrap().completed, "{name}");
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    };
    worker(client.clone(), &queue)
        .run_until(checks)
        .await
        .unwrap();
}
