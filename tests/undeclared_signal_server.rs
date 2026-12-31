//! A wait for a signal that the worker doesn't declare, against a live Server.
//! The task fails, the step before the wait runs once, and the run goes on with
//! a worker that declares the signal.
use durable_workflow::{
    json, AvroValue, ChildWorkflowOptions, Client, MessageStreamMessage, ParallelOperation, Result,
    Value, Worker, WorkflowContext,
};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::sleep;

const FLOW: &str = "tests.undeclared";

async fn flow(ctx: WorkflowContext, input: Value) -> Result<Value> {
    ctx.local_activity("tests.charge", json!([])).await?;
    match input[0].as_str().unwrap() {
        "wait" => Ok(json!(ctx.wait_signal("release").await?)),
        "next" => Ok(json!(ctx.next_signal("release").await?)),
        _ => {
            ctx.select(vec![
                ParallelOperation::child_workflow(
                    "tests.never",
                    ChildWorkflowOptions::new("nobody"),
                    json!([]),
                ),
                ParallelOperation::signal("release"),
            ])
            .await?;
            Ok(json!("released"))
        }
    }
}

fn worker(client: &Client, queue: &str, charged: &Arc<AtomicUsize>) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(500));
    worker.register_workflow(FLOW, flow);
    let charged = charged.clone();
    worker.register_activity("tests.charge", move |_, _| {
        let charged = charged.clone();
        async move { Ok(json!(charged.fetch_add(1, Ordering::SeqCst))) }
    });
    worker
}

/// Every other fault does the same (durable-workflow/.github#1052).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_task_that_fails_runs_no_local_activity_again() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let mut wrong = Vec::new();
    for form in ["panic", "foreign future", "left behind", "refused"] {
        let queue = format!("faulty-{}", durable_workflow::Uuid::new_v4());
        let charged = Arc::new(AtomicUsize::new(0));
        let mut worker = worker(&client, &queue, &charged);
        worker.register_workflow("tests.faulty", move |ctx, _| async move {
            ctx.local_activity("tests.charge", json!([])).await?;
            ctx.local_activity("tests.charge", json!([])).await?;
            match form {
                "panic" => panic!("a mistake in the workflow"),
                "foreign future" => std::future::pending().await,
                "refused" => {
                    // No name of a task queue is that long.
                    let options = ChildWorkflowOptions::new("q".repeat(2000));
                    ctx.start_child_workflow("tests.never", options, json!([]))
                        .await?;
                    Ok(json!("went on"))
                }
                _ => {
                    // The workflow handles the refusal and goes on.
                    let _ = ctx.wait_signal("release").await;
                    Ok(json!("went on"))
                }
            }
        });
        worker.register().await.unwrap();
        client
            .start_workflow("tests.faulty", &queue, &queue, json!([]))
            .await
            .unwrap();
        worker
            .run_until(sleep(Duration::from_secs(8)))
            .await
            .unwrap();
        let runs = charged.load(Ordering::SeqCst);
        let status = client.describe_workflow(&queue).await.unwrap().status;
        if runs != 2 || status.as_deref() == Some("completed") {
            wrong.push(format!("{form}: {runs} runs, {status:?}"));
        }
    }
    assert!(wrong.is_empty(), "two local activities: {wrong:?}");
}

fn text(message: MessageStreamMessage) -> String {
    match &message.arguments[..] {
        [AvroValue::String(text)] => text.clone(),
        other => panic!("{other:?}"),
    }
}

/// What the task answered and read behind its last local activity isn't
/// recorded with it, so nothing of that may count.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_failed_task_keeps_its_updates_and_messages() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let mut wrong = Vec::new();
    for (form, wanted) in [
        ("update", json!("shipped")),
        ("messages", json!(["one", "two"])),
        ("messages, then a new run", json!(["two"])),
    ] {
        let queue = format!("answered-{}", durable_workflow::Uuid::new_v4());
        let charged = Arc::new(AtomicUsize::new(0));
        let shipped = Arc::new(AtomicUsize::new(0));
        let build = |corrected: bool| {
            let mut worker = worker(&client, &queue, &charged);
            let ships = shipped.clone();
            worker.register_activity("tests.ship", move |_, _| {
                let ships = ships.clone();
                async move { Ok(json!(ships.fetch_add(1, Ordering::SeqCst))) }
            });
            worker.register_update("tests.answers", "ask", |_, input| async move { Ok(input) });
            worker.register_workflow("tests.answers", move |ctx, input| async move {
                let inbox = ctx.message_stream("inbox")?;
                let mut read = Vec::new();
                if input[0] == 2 {
                    read.push(text(inbox.receive_one().await?));
                    return Ok(json!(read));
                }
                ctx.sleep(Duration::from_secs(3)).await?;
                if form != "update" {
                    read.push(text(inbox.receive_one().await?));
                }
                ctx.local_activity("tests.charge", json!([])).await?;
                if form == "messages, then a new run" && corrected {
                    return ctx.continue_as_new(json!([2]));
                }
                if form != "update" {
                    read.push(text(inbox.receive_one().await?));
                }
                if ctx.updates("ask")?.is_empty() {
                    assert!(corrected, "a mistake in the workflow");
                    return Ok(json!(read));
                }
                let ship = ctx.start(ctx.activity("tests.ship", json!([])));
                assert!(corrected, "a mistake in the workflow");
                ship.await?;
                Ok(json!("shipped"))
            });
            worker
        };
        let serve = |corrected: bool, seconds: u64| {
            let worker = build(corrected);
            async move {
                let end = sleep(Duration::from_secs(seconds));
                worker.run_until(end).await.unwrap();
            }
        };
        build(false).register().await.unwrap();
        let run = client
            .start_workflow("tests.answers", &queue, &queue, json!([1]))
            .await
            .unwrap();
        serve(false, 1).await;
        // All of it comes with the task that the timer begins.
        if form == "update" {
            // The call waits for the answer.
            let run = run.clone();
            tokio::spawn(async move { run.update_receipt("ask", json!([5]), None).await });
        } else {
            for text in ["one", "two"] {
                client
                    .append_message_stream(&queue, "inbox", text, json!([text]))
                    .await
                    .unwrap();
            }
        }
        sleep(Duration::from_secs(3)).await;
        serve(false, 4).await;
        serve(true, 8).await;
        let first = run.run_id.as_deref().unwrap();
        let export = client.export_workflow_history(&queue, first).await.unwrap();
        let events = export["history_events"].as_array().unwrap();
        let kinds: Vec<_> = events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect();
        let answers = kinds.iter().filter(|kind| **kind == "UpdateCompleted");
        let answers = answers.count();
        let last = client.workflow_handle(&queue, None);
        let result = last.result(Default::default());
        let result = tokio::time::timeout(Duration::from_secs(3), result).await;
        let result = result.map(|result| result.unwrap()).ok();
        let runs = [&charged, &shipped].map(|runs| runs.load(Ordering::SeqCst));
        let once = usize::from(form == "update");
        if result.as_ref() != Some(&wanted) || runs != [1, once] || answers != once {
            wrong.push(format!(
                "{form}: {result:?}, runs {runs:?}, {answers} answers, {kinds:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_run_goes_on_once_a_worker_declares_the_signal() {
    let server = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let client = Client::builder(&server)
        .token(Some(token.clone()))
        .build()
        .unwrap();
    for form in ["wait", "next", "race"] {
        let queue = format!("undeclared-{form}-{}", durable_workflow::Uuid::new_v4());
        let charged = Arc::new(AtomicUsize::new(0));
        let without = worker(&client, &queue, &charged);
        without.register().await.unwrap();
        let run = client
            .start_workflow(FLOW, &queue, &queue, json!([form]))
            .await
            .unwrap();
        // The failed task comes again a few times.
        without
            .run_until(sleep(Duration::from_secs(6)))
            .await
            .unwrap();
        let debug = reqwest::Client::new()
            .get(format!("{server}/api/workflows/{queue}/debug"))
            .bearer_auth(&token)
            .header("X-Namespace", "default")
            .header("X-Durable-Workflow-Control-Plane-Version", "2")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            debug.contains("declare_workflow_signal") && debug.contains("release"),
            "{form}: the failed task doesn't name the signal: {debug}"
        );
        assert_eq!(
            charged.load(Ordering::SeqCst),
            1,
            "{form}: runs of the step"
        );

        let mut with = worker(&client, &queue, &charged);
        with.declare_workflow_signal::<Vec<Value>>(FLOW, "release")
            .unwrap();
        with.register().await.unwrap();
        let running =
            tokio::spawn(async move { with.run_until(sleep(Duration::from_secs(10))).await });
        sleep(Duration::from_secs(5)).await;
        run.signal("release", json!(["released"])).await.unwrap();
        running.await.unwrap().unwrap();
        let run = client.describe_workflow(&queue).await.unwrap();
        assert_eq!(run.status.as_deref(), Some("completed"), "{form}");
        assert_eq!(
            charged.load(Ordering::SeqCst),
            1,
            "{form}: runs of the step"
        );
    }
}
