//! sdk-rust#609: a start and a child workflow reserve timeout-cleanup time,
//! and Native refuses an allowance no live worker can honour.
//!
//! Covers the typed refusal (no worker, and a worker without cooperative
//! cancellation), and a root run, a signal-with-start run and a child with its
//! own allowance that each run a cleanup activity under a cancellation shield
//! and close timed out with outcome `completed`.
//!
//! Run with `DURABLE_WORKFLOW_LOCAL_ISOLATED=1`,
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN` against an isolated native Server, then
//! `cargo test --test timeout_cleanup_server -- --ignored --test-threads=1`.
use durable_workflow::{
    json, CancellationCause, ChildWorkflowOptions, Client, Error, SignalWithStartOptions, Value,
    Worker, WorkflowContext, WorkflowResultOptions, WorkflowStartOptions,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

const ROOT: &str = "timeout-cleanup.root";
const PARENT: &str = "timeout-cleanup.parent";
const CLEANUP: &str = "timeout-cleanup.compensate";

fn client() -> Client {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .namespace("default")
        .build()
        .unwrap()
}

fn queue(name: &str) -> String {
    format!(
        "rust-timeout-cleanup-{name}-{}",
        durable_workflow::Uuid::new_v4().simple()
    )
}

/// Wait for the work deadline, then compensate under a cancellation shield and let
/// the timeout interruption escape unchanged.
async fn wait_then_clean_up(ctx: WorkflowContext) -> durable_workflow::Result<Value> {
    match ctx.sleep(Duration::from_secs(300)).await {
        Err(Error::CooperativeCancellationRequested(cancelled)) => {
            assert_eq!(cancelled.request.cause(), CancellationCause::Timeout);
            let _shield = ctx.cancellation_shield()?;
            ctx.activity(CLEANUP, json!([])).await?;
            Err(Error::CooperativeCancellationRequested(cancelled))
        }
        Err(other) => Err(other),
        Ok(()) => Ok(json!("slept through the deadline")),
    }
}

fn cleanup_outcome(raw: &std::collections::HashMap<String, Value>) -> Value {
    let raw = json!(raw);
    if raw["run"]["timeout_cleanup"].is_object() {
        raw["run"]["timeout_cleanup"].clone()
    } else {
        raw["timeout_cleanup"].clone()
    }
}

async fn assert_timed_out_after_cleanup(client: &Client, workflow_id: &str, allowance: u64) {
    let handle = client.workflow_handle(workflow_id, None);
    let error = handle
        .result(WorkflowResultOptions::new().timeout(Duration::from_secs(90)))
        .await
        .expect_err("the run times out");
    assert!(matches!(error, Error::WorkflowTimedOut(_)), "{error:?}");
    let description = handle.describe().await.unwrap();
    let cleanup = cleanup_outcome(&description.raw);
    assert_eq!(cleanup["outcome"], "completed", "{:?}", description.raw);
    assert_eq!(cleanup["allowance_seconds"], allowance, "{cleanup}");
    assert_eq!(cleanup["cause"], "timeout", "{cleanup}");
}

#[tokio::test]
#[ignore = "requires an isolated native Server"]
async fn natives_refusal_is_typed_and_starts_nothing() {
    let client = client();
    let options = WorkflowStartOptions::new()
        .execution_timeout_seconds(60)
        .timeout_cleanup_seconds(10);

    // No worker on the queue.
    let empty = queue("empty");
    let error = client
        .start_workflow_with_options(ROOT, &empty, &format!("{empty}-root"), options.clone(), ())
        .await
        .expect_err("no worker advertises timeout cleanup");
    let Error::TimeoutCleanupNotSupported(refusal) = &error else {
        panic!("{error:?}");
    };
    assert_eq!(refusal.task_queue, empty);
    assert_eq!(refusal.status.as_u16(), 422);
    assert!(refusal.message.contains(&empty), "{refusal:?}");

    // A live worker without cooperative cancellation doesn't advertise it.
    let plain = queue("plain");
    let mut worker = Worker::new(client.clone(), &plain).poll_timeout(Duration::from_millis(10));
    worker.register_workflow(ROOT, |_ctx, _| async move { Ok(Value::Null) });
    worker.register().await.unwrap();
    let error = client
        .signal_with_start(
            ROOT,
            &plain,
            &format!("{plain}-intake"),
            "go",
            (),
            (),
            SignalWithStartOptions::new().start(options.clone()),
        )
        .await
        .expect_err("the worker doesn't advertise timeout cleanup");
    assert!(
        matches!(&error, Error::TimeoutCleanupNotSupported(refusal) if refusal.task_queue == plain),
        "{error:?}"
    );
    for workflow_id in [format!("{empty}-root"), format!("{plain}-intake")] {
        let missing = client.describe_workflow(&workflow_id).await.unwrap_err();
        assert!(
            matches!(&missing, Error::Http { status, .. } if status.as_u16() == 404),
            "{missing:?}"
        );
    }

    // The Server's own field rules match the SDK's: a start the SDK sends
    // without an allowance is unaffected.
    client
        .start_workflow_with_options(
            ROOT,
            &plain,
            &format!("{plain}-plain"),
            WorkflowStartOptions::new().execution_timeout_seconds(60),
            (),
        )
        .await
        .unwrap();
    println!("PASS: timeout_cleanup_not_supported is typed for a start and a signal-with-start, names the queue and starts nothing");
}

#[tokio::test]
#[ignore = "requires an isolated native Server"]
async fn root_signal_with_start_and_child_runs_clean_up_before_timing_out() {
    let client = client();
    let queue = queue("capable");
    let compensations = Arc::new(AtomicUsize::new(0));
    let mut worker = Worker::new(client.clone(), &queue)
        .cooperative_cancellation(true)
        .poll_timeout(Duration::from_millis(10));
    worker.register_workflow(ROOT, |ctx, _| wait_then_clean_up(ctx));
    let child_queue = queue.clone();
    worker.register_workflow(PARENT, move |ctx, input| {
        let child_queue = child_queue.clone();
        async move {
            let child_id = input[0].as_str().unwrap().to_string();
            let result = ctx
                .start_child_workflow(
                    ROOT,
                    ChildWorkflowOptions::new(child_queue)
                        .workflow_id(child_id)
                        .execution_timeout_seconds(6)
                        .timeout_cleanup_seconds(3),
                    json!([]),
                )
                .await;
            Ok(json!({"child_failed": result.is_err()}))
        }
    });
    let counter = compensations.clone();
    worker.register_activity(CLEANUP, move |_ctx, _| {
        let counter = counter.clone();
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(json!("compensated"))
        }
    });
    worker.declare_workflow_signals(ROOT, &["go"]).unwrap();
    worker.register().await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        worker
            .run_until(async {
                let _ = stopped.await;
            })
            .await
    });

    let root = format!("{queue}-root");
    client
        .start_workflow_with_options(
            ROOT,
            &queue,
            &root,
            WorkflowStartOptions::new()
                .execution_timeout_seconds(8)
                .run_timeout_seconds(7)
                .timeout_cleanup_seconds(4),
            (),
        )
        .await
        .unwrap();
    let intake = format!("{queue}-intake");
    let receipt = client
        .signal_with_start(
            ROOT,
            &queue,
            &intake,
            "go",
            (),
            (),
            SignalWithStartOptions::new().start(
                WorkflowStartOptions::new()
                    .execution_timeout_seconds(6)
                    .timeout_cleanup_seconds(3),
            ),
        )
        .await
        .unwrap();
    assert_eq!(receipt["start_outcome"], "started_new", "{receipt}");
    let parent = format!("{queue}-parent");
    let child = format!("{queue}-child");
    let parent_handle = client
        .start_workflow_with_options(
            PARENT,
            &queue,
            &parent,
            WorkflowStartOptions::new(),
            json!([child]),
        )
        .await
        .unwrap();

    let description = client.describe_workflow(&root).await.unwrap();
    let armed = cleanup_outcome(&description.raw);
    assert_eq!(armed["allowance_seconds"], 4, "{:?}", description.raw);

    assert_timed_out_after_cleanup(&client, &root, 4).await;
    assert_timed_out_after_cleanup(&client, &intake, 3).await;
    assert_eq!(
        parent_handle
            .result(WorkflowResultOptions::new().timeout(Duration::from_secs(90)))
            .await
            .unwrap(),
        json!({"child_failed": true})
    );
    assert_timed_out_after_cleanup(&client, &child, 3).await;
    assert_eq!(compensations.load(Ordering::SeqCst), 3);

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    println!("PASS: a root start, a signal-with-start and a child each reserved cleanup time, compensated under a cancellation shield and closed timed out with outcome completed");
}
