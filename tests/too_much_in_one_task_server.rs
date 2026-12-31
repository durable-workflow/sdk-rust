//! Steps that are too much for one workflow task together, against an isolated
//! published Server with default limits (durable-workflow/.github#1061).
use durable_workflow::{
    json, Client, ParallelOperation, Result, Worker, WorkflowContext, WorkflowResultOptions,
};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

/// More than 32 MiB of side effects, more than 5,000 events, or 20 activities
/// at once with more than 32 MiB of arguments.
async fn too_much(ctx: &WorkflowContext, kind: &str) -> Result<()> {
    let (steps, bytes) = match kind {
        "events" => (5_100, 1),
        _ => (20, 1_400_000),
    };
    if kind == "arguments" {
        let argument = "x".repeat(bytes);
        let activity = || ParallelOperation::activity("too_much.never", json!([argument]));
        ctx.join((0..steps).map(|_| activity()).collect()).await?;
        return Ok(());
    }
    for _ in 0..steps {
        ctx.side_effect(|| "x".repeat(bytes))?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated published Server"]
async fn the_task_fails_the_run_stays_open_and_a_local_activity_runs_once() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    for kind in ["bytes", "events", "arguments"] {
        let queue = format!("too-much-{kind}-{}", durable_workflow::Uuid::new_v4());
        let (ran, tries) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let corrected = Arc::new(AtomicBool::new(false));
        let mut worker =
            Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(10));
        let count = ran.clone();
        worker.register_activity("too_much.local", move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            async { Ok(json!("ran")) }
        });
        let (begun, code) = (tries.clone(), corrected.clone());
        worker.register_workflow("too_much", move |ctx, _| {
            let (begun, code) = (begun.clone(), code.clone());
            async move {
                let result = ctx.local_activity("too_much.local", json!([])).await?;
                begun.fetch_add(1, Ordering::SeqCst);
                if !code.load(Ordering::SeqCst) {
                    too_much(&ctx, kind).await?;
                }
                Ok(result)
            }
        });
        let run = client
            .start_workflow("too_much", &queue, &queue, json!([]))
            .await
            .unwrap();
        let stop = async {
            tokio::time::timeout(Duration::from_secs(60), async {
                while tries.load(Ordering::SeqCst) < 3 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("the task comes again");
            let shown = client.describe_workflow(&run.workflow_id).await.unwrap();
            assert!(!shown.is_terminal(), "{kind}: {:?}", shown.status);
            corrected.store(true, Ordering::SeqCst);
            let options = WorkflowResultOptions::new().timeout(Duration::from_secs(60));
            assert_eq!(run.result(options).await.unwrap(), json!("ran"), "{kind}");
        };
        worker.run_until(stop).await.unwrap();
        assert_eq!(ran.load(Ordering::SeqCst), 1, "{kind}");
    }
}
