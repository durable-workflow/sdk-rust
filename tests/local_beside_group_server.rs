//! A local activity behind a group that is still open.
use durable_workflow::{
    json, CancelOptions, Client, ParallelOperation, Worker, WorkflowResultOptions,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// The Server records the group before the local activity runs, also in the
/// cleanup of a cancelled run.
#[tokio::test]
#[ignore = "requires an isolated published Server"]
async fn published_server_records_an_open_group_before_a_local_activity() {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let queue = format!("rust-beside-{}", durable_workflow::Uuid::new_v4());
    let ran = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&ran);
    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(100));
    worker.register_activity("tidy", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!("done")) }
    });
    worker.register_workflow("beside", |ctx, args| async move {
        if args[0] == "cancelled" {
            let ended = ctx.sleep(Duration::from_secs(600)).await;
            assert!(ended.is_err());
        }
        let shield = ctx.cancellation_shield()?;
        let timer = || ParallelOperation::timer(Duration::from_secs(1));
        let group = ctx.start(ctx.parallel(vec![timer(), timer()]));
        let done = ctx.local_activity("tidy", json!([])).await?;
        group.await?;
        drop(shield);
        Ok(done)
    });
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        worker
            .run_until(async {
                let _ = stopped.await;
            })
            .await
    });
    for (number, how) in ["open", "cancelled"].into_iter().enumerate() {
        let id = format!("{queue}-{how}");
        let run = client
            .start_workflow("beside", &queue, &id, json!([how]))
            .await
            .unwrap();
        if how == "cancelled" {
            tokio::time::sleep(Duration::from_secs(1)).await;
            client
                .cancel_workflow(&id, CancelOptions::default())
                .await
                .unwrap();
        }
        let options = WorkflowResultOptions::new().timeout(Duration::from_secs(40));
        let result = run.result(options).await;
        assert_eq!(result.is_ok(), how == "open", "{how}: {result:?}");
        assert_eq!(ran.load(Ordering::SeqCst), number + 1, "{how}");
        let export = client.export_workflow_history(&id, run.run_id.as_deref().unwrap());
        let export = export.await.unwrap();
        let events = export["history_events"].as_array().unwrap().iter();
        let kinds: Vec<_> = events
            .map(|event| event["type"].as_str().unwrap())
            .collect();
        println!("{how}: {kinds:?}");
        let count = |kind: &str| kinds.iter().filter(|other| **other == kind).count();
        assert_eq!(count("TimerFired"), 2, "{how}: {kinds:?}");
        assert_eq!(count("ActivityCompleted"), 1, "{how}: {kinds:?}");
    }
    stop.send(()).unwrap();
    running.await.unwrap().unwrap();
}
