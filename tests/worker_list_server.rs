//! `Client::archive_workflow`, `list_workers`, `describe_worker`,
//! `list_task_queues` and `describe_task_queue` against an isolated native
//! Server.
//!
//! Run with `DURABLE_WORKFLOW_LOCAL_ISOLATED=1`,
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN`, then
//! `cargo test --test worker_list_server -- --ignored`.
use durable_workflow::{
    json, Client, Error, WorkerListOptions, WorkflowCommandKind, WorkflowCommandOptions,
};

#[tokio::test]
#[ignore = "requires an isolated native Server"]
async fn a_worker_its_queue_and_an_archived_run_are_read_back() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let queue = format!("rust-workers-{}", durable_workflow::Uuid::new_v4());
    for worker in ["b", "a"] {
        client
            .register_worker(
                &format!("{queue}-{worker}"),
                &queue,
                vec!["worker.list".into()],
                vec!["charge".into()],
                2,
                3,
            )
            .await
            .unwrap();
    }
    let listed = WorkerListOptions::new().task_queue(&queue).page_size(1);
    let first = client.list_workers(listed.clone()).await.unwrap();
    let token = first.next_page_token.expect("a second page");
    let second = client
        .list_workers(listed.next_page_token(token))
        .await
        .unwrap();
    assert_eq!(second.next_page_token, None);
    let ids: Vec<_> = first.workers.iter().chain(&second.workers).collect();
    assert_eq!(ids[0].worker_id, format!("{queue}-a"));
    assert_eq!(ids[1].worker_id, format!("{queue}-b"));
    assert_eq!(ids[0].runtime, "rust");
    assert_eq!(ids[0].status, "active");
    let worker = client.describe_worker(&ids[0].worker_id).await.unwrap();
    assert_eq!(worker.supported_workflow_types, ["worker.list"]);
    assert_eq!(worker.supported_activity_types, ["charge"]);
    assert!(worker.last_heartbeat_at.is_some());
    assert!(matches!(
        client.describe_worker("nobody").await,
        Err(Error::Http { status, .. }) if status.as_u16() == 404
    ));

    let run = client
        .start_workflow("worker.list", &queue, &queue, json!([]))
        .await
        .unwrap();
    let described = client.describe_task_queue(&queue).await.unwrap();
    assert_eq!(described.pollers.len(), 2);
    assert_eq!(described.stats["workflow_tasks"]["ready_count"], 1);
    let mut names = Vec::new();
    let mut token = None;
    loop {
        let page = client.list_task_queues(token.as_deref()).await.unwrap();
        names.extend(page.task_queues.into_iter().map(|queue| queue.name));
        token = page.next_page_token;
        if token.is_none() {
            break;
        }
    }
    assert!(names.contains(&queue), "{names:?}");

    let mut reason = WorkflowCommandOptions::default();
    reason.reason = Some("audit".into());
    match run.archive(reason.clone()).await {
        Err(Error::WorkflowCommandRejected(rejection)) => {
            assert_eq!(rejection.command, WorkflowCommandKind::Archive);
            assert_eq!(rejection.reason, "run_not_closed");
        }
        other => panic!("an open run was archived: {other:?}"),
    }
    run.terminate(Default::default()).await.unwrap();
    let run_id = run.run_id.as_deref().unwrap();
    let archived = client
        .archive_workflow_run(&queue, run_id, reason)
        .await
        .unwrap();
    assert_eq!(archived.outcome.as_deref(), Some("archived"));
    let again = run.archive(Default::default()).await.unwrap();
    assert_eq!(again.outcome.as_deref(), Some("archive_not_needed"));
}
