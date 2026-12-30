//! sdk-rust#609: `Client::workflow_version_usage` reads Native's open-run
//! version usage, pages it, and keeps unknown runs visible.
//!
//! Runs of one workflow type record version 1 (legacy against minimum 2),
//! version 2 (current) or no marker yet (unknown), on separate queues so each
//! worker records its own decision.
//!
//! Run with `DURABLE_WORKFLOW_LOCAL_ISOLATED=1`,
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN` against an isolated native Server, then
//! `cargo test --test version_usage_server -- --ignored --test-threads=1`.
use durable_workflow::{
    json, Client, Error, VersionUsageOptions, VersionUsageState, VersionUsageUnknownReason, Worker,
    WorkflowStartOptions,
};
use std::collections::BTreeMap;
use std::time::Duration;

const CHANGE: &str = "add-fraud-check";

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

/// A worker whose workflow records version `max` for the change, then waits.
fn versioned_worker(client: &Client, workflow_type: &str, queue: &str, max: i32) -> Worker {
    let mut worker = Worker::new(client.clone(), queue).poll_timeout(Duration::from_millis(10));
    worker.register_workflow(workflow_type, move |ctx, _| async move {
        let version = ctx.get_version(CHANGE, -1, max)?;
        ctx.wait_signal("finish").await?;
        Ok(json!(version))
    });
    worker
        .declare_workflow_signal::<Vec<durable_workflow::Value>>(workflow_type, "finish")
        .unwrap();
    worker
}

async fn drain(worker: &mut Worker) {
    worker.register().await.unwrap();
    for _ in 0..20 {
        worker.run_once().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires an isolated native Server"]
async fn version_usage_counts_and_pages_open_runs_by_recorded_decision() {
    let client = client();
    let suffix = durable_workflow::Uuid::new_v4().simple().to_string();
    let workflow_type = format!("version-usage.{suffix}");
    let (legacy_queue, current_queue, idle_queue) = (
        format!("vu-legacy-{suffix}"),
        format!("vu-current-{suffix}"),
        format!("vu-idle-{suffix}"),
    );

    let mut expected = BTreeMap::new();
    for (queue, count, state) in [
        (&legacy_queue, 2, "legacy"),
        (&current_queue, 2, "current"),
        (&idle_queue, 1, "unknown"),
    ] {
        for index in 0..count {
            let workflow_id = format!("{queue}-{index}");
            let handle = client
                .start_workflow_with_options(
                    &workflow_type,
                    queue,
                    &workflow_id,
                    WorkflowStartOptions::new(),
                    (),
                )
                .await
                .unwrap();
            expected.insert(handle.run_id.clone().unwrap(), (workflow_id, state));
        }
    }
    drain(&mut versioned_worker(
        &client,
        &workflow_type,
        &legacy_queue,
        1,
    ))
    .await;
    drain(&mut versioned_worker(
        &client,
        &workflow_type,
        &current_queue,
        2,
    ))
    .await;

    // Page through every state, two runs at a time.
    let mut options = VersionUsageOptions::new(&workflow_type, CHANGE, 2).page_size(2);
    let mut seen = Vec::new();
    let mut pages = 0;
    let mut through = None;
    loop {
        let page = client
            .workflow_version_usage(options.clone())
            .await
            .unwrap();
        pages += 1;
        assert_eq!(page.namespace, "default");
        assert_eq!(page.counts.total, 5, "{page:?}");
        assert_eq!(page.counts.legacy, 2);
        assert_eq!(page.counts.current, 2);
        assert_eq!(page.counts.unknown, 1);
        assert!(page.runs.len() <= 2);
        if let Some(through) = &through {
            assert_eq!(page.through_run_id.as_ref(), Some(through));
        }
        through = page.through_run_id.clone();
        seen.extend(page.runs);
        match page.next_page_token {
            Some(token) => options = options.next_page_token(token),
            None => break,
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(seen.len(), 5);
    for run in &seen {
        let (workflow_id, state) = &expected[&run.run_id];
        assert_eq!(&run.workflow_id, workflow_id);
        assert_eq!(run.state.as_str(), *state, "{run:?}");
        match run.state {
            VersionUsageState::Legacy => assert_eq!(run.recorded_version, Some(1)),
            VersionUsageState::Current => assert_eq!(run.recorded_version, Some(2)),
            _ => {
                assert_eq!(run.recorded_version, None);
                assert_eq!(
                    run.unknown_reason,
                    Some(VersionUsageUnknownReason::MarkerAbsent)
                );
                assert_eq!(run.status, "pending");
            }
        }
    }
    let mut ordered: Vec<_> = seen.iter().map(|run| run.run_id.clone()).collect();
    ordered.sort();
    assert_eq!(
        ordered,
        seen.iter()
            .map(|run| run.run_id.clone())
            .collect::<Vec<_>>()
    );

    // The state filter keeps the counts for every state.
    let legacy = client
        .workflow_version_usage(
            VersionUsageOptions::new(&workflow_type, CHANGE, 2).state(VersionUsageState::Legacy),
        )
        .await
        .unwrap();
    assert_eq!(legacy.counts.total, 5);
    assert_eq!(legacy.runs.len(), 2);
    assert!(legacy
        .runs
        .iter()
        .all(|run| run.state == VersionUsageState::Legacy));
    assert_eq!(legacy.next_page_token, None);

    // Against minimum 1, the version-1 runs are current.
    let lower = client
        .workflow_version_usage(VersionUsageOptions::new(&workflow_type, CHANGE, 1))
        .await
        .unwrap();
    assert_eq!(
        (
            lower.counts.legacy,
            lower.counts.current,
            lower.counts.unknown
        ),
        (0, 4, 1)
    );

    // An unknown change point leaves every run unknown, never current.
    let other = client
        .workflow_version_usage(VersionUsageOptions::new(&workflow_type, "other-change", 2))
        .await
        .unwrap();
    assert_eq!(other.counts.unknown, 5);
    assert!(other.runs.iter().all(|run| run.unknown_reason.is_some()));

    // A workflow type with no open runs is an empty, complete report.
    let empty = client
        .workflow_version_usage(VersionUsageOptions::new(
            format!("version-usage.none-{suffix}"),
            CHANGE,
            2,
        ))
        .await
        .unwrap();
    assert_eq!(empty.counts.total, 0);
    assert_eq!(empty.through_run_id, None);
    assert!(empty.runs.is_empty());

    // A cursor that doesn't match the query is the Server's 422.
    let first = client
        .workflow_version_usage(VersionUsageOptions::new(&workflow_type, CHANGE, 2).page_size(1))
        .await
        .unwrap();
    let token = first.next_page_token.unwrap();
    let error = client
        .workflow_version_usage(
            VersionUsageOptions::new(&workflow_type, CHANGE, 3)
                .page_size(1)
                .next_page_token(token),
        )
        .await
        .expect_err("a mismatched cursor");
    assert!(
        matches!(&error, Error::Http { status, .. } if status.as_u16() == 422),
        "{error:?}"
    );

    // Closing runs removes them from the cohort.
    for (workflow_id, _) in expected.values() {
        client
            .terminate_workflow(
                workflow_id,
                durable_workflow::WorkflowCommandOptions::default(),
            )
            .await
            .unwrap();
    }
    let closed = client
        .workflow_version_usage(VersionUsageOptions::new(&workflow_type, CHANGE, 2))
        .await
        .unwrap();
    assert_eq!(closed.counts.total, 0);
    println!("PASS: version usage counted 2 legacy, 2 current and 1 unknown open run, paged them in run-ID order, filtered by state, and dropped closed runs");
}
