//! sdk-rust#609: the schedule client against native Server, including the
//! search attributes schedules accept from Native 3.71.0.
//!
//! Creates a schedule that won't fire on its own, then describes, lists by a
//! search attribute, pauses, resumes, triggers, backfills, reads history,
//! updates and deletes it.
//!
//! Run with `DURABLE_WORKFLOW_LOCAL_ISOLATED=1`,
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN` against an isolated native Server, then
//! `cargo test --test schedules_server -- --ignored`.
use durable_workflow::{
    json, Client, ScheduleAction, ScheduleHistoryOptions, ScheduleInterval, ScheduleListOptions,
    ScheduleOptions, ScheduleOverlapPolicy, ScheduleSpec, ScheduleUpdate, SearchAttributeUpdate,
    Worker,
};
use std::time::Duration;

fn settings() -> (String, String) {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    (
        std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap(),
        std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap(),
    )
}

async fn register_attribute(url: &str, token: &str, name: &str, kind: &str) {
    let response = reqwest::Client::new()
        .post(format!("{url}/api/search-attributes"))
        .bearer_auth(token)
        .header("X-Namespace", "default")
        .header("X-Durable-Workflow-Control-Plane-Version", "2")
        .json(&json!({"name": name, "type": kind}))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert!(
        status.is_success() || status.as_u16() == 409,
        "attribute registration: {status} {body}"
    );
}

async fn listed(client: &Client, query: String) -> Vec<String> {
    client
        .list_schedules(ScheduleListOptions::new().query(query))
        .await
        .unwrap()
        .schedules
        .into_iter()
        .map(|schedule| schedule.schedule_id)
        .collect()
}

#[tokio::test]
#[ignore = "requires an isolated native Server"]
async fn a_schedule_with_search_attributes_runs_through_its_lifecycle() {
    let (url, token) = settings();
    register_attribute(&url, &token, "ScheduleRegion", "keyword").await;
    let client = Client::builder(&url)
        .token(Some(token))
        .namespace("default")
        .build()
        .unwrap();
    let suffix = durable_workflow::Uuid::new_v4().simple().to_string();
    let queue = format!("schedules-{suffix}");
    let workflow_type = format!("schedules.report.{suffix}");
    let schedule_id = format!("nightly-{suffix}");
    let region = format!("eu-{}", &suffix[..8]);

    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(10));
    worker.register_workflow(&workflow_type, |_ctx, input| async move { Ok(input) });
    worker.register().await.unwrap();

    // Hourly, so nothing fires during the test unless triggered.
    let options = ScheduleOptions::new(
        ScheduleSpec::new()
            .interval(ScheduleInterval::every(3600))
            .timezone("UTC"),
        ScheduleAction::new(&workflow_type, json!({"report": "daily"}))
            .unwrap()
            .task_queue(&queue)
            .execution_timeout_seconds(600),
    )
    .schedule_id(&schedule_id)
    .overlap_policy(ScheduleOverlapPolicy::AllowAll)
    .memo("owner", "ops")
    .search_attributes(
        SearchAttributeUpdate::new()
            .keyword("ScheduleRegion", &region)
            .unwrap(),
    )
    .unwrap()
    .note("created by the Rust live test");
    let handle = client.create_schedule(options.clone()).await.unwrap();
    assert_eq!(handle.schedule_id(), schedule_id);

    let error = client
        .create_schedule(options)
        .await
        .expect_err("the same schedule ID twice");
    assert!(error.is_schedule_already_exists(), "{error:?}");

    let described = handle.describe().await.unwrap();
    assert_eq!(described.schedule_id, schedule_id);
    assert_eq!(described.status, "active");
    assert_eq!(
        described.workflow_type.as_deref(),
        Some(workflow_type.as_str())
    );
    assert_eq!(described.task_queue.as_deref(), Some(queue.as_str()));
    assert_eq!(described.execution_timeout_seconds, Some(600));
    assert_eq!(described.overlap_policy.as_deref(), Some("allow_all"));
    assert_eq!(described.intervals[0].every, "PT3600S");
    assert_eq!(described.timezone.as_deref(), Some("UTC"));
    assert_eq!(described.memo["owner"], "ops");
    assert_eq!(described.search_attributes["ScheduleRegion"], json!(region));
    assert!(described.next_fire_at.is_some());

    // The visibility query reads the schedule's search attributes.
    assert_eq!(
        listed(&client, format!("ScheduleRegion = '{region}'")).await,
        std::slice::from_ref(&schedule_id)
    );
    assert!(
        listed(&client, format!("ScheduleRegion = 'other-{region}'"))
            .await
            .is_empty()
    );

    handle.pause(Some("maintenance")).await.unwrap();
    let paused = handle.describe().await.unwrap();
    assert_eq!(paused.status, "paused");
    assert!(paused.paused_at.is_some());
    handle.resume(None).await.unwrap();
    assert_eq!(handle.describe().await.unwrap().status, "active");

    let triggered = handle.trigger(None).await.unwrap();
    assert_eq!(
        triggered.outcome.as_deref(),
        Some("triggered"),
        "{triggered:?}"
    );
    let workflow_id = triggered.workflow_id.clone().unwrap();
    for _ in 0..50 {
        worker.run_once().await.unwrap();
        let run = client.describe_workflow(&workflow_id).await.unwrap();
        if run.status.as_deref() == Some("completed") {
            break;
        }
    }
    let run = client.describe_workflow(&workflow_id).await.unwrap();
    assert_eq!(run.status.as_deref(), Some("completed"), "{run:?}");

    let start: durable_workflow::jiff::Timestamp = "2026-12-01T00:00:00Z".parse().unwrap();
    let end: durable_workflow::jiff::Timestamp = "2026-12-01T03:00:00Z".parse().unwrap();
    let backfill = handle
        .backfill(start, end, Some(ScheduleOverlapPolicy::AllowAll))
        .await
        .unwrap();
    assert!((3..=4).contains(&backfill.fires_attempted), "{backfill:?}");

    let history = handle
        .history(ScheduleHistoryOptions::new().limit(500))
        .await
        .unwrap();
    let triggered_events: Vec<_> = history
        .events
        .iter()
        .filter(|event| event.event_type == "ScheduleTriggered")
        .collect();
    assert!(
        triggered_events
            .iter()
            .any(|event| event.workflow_id.as_deref() == Some(workflow_id.as_str())),
        "{history:?}"
    );
    let first = handle
        .history(ScheduleHistoryOptions::new().limit(1))
        .await
        .unwrap();
    assert_eq!(first.events.len(), 1);
    assert!(first.has_more);
    let next = handle
        .history(
            ScheduleHistoryOptions::new()
                .limit(1)
                .after_sequence(first.next_cursor.unwrap()),
        )
        .await
        .unwrap();
    assert!(next.events[0].sequence > first.events[0].sequence);

    // Update replaces the memo and clears the search attributes.
    handle
        .update(
            ScheduleUpdate::new()
                .memo("owner", "platform")
                .clear_search_attributes()
                .max_runs(10)
                .note("updated"),
        )
        .await
        .unwrap();
    let updated = handle.describe().await.unwrap();
    assert_eq!(updated.memo["owner"], "platform");
    assert!(updated.search_attributes.is_empty(), "{updated:?}");
    assert_eq!(updated.max_runs, Some(10));
    assert_eq!(
        updated.workflow_type.as_deref(),
        Some(workflow_type.as_str())
    );
    assert!(listed(&client, format!("ScheduleRegion = '{region}'"))
        .await
        .is_empty());

    handle.delete().await.unwrap();
    let error = handle.describe().await.expect_err("a deleted schedule");
    assert!(error.is_schedule_not_found(), "{error:?}");
    println!("PASS: create (with search attributes), duplicate refusal, describe, list by attribute, pause, resume, trigger, backfill, history paging, update and delete");
}
