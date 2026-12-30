//! sdk-rust#608: a start sets the run's memo and search attributes, so a
//! describe and a visibility query see them before the run's first task.
//!
//! Covers `start_workflow_with_options`, `start_workflow_with_duplicate_policy`
//! (a returned open run keeps its own metadata) and `signal_with_start`, and
//! the Server's refusals of an invalid memo key and of a value that doesn't
//! match the attribute's registered type.
//!
//! Run with `DURABLE_WORKFLOW_LOCAL_ISOLATED=1`,
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN` against an isolated native Server, then
//! `cargo test --test start_metadata_server -- --ignored`.
use durable_workflow::{
    json, Client, Error, OpenRunPolicy, SearchAttributeUpdate, SignalWithStartOptions, Value,
    Worker, WorkflowListOptions, WorkflowResultOptions, WorkflowStartOptions, WorkflowStartOutcome,
};
use std::time::Duration;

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

fn reason(error: &Error) -> Option<String> {
    match error {
        Error::Http { body, .. } => serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|body| body["reason"].as_str().map(str::to_string)),
        _ => None,
    }
}

#[tokio::test]
#[ignore = "requires an isolated native Server"]
async fn a_start_records_the_memo_and_search_attributes_before_the_first_task() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let url = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    register_attribute(&url, &token, "StartRegion", "keyword").await;
    register_attribute(&url, &token, "StartPriority", "int").await;
    let client = Client::builder(&url)
        .token(Some(token.clone()))
        .namespace("default")
        .build()
        .unwrap();
    let queue = format!("rust-start-metadata-{}", durable_workflow::Uuid::new_v4());
    let region = format!("region-{}", durable_workflow::Uuid::new_v4().simple());

    // No worker polls yet: whatever describe and list report comes from the
    // start request alone.
    let options = WorkflowStartOptions::new()
        .memo("customer", json!({"name": "Grace", "tier": "gold"}))
        .memo("channel", "web")
        .search_attributes(
            SearchAttributeUpdate::new()
                .keyword("StartRegion", region.clone())
                .unwrap()
                .int("StartPriority", 2)
                .unwrap(),
        );
    let started = client
        .start_workflow_with_options(
            "start-metadata.wait",
            &queue,
            &format!("{queue}-started"),
            options.clone(),
            json!([]),
        )
        .await
        .unwrap();
    let description = started.describe().await.unwrap();
    assert_eq!(
        description.raw["memo"],
        json!({"customer": {"name": "Grace", "tier": "gold"}, "channel": "web"}),
        "{:?}",
        description.raw
    );
    assert_eq!(
        description.raw["search_attributes"]["StartRegion"],
        region.as_str()
    );
    assert_eq!(description.raw["search_attributes"]["StartPriority"], 2);
    let page = client
        .list_workflows(WorkflowListOptions::new().query(format!("StartRegion = '{region}'")))
        .await
        .unwrap();
    assert_eq!(page.workflows.len(), 1, "{page:?}");
    assert_eq!(page.workflows[0].workflow_id, started.workflow_id);
    assert_eq!(
        page.workflows[0].search_attributes["StartRegion"],
        region.as_str()
    );

    // A start that returns the open run leaves its metadata alone.
    let reused = client
        .start_workflow_with_duplicate_policy(
            "start-metadata.wait",
            &queue,
            &started.workflow_id,
            WorkflowStartOptions::new()
                .memo("channel", "mobile")
                .search_attributes(
                    SearchAttributeUpdate::new()
                        .int("StartPriority", 9)
                        .unwrap(),
                ),
            OpenRunPolicy::UseExisting,
            json!([]),
        )
        .await
        .unwrap();
    assert_eq!(reused.outcome, WorkflowStartOutcome::ReturnedExistingActive);
    assert_eq!(reused.workflow.run_id, started.run_id);
    let description = started.describe().await.unwrap();
    assert_eq!(description.raw["memo"]["channel"], "web");
    assert_eq!(description.raw["search_attributes"]["StartPriority"], 2);

    // A new run under a duplicate policy takes the request's metadata.
    let fresh = client
        .start_workflow_with_duplicate_policy(
            "start-metadata.wait",
            &queue,
            &format!("{queue}-policy"),
            options.clone(),
            OpenRunPolicy::Fail,
            json!([]),
        )
        .await
        .unwrap();
    assert_eq!(fresh.outcome, WorkflowStartOutcome::StartedNew);
    let description = fresh.workflow.describe().await.unwrap();
    assert_eq!(description.raw["memo"]["channel"], "web");
    assert_eq!(
        description.raw["search_attributes"]["StartRegion"],
        region.as_str()
    );

    // Signal-with-start records the same fields on the run it starts.
    let receipt = client
        .signal_with_start(
            "start-metadata.wait",
            &queue,
            &format!("{queue}-intake"),
            "release",
            json!([]),
            json!(["intake"]),
            SignalWithStartOptions::new().start(
                WorkflowStartOptions::new()
                    .memo("channel", "intake")
                    .search_attributes(
                        SearchAttributeUpdate::new()
                            .keyword("StartRegion", region.clone())
                            .unwrap(),
                    ),
            ),
        )
        .await
        .unwrap();
    assert_eq!(receipt["start_outcome"], "started_new", "{receipt}");
    let intake = client.workflow_handle(format!("{queue}-intake"), None);
    let description = intake.describe().await.unwrap();
    assert_eq!(description.raw["memo"], json!({"channel": "intake"}));
    assert_eq!(
        description.raw["search_attributes"]["StartRegion"],
        region.as_str()
    );
    let page = client
        .list_workflows(WorkflowListOptions::new().query(format!("StartRegion = '{region}'")))
        .await
        .unwrap();
    assert_eq!(page.workflows.len(), 3, "{page:?}");

    // The Server's refusals reach the caller, and nothing starts.
    let refused = client
        .start_workflow_with_options(
            "start-metadata.wait",
            &queue,
            &format!("{queue}-bad-memo"),
            WorkflowStartOptions::new().memo("1", "integer key"),
            json!([]),
        )
        .await
        .unwrap_err();
    assert_eq!(
        reason(&refused).as_deref(),
        Some("workflow_memo_validation_failed"),
        "{refused:?}"
    );
    let refused = client
        .start_workflow_with_options(
            "start-metadata.wait",
            &queue,
            &format!("{queue}-bad-attribute"),
            WorkflowStartOptions::new().search_attributes(
                SearchAttributeUpdate::new()
                    .keyword("StartPriority", "high")
                    .unwrap(),
            ),
            json!([]),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, Error::Http { status, .. } if status.as_u16() == 422),
        "{refused:?}"
    );
    for refused_id in ["bad-memo", "bad-attribute"] {
        let missing = client
            .describe_workflow(&format!("{queue}-{refused_id}"))
            .await
            .unwrap_err();
        assert!(
            matches!(&missing, Error::Http { status, .. } if status.as_u16() == 404),
            "{missing:?}"
        );
    }

    // The runs then execute normally on a worker, which reads the start
    // memo through the run's own describe.
    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(10));
    worker.register_workflow("start-metadata.wait", |ctx, _input| async move {
        let args = ctx.wait_signal("release").await?;
        Ok(json!({"released_by": args}))
    });
    worker
        .declare_workflow_signal::<Vec<Value>>("start-metadata.wait", "release")
        .unwrap();
    worker.register().await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        worker
            .run_until(async {
                let _ = stopped.await;
            })
            .await
    });
    for handle in [&started, &fresh.workflow] {
        handle.signal("release", json!(["operator"])).await.unwrap();
    }
    let options = WorkflowResultOptions::new().timeout(Duration::from_secs(60));
    for handle in [&started, &fresh.workflow] {
        assert_eq!(
            handle.result(options).await.unwrap(),
            json!({"released_by": ["operator"]})
        );
    }
    assert_eq!(
        intake.result(options).await.unwrap(),
        json!({"released_by": ["intake"]})
    );
    let description = started.describe().await.unwrap();
    assert_eq!(description.status.as_deref(), Some("completed"));
    assert_eq!(description.raw["memo"]["customer"]["name"], "Grace");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    println!("PASS: start, duplicate-policy start and signal-with-start record memo and search attributes before the first task; an open run keeps its own; invalid metadata is refused and starts nothing");
}
