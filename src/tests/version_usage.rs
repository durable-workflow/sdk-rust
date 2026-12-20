//! `Client::workflow_version_usage` (sdk-rust#609): the query it sends, the
//! capability gate, and the checks on Native's answer.
use super::*;
use crate::version_usage::read_page;

/// A named change that breaks an otherwise consistent answer.
type Breakage = (&'static str, Box<dyn Fn(&mut Value)>);

fn page(runs: Value) -> Value {
    let count = runs.as_array().unwrap().len();
    json!({
        "schema_version": 1,
        "namespace": "default",
        "workflow_type": "orders.checkout",
        "change_id": "add-fraud-check",
        "min_version": 2,
        "state": null,
        "consistency": "live",
        "through_run_id": "run-3",
        "counts": {"total": 3, "legacy": 1, "current": 1, "unknown": 1},
        "runs": runs,
        "limit": 50,
        "returned_count": count,
        "has_more": false,
        "next_cursor": null,
    })
}

fn runs() -> Value {
    json!([
        {"instance_id": "order-1", "run_id": "run-1", "status": "running", "state": "legacy",
            "recorded_version": 1, "unknown_reason": null},
        {"instance_id": "order-2", "run_id": "run-2", "status": "waiting", "state": "current",
            "recorded_version": 2, "unknown_reason": null},
        {"instance_id": "order-3", "run_id": "run-3", "status": "pending", "state": "unknown",
            "recorded_version": null, "unknown_reason": "marker_absent"},
    ])
}

fn options() -> VersionUsageOptions {
    VersionUsageOptions::new("orders.checkout", "add-fraud-check", 2)
}

#[test]
fn a_consistent_page_is_read() {
    let page = read_page(&page(runs()), &options(), 50, "default").unwrap();
    assert_eq!(page.namespace, "default");
    assert_eq!(
        page.counts,
        VersionUsageCounts {
            total: 3,
            legacy: 1,
            current: 1,
            unknown: 1
        }
    );
    assert_eq!(page.through_run_id.as_deref(), Some("run-3"));
    assert_eq!(page.next_page_token, None);
    assert_eq!(page.runs.len(), 3);
    assert_eq!(page.runs[0].workflow_id, "order-1");
    assert_eq!(page.runs[0].state, VersionUsageState::Legacy);
    assert_eq!(page.runs[0].recorded_version, Some(1));
    assert_eq!(page.runs[1].state, VersionUsageState::Current);
    assert_eq!(page.runs[1].status, "waiting");
    assert_eq!(page.runs[2].state, VersionUsageState::Unknown);
    assert_eq!(page.runs[2].recorded_version, None);
    assert_eq!(
        page.runs[2].unknown_reason,
        Some(VersionUsageUnknownReason::MarkerAbsent)
    );

    let empty = json!({
        "schema_version": 1, "namespace": "default", "workflow_type": "orders.checkout",
        "change_id": "add-fraud-check", "min_version": 2, "state": "legacy", "consistency": "live",
        "through_run_id": null, "counts": {"total": 0, "legacy": 0, "current": 0, "unknown": 0},
        "runs": [], "limit": 10, "returned_count": 0, "has_more": false, "next_cursor": null,
    });
    let page = read_page(
        &empty,
        &options().state(VersionUsageState::Legacy).page_size(10),
        10,
        "default",
    )
    .unwrap();
    assert!(page.runs.is_empty());
    assert_eq!(page.through_run_id, None);
}

#[test]
fn an_answer_that_does_not_hold_together_is_refused() {
    let cases: Vec<Breakage> = vec![
        ("schema", Box::new(|page| page["schema_version"] = json!(2))),
        (
            "consistency",
            Box::new(|page| page["consistency"] = json!("snapshot")),
        ),
        (
            "namespace",
            Box::new(|page| page["namespace"] = json!("other")),
        ),
        (
            "type",
            Box::new(|page| page["workflow_type"] = json!("orders.other")),
        ),
        (
            "change",
            Box::new(|page| page["change_id"] = json!("other")),
        ),
        ("minimum", Box::new(|page| page["min_version"] = json!(3))),
        ("limit", Box::new(|page| page["limit"] = json!(20))),
        ("state", Box::new(|page| page["state"] = json!("legacy"))),
        ("total", Box::new(|page| page["counts"]["total"] = json!(4))),
        (
            "negative",
            Box::new(|page| page["counts"]["legacy"] = json!(-1)),
        ),
        (
            "returned",
            Box::new(|page| page["returned_count"] = json!(2)),
        ),
        ("has_more", Box::new(|page| page["has_more"] = json!(true))),
        (
            "cursor",
            Box::new(|page| page["next_cursor"] = json!("token")),
        ),
        (
            "through",
            Box::new(|page| page["through_run_id"] = json!(null)),
        ),
        (
            "beyond",
            Box::new(|page| page["through_run_id"] = json!("run-2")),
        ),
        (
            "order",
            Box::new(|page| page["runs"].as_array_mut().unwrap().swap(0, 1)),
        ),
        (
            "status",
            Box::new(|page| page["runs"][0]["status"] = json!("completed")),
        ),
        (
            "run state",
            Box::new(|page| page["runs"][0]["state"] = json!("current")),
        ),
        (
            "recorded",
            Box::new(|page| page["runs"][1]["recorded_version"] = json!(1)),
        ),
        (
            "reason",
            Box::new(|page| page["runs"][2]["unknown_reason"] = json!("guess")),
        ),
        (
            "both",
            Box::new(|page| page["runs"][2]["recorded_version"] = json!(1)),
        ),
        (
            "neither",
            Box::new(|page| page["runs"][2]["unknown_reason"] = json!(null)),
        ),
        (
            "range",
            Box::new(|page| page["runs"][0]["recorded_version"] = json!(2_147_483_648_i64)),
        ),
        (
            "identity",
            Box::new(|page| page["runs"][0]["instance_id"] = json!("")),
        ),
        (
            "over count",
            Box::new(|page| {
                page["counts"] = json!({"total": 3, "legacy": 0, "current": 2, "unknown": 1});
            }),
        ),
    ];
    for (name, mutate) in cases {
        let mut answer = page(runs());
        mutate(&mut answer);
        let error = read_page(&answer, &options(), 50, "default").expect_err(name);
        assert!(
            matches!(error, Error::InvalidVersionUsageResponse(_)),
            "{name}: {error:?}"
        );
        assert!(error.to_string().starts_with("invalid_version_usage: "));
    }

    // A filtered page holds only its state, and a continuation must move.
    let mut answer = page(runs());
    answer["state"] = json!("legacy");
    let error = read_page(
        &answer,
        &options().state(VersionUsageState::Legacy),
        50,
        "default",
    )
    .expect_err("other states on a filtered page");
    assert!(matches!(error, Error::InvalidVersionUsageResponse(_)));
    let mut answer = page(runs());
    answer["has_more"] = json!(true);
    answer["next_cursor"] = json!("same");
    let error = read_page(&answer, &options().next_page_token("same"), 50, "default")
        .expect_err("a repeated cursor");
    assert!(matches!(error, Error::InvalidVersionUsageResponse(_)));
    answer["next_cursor"] = json!("next");
    let page = read_page(&answer, &options().next_page_token("same"), 50, "default").unwrap();
    assert_eq!(page.next_page_token.as_deref(), Some("next"));
}

fn respond(path: &str, _body: &str, _number: usize) -> Option<(&'static str, String)> {
    if path == "/api/cluster/info" {
        return Some((
            "200 OK",
            json!({"capabilities": {"workflow_version_usage": true}}).to_string(),
        ));
    }
    if path.starts_with("/api/workflow-version-usage?") {
        let mut answer = page(runs());
        if path.contains("cursor=") {
            answer["runs"] = json!([]);
            answer["returned_count"] = json!(0);
        } else {
            answer["runs"] = json!([runs()[0].clone(), runs()[1].clone()]);
            answer["returned_count"] = json!(2);
            answer["limit"] = json!(2);
            answer["has_more"] = json!(true);
            answer["next_cursor"] = json!("opaque+/=");
        }
        if path.contains("cursor=") {
            answer["limit"] = json!(2);
        }
        return Some(("200 OK", answer.to_string()));
    }
    None
}

fn unadvertised(path: &str, _body: &str, _number: usize) -> Option<(&'static str, String)> {
    (path == "/api/cluster/info").then(|| {
        (
            "200 OK",
            json!({"capabilities": {"workflow_version_usage": "true"}}).to_string(),
        )
    })
}

#[tokio::test]
async fn the_client_sends_the_query_and_follows_the_cursor() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(respond),
        ..MockWorkerBehavior::default()
    });
    let client = Client::new(server.base_url()).unwrap();
    let first = client
        .workflow_version_usage(options().page_size(2))
        .await
        .unwrap();
    assert_eq!(first.runs.len(), 2);
    assert_eq!(first.next_page_token.as_deref(), Some("opaque+/="));
    let last = client
        .workflow_version_usage(
            options()
                .page_size(2)
                .next_page_token(first.next_page_token.unwrap()),
        )
        .await
        .unwrap();
    assert!(last.runs.is_empty());
    assert_eq!(last.next_page_token, None);

    let paths: Vec<String> = server
        .captured_paths()
        .into_iter()
        .filter(|path| path.starts_with("/api/workflow-version-usage"))
        .collect();
    assert_eq!(
        paths,
        [
            "/api/workflow-version-usage?workflow_type=orders.checkout&change_id=add-fraud-check&min_version=2&limit=2",
            "/api/workflow-version-usage?workflow_type=orders.checkout&change_id=add-fraud-check&min_version=2&limit=2&cursor=opaque%2B%2F%3D",
        ]
    );
    assert_eq!(server.request_count("/api/cluster/info"), 2);
}

#[tokio::test]
async fn options_are_checked_before_any_request_and_the_capability_before_the_read() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(unadvertised),
        ..MockWorkerBehavior::default()
    });
    let client = Client::new(server.base_url()).unwrap();
    for options in [
        VersionUsageOptions::new(" ", "change", 1),
        VersionUsageOptions::new("t".repeat(256), "change", 1),
        VersionUsageOptions::new("type", "", 1),
        VersionUsageOptions::new("type", "c".repeat(1025), 1),
        VersionUsageOptions::new("type", "change", 1).page_size(0),
        VersionUsageOptions::new("type", "change", 1).page_size(201),
        VersionUsageOptions::new("type", "change", 1).next_page_token(""),
    ] {
        let error = client
            .workflow_version_usage(options)
            .await
            .expect_err("refused locally");
        assert!(
            matches!(error, Error::InvalidVersionUsageOptions(_)),
            "{error:?}"
        );
    }
    assert_eq!(server.captured_paths().len(), 0);

    let error = client
        .workflow_version_usage(
            VersionUsageOptions::new("t".repeat(255), "c".repeat(1024), i32::MIN).page_size(200),
        )
        .await
        .expect_err("not advertised");
    assert!(
        matches!(error, Error::WorkflowVersionUsageUnavailable),
        "{error:?}"
    );
    assert_eq!(server.captured_paths(), ["/api/cluster/info"]);
}
