//! The schedule client (sdk-rust#609): request shapes for every route, local
//! checks, and reading the Server's answers.
use super::*;

fn describe_answer() -> Value {
    json!({
        "schedule_id": "nightly-eu",
        "status": "paused",
        "spec": {"cron_expressions": ["0 3 * * *"], "intervals": [{"every": "PT1H", "offset": "PT5M"}],
            "timezone": "Europe/Budapest"},
        "action": {"workflow_type": "reports.nightly", "task_queue": "reports",
            "execution_timeout_seconds": 3600, "run_timeout_seconds": 600},
        "overlap_policy": "buffer_one",
        "note": "quiet",
        "jitter_seconds": 30,
        "max_runs": 10,
        "remaining_actions": 9,
        "fires_count": 1,
        "failures_count": 0,
        "next_fire_at": "2026-12-21T02:00:00Z",
        "last_fired_at": null,
        "paused_at": "2026-12-20T10:00:00.123456Z",
        "created_at": "2026-12-20T09:00:00Z",
        "updated_at": "2026-12-20T10:00:00Z",
        "latest_workflow_instance_id": "nightly-eu-1",
        "memo": {"owner": "finance"},
        "search_attributes": {"Region": "eu"},
        "info": {"recent_actions": []},
    })
}

fn respond(path: &str, body: &str, _number: usize) -> Option<(&'static str, String)> {
    let request: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let answer = match path {
        "/api/schedules" if request.is_object() => {
            if request["schedule_id"] == "taken" {
                return Some((
                    "409 Conflict",
                    json!({"message": "exists", "reason": "schedule_already_exists", "schedule_id": "taken"})
                        .to_string(),
                ));
            }
            if request["schedule_id"] == "renamed" {
                json!({"schedule_id": "other"})
            } else {
                json!({"schedule_id": request["schedule_id"].as_str().unwrap_or("generated-1")})
            }
        }
        path if path.starts_with("/api/schedules?") || path == "/api/schedules" => {
            json!({"schedules": [describe_answer(), {"schedule_id": "bare", "status": "active", "memo": [], "search_attributes": []}],
                "next_page_token": "next"})
        }
        "/api/schedules/missing" => {
            return Some((
                "404 Not Found",
                json!({"message": "missing", "reason": "schedule_not_found"}).to_string(),
            ))
        }
        "/api/schedules/nightly-eu/trigger" => {
            json!({"schedule_id": "nightly-eu", "outcome": "triggered", "workflow_id": "nightly-eu-2", "run_id": "run-2"})
        }
        "/api/schedules/nightly-eu/backfill" => {
            json!({"schedule_id": "nightly-eu", "outcome": "backfill_started", "fires_attempted": 3})
        }
        path if path.starts_with("/api/schedules/nightly-eu/history") => json!({
            "schedule_id": "nightly-eu",
            "events": [{"sequence": 4, "event_type": "ScheduleTriggered", "recorded_at": "2026-12-20T10:00:00Z",
                "workflow_instance_id": "nightly-eu-2", "workflow_run_id": "run-2", "payload": {"outcome": "triggered"}}],
            "has_more": true,
            "next_cursor": 4,
        }),
        path if path.starts_with("/api/schedules/nightly-eu") => describe_answer(),
        _ => return None,
    };
    Some(("200 OK", answer.to_string()))
}

fn server() -> MockWorkerServer {
    MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(respond),
        ..MockWorkerBehavior::default()
    })
}

fn options() -> ScheduleOptions {
    ScheduleOptions::new(
        ScheduleSpec::new()
            .cron("0 3 * * *")
            .interval(ScheduleInterval::every(3_600).offset(300))
            .interval(ScheduleInterval::every(60))
            .timezone("Europe/Budapest"),
        ScheduleAction::new("reports.nightly", json!(["eu", 2]))
            .unwrap()
            .task_queue("reports")
            .execution_timeout_seconds(3_600)
            .run_timeout_seconds(600),
    )
}

#[tokio::test]
async fn create_sends_every_set_field_and_returns_the_named_handle() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let handle = client
        .create_schedule(
            options()
                .schedule_id("nightly-eu")
                .overlap_policy(ScheduleOverlapPolicy::BufferOne)
                .jitter_seconds(30)
                .max_runs(10)
                .memo("owner", "finance")
                .search_attributes(
                    SearchAttributeUpdate::new()
                        .keyword("Region", " eu ")
                        .unwrap()
                        .int("Priority", 2)
                        .unwrap(),
                )
                .unwrap()
                .paused(true)
                .note("quiet"),
        )
        .await
        .unwrap();
    assert_eq!(handle.schedule_id(), "nightly-eu");
    let generated = client
        .create_schedule(ScheduleOptions::new(
            ScheduleSpec::new().cron("* * * * *"),
            ScheduleAction::new("reports.nightly", ()).unwrap(),
        ))
        .await
        .unwrap();
    assert_eq!(generated.schedule_id(), "generated-1");

    let bodies = server.request_bodies("/api/schedules");
    assert_eq!(bodies.len(), 2);
    let body = &bodies[0];
    assert_eq!(body["schedule_id"], "nightly-eu");
    assert_eq!(
        body["spec"],
        json!({"cron_expressions": ["0 3 * * *"],
            "intervals": [{"every": "PT3600S", "offset": "PT300S"}, {"every": "PT60S"}],
            "timezone": "Europe/Budapest"})
    );
    assert_eq!(body["action"]["workflow_type"], "reports.nightly");
    assert_eq!(body["action"]["task_queue"], "reports");
    assert_eq!(body["action"]["execution_timeout_seconds"], 3_600);
    assert_eq!(body["action"]["run_timeout_seconds"], 600);
    assert_eq!(
        decode_wire_value(&body["action"]["input"], DEFAULT_CODEC).unwrap(),
        json!(["eu", 2])
    );
    assert_eq!(body["overlap_policy"], "buffer_one");
    assert_eq!(body["jitter_seconds"], 30);
    assert_eq!(body["max_runs"], 10);
    assert_eq!(body["memo"], json!({"owner": "finance"}));
    assert_eq!(
        body["search_attributes"],
        json!({"Region": " eu ", "Priority": 2})
    );
    assert_eq!(body["paused"], true);
    assert_eq!(body["note"], "quiet");

    let bare = &bodies[1];
    for field in [
        "schedule_id",
        "overlap_policy",
        "jitter_seconds",
        "max_runs",
        "memo",
        "search_attributes",
        "paused",
        "note",
    ] {
        assert_eq!(bare.get(field), None, "{field}");
    }
    assert_eq!(bare["action"].get("task_queue"), None);
    assert_eq!(
        decode_wire_value(&bare["action"]["input"], DEFAULT_CODEC).unwrap(),
        json!([])
    );
}

#[tokio::test]
async fn create_refusals_and_a_mismatched_answer_are_reported() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let error = client
        .create_schedule(options().schedule_id("taken"))
        .await
        .expect_err("already exists");
    assert!(error.is_schedule_already_exists(), "{error:?}");
    assert!(!error.is_schedule_not_found());
    let error = client
        .create_schedule(options().schedule_id("renamed"))
        .await
        .expect_err("another identity");
    assert!(
        matches!(error, Error::InvalidScheduleResponse(_)),
        "{error:?}"
    );
}

#[tokio::test]
async fn invalid_options_are_refused_before_sending() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let action = || ScheduleAction::new("reports.nightly", ()).unwrap();
    let cron = || ScheduleSpec::new().cron("0 3 * * *");
    let cases = vec![
        ScheduleOptions::new(ScheduleSpec::new(), action()),
        ScheduleOptions::new(ScheduleSpec::new().cron(" "), action()),
        ScheduleOptions::new(
            ScheduleSpec::new().interval(ScheduleInterval::every(0)),
            action(),
        ),
        ScheduleOptions::new(cron(), ScheduleAction::new(" ", ()).unwrap()),
        ScheduleOptions::new(cron(), action().task_queue("")),
        ScheduleOptions::new(cron(), action().execution_timeout_seconds(0)),
        ScheduleOptions::new(cron(), action()).schedule_id(" padded"),
        ScheduleOptions::new(cron(), action()).schedule_id("x".repeat(129)),
        ScheduleOptions::new(cron(), action()).jitter_seconds(3_601),
        ScheduleOptions::new(cron(), action()).max_runs(0),
        ScheduleOptions::new(cron(), action()).note("n".repeat(1_001)),
    ];
    for options in cases {
        let error = client
            .create_schedule(options)
            .await
            .expect_err("refused locally");
        assert!(
            matches!(error, Error::InvalidScheduleOptions(_)),
            "{error:?}"
        );
    }
    let delete = ScheduleOptions::new(cron(), action())
        .search_attributes(SearchAttributeUpdate::new().delete("Region").unwrap())
        .expect_err("a delete seeds nothing");
    assert!(matches!(delete, SearchAttributeUpdateError::DeleteAtStart(key) if key == "Region"));
    let mut direct = ScheduleOptions::new(cron(), action());
    direct
        .search_attributes
        .insert("Region".into(), Value::Null);
    assert!(matches!(
        client.create_schedule(direct).await,
        Err(Error::InvalidSearchAttributeUpdate(
            SearchAttributeUpdateError::DeleteAtStart(_)
        ))
    ));
    assert!(client.schedule_handle("").is_err());
    assert!(client.schedule_handle("x".repeat(129)).is_err());
    assert_eq!(
        client
            .schedule_handle("é".repeat(128))
            .unwrap()
            .schedule_id()
            .chars()
            .count(),
        128
    );
    let handle = client.schedule_handle("nightly-eu").unwrap();
    assert!(matches!(
        handle
            .history(ScheduleHistoryOptions::new().limit(501))
            .await,
        Err(Error::InvalidScheduleOptions(_))
    ));
    let now = jiff::Timestamp::now();
    assert!(matches!(
        handle.backfill(now, now, None).await,
        Err(Error::InvalidScheduleOptions(_))
    ));
    assert!(matches!(
        client
            .list_schedules(ScheduleListOptions::new().page_size(201))
            .await,
        Err(Error::InvalidScheduleOptions(_))
    ));
    assert!(matches!(
        client
            .list_schedules(ScheduleListOptions::new().query("q".repeat(2_049)))
            .await,
        Err(Error::InvalidScheduleOptions(_))
    ));
    assert!(server.captured_paths().is_empty());
}

#[tokio::test]
async fn describe_and_list_read_the_servers_view() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let description = client
        .schedule_handle("nightly-eu")
        .unwrap()
        .describe()
        .await
        .unwrap();
    assert_eq!(description.schedule_id, "nightly-eu");
    assert_eq!(description.status, "paused");
    assert_eq!(description.cron_expressions, ["0 3 * * *"]);
    assert_eq!(
        description.intervals,
        [ScheduleIntervalDescription {
            every: "PT1H".into(),
            offset: Some("PT5M".into())
        }]
    );
    assert_eq!(description.timezone.as_deref(), Some("Europe/Budapest"));
    assert_eq!(
        description.workflow_type.as_deref(),
        Some("reports.nightly")
    );
    assert_eq!(description.task_queue.as_deref(), Some("reports"));
    assert_eq!(description.execution_timeout_seconds, Some(3_600));
    assert_eq!(description.run_timeout_seconds, Some(600));
    assert_eq!(description.overlap_policy.as_deref(), Some("buffer_one"));
    assert_eq!(description.jitter_seconds, Some(30));
    assert_eq!(description.max_runs, Some(10));
    assert_eq!(description.remaining_actions, Some(9));
    assert_eq!(description.fires_count, 1);
    assert_eq!(
        description.next_fire_at,
        Some("2026-12-21T02:00:00Z".parse().unwrap())
    );
    assert_eq!(description.last_fired_at, None);
    assert!(description.paused_at.is_some());
    assert_eq!(
        description.latest_workflow_id.as_deref(),
        Some("nightly-eu-1")
    );
    assert_eq!(description.memo["owner"], "finance");
    assert_eq!(description.search_attributes["Region"], "eu");
    assert_eq!(description.raw["info"], json!({"recent_actions": []}));

    let page = client
        .list_schedules(
            ScheduleListOptions::new()
                .status("paused")
                .workflow_type("reports.nightly")
                .query("Region = 'eu' AND Priority = 2")
                .page_size(2)
                .next_page_token("token+/"),
        )
        .await
        .unwrap();
    assert_eq!(page.schedules.len(), 2);
    assert_eq!(page.schedules[1].schedule_id, "bare");
    assert!(page.schedules[1].memo.is_empty());
    assert!(page.schedules[1].search_attributes.is_empty());
    assert_eq!(page.next_page_token.as_deref(), Some("next"));
    client
        .list_schedules(ScheduleListOptions::new())
        .await
        .unwrap();
    let paths: Vec<String> = server
        .captured_paths()
        .into_iter()
        .filter(|path| path.starts_with("/api/schedules?") || path == "/api/schedules")
        .collect();
    assert_eq!(
        paths,
        [
            "/api/schedules?status=paused&workflow_type=reports.nightly&query=Region+%3D+%27eu%27+AND+Priority+%3D+2&page_size=2&next_page_token=token%2B%2F",
            "/api/schedules",
        ]
    );
}

#[tokio::test]
async fn handle_methods_call_their_routes() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let handle = client.schedule_handle("nightly-eu").unwrap();
    handle
        .update(
            ScheduleUpdate::new()
                .spec(ScheduleSpec::new().cron("30 3 * * *"))
                .action(ScheduleAction::new("reports.weekly", json!([1])).unwrap())
                .overlap_policy(ScheduleOverlapPolicy::AllowAll)
                .jitter_seconds(0)
                .max_runs(3)
                .memo("owner", "ops")
                .search_attributes(
                    SearchAttributeUpdate::new()
                        .keyword("Region", "us")
                        .unwrap(),
                )
                .unwrap()
                .note("moved"),
        )
        .await
        .unwrap();
    handle
        .update(ScheduleUpdate::new().clear_memo().clear_search_attributes())
        .await
        .unwrap();
    handle.update(ScheduleUpdate::new()).await.unwrap();
    handle.pause(Some("maintenance")).await.unwrap();
    handle.resume(None).await.unwrap();
    let triggered = handle
        .trigger(Some(ScheduleOverlapPolicy::TerminateOther))
        .await
        .unwrap();
    assert_eq!(triggered.outcome.as_deref(), Some("triggered"));
    assert_eq!(triggered.workflow_id.as_deref(), Some("nightly-eu-2"));
    assert_eq!(triggered.run_id.as_deref(), Some("run-2"));
    handle.trigger(None).await.unwrap();
    let start: jiff::Timestamp = "2026-12-01T00:00:00Z".parse().unwrap();
    let end: jiff::Timestamp = "2026-12-04T00:00:00Z".parse().unwrap();
    let backfill = handle
        .backfill(start, end, Some(ScheduleOverlapPolicy::BufferAll))
        .await
        .unwrap();
    assert_eq!(backfill.fires_attempted, 3);
    let history = handle
        .history(ScheduleHistoryOptions::new().limit(10).after_sequence(3))
        .await
        .unwrap();
    assert!(history.has_more);
    assert_eq!(history.next_cursor, Some(4));
    assert_eq!(history.events[0].event_type, "ScheduleTriggered");
    assert_eq!(
        history.events[0].workflow_id.as_deref(),
        Some("nightly-eu-2")
    );
    assert_eq!(history.events[0].payload["outcome"], "triggered");
    handle.history(ScheduleHistoryOptions::new()).await.unwrap();
    handle.delete().await.unwrap();

    let requests = server.requests_to("/api/schedules/nightly-eu");
    let methods: Vec<&str> = requests.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(methods, ["PUT", "PUT", "PUT", "DELETE"]);
    let updates: Vec<Value> = requests
        .iter()
        .filter(|(method, _)| method == "PUT")
        .map(|(_, body)| serde_json::from_str(body).unwrap())
        .collect();
    assert_eq!(
        updates[0]["spec"],
        json!({"cron_expressions": ["30 3 * * *"]})
    );
    assert_eq!(updates[0]["action"]["workflow_type"], "reports.weekly");
    assert_eq!(updates[0]["overlap_policy"], "allow_all");
    assert_eq!(updates[0]["jitter_seconds"], 0);
    assert_eq!(updates[0]["max_runs"], 3);
    assert_eq!(updates[0]["memo"], json!({"owner": "ops"}));
    assert_eq!(updates[0]["search_attributes"], json!({"Region": "us"}));
    assert_eq!(updates[0]["note"], "moved");
    assert_eq!(updates[1], json!({"memo": {}, "search_attributes": {}}));
    assert_eq!(updates[2], json!({}));
    assert_eq!(
        server.request_body("/api/schedules/nightly-eu/pause"),
        json!({"note": "maintenance"})
    );
    assert_eq!(
        server.request_body("/api/schedules/nightly-eu/resume"),
        json!({})
    );
    assert_eq!(
        server.request_bodies("/api/schedules/nightly-eu/trigger"),
        [json!({"overlap_policy": "terminate_other"}), json!({})]
    );
    assert_eq!(
        server.request_body("/api/schedules/nightly-eu/backfill"),
        json!({"start_time": "2026-12-01T00:00:00Z", "end_time": "2026-12-04T00:00:00Z",
            "overlap_policy": "buffer_all"})
    );
    let history_paths: Vec<String> = server
        .captured_paths()
        .into_iter()
        .filter(|path| path.contains("/history"))
        .collect();
    assert_eq!(
        history_paths,
        [
            "/api/schedules/nightly-eu/history?limit=10&after_sequence=3",
            "/api/schedules/nightly-eu/history",
        ]
    );

    let error = client
        .schedule_handle("missing")
        .unwrap()
        .describe()
        .await
        .expect_err("not found");
    assert!(error.is_schedule_not_found(), "{error:?}");
}
