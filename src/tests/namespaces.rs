//! Namespace administration (.github#836): request shapes for every route,
//! local checks, and reading the Server's answers.
use super::*;

fn described(name: &str) -> Value {
    json!({
        "name": name,
        "description": "Billing workflows",
        "status": "active",
        "retention_mode": "bounded",
        "retention_days": 90,
        "default_activity_start_to_close_timeout_seconds": 3_600,
        "max_workflow_execution_timeout_seconds": null,
        "max_workflow_run_timeout_seconds": 86_400,
        "external_payload_storage": {"driver": "local", "enabled": true, "threshold_bytes": 65_536,
            "config": {"uri": "file:///payloads"}},
        "created_at": "2026-12-20T09:00:00Z",
        "updated_at": "2026-12-21T10:00:00.123456Z",
        "deletion_protection": false,
    })
}

fn respond(path: &str, body: &str, _number: usize) -> Option<(&'static str, String)> {
    let request: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let refusal = |reason: &str| json!({"message": "refused", "reason": reason}).to_string();
    let answer = match path {
        "/api/namespaces" if request["name"] == "taken" => {
            return Some(("409 Conflict", refusal("namespace_already_exists")))
        }
        // The Server keeps names in lower case.
        "/api/namespaces" if request.is_object() => described(
            &request["name"]
                .as_str()
                .unwrap_or_default()
                .to_ascii_lowercase(),
        ),
        "/api/namespaces" => json!({"namespaces": [
            {"name": "default", "description": null, "status": "active", "retention_mode": "forever",
                "retention_days": null, "external_payload_storage": null, "created_at": null, "updated_at": null},
            described("billing"),
        ]}),
        "/api/namespaces/missing" => {
            return Some(("404 Not Found", refusal("namespace_not_found")))
        }
        "/api/namespaces/other-answer" => described("billing"),
        "/api/namespaces/nameless" => json!({"status": "active", "retention_mode": "bounded"}),
        "/api/namespaces/bad-days" => {
            let mut answer = described("bad-days");
            answer["retention_days"] = json!("ninety");
            answer
        }
        "/api/namespaces/bad-time" => {
            let mut answer = described("bad-time");
            answer["created_at"] = json!("yesterday");
            answer
        }
        "/api/namespaces/newer" => {
            let mut answer = described("newer");
            answer["retention_mode"] = json!("tiered");
            answer["external_payload_storage"]["config"] = json!([]);
            answer
        }
        "/api/namespaces/emptied" => {
            json!({"name": "emptied", "status": "deleted", "deleted": []})
        }
        "/api/namespaces/kept" => json!({"name": "kept", "status": "active"}),
        "/api/namespaces/doomed" => {
            return Some((
                "207 Multi-Status",
                json!({"name": "doomed", "status": "deleted", "deleted": {"workflow_runs": 3, "schedules": 1},
                    "external_payload_cleanup": {"pending": 2, "failed": 1, "blocked": 1}})
                .to_string(),
            ))
        }
        path if path.starts_with("/api/namespaces/billing") => described("billing"),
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

#[tokio::test]
async fn list_and_describe_read_the_servers_view() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let namespaces = client.list_namespaces().await.unwrap();
    assert_eq!(namespaces.len(), 2);
    assert_eq!(namespaces[0].name, "default");
    assert_eq!(namespaces[0].description, None);
    assert_eq!(
        namespaces[0].retention_mode,
        NamespaceRetentionMode::Forever
    );
    assert_eq!(namespaces[0].retention_days, None);
    assert_eq!(namespaces[0].external_payload_storage, None);
    assert_eq!(namespaces[0].created_at, None);

    let billing = client.describe_namespace("billing").await.unwrap();
    assert_eq!(billing, namespaces[1]);
    assert_eq!(billing.description.as_deref(), Some("Billing workflows"));
    assert_eq!(billing.status, "active");
    assert_eq!(billing.retention_mode, NamespaceRetentionMode::Bounded);
    assert_eq!(billing.retention_days, Some(90));
    assert_eq!(
        billing.default_activity_start_to_close_timeout_seconds,
        Some(3_600)
    );
    assert_eq!(billing.max_workflow_execution_timeout_seconds, None);
    assert_eq!(billing.max_workflow_run_timeout_seconds, Some(86_400));
    let storage = billing.external_payload_storage.unwrap();
    assert_eq!(storage.driver, "local");
    assert!(storage.enabled);
    assert_eq!(storage.threshold_bytes, Some(65_536));
    assert_eq!(storage.config["uri"], "file:///payloads");
    assert_eq!(
        billing.created_at,
        Some("2026-12-20T09:00:00Z".parse().unwrap())
    );
    assert_eq!(billing.raw["deletion_protection"], false);

    let newer = client.describe_namespace("newer").await.unwrap();
    assert_eq!(newer.retention_mode.as_str(), "tiered");
    assert!(newer.external_payload_storage.unwrap().config.is_empty());
}

#[tokio::test]
async fn create_sends_the_defaults_and_every_set_field() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    // The Server lowercases the name it answers with.
    let created = client
        .create_namespace("Billing.EU", CreateNamespaceOptions::new())
        .await
        .unwrap();
    assert_eq!(created.name, "billing.eu");
    client
        .create_namespace(
            "billing",
            CreateNamespaceOptions::new()
                .description("Billing workflows")
                .retention_days(90)
                .default_activity_start_to_close_timeout_seconds(120)
                .max_workflow_execution_timeout_seconds(3_153_600_000)
                .max_workflow_run_timeout_seconds(86_400),
        )
        .await
        .unwrap();
    assert_eq!(
        server.request_bodies("/api/namespaces"),
        [
            json!({"name": "Billing.EU", "retention_days": 30}),
            json!({"name": "billing", "description": "Billing workflows", "retention_days": 90,
                "default_activity_start_to_close_timeout_seconds": 120,
                "max_workflow_execution_timeout_seconds": 3_153_600_000_u64,
                "max_workflow_run_timeout_seconds": 86_400}),
        ]
    );
}

#[tokio::test]
async fn update_sends_only_the_set_fields_and_null_for_a_reset() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    client
        .update_namespace("billing", NamespaceUpdate::new().retention_days(14))
        .await
        .unwrap();
    client
        .update_namespace(
            "billing",
            NamespaceUpdate::new()
                .description("")
                .reset_default_activity_start_to_close_timeout()
                .max_workflow_execution_timeout_seconds(7_200)
                .clear_max_workflow_run_timeout(),
        )
        .await
        .unwrap();
    client
        .update_namespace(
            "billing",
            NamespaceUpdate::new()
                .default_activity_start_to_close_timeout_seconds(60)
                .clear_max_workflow_execution_timeout()
                .max_workflow_run_timeout_seconds(600),
        )
        .await
        .unwrap();
    assert_eq!(
        server.request_bodies("/api/namespaces/billing"),
        [
            json!({"retention_days": 14}),
            json!({"description": "", "default_activity_start_to_close_timeout_seconds": null,
                "max_workflow_execution_timeout_seconds": 7_200, "max_workflow_run_timeout_seconds": null}),
            json!({"default_activity_start_to_close_timeout_seconds": 60,
                "max_workflow_execution_timeout_seconds": null, "max_workflow_run_timeout_seconds": 600}),
        ]
    );
}

#[tokio::test]
async fn external_storage_replaces_the_policy() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    client
        .set_namespace_external_storage("billing", NamespaceExternalStorageOptions::new("local"))
        .await
        .unwrap();
    client
        .set_namespace_external_storage(
            "billing",
            NamespaceExternalStorageOptions::new("local")
                .enabled(false)
                .threshold_bytes(65_536)
                .config("uri", "file:///payloads"),
        )
        .await
        .unwrap();
    assert_eq!(
        server.request_bodies("/api/namespaces/billing/external-storage"),
        [
            json!({"driver": "local", "enabled": true}),
            json!({"driver": "local", "enabled": false, "threshold_bytes": 65_536,
                "config": {"uri": "file:///payloads"}}),
        ]
    );
}

#[tokio::test]
async fn delete_reports_counts_and_pending_payload_cleanup() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let deletion = client.delete_namespace("doomed");
    let deletion = deletion.await.unwrap();
    assert_eq!(deletion.name, "doomed");
    assert_eq!(deletion.deleted["workflow_runs"], 3);
    assert_eq!(deletion.deleted["schedules"], 1);
    assert_eq!(deletion.payload_cleanup.pending, 2);
    assert_eq!(deletion.payload_cleanup.failed, 1);
    assert_eq!(deletion.payload_cleanup.blocked, 1);

    let emptied = client.delete_namespace("emptied").await.unwrap();
    assert!(emptied.deleted.is_empty());
    assert_eq!(emptied.payload_cleanup, NamespacePayloadCleanup::default());

    // An answer that doesn't confirm the deletion isn't a success.
    let error = client.delete_namespace("kept").await.unwrap_err();
    assert!(
        matches!(error, Error::InvalidNamespaceResponse(_)),
        "{error}"
    );
}

#[tokio::test]
async fn refusals_are_named_and_sent_once() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let error = client
        .create_namespace("taken", CreateNamespaceOptions::new())
        .await
        .unwrap_err();
    assert!(error.is_namespace_already_exists() && !error.is_namespace_not_found());
    let error = client.describe_namespace("missing").await.unwrap_err();
    assert!(error.is_namespace_not_found() && !error.is_namespace_already_exists());
    let error = client.delete_namespace("missing").await.unwrap_err();
    assert!(error.is_namespace_not_found());
    let paths = server.captured_paths();
    assert_eq!(
        paths
            .iter()
            .filter(|path| path.starts_with("/api/namespaces"))
            .count(),
        3
    );
}

#[tokio::test]
async fn answers_that_do_not_hold_together_are_errors() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    for name in ["other-answer", "nameless", "bad-days", "bad-time"] {
        let error = client.describe_namespace(name).await.unwrap_err();
        assert!(
            matches!(error, Error::InvalidNamespaceResponse(_)),
            "{name}: {error}"
        );
    }
}

#[tokio::test]
async fn invalid_names_and_settings_send_nothing() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let long = "n".repeat(129);
    for name in ["a/b", "a b", "naïve", long.as_str()] {
        for error in [
            client.describe_namespace(name).await.unwrap_err(),
            client.delete_namespace(name).await.unwrap_err(),
            client
                .create_namespace(name, CreateNamespaceOptions::new())
                .await
                .unwrap_err(),
        ] {
            assert!(
                matches!(error, Error::InvalidNamespaceOptions(_)),
                "{name}: {error}"
            );
        }
    }
    for name in ["", ".", ".."] {
        let error = client
            .create_namespace(name, CreateNamespaceOptions::new())
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::InvalidPathSegment { field: "namespace" }),
            "{name}: {error}"
        );
    }
    for options in [
        CreateNamespaceOptions::new().description("é".repeat(1001)),
        CreateNamespaceOptions::new().retention_days(0),
        CreateNamespaceOptions::new().default_activity_start_to_close_timeout_seconds(0),
        CreateNamespaceOptions::new().max_workflow_execution_timeout_seconds(3_153_600_001),
        CreateNamespaceOptions::new().max_workflow_run_timeout_seconds(0),
    ] {
        let error = client
            .create_namespace("billing", options.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::InvalidNamespaceOptions(_)),
            "{options:?}: {error}"
        );
    }
    for options in [
        NamespaceExternalStorageOptions::new(""),
        NamespaceExternalStorageOptions::new("local").threshold_bytes(0),
    ] {
        let error = client
            .set_namespace_external_storage("billing", options)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::InvalidNamespaceOptions(_)));
    }
    assert!(server.captured_paths().is_empty());
}
