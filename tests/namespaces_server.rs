//! .github#836: namespace administration against native Server.
//!
//! Creates a namespace, changes its settings and storage policy, starts a
//! workflow in it, and deletes it with that workflow.
//!
//! Run with `DURABLE_WORKFLOW_LOCAL_ISOLATED=1`,
//! `DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:<port>` and
//! `DURABLE_WORKFLOW_AUTH_TOKEN` (an admin credential) against an isolated
//! native Server, then `cargo test --test namespaces_server -- --ignored`.
use durable_workflow::{
    json, Client, CreateNamespaceOptions, Error, NamespaceExternalStorageOptions,
    NamespacePayloadCleanup, NamespaceRetentionMode, NamespaceUpdate, Value, WorkflowStartOptions,
};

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

fn refused(error: Error, expected: u16, reason: &str) {
    let Error::Http { status, body } = &error else {
        panic!("expected HTTP {expected} {reason}, got {error}");
    };
    let body: Value = serde_json::from_str(body).unwrap();
    assert_eq!(
        (status.as_u16(), body["reason"].as_str()),
        (expected, Some(reason))
    );
}

#[tokio::test]
#[ignore = "requires an isolated native Server"]
async fn a_namespace_is_created_changed_used_and_deleted() {
    let (url, token) = settings();
    let client = |namespace: &str| {
        Client::builder(&url)
            .token(Some(token.clone()))
            .namespace(namespace)
            .build()
            .unwrap()
    };
    let admin = client("default");
    let name = format!("rust-live-{}", durable_workflow::Uuid::new_v4().simple());
    assert!(admin
        .describe_namespace(&name)
        .await
        .unwrap_err()
        .is_namespace_not_found());

    let created = admin
        .create_namespace(
            &name.to_ascii_uppercase(),
            CreateNamespaceOptions::new()
                .description("Rust live test")
                .retention_days(7)
                .default_activity_start_to_close_timeout_seconds(120)
                .max_workflow_run_timeout_seconds(3_600),
        )
        .await
        .unwrap();
    assert_eq!(created.name, name);
    assert_eq!(created.description.as_deref(), Some("Rust live test"));
    assert_eq!(created.status, "active");
    assert_eq!(created.retention_mode, NamespaceRetentionMode::Bounded);
    assert_eq!(created.retention_days, Some(7));
    assert_eq!(
        created.default_activity_start_to_close_timeout_seconds,
        Some(120)
    );
    assert_eq!(created.max_workflow_execution_timeout_seconds, None);
    assert_eq!(created.max_workflow_run_timeout_seconds, Some(3_600));
    assert_eq!(created.external_payload_storage, None);
    assert!(created.created_at.is_some());
    assert!(admin
        .create_namespace(&name, CreateNamespaceOptions::new())
        .await
        .unwrap_err()
        .is_namespace_already_exists());
    refused(
        admin
            .update_namespace(&name, NamespaceUpdate::new().retention_days(366))
            .await
            .unwrap_err(),
        422,
        "invalid_namespace_definition",
    );

    let updated = admin
        .update_namespace(
            &name,
            NamespaceUpdate::new()
                .retention_days(14)
                .reset_default_activity_start_to_close_timeout()
                .max_workflow_execution_timeout_seconds(7_200)
                .clear_max_workflow_run_timeout(),
        )
        .await
        .unwrap();
    assert_eq!(updated.description.as_deref(), Some("Rust live test"));
    assert_eq!(updated.retention_days, Some(14));
    assert_eq!(
        updated.default_activity_start_to_close_timeout_seconds,
        Some(3_600)
    );
    assert_eq!(updated.max_workflow_execution_timeout_seconds, Some(7_200));
    assert_eq!(updated.max_workflow_run_timeout_seconds, None);

    let stored = admin
        .set_namespace_external_storage(
            &name,
            NamespaceExternalStorageOptions::new("local").threshold_bytes(4_096),
        )
        .await
        .unwrap()
        .external_payload_storage
        .unwrap();
    assert_eq!(
        (
            stored.driver.as_str(),
            stored.enabled,
            stored.threshold_bytes
        ),
        ("local", true, Some(4_096))
    );
    refused(
        admin
            .set_namespace_external_storage(&name, NamespaceExternalStorageOptions::new("s3"))
            .await
            .unwrap_err(),
        422,
        "development_external_storage_driver_unqualified",
    );

    let described = admin.describe_namespace(&name).await.unwrap();
    assert_eq!(
        described.max_workflow_execution_timeout_seconds,
        Some(7_200)
    );
    assert!(described.external_payload_storage.is_some());
    assert!(admin
        .list_namespaces()
        .await
        .unwrap()
        .iter()
        .any(|namespace| namespace.name == name));

    // A workflow in the new namespace is deleted with it.
    let inside = client(&name);
    inside
        .start_workflow_with_options(
            "rust.live.namespace",
            &name,
            &name,
            WorkflowStartOptions::default(),
            json!({}),
        )
        .await
        .unwrap();
    let deletion = admin.delete_namespace(&name).await.unwrap();
    assert_eq!(deletion.name, name);
    assert!(!deletion.deleted.is_empty());
    assert_eq!(deletion.payload_cleanup, NamespacePayloadCleanup::default());
    println!("deleted {:?}", deletion.deleted);
    assert!(admin
        .delete_namespace(&name)
        .await
        .unwrap_err()
        .is_namespace_not_found());
    assert!(inside
        .describe_workflow(&name)
        .await
        .unwrap_err()
        .is_namespace_not_found());
}
