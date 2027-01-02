//! A start and a child workflow reserve timeout-cleanup time, and Native's
//! `422 timeout_cleanup_not_supported` becomes a typed error (sdk-rust#609).
use super::*;

/// Native 3.71.0's refusal body (`timeout_cleanup.rs`
/// `assert_timeout_cleanup_worker`).
fn refusal(queue: &str) -> String {
    json!({
        "reason": "timeout_cleanup_not_supported",
        "task_queue": queue,
        "message": format!("No live worker on task queue [{queue}] advertises timeout cleanup. Start without timeout_cleanup_seconds or run a worker that supports it."),
    })
    .to_string()
}

fn respond(path: &str, body: &str, _number: usize) -> Option<(&'static str, String)> {
    if path == "/api/cluster/info" {
        return Some((
            "200 OK",
            json!({"capabilities": {"signal_with_start": true}}).to_string(),
        ));
    }
    let body: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let workflow_id = body["workflow_id"].as_str().unwrap_or("swst");
    if workflow_id == "other-422" {
        return Some((
            "422 Unprocessable Entity",
            json!({"reason": "validation_failed", "message": "nope"}).to_string(),
        ));
    }
    let refused = body["timeout_cleanup_seconds"].is_u64()
        && (workflow_id.starts_with("refused") || path.contains("/signal-with-start/"));
    if refused {
        let queue = if workflow_id == "refused-unnamed" {
            return Some((
                "422 Unprocessable Entity",
                json!({"reason": "timeout_cleanup_not_supported"}).to_string(),
            ));
        } else {
            body["task_queue"].as_str().unwrap_or("default")
        };
        return Some(("422 Unprocessable Entity", refusal(queue)));
    }
    Some((
        "201 Created",
        json!({"workflow_id": workflow_id, "run_id": "run-1", "workflow_type": "cleanup.run",
            "outcome": "started_new", "start_outcome": "started_new", "request_id": body["request_id"]})
        .to_string(),
    ))
}

fn server() -> MockWorkerServer {
    MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(respond),
        ..MockWorkerBehavior::default()
    })
}

#[tokio::test]
async fn a_start_sends_the_allowance_only_when_set() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    client
        .start_workflow_with_options(
            "cleanup.run",
            "cleanup",
            "plain",
            WorkflowStartOptions::new().execution_timeout_seconds(60),
            (),
        )
        .await
        .unwrap();
    client
        .start_workflow_with_options(
            "cleanup.run",
            "cleanup",
            "reserved",
            WorkflowStartOptions::new()
                .execution_timeout_seconds(3_600)
                .run_timeout_seconds(600)
                .timeout_cleanup_seconds(300),
            (),
        )
        .await
        .unwrap();
    client
        .start_workflow_with_duplicate_policy(
            "cleanup.run",
            "cleanup",
            "reserved-policy",
            WorkflowStartOptions::new()
                .run_timeout_seconds(90)
                .timeout_cleanup_seconds(89),
            OpenRunPolicy::Fail,
            (),
        )
        .await
        .unwrap();

    let bodies = server.request_bodies("/api/workflows");
    assert_eq!(bodies.len(), 3);
    assert_eq!(bodies[0].get("timeout_cleanup_seconds"), None);
    assert_eq!(bodies[1]["timeout_cleanup_seconds"], 300);
    assert_eq!(bodies[1]["execution_timeout_seconds"], 3_600);
    assert_eq!(bodies[2]["timeout_cleanup_seconds"], 89);
    assert_eq!(bodies[2].get("execution_timeout_seconds"), None);
}

#[tokio::test]
async fn an_allowance_outside_the_servers_rules_is_refused_before_sending() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    for (options, message) in [
        (
            WorkflowStartOptions::new().timeout_cleanup_seconds(10),
            "needs an execution or run timeout",
        ),
        (
            WorkflowStartOptions::new()
                .execution_timeout_seconds(10)
                .timeout_cleanup_seconds(10),
            "timeout cleanup (10 s) must be shorter than the execution timeout (10 s)",
        ),
        (
            WorkflowStartOptions::new()
                .execution_timeout_seconds(70)
                .run_timeout_seconds(5)
                .timeout_cleanup_seconds(10),
            "timeout cleanup (10 s) must be shorter than the run timeout (5 s)",
        ),
        (
            WorkflowStartOptions::new()
                .execution_timeout_seconds(200_000)
                .timeout_cleanup_seconds(86_401),
            "must be from 1 to 86400",
        ),
    ] {
        let error = client
            .start_workflow_with_options("cleanup.run", "cleanup", "invalid", options.clone(), ())
            .await
            .expect_err("refused locally");
        assert!(
            matches!(&error, Error::InvalidTimeoutCleanup(text) if text.contains(message)),
            "{error:?}"
        );
        let error = client
            .signal_with_start(
                "cleanup.run",
                "cleanup",
                "invalid",
                "go",
                (),
                (),
                SignalWithStartOptions::new().start(options),
            )
            .await
            .expect_err("refused locally");
        assert!(
            matches!(&error, Error::InvalidTimeoutCleanup(text) if text.contains(message)),
            "{error:?}"
        );
    }
    let accepted = WorkflowStartOptions::new()
        .execution_timeout_seconds(200_000)
        .timeout_cleanup_seconds(MAX_TIMEOUT_CLEANUP_SECONDS);
    client
        .start_workflow_with_options("cleanup.run", "cleanup", "largest", accepted, ())
        .await
        .unwrap();
    assert_eq!(server.request_count("/api/workflows"), 1);
}

#[tokio::test]
async fn natives_refusal_becomes_a_typed_error_naming_the_queue() {
    let server = server();
    let client = Client::new(server.base_url()).unwrap();
    let options = WorkflowStartOptions::new()
        .execution_timeout_seconds(60)
        .timeout_cleanup_seconds(10);

    let error = client
        .start_workflow_with_options("cleanup.run", "billing", "refused", options.clone(), ())
        .await
        .expect_err("no capable worker");
    let Error::TimeoutCleanupNotSupported(refusal) = &error else {
        panic!("{error:?}");
    };
    assert_eq!(refusal.task_queue, "billing");
    assert_eq!(refusal.status.as_u16(), 422);
    assert!(refusal
        .message
        .contains("No live worker on task queue [billing]"));
    assert!(refusal.body.contains("timeout_cleanup_not_supported"));
    assert!(error
        .to_string()
        .starts_with("timeout_cleanup_not_supported: no live worker on task queue \"billing\""));

    // A refusal without a queue names the requested one.
    let error = client
        .start_workflow_with_duplicate_policy(
            "cleanup.run",
            "requested",
            "refused-unnamed",
            options.clone(),
            OpenRunPolicy::UseExisting,
            (),
        )
        .await
        .expect_err("no capable worker");
    assert!(
        matches!(&error, Error::TimeoutCleanupNotSupported(refusal) if refusal.task_queue == "requested" && refusal.message.is_empty()),
        "{error:?}"
    );

    // Other 422 answers stay Http errors.
    let error = client
        .start_workflow_with_options("cleanup.run", "billing", "other-422", options.clone(), ())
        .await
        .expect_err("validation");
    assert!(
        matches!(&error, Error::Http { status, .. } if status.as_u16() == 422),
        "{error:?}"
    );

    let error = client
        .signal_with_start(
            "cleanup.run",
            "payments",
            "swst",
            "go",
            (),
            (),
            SignalWithStartOptions::new().start(options),
        )
        .await
        .expect_err("no capable worker");
    assert!(
        matches!(&error, Error::TimeoutCleanupNotSupported(refusal) if refusal.task_queue == "payments"),
        "{error:?}"
    );
    let bodies = server.request_bodies("/api/workflows/swst/signal-with-start/go");
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["timeout_cleanup_seconds"], 10);
    assert_eq!(bodies[0]["execution_timeout_seconds"], 60);
}

#[test]
fn natives_refusal_is_typed_only_for_its_reason_and_status() {
    let refused = Error::Http {
        status: reqwest::StatusCode::UNPROCESSABLE_ENTITY,
        body: refusal("q"),
    };
    assert!(matches!(
        refused.into_timeout_cleanup_refusal("other"),
        Error::TimeoutCleanupNotSupported(refusal) if refusal.task_queue == "q"
    ));
    let conflict = Error::Http {
        status: reqwest::StatusCode::CONFLICT,
        body: refusal("q"),
    };
    assert!(matches!(
        conflict.into_timeout_cleanup_refusal("q"),
        Error::Http { .. }
    ));
    let not_json = Error::Http {
        status: reqwest::StatusCode::UNPROCESSABLE_ENTITY,
        body: "<html>".into(),
    };
    assert!(matches!(
        not_json.into_timeout_cleanup_refusal("q"),
        Error::Http { .. }
    ));
}

fn child_context() -> WorkflowContext {
    WorkflowContext {
        cancellation_scope_id: "root".into(),
        state: Arc::new(Mutex::new(
            WorkflowState::new_with_identity(
                Vec::new(),
                Some("wf-parent".to_string()),
                Some("run-parent".to_string()),
                "parent-workers".to_string(),
                DEFAULT_CODEC.to_string(),
            )
            .expect("workflow state"),
        )),
    }
}

#[test]
fn a_child_sends_its_own_allowance_only_when_set() {
    let mut task_context = TaskContext::from_waker(noop_waker_ref());
    let ctx = child_context();
    let mut call = Box::pin(
        ctx.start_child_workflow(
            "cleanup.child",
            ChildWorkflowOptions::new("children")
                .execution_timeout_seconds(120)
                .run_timeout_seconds(60)
                .timeout_cleanup_seconds(20),
            json!([]),
        ),
    );
    assert!(call.as_mut().poll(&mut task_context).is_pending());
    let commands = ctx.take_commands().expect("commands");
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["timeout_cleanup_seconds"], 20);
    assert_eq!(commands[0]["run_timeout_seconds"], 60);

    let ctx = child_context();
    let mut call = Box::pin(ctx.start_child_workflow(
        "cleanup.child",
        ChildWorkflowOptions::new("children").execution_timeout_seconds(120),
        json!([]),
    ));
    assert!(call.as_mut().poll(&mut task_context).is_pending());
    let commands = ctx.take_commands().expect("commands");
    assert_eq!(commands[0].get("timeout_cleanup_seconds"), None);
}

#[test]
fn a_child_allowance_outside_its_own_timeouts_is_refused_before_sending() {
    let mut task_context = TaskContext::from_waker(noop_waker_ref());
    for (options, message) in [
        (
            ChildWorkflowOptions::new("children").timeout_cleanup_seconds(5),
            "needs an execution or run timeout",
        ),
        (
            ChildWorkflowOptions::new("children")
                .run_timeout_seconds(20)
                .timeout_cleanup_seconds(20),
            "must be shorter than the run timeout (20 s)",
        ),
        (
            ChildWorkflowOptions::new("children")
                .execution_timeout_seconds(20)
                .timeout_cleanup_seconds(0),
            "must be from 1 to 86400",
        ),
    ] {
        let ctx = child_context();
        let mut call =
            Box::pin(ctx.start_child_workflow("cleanup.child", options.clone(), json!([])));
        let outcome = call.as_mut().poll(&mut task_context);
        let Poll::Ready(Err(error)) = ctx.outcome_or_fault(outcome) else {
            panic!("refused before sending");
        };
        assert!(
            matches!(&error, Error::InvalidChildWorkflowOptions(text) if text.contains(message)),
            "{error:?}"
        );
        assert!(ctx.take_commands().expect("commands").is_empty());
        let error = validate_parallel_child_options(&options).expect_err("parallel member");
        assert!(
            matches!(&error, Error::InvalidChildWorkflowOptions(text) if text.contains(message)),
            "{error:?}"
        );
    }
}
