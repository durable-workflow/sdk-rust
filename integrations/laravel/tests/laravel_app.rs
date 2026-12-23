//! The integration inside a real Laravel for Rust application, without a Durable Workflow
//! Server: the provider, configuration, container services, HTTP handlers, the console command,
//! the fake, and the requests the real SDK client sends.

mod support;

use std::sync::{Arc, Mutex};

use durable_workflow::{Value, json};
use durable_workflow_laravel::{
    DEFAULT_TASK_QUEUE, DurableWorkflow, DurableWorkflowConfig, DurableWorkflowServiceProvider,
    DurableWorkflowWorkers, Error, StartOptions, WorkerOptions,
};
use laravel::Application;
use laravel::config::Env;
use laravel::testing::{MakesConsoleRequests, MakesHttpRequests};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use support::app::{Approval, ORDER_WORKFLOW, Order, order_workflow_id};

fn app(env: &[(&str, &str)]) -> Application {
    support::app::configure()
        .replace_env(Env::from_iter(env.iter().copied()))
        .create()
}

#[laravel::test]
async fn the_provider_sets_the_config_section_and_registers_services_and_the_command() {
    let app = app(&[
        ("DURABLE_WORKFLOW_RUNTIME_URL", "https://runtime.example"),
        ("DURABLE_WORKFLOW_NAMESPACE", "orders"),
        ("DURABLE_WORKFLOW_TASK_QUEUE", "checkout"),
        ("DURABLE_WORKFLOW_CLIENT_TOKEN", "control-secret"),
    ]);

    let config = app.config().section::<DurableWorkflowConfig>();
    assert_eq!(config.runtime_url, "https://runtime.example");
    assert_eq!(config.namespace, "orders");
    assert_eq!(config.task_queue, "checkout");
    assert_eq!(config.control_token.as_deref(), Some("control-secret"));

    let workflows = app.resolve::<DurableWorkflow>().await;
    assert_eq!(workflows.task_queue(), "checkout");
    assert!(workflows.client().is_some());
    assert!(!format!("{workflows:?}").contains("secret"));
    let _ = app.resolve::<durable_workflow::Client>().await;
    let _ = app.resolve::<DurableWorkflowWorkers>().await;

    app.command("list")
        .await
        .assert_successful()
        .assert_output_contains("durable-workflow:work");
    app.command("durable-workflow:work --help")
        .await
        .assert_successful()
        .assert_output_contains("--poll-timeout");
}

#[laravel::test]
async fn config_callbacks_override_the_environment() {
    let app = support::app::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.section_mut::<DurableWorkflowConfig>().task_queue = "from-config".to_owned();
        })
        .create();

    assert_eq!(
        app.resolve::<DurableWorkflow>().await.task_queue(),
        "from-config"
    );
    assert_eq!(
        app.config().section::<DurableWorkflowConfig>().runtime_url,
        durable_workflow_laravel::DEFAULT_RUNTIME_URL
    );

    let app = support::app::configure()
        .replace_env(Env::from_iter([
            ("DURABLE_WORKFLOW_SERVER_URL", "https://env.example"),
            ("DURABLE_WORKFLOW_NAMESPACE", "env-namespace"),
            ("DURABLE_WORKFLOW_TASK_QUEUE", "env-queue"),
            ("DURABLE_WORKFLOW_AUTH_TOKEN", "env-secret"),
        ]))
        .with_config(|config, _| {
            let section = config.section_mut::<DurableWorkflowConfig>();
            section.runtime_url = "https://code.example".to_owned();
            section.namespace = "code-namespace".to_owned();
            section.task_queue = "code-queue".to_owned();
            section.token = Some("code-secret".to_owned());
        })
        .create();
    let config = app.config().section::<DurableWorkflowConfig>();
    assert_eq!(config.runtime_url, "https://code.example");
    assert_eq!(config.namespace, "code-namespace");
    assert_eq!(config.task_queue, "code-queue");
    assert_eq!(config.token.as_deref(), Some("code-secret"));
}

#[laravel::test]
async fn the_client_and_worker_share_the_default_queue_and_keep_overrides() {
    for (explicit, expected) in [(None, "default"), (Some("rust-workers"), "rust-workers")] {
        let env = explicit.map(|queue| ("DURABLE_WORKFLOW_TASK_QUEUE", queue));
        let app = app(env.as_slice());
        let client = app.resolve::<DurableWorkflow>().await;
        let workers = app.resolve::<DurableWorkflowWorkers>().await;
        let mut options = WorkerOptions::default();
        assert_eq!(client.task_queue(), expected);
        assert_eq!(workers.task_queue(&options), expected);

        options.queue = Some("explicit-poll-queue".to_owned());
        assert_eq!(workers.task_queue(&options), "explicit-poll-queue");
    }
}

#[laravel::test]
async fn invalid_configuration_stops_the_application() {
    let app = app(&[("DURABLE_WORKFLOW_RUNTIME_URL", "ftp://runtime.example")]);
    app.command("list")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("http or https");

    let unparsable = support::app::configure()
        .replace_env(Env::from_iter([(
            "DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS",
            "soon",
        )]))
        .try_create();
    assert!(
        unparsable.is_err(),
        "an unparsable variable stops the application"
    );
}

#[laravel::test]
async fn the_fake_records_what_http_handlers_do() {
    let app = app(&[]);
    let workflows = DurableWorkflow::fake(&app);
    let id = order_workflow_id(42);
    workflows.set_query_result(&id, "status", "approved");

    app.post("/api/orders")
        .json(json!({ "id": 42, "cents": 1999 }))
        .await
        .assert_ok()
        .assert_json(json!({ "workflow_id": id }));
    app.post(format!("/api/orders/{id}/approve"))
        .json(json!({ "by": "taylor" }))
        .await
        .assert_status(202);
    app.get(format!("/api/orders/{id}"))
        .await
        .assert_ok()
        .assert_json(json!({ "workflow_id": id, "status": "approved" }));

    workflows
        .assert_workflow_started_with(
            ORDER_WORKFLOW,
            Order {
                id: 42,
                cents: 1999,
            },
        )
        .assert_workflow_started_where(ORDER_WORKFLOW, |started| {
            started.workflow_id == id && started.task_queue == DEFAULT_TASK_QUEUE
        })
        .assert_signal_sent_with(
            &id,
            "approve",
            Approval {
                by: "taylor".to_owned(),
            },
        )
        .assert_query_requested(&id, "status");
}

#[laravel::test]
async fn start_once_fake_records_new_and_existing_runs() {
    let app = app(&[]);
    let fake = DurableWorkflow::fake(&app);
    fake.set_open_run("seeded", ORDER_WORKFLOW, "seeded-run");
    let workflows = app.resolve::<DurableWorkflow>().await;

    let (first, started) = workflows
        .start_once("deduplicated", ORDER_WORKFLOW, 1)
        .await
        .unwrap();
    assert!(started);
    let (second, started) = workflows
        .start_once("deduplicated", ORDER_WORKFLOW, 2)
        .await
        .unwrap();
    assert!(!started);
    assert_eq!(first.run_id(), second.run_id());
    let (seeded, started) = workflows
        .start_once("seeded", ORDER_WORKFLOW, ())
        .await
        .unwrap();
    assert!(!started);
    assert_eq!(seeded.run_id(), Some("seeded-run"));
    let error = workflows
        .start_once("seeded", "orders.unrelated", ())
        .await
        .unwrap_err();
    assert_type_reservation(error, "seeded");
    assert!(workflows.start_once(" ", ORDER_WORKFLOW, ()).await.is_err());

    fake.assert_start_once("deduplicated", true)
        .assert_start_once("deduplicated", false)
        .assert_start_once("seeded", false);
    assert_eq!(fake.started().len(), 1);
    assert_eq!(fake.started()[0].input, 1);
    assert_eq!(fake.start_once_calls().len(), 3);
    assert_eq!(fake.start_once_calls()[1].input, 2);
}

fn assert_type_reservation(error: Error, expected_id: &str) {
    let Error::WorkflowIdReservedForType {
        workflow_id,
        reserved_type,
        requested_type,
    } = error
    else {
        panic!("expected a workflow type reservation, got {error:?}");
    };
    assert_eq!(workflow_id, expected_id);
    assert_eq!(reserved_type, ORDER_WORKFLOW);
    assert_eq!(requested_type, "orders.unrelated");
}

#[laravel::test]
async fn the_fake_is_resolved_from_anywhere_in_the_application() {
    let app = app(&[("DURABLE_WORKFLOW_TASK_QUEUE", "jobs")]);
    let workflows = DurableWorkflow::fake(&app);

    app.scope(async || {
        durable_workflow_laravel::workflows()
            .await
            .unwrap()
            .start_with("reports.nightly", (), StartOptions::new().id("nightly"))
            .await
            .unwrap();
    })
    .await;

    workflows.assert_workflow_started_where("reports.nightly", |started| {
        started.workflow_id == "nightly" && started.task_queue == "jobs"
    });
}

#[laravel::test]
async fn the_work_command_refuses_invalid_options_and_missing_registrations() {
    let app = app(&[]);
    app.command("durable-workflow:work --poll-timeout 61")
        .await
        .assert_exit_code(2);

    let bare = Application::configure()
        .replace_env(Env::default())
        .with_providers(|providers| {
            providers.add(DurableWorkflowServiceProvider::new());
        })
        .create();
    bare.command("durable-workflow:work")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("no workflows or activities are registered");
}

#[laravel::test]
async fn a_failing_worker_callback_fails_the_command() {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_providers(|providers| {
            providers.add(
                DurableWorkflowServiceProvider::new().worker(|mut worker, _| {
                    worker.register_workflow("twice", |_, input| async move { Ok(input) });
                    worker.register_workflow("twice", |_, input| async move { Ok(input) });
                    Ok(worker)
                }),
            );
        })
        .create();
    app.command("durable-workflow:work")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("duplicate_registration");
}

/// One request that the stub Server received.
#[derive(Debug)]
struct Captured {
    line: String,
    headers: Vec<(String, String)>,
    body: Value,
}

impl Captured {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// A loopback stub that answers a workflow start and accepts everything else.
async fn stub_server() -> (String, Arc<Mutex<Vec<Captured>>>) {
    stub_server_with_start_reply(StubStart::Accept).await
}

#[derive(Clone, Copy)]
enum StubStart {
    Accept,
    AcceptThenRefusePoll,
    RefuseAuth,
    ReturnOtherType,
    RefuseClosed,
}

async fn stub_server_with_start_reply(
    start_reply: StubStart,
) -> (String, Arc<Mutex<Vec<Captured>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&requests);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut raw = Vec::new();
            let header_end = loop {
                let mut buffer = [0; 4096];
                let count = stream.read(&mut buffer).await.unwrap();
                if count == 0 {
                    break None;
                }
                raw.extend_from_slice(&buffer[..count]);
                if let Some(end) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                    break Some(end + 4);
                }
            };
            let Some(header_end) = header_end else {
                continue;
            };
            let head = String::from_utf8_lossy(&raw[..header_end]).to_string();
            let mut lines = head.lines();
            let line = lines.next().unwrap_or_default().to_owned();
            let headers: Vec<(String, String)> = lines
                .filter_map(|line| line.split_once(':'))
                .map(|(key, value)| (key.trim().to_ascii_lowercase(), value.trim().to_owned()))
                .collect();
            let length = headers
                .iter()
                .find(|(key, _)| key == "content-length")
                .map_or(0, |(_, value)| value.parse::<usize>().unwrap());
            while raw.len() < header_end + length {
                let mut buffer = [0; 4096];
                let count = stream.read(&mut buffer).await.unwrap();
                assert!(count > 0, "the client closed before sending its body");
                raw.extend_from_slice(&buffer[..count]);
            }
            let body: Value = serde_json::from_slice(&raw[header_end..header_end + length])
                .unwrap_or(Value::Null);
            let namespace = headers.iter().find(|(key, _)| key == "x-namespace");
            let namespace = namespace.map(|(_, value)| value.clone());
            let (status, reply) = match line.split_ascii_whitespace().nth(1) {
                Some("/api/workflows") => match start_reply {
                    StubStart::RefuseAuth => (
                        "401 Unauthorized",
                        json!({"message":"untrusted response body"}),
                    ),
                    StubStart::Accept | StubStart::AcceptThenRefusePoll => (
                        "200 OK",
                        json!({
                            "workflow_id": body["workflow_id"],
                            "run_id": "run-1",
                            "workflow_type": body["workflow_type"],
                        }),
                    ),
                    StubStart::ReturnOtherType => (
                        "200 OK",
                        json!({
                            "workflow_id": body["workflow_id"],
                            "run_id": "run-1",
                            "workflow_type": ORDER_WORKFLOW,
                            "outcome": "returned_existing_active",
                        }),
                    ),
                    StubStart::RefuseClosed => (
                        "409 Conflict",
                        json!({
                            "outcome": "rejected_duplicate",
                            "reason": "instance_already_started",
                        }),
                    ),
                },
                Some("/api/cluster/info") => ("200 OK", json!({"version": "3.77.0"})),
                Some("/api/worker/register") if matches!(start_reply, StubStart::RefuseAuth) => (
                    "403 Forbidden",
                    json!({"message":"untrusted response body"}),
                ),
                Some("/api/worker/register") => (
                    "200 OK",
                    json!({
                        "registered":true,"registration_token":"0123456789abcdef0123456789abcdef",
                        "namespace":namespace,"worker_id":body["worker_id"],
                        "task_queue":body["task_queue"],"protocol_version":"1.20",
                        "capability_manifest":body["capability_manifest"],
                    }),
                ),
                Some("/api/worker/workflow-tasks/poll" | "/api/worker/activity-tasks/poll")
                    if matches!(start_reply, StubStart::AcceptThenRefusePoll) =>
                {
                    // The worker outlasts a refused token, but not this answer.
                    ("400 Bad Request", json!({ "message": "poll refused" }))
                }
                _ => ("200 OK", json!({ "request_id": body["request_id"] })),
            };
            observed.lock().unwrap().push(Captured {
                line,
                headers,
                body,
            });
            let reply = reply.to_string();
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            let _ = stream.shutdown().await;
        }
    });
    (url, requests)
}

#[laravel::test]
async fn start_once_refuses_an_active_run_of_a_different_type() {
    let (url, _) = stub_server_with_start_reply(StubStart::ReturnOtherType).await;
    let app = app(&[("DURABLE_WORKFLOW_RUNTIME_URL", &url)]);
    let error = app
        .resolve::<DurableWorkflow>()
        .await
        .start_once("reserved", "orders.unrelated", ())
        .await
        .unwrap_err();
    assert_type_reservation(error, "reserved");
}

#[laravel::test]
async fn start_once_keeps_the_closed_run_conflict_available_to_callers() {
    let (url, _) = stub_server_with_start_reply(StubStart::RefuseClosed).await;
    let app = app(&[("DURABLE_WORKFLOW_RUNTIME_URL", &url)]);
    let error = app
        .resolve::<DurableWorkflow>()
        .await
        .start_once("closed", ORDER_WORKFLOW, ())
        .await
        .unwrap_err();
    let Some(durable_workflow::Error::Http { status, body }) = error.sdk() else {
        panic!("expected the Server's duplicate-start refusal, got {error:?}");
    };
    assert_eq!(status.as_u16(), 409);
    let refusal: Value = serde_json::from_str(body).unwrap();
    assert_eq!(refusal["reason"], "instance_already_started");
    assert_eq!(refusal["outcome"], "rejected_duplicate");
}

#[laravel::test]
async fn local_app_and_worker_share_the_development_credential() {
    let (url, requests) = stub_server().await;
    let app = app(&[("APP_ENV", "local"), ("DURABLE_WORKFLOW_RUNTIME_URL", &url)]);
    let workflows = app.resolve::<DurableWorkflow>().await;
    workflows.start(ORDER_WORKFLOW, ()).await.unwrap();
    let workers = app.resolve::<DurableWorkflowWorkers>().await;
    let worker = workers.make(&app, &WorkerOptions::default()).unwrap();
    assert!(worker.register().await.unwrap().registered);

    let requests = requests.lock().unwrap();
    for path in ["POST /api/workflows ", "POST /api/worker/register "] {
        let request = requests
            .iter()
            .find(|request| request.line.starts_with(path))
            .unwrap();
        assert!(request.header("authorization") == Some("Bearer dev-token"));
    }
}

/// The canonical variables win over their aliases, and the role-specific worker token wins over the
/// shared `DURABLE_WORKFLOW_AUTH_TOKEN`, which wins over `DURABLE_WORKFLOW_TOKEN`.
#[laravel::test]
async fn canonical_variables_reach_the_server_over_their_aliases() {
    let (url, requests) = stub_server().await;
    let app = app(&[
        ("DURABLE_WORKFLOW_SERVER_URL", url.as_str()),
        ("DURABLE_WORKFLOW_RUNTIME_URL", "http://127.0.0.1:9"),
        ("DURABLE_WORKFLOW_NAMESPACE", "orders"),
        ("DURABLE_WORKFLOW_RUNTIME_NAMESPACE", "ignored"),
        ("DURABLE_WORKFLOW_CLIENT_TOKEN", ""),
        ("DURABLE_WORKFLOW_AUTH_TOKEN", "shared-secret"),
        ("DURABLE_WORKFLOW_TOKEN", "legacy-secret"),
        ("DURABLE_WORKFLOW_WORKER_TOKEN", "worker-secret"),
    ]);
    app.resolve::<DurableWorkflow>()
        .await
        .start(ORDER_WORKFLOW, ())
        .await
        .unwrap();
    let workers = app.resolve::<DurableWorkflowWorkers>().await;
    let worker = workers.make(&app, &WorkerOptions::default()).unwrap();
    assert!(worker.register().await.unwrap().registered);

    let requests = requests.lock().unwrap();
    for (path, credential) in [
        ("POST /api/workflows ", "Bearer shared-secret"),
        ("POST /api/worker/register ", "Bearer worker-secret"),
    ] {
        let request = requests
            .iter()
            .find(|request| request.line.starts_with(path))
            .unwrap();
        assert_eq!(request.header("authorization"), Some(credential), "{path}");
        assert_eq!(request.header("x-namespace"), Some("orders"), "{path}");
    }
}

#[laravel::test]
async fn production_and_explicit_role_credentials_disable_the_development_default() {
    let (url, requests) = stub_server().await;
    for env in [
        vec![
            ("APP_ENV", "production"),
            ("DURABLE_WORKFLOW_RUNTIME_URL", url.as_str()),
        ],
        vec![
            ("APP_ENV", "local"),
            ("DURABLE_WORKFLOW_RUNTIME_URL", url.as_str()),
            ("DURABLE_WORKFLOW_WORKER_TOKEN", "test-worker-credential"),
        ],
    ] {
        let app = app(&env);
        app.resolve::<DurableWorkflow>()
            .await
            .start(ORDER_WORKFLOW, ())
            .await
            .unwrap();
    }
    let requests = requests.lock().unwrap();
    let starts = requests
        .iter()
        .filter(|request| request.line.starts_with("POST /api/workflows "));
    assert_eq!(starts.count(), 2);
    assert!(
        requests
            .iter()
            .all(|request| request.header("authorization").is_none())
    );
}

#[laravel::test]
async fn work_command_reports_the_confirmed_registration_in_portable_format() {
    let (url, requests) = stub_server_with_start_reply(StubStart::AcceptThenRefusePoll).await;
    let app = app(&[
        ("DURABLE_WORKFLOW_RUNTIME_URL", &url),
        ("DURABLE_WORKFLOW_NAMESPACE", "orders"),
        ("DURABLE_WORKFLOW_WORKER_TOKEN", "test-worker-credential"),
    ]);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        app.command("durable-workflow:work --queue shipping --poll-timeout 1")
            .into_future(),
    )
    .await
    .expect("the command stops after the first poll refusal");
    result.assert_exit_code(1);

    let host = url.strip_prefix("http://").unwrap();
    let output = result.error_output();
    let lines = output
        .lines()
        .filter(|line| line.starts_with("Registered and polling:"))
        .collect::<Vec<_>>();
    assert_eq!(
        lines,
        [format!(
            "Registered and polling: runtime={host} namespace=orders queue=shipping workflows=[laravel.numbers, laravel.order] activities=[laravel.charge, laravel.json_numbers] credential_role=worker."
        )],
    );
    assert!(!output.contains("test-worker-credential"));
    let requests = requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.line.starts_with("POST /api/worker/register "))
            .count(),
        1,
    );
}

#[laravel::test]
async fn authentication_diagnostics_name_the_runtime_namespace_and_expected_role() {
    let (url, requests) = stub_server_with_start_reply(StubStart::RefuseAuth).await;
    let app = app(&[
        ("DURABLE_WORKFLOW_RUNTIME_URL", &url),
        ("DURABLE_WORKFLOW_NAMESPACE", "onboarding"),
    ]);
    let workflows = app.resolve::<DurableWorkflow>().await;
    for error in [
        workflows.start(ORDER_WORKFLOW, ()).await.unwrap_err(),
        workflows
            .start_once("new-order", ORDER_WORKFLOW, ())
            .await
            .unwrap_err(),
    ] {
        assert!(error.sdk().is_some());
        let start_message = error.to_string();
        for expected in [
            url.as_str(),
            "onboarding",
            "HTTP 401",
            "DURABLE_WORKFLOW_CLIENT_TOKEN",
            "dw server:start-dev",
        ] {
            assert!(start_message.contains(expected), "{start_message}");
        }
        assert!(!start_message.contains("untrusted response body"));
        assert!(!format!("{error:?}").contains("untrusted response body"));
    }

    let worker = app.command("durable-workflow:work").await;
    worker.assert_exit_code(1);
    assert!(!worker.error_output().contains("Registered and polling:"));
    for expected in [
        url.as_str(),
        "onboarding",
        "HTTP 403",
        "DURABLE_WORKFLOW_WORKER_TOKEN",
        "dw server:start-dev",
    ] {
        worker.assert_error_output_contains(expected);
    }
    assert!(
        requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request.line.starts_with("POST /api/worker/register "))
    );
}

#[laravel::test]
async fn connection_diagnostic_suggests_the_development_server_and_runtime_setting() {
    let url = "http://127.0.0.1:9";
    let app = app(&[("DURABLE_WORKFLOW_RUNTIME_URL", url)]);
    let error = app
        .resolve::<DurableWorkflow>()
        .await
        .start(ORDER_WORKFLOW, ())
        .await
        .unwrap_err();
    let Some(durable_workflow::Error::Transport(transport)) = error.sdk() else {
        panic!("expected the original SDK transport error");
    };
    assert!(transport.is_connect());
    let request_url = url::Url::parse(transport.url().unwrap()).unwrap();
    let request_path = request_url.path();
    assert!(request_path.starts_with("/api/"));
    let message = error.to_string();
    assert!(!message.contains(request_path));
    for expected in [url, "dw server:start-dev", "DURABLE_WORKFLOW_SERVER_URL"] {
        assert!(message.contains(expected), "{message}");
    }
    let report: laravel::Error = error.into();
    assert_eq!(
        report.chain().map(ToString::to_string).collect::<Vec<_>>(),
        [message]
    );
}

#[laravel::test]
async fn handlers_reach_the_server_with_the_laravel_configuration_and_the_control_credential() {
    let (url, requests) = stub_server().await;
    let app = app(&[
        ("DURABLE_WORKFLOW_RUNTIME_URL", url.as_str()),
        ("DURABLE_WORKFLOW_NAMESPACE", "orders"),
        ("DURABLE_WORKFLOW_TASK_QUEUE", "checkout"),
        ("DURABLE_WORKFLOW_CLIENT_TOKEN", "control-secret"),
        ("DURABLE_WORKFLOW_WORKER_TOKEN", "worker-secret"),
    ]);
    let id = order_workflow_id(7);

    app.post("/api/orders")
        .json(json!({ "id": 7, "cents": 500 }))
        .await
        .assert_ok()
        .assert_json(json!({ "workflow_id": id }));
    app.post(format!("/api/orders/{id}/approve"))
        .json(json!({ "by": "taylor" }))
        .await
        .assert_status(202);

    // An instance addressed by ID carries an SDK handle for the workflow's current run.
    let workflows = app.resolve::<DurableWorkflow>().await;
    let by_id = workflows.workflow(&id);
    let handle = by_id
        .handle()
        .expect("a Server-backed instance has an SDK handle");
    assert_eq!(handle.workflow_id, id);
    assert_eq!(handle.run_id, None);
    assert_eq!(by_id.run_id(), None);

    let requests = requests.lock().unwrap();
    // The SDK may read the Server's capabilities first; the commands follow in order.
    let commands: Vec<&Captured> = requests
        .iter()
        .filter(|request| request.line.starts_with("POST "))
        .collect();
    assert_eq!(commands.len(), 2, "{requests:#?}");
    let start = commands[0];
    assert!(
        start.line.starts_with("POST /api/workflows "),
        "{}",
        start.line
    );
    assert_eq!(start.body["workflow_type"], ORDER_WORKFLOW);
    assert_eq!(start.body["workflow_id"], id);
    assert_eq!(start.body["task_queue"], "checkout");
    assert_eq!(start.body.get("execution_timeout_seconds"), None);
    assert_eq!(start.body.get("run_timeout_seconds"), None);
    let signal = commands[1];
    assert!(
        signal
            .line
            .starts_with(&format!("POST /api/workflows/{id}/signal/approve ")),
        "{}",
        signal.line
    );
    for request in requests.iter() {
        assert_eq!(
            request.header("authorization"),
            Some("Bearer control-secret")
        );
        assert_eq!(request.header("x-namespace"), Some("orders"));
    }
}

#[laravel::test]
async fn start_with_forwards_explicit_workflow_timeouts() {
    let (url, requests) = stub_server().await;
    let app = app(&[("DURABLE_WORKFLOW_RUNTIME_URL", url.as_str())]);
    let workflows = app.resolve::<DurableWorkflow>().await;

    workflows
        .start_with(
            ORDER_WORKFLOW,
            (),
            StartOptions::new()
                .id("order-with-timeouts")
                .execution_timeout_seconds(3600)
                .run_timeout_seconds(600),
        )
        .await
        .expect("workflow start with timeouts");

    let requests = requests.lock().unwrap();
    let start = requests
        .iter()
        .find(|request| request.line.starts_with("POST /api/workflows "))
        .expect("workflow start request");
    assert_eq!(start.body["execution_timeout_seconds"], 3600);
    assert_eq!(start.body["run_timeout_seconds"], 600);
}

/// The worker keeps retrying an unreachable Server, and Ctrl+C still stops it promptly. Stopping
/// during a failed registration reports that failure.
#[laravel::test]
async fn an_interrupt_stops_a_worker_that_cannot_reach_the_server() {
    let app = app(&[
        ("DURABLE_WORKFLOW_RUNTIME_URL", "http://127.0.0.1:9"),
        ("DURABLE_WORKFLOW_TASK_QUEUE", "unreachable"),
        ("DURABLE_WORKFLOW_NAMESPACE", "orders"),
    ]);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        app.command("durable-workflow:work --poll-timeout 1")
            .sends_signal(laravel::console::Signal::Interrupt)
            .into_future(),
    )
    .await
    .expect("the worker stops after the interrupt");
    assert!(!result.error_output().contains("Registered and polling:"));
    if result
        .error_output()
        .contains("Durable Workflow worker stopped.")
    {
        result.assert_successful();
    } else {
        result
            .assert_exit_code(1)
            .assert_error_output_contains("Cannot connect to Durable Workflow runtime")
            .assert_error_output_contains("DURABLE_WORKFLOW_SERVER_URL");
        assert!(!result.error_output().contains("/api/worker/register"));
    }
}
