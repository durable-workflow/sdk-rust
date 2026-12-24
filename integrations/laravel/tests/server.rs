//! Qualifies the integration against a real Durable Workflow Server.
//!
//! The example Laravel application runs `durable-workflow:work` in its own process, as
//! `cargo run -- durable-workflow:work` would. The test drives the same application in process:
//! its HTTP handlers start, signal and query a workflow through `Inject<DurableWorkflow>`, and
//! the worker's activity resolves a Laravel service. SIGTERM then stops the worker cleanly.
//!
//! ```sh
//! cargo build --example laravel_app
//! DURABLE_WORKFLOW_RUNTIME_URL=http://127.0.0.1:8080 DURABLE_WORKFLOW_TOKEN=... \
//!   LARAVEL_APP_BIN=target/debug/examples/laravel_app OFFICIAL_AVRO_PYTHON=python3 \
//!   cargo test --test server -- --ignored --nocapture
//! ```

mod support;

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use durable_workflow::{Error, Uuid, Value, WorkflowResultOptions, json};
use durable_workflow_laravel::{DurableWorkflow, StartOptions};
use laravel::config::Env;
use laravel::testing::MakesHttpRequests;

use support::app::{Approval, NUMBERS_WORKFLOW, ORDER_WORKFLOW, Order, Receipt, order_workflow_id};

fn required(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}"))
}

/// The worker process, killed if the test fails before it stops the worker itself.
struct WorkerProcess {
    child: Child,
    stderr: Arc<Mutex<String>>,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl WorkerProcess {
    fn spawn(env: &[(String, String)]) -> Self {
        let mut child = Command::new(required("LARAVEL_APP_BIN"))
            .args(["durable-workflow:work", "--poll-timeout", "1"])
            .envs(env.iter().map(|(key, value)| (key, value)))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the example application starts");
        let stderr = Arc::new(Mutex::new(String::new()));
        let output = Arc::clone(&stderr);
        let pipe = child.stderr.take().expect("piped stderr");
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(pipe).lines().map_while(Result::ok) {
                eprintln!("worker: {line}");
                let mut output = output.lock().unwrap();
                output.push_str(&line);
                output.push('\n');
            }
        });
        Self {
            child,
            stderr,
            reader: Some(reader),
        }
    }

    fn stderr(&self) -> String {
        self.stderr.lock().unwrap().clone()
    }

    async fn wait_for_output(&mut self, expected: &str) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self.stderr().contains(expected) {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!(
                    "the worker exited with {status} before `{expected}`:\n{}",
                    self.stderr()
                );
            }
            assert!(
                Instant::now() < deadline,
                "no `{expected}` from the worker:\n{}",
                self.stderr()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Send SIGTERM, wait for the exit, and return the status with the complete stderr.
    async fn terminate(mut self) -> (std::process::ExitStatus, String) {
        let pid = self.child.id().to_string();
        let sent = tokio::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .await
            .unwrap();
        assert!(sent.success(), "SIGTERM reaches the worker");
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                if let Some(reader) = self.reader.take() {
                    reader.join().unwrap();
                }
                return (status, self.stderr());
            }
            assert!(
                Instant::now() < deadline,
                "the worker stops after SIGTERM:\n{}",
                self.stderr()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// An order ID that is unique per run and fits the Avro long range.
fn order_id() -> u64 {
    Uuid::new_v4().as_u64_pair().0 >> 1
}

async fn wait_for_status(app: &laravel::Application, workflow_id: &str, expected: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let response = app.get(format!("/api/orders/{workflow_id}")).await;
        let body: Value = serde_json::from_str(&response.text()).unwrap_or(Value::Null);
        if body["status"] == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "workflow {workflow_id} never reported {expected}: {}",
            response.text()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn check_activity_numbers_with_python(payload: &str) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut python = Command::new(required("OFFICIAL_AVRO_PYTHON"))
        .arg(root.join("scripts/ci/official-avro-consumers/consume.py"))
        .arg("--laravel-numbers")
        .stdin(Stdio::piped())
        .spawn()
        .expect("start the official Apache Avro Python consumer");
    python
        .stdin
        .take()
        .unwrap()
        .write_all(payload.as_bytes())
        .unwrap();
    assert!(
        python.wait().unwrap().success(),
        "Python decodes an Avro long and double from the Laravel activity"
    );
}

#[laravel::test]
#[ignore = "requires a Durable Workflow Server"]
async fn a_second_start_once_returns_the_existing_run_on_a_real_server() {
    let queue = format!("laravel-start-once-{}", Uuid::new_v4().simple());
    let app = support::app::configure()
        .replace_env(Env::from_iter([
            (
                "DURABLE_WORKFLOW_RUNTIME_URL",
                required("DURABLE_WORKFLOW_RUNTIME_URL"),
            ),
            ("DURABLE_WORKFLOW_TOKEN", required("DURABLE_WORKFLOW_TOKEN")),
            ("DURABLE_WORKFLOW_TASK_QUEUE", queue),
        ]))
        .create();
    let workflows = app.resolve::<DurableWorkflow>().await;
    let id = format!("start-once-{}", Uuid::new_v4().simple());
    let (first, newly_started) = workflows
        .start_once(&id, ORDER_WORKFLOW, Order { id: 1, cents: 500 })
        .await
        .unwrap();
    assert!(newly_started);
    let (second, newly_started) = workflows
        .start_once(&id, ORDER_WORKFLOW, Order { id: 1, cents: 700 })
        .await
        .unwrap();
    assert!(!newly_started);
    assert!(first.run_id().is_some());
    assert_eq!(first.run_id(), second.run_id());
    let description = second.handle().unwrap().describe().await.unwrap();
    assert_eq!(description.raw["run_count"], 1);
}

#[laravel::test]
#[ignore = "requires a Durable Workflow Server and the built laravel_app example"]
async fn a_laravel_app_runs_workflows_on_a_real_server() {
    let queue = format!("laravel-e2e-{}", Uuid::new_v4().simple());
    let runtime_url = required("DURABLE_WORKFLOW_RUNTIME_URL");
    let runtime = url::Url::parse(&runtime_url).unwrap();
    let host = &runtime[url::Position::BeforeHost..url::Position::AfterPort];
    let env = vec![
        ("DURABLE_WORKFLOW_RUNTIME_URL".to_owned(), runtime_url),
        (
            "DURABLE_WORKFLOW_TOKEN".to_owned(),
            required("DURABLE_WORKFLOW_TOKEN"),
        ),
        ("DURABLE_WORKFLOW_TASK_QUEUE".to_owned(), queue.clone()),
    ];
    let startup_line = format!(
        "Registered and polling: runtime={host} namespace=default queue={queue} workflows=[laravel.numbers, laravel.order] activities=[laravel.charge, laravel.json_numbers] credential_role=worker."
    );
    let mut worker = WorkerProcess::spawn(&env);
    worker.wait_for_output(&startup_line).await;
    assert!(worker.stderr().lines().any(|line| line == startup_line));

    let app = support::app::configure()
        .replace_env(Env::from_iter(env.iter().cloned()))
        .create();

    // HTTP handlers start, query and signal the workflow through Inject<DurableWorkflow>.
    let first = order_id();
    let workflow_id = order_workflow_id(first);
    app.post("/api/orders")
        .json(json!({ "id": first, "cents": 1999 }))
        .await
        .assert_ok()
        .assert_json(json!({ "workflow_id": workflow_id }));
    wait_for_status(&app, &workflow_id, "waiting").await;
    let workflows = app.resolve::<DurableWorkflow>().await;
    let note: Value = workflows
        .update(&workflow_id, "note", json!({ "text": "gift wrap" }))
        .await
        .expect("the worker answers the update");
    assert!(note.to_string().contains("gift wrap"), "{note}");
    app.post(format!("/api/orders/{workflow_id}/approve"))
        .json(json!({ "by": "taylor" }))
        .await
        .assert_status(202);
    wait_for_status(&app, &workflow_id, "approved").await;
    // An instance addressed by ID, as another request would build it, waits for the result.
    let first_receipt: Receipt = workflows
        .workflow(&workflow_id)
        .result_with(
            WorkflowResultOptions::new()
                .poll_interval(Duration::from_millis(250))
                .timeout(Duration::from_secs(60)),
        )
        .await
        .expect("the workflow addressed by ID completes");
    assert_eq!(first_receipt.order_id, first);
    // The workflow is closed, so the Server refuses to cancel it, and the app sees why.
    let error = workflows.cancel(&workflow_id, Some("too late")).await;
    let error = error.expect_err("a closed workflow can't be cancelled");
    let Some(Error::WorkflowCommandRejected(refusal)) = error.sdk() else {
        panic!("{error:?}");
    };
    assert_eq!(refusal.status, 409, "{refusal:?}");
    assert!(!refusal.reason.is_empty(), "{refusal:?}");

    // The entry point's own handle: start, signal and wait for the typed result.
    let second = order_id();
    let order = Order {
        id: second,
        cents: 500,
    };
    let instance = workflows
        .start_with(
            ORDER_WORKFLOW,
            order.clone(),
            StartOptions::new().id(order_workflow_id(second)),
        )
        .await
        .expect("the start reaches the Server");
    assert_eq!(instance.workflow_type(), Some(ORDER_WORKFLOW));
    assert!(instance.run_id().is_some());
    instance
        .signal(
            "approve",
            Approval {
                by: "otwell".to_owned(),
            },
        )
        .await
        .expect("the signal reaches the Server");
    let receipt: Receipt = instance
        .result_with(
            WorkflowResultOptions::new()
                .poll_interval(Duration::from_millis(250))
                .timeout(Duration::from_secs(60)),
        )
        .await
        .expect("the workflow completes");
    assert_eq!(receipt.order_id, second);
    // The activity ran in the worker process and resolved a Laravel service there.
    assert_eq!(
        receipt.charge,
        format!("charged 500 cents for order {second}")
    );
    assert!(
        json!(receipt.approval).to_string().contains("otwell"),
        "{receipt:?}"
    );

    let numbers = workflows.start(NUMBERS_WORKFLOW, ()).await.unwrap();
    numbers
        .result_with::<Value>(
            WorkflowResultOptions::new()
                .poll_interval(Duration::from_millis(250))
                .timeout(Duration::from_secs(60)),
        )
        .await
        .unwrap();
    let history = workflows
        .client()
        .unwrap()
        .export_workflow_history(numbers.id(), numbers.run_id().unwrap())
        .await
        .unwrap();
    let result = history["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| {
            event["type"] == "ActivityCompleted" || event["event_type"] == "ActivityCompleted"
        })
        .and_then(|event| event["payload"]["result"]["blob"].as_str())
        .expect("the remote activity recorded a result envelope");
    check_activity_numbers_with_python(result);

    let (status, stderr) = worker.terminate().await;
    assert!(
        status.success(),
        "the worker exits cleanly on SIGTERM: {status}\n{stderr}"
    );
    assert!(
        stderr.contains("Durable Workflow worker stopped."),
        "{stderr}"
    );
    println!(
        "PASS: Laravel app started, signalled, queried, updated and completed workflows, and read a result by ID, on queue {queue}"
    );
}
