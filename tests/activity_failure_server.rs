//! Retry-policy acceptance against an isolated published Server.
//! Set DURABLE_WORKFLOW_LOCAL_ISOLATED=1 and the Server URL/auth token variables
//! used by local_activity_server. Normal cargo tests leave these cases ignored.

use durable_workflow::{
    json, ActivityError, ActivityOptions, ActivityRetryPolicy, AvroValue, Client, Error,
    LocalActivityOptions, Value, Worker, WorkflowResultOptions,
};
use serde::Deserialize;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

fn isolated_client() -> Client {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1"),
        "this test requires an isolated disposable runtime"
    );
    Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap()
}

async fn run_failure_workflow(worker: Worker, client: &Client, name: &str, queue: &str) -> Value {
    worker.register().await.unwrap();
    let handle = client
        .start_workflow(name, queue, queue, json!([]))
        .await
        .unwrap();
    let watcher = handle.clone();
    tokio::time::timeout(
        Duration::from_secs(60),
        worker.run_until(async move {
            loop {
                if watcher.describe().await.unwrap().is_terminal() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }),
    )
    .await
    .expect("workflow must finish within its retry budget")
    .unwrap();
    handle
        .result(WorkflowResultOptions::default())
        .await
        .unwrap()
}

async fn check_typed_failures(local: bool, cooperative: bool) {
    let client = isolated_client();
    let queue = format!("rust-typed-failure-{}", durable_workflow::Uuid::new_v4());
    let calls = Arc::new([
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    ]);
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(format!("{queue}-worker"))
        .poll_timeout(Duration::from_millis(10))
        .local_activities(local)
        .cooperative_cancellation(cooperative);
    worker.register_activity("typed.failure", {
        let calls = calls.clone();
        move |_, arguments| {
            let calls = calls.clone();
            async move {
                let case = arguments[0].as_u64().unwrap() as usize;
                calls[case].fetch_add(1, Ordering::SeqCst);
                Err(ActivityError::new("PaymentDeclined", "card declined")
                    .non_retryable(case == 2)
                    .into())
            }
        }
    });
    let activity_queue = queue.clone();
    worker.register_workflow("tests.typed-activity-failures", move |ctx, _| {
        let activity_queue = activity_queue.clone();
        async move {
            let mut failures = Vec::new();
            for case in 0..3 {
                let policy = ActivityRetryPolicy::new(3)
                    .backoff_intervals([Duration::ZERO, Duration::ZERO])
                    .non_retryable_error_types([if case == 0 {
                        "PaymentDeclined"
                    } else {
                        "AnotherFailure"
                    }]);
                let result = if local {
                    ctx.local_activity_with_options(
                        "typed.failure",
                        LocalActivityOptions::new().retry_policy(policy),
                        json!([case]),
                    )
                    .await
                } else {
                    ctx.activity_with_options(
                        "typed.failure",
                        ActivityOptions::new()
                            .task_queue(activity_queue.clone())
                            .retry_policy(policy),
                        json!([case]),
                    )
                    .await
                };
                match result {
                    Err(Error::ActivityFailed(failure)) => failures.push(json!({
                        "type": failure.exception_type,
                        "message": failure.message,
                        "non_retryable": failure.non_retryable,
                        "attempt": failure.attempt_number,
                    })),
                    other => panic!("expected terminal application failure: {other:?}"),
                }
            }
            Ok(json!(failures))
        }
    });
    let result =
        run_failure_workflow(worker, &client, "tests.typed-activity-failures", &queue).await;
    assert_eq!(
        result,
        json!([
            {"type":"PaymentDeclined", "message":"card declined", "non_retryable":true, "attempt":1},
            {"type":"PaymentDeclined", "message":"card declined", "non_retryable":false, "attempt":3},
            {"type":"PaymentDeclined", "message":"card declined", "non_retryable":true, "attempt":1},
        ]),
        "local={local}, cooperative={cooperative}"
    );
    assert_eq!(
        calls
            .iter()
            .map(|n| n.load(Ordering::SeqCst))
            .collect::<Vec<_>>(),
        [1, 3, 1]
    );
    println!("typed failure retry policy passed: local={local}, cooperative={cooperative}");
}

#[derive(Deserialize)]
struct SharedCase {
    id: String,
    input: SharedInput,
    expected: Value,
}

#[derive(Deserialize)]
struct SharedInput {
    #[serde(flatten)]
    inner: SharedLayer,
    wrappers: Vec<String>,
    #[serde(default)]
    classified_wrappers: Vec<SharedLayer>,
}

#[derive(Deserialize)]
struct SharedLayer {
    exception_type: String,
    message: String,
    non_retryable: bool,
    details_golden_case: Option<String>,
}

type HandlerError = Box<dyn std::error::Error + Send + Sync>;

impl SharedLayer {
    fn error(&self, source: Option<HandlerError>) -> HandlerError {
        let activity = ActivityError::new(&self.exception_type, &self.message)
            .non_retryable(self.non_retryable);
        let details = self.details_golden_case.as_deref().map(|golden| {
            assert_eq!(golden, "long_7");
            AvroValue::Long(7)
        });
        match (source, details) {
            (Some(source), Some(details)) => {
                Box::new(activity.with_source(source).with_details(details))
            }
            (Some(source), None) => Box::new(activity.with_source(source)),
            (None, Some(details)) => Box::new(activity.with_details(details)),
            (None, None) => Box::new(activity),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct SharedWrapper {
    message: String,
    #[source]
    source: HandlerError,
}

fn shared_wrapped_error(input: &SharedInput) -> Error {
    let mut source = input.inner.error(None);
    for message in &input.wrappers {
        source = Box::new(SharedWrapper {
            message: message.clone(),
            source,
        });
    }
    for outer in &input.classified_wrappers {
        source = outer.error(Some(source));
    }
    Error::activity_handler(source)
}

async fn check_shared_failures(local: bool, cooperative: bool) {
    // Shared fixture from durable-workflow/.github#543 at 031a0623.
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/failure-envelope-v1.json")).unwrap();
    let cases: Arc<[SharedCase]> =
        serde_json::from_value::<Vec<SharedCase>>(fixture["application_cases"].clone())
            .unwrap()
            .into();
    let calls: Arc<[_]> = (0..cases.len())
        .map(|_| AtomicUsize::new(0))
        .collect::<Vec<_>>()
        .into();
    let client = isolated_client();
    let queue = format!("rust-wrapped-failure-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue)
        .poll_timeout(Duration::from_millis(10))
        .local_activities(local)
        .cooperative_cancellation(cooperative);
    worker.register_activity("shared.failure", {
        let cases = cases.clone();
        let calls = calls.clone();
        move |_, arguments| {
            let cases = cases.clone();
            let calls = calls.clone();
            async move {
                let index = arguments[0].as_u64().unwrap() as usize;
                calls[index].fetch_add(1, Ordering::SeqCst);
                Err(shared_wrapped_error(&cases[index].input))
            }
        }
    });
    let activity_queue = queue.clone();
    let expected = cases.clone();
    worker.register_workflow("tests.shared-wrapped-failures", move |ctx, _| {
        let activity_queue = activity_queue.clone();
        let expected = expected.clone();
        async move {
            let mut caught = Vec::new();
            for (index, case) in expected.iter().enumerate() {
                let retry_policy = ActivityRetryPolicy::new(3)
                    .backoff_intervals([Duration::ZERO, Duration::ZERO]);
                let result = if local {
                    ctx.local_activity_with_options(
                        "shared.failure",
                        LocalActivityOptions::new().retry_policy(retry_policy),
                        json!([index]),
                    ).await
                } else {
                    ctx.activity_with_options(
                        "shared.failure",
                        ActivityOptions::new().task_queue(activity_queue.clone()).retry_policy(retry_policy),
                        json!([index]),
                    ).await
                };
                let Err(Error::ActivityFailed(failure)) = result else {
                    panic!("expected terminal application failure: {result:?}");
                };
                let observation = json!({
                    "exception_type": failure.exception_type,
                    "message": failure.message,
                    "non_retryable": failure.non_retryable,
                    "details": failure.exception.as_ref().and_then(|exception| exception.get("details")),
                });
                assert_eq!(observation, case.expected, "{} at the workflow catch", case.id);
                caught.push(observation);
            }
            // The next task catches the same failures from committed history.
            ctx.sleep(Duration::from_secs(1)).await?;
            Ok(json!(caught))
        }
    });
    let result =
        run_failure_workflow(worker, &client, "tests.shared-wrapped-failures", &queue).await;
    let caught = result.as_array().unwrap();
    assert_eq!(caught.len(), cases.len());
    for (index, case) in cases.iter().enumerate() {
        assert_eq!(
            caught[index], case.expected,
            "{}: local={local}, cooperative={cooperative}",
            case.id
        );
        let expected_attempts = if case.expected["non_retryable"] == true {
            1
        } else {
            3
        };
        assert_eq!(
            calls[index].load(Ordering::SeqCst),
            expected_attempts,
            "{}",
            case.id
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated published Server"]
async fn remote_activity_types_and_non_retryable_markers_control_retries() {
    check_typed_failures(false, false).await;
}

#[tokio::test]
#[ignore = "requires isolated published Server"]
async fn cooperative_activity_types_and_non_retryable_markers_control_retries() {
    check_typed_failures(false, true).await;
}

#[tokio::test]
#[ignore = "requires isolated published Server"]
async fn local_activity_types_and_non_retryable_markers_control_retries() {
    check_typed_failures(true, false).await;
}

#[tokio::test]
#[ignore = "requires isolated Native Server 3.35.0 or later"]
async fn shared_application_failures_preserve_nested_classification() {
    for (local, cooperative) in [(false, false), (false, true), (true, false)] {
        check_shared_failures(local, cooperative).await;
    }
}
