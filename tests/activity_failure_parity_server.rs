//! Shared activity failure-envelope acceptance against isolated Native 3.35.0 or later.
//! Use the same runtime variables as activity_failure_server. An installed
//! consumer also copies both referenced fixtures and depends on serde with
//! derive, serde_json, thiserror and tokio with macros, rt and time.

use durable_workflow::{
    json, ActivityError, ActivityOptions, ActivityRetryPolicy, AvroValue, Client, Error,
    LocalActivityOptions, PayloadEnvelope, Value, Worker, WorkflowResultOptions,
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
#[ignore = "requires isolated Native Server 3.35.0 or later"]
async fn shared_application_failures_preserve_nested_classification() {
    for (local, cooperative) in [(false, false), (false, true), (true, false)] {
        check_shared_failures(local, cooperative).await;
    }
}

#[derive(Deserialize)]
struct StructureCase {
    name: String,
    logical_values: usize,
    max_depth: usize,
    expected: StructureAdmission,
    envelope: PayloadEnvelope,
}

impl StructureCase {
    // Model the fixture's logical input so the worker is tested at its authoring
    // boundary. The corresponding envelope is the oracle for admitted cases.
    fn details(&self) -> AvroValue {
        if self.name.starts_with("values-") {
            return AvroValue::Map(
                [
                    (
                        "a".into(),
                        AvroValue::Array(vec![AvroValue::Null; self.logical_values - 103]),
                    ),
                    (
                        "m".into(),
                        AvroValue::Map(
                            (0..100)
                                .map(|index| (format!("k{index:03}"), AvroValue::Null))
                                .collect(),
                        ),
                    ),
                ]
                .into(),
            );
        }
        if self.max_depth == 1 {
            return AvroValue::Array(vec![AvroValue::Null; self.logical_values - 1]);
        }
        (0..self.max_depth)
            .rev()
            .fold(AvroValue::Null, |value, depth| {
                if self.name.starts_with("depth-") && depth % 2 == 1 {
                    AvroValue::Map([("c".into(), value)].into())
                } else {
                    AvroValue::Array(vec![value])
                }
            })
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StructureAdmission {
    Admitted,
    Refused,
}

#[tokio::test]
#[ignore = "requires isolated Native Server 3.35.0 or later"]
async fn local_failure_details_follow_the_native_v1_structure_boundaries() {
    // Shared producer contract from durable-workflow/server#1478 at da0dda8e.
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/local-activity-failure-details-structure-v1.json"
    ))
    .unwrap();
    let cases: Arc<[StructureCase]> =
        serde_json::from_value::<Vec<StructureCase>>(fixture["cases"].clone())
            .unwrap()
            .into();
    let calls: Arc<[_]> = (0..cases.len())
        .map(|_| AtomicUsize::new(0))
        .collect::<Vec<_>>()
        .into();
    let client = isolated_client();
    let queue = format!(
        "rust-local-failure-structure-{}",
        durable_workflow::Uuid::new_v4()
    );
    let mut worker = Worker::new(client.clone(), &queue)
        .poll_timeout(Duration::from_millis(10))
        .local_activities(true);

    worker.register_activity("local.failure.structure", {
        let cases = cases.clone();
        let calls = calls.clone();
        move |_, arguments| {
            let cases = cases.clone();
            let calls = calls.clone();
            async move {
                let index = arguments[0].as_u64().unwrap() as usize;
                calls[index].fetch_add(1, Ordering::SeqCst);
                Err(
                    ActivityError::new("ledger.check_failed", "The ledger check failed")
                        .non_retryable(true)
                        .with_details(cases[index].details())
                        .into(),
                )
            }
        }
    });
    worker.register_workflow("tests.local-failure-structure", {
        let cases = cases.clone();
        move |ctx, _| {
            let cases = cases.clone();
            async move {
                for (index, case) in cases.iter().enumerate() {
                    let result = ctx
                        .local_activity_with_options(
                            "local.failure.structure",
                            LocalActivityOptions::new().retry_policy(ActivityRetryPolicy::new(3)),
                            json!([index]),
                        )
                        .await;
                    let Err(Error::ActivityFailed(failure)) = result else {
                        panic!("{} must retain its terminal failure", case.name);
                    };
                    assert_eq!(
                        failure.exception_type.as_deref(),
                        Some("ledger.check_failed")
                    );
                    assert_eq!(failure.message, "The ledger check failed");
                    assert!(failure.non_retryable);
                    assert_eq!(failure.attempt_number, Some(1));
                    let details = failure
                        .exception
                        .as_ref()
                        .and_then(|value| value.get("details"));
                    match case.expected {
                        StructureAdmission::Admitted => assert_eq!(
                            details,
                            Some(&serde_json::to_value(&case.envelope).unwrap()),
                            "{}",
                            case.name,
                        ),
                        StructureAdmission::Refused => assert!(details.is_none(), "{}", case.name),
                    }
                    // Commit this activity and catch it again on the next task.
                    ctx.sleep(Duration::from_secs(1)).await?;
                }
                Ok(json!(cases.len()))
            }
        }
    });
    let result =
        run_failure_workflow(worker, &client, "tests.local-failure-structure", &queue).await;
    assert_eq!(result, json!(cases.len()));
    for (case, calls) in cases.iter().zip(calls.iter()) {
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{}", case.name);
    }
}
