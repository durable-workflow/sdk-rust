//! Why an open run waits, when no worker can take its next task.
//!
//! A mistyped workflow type, activity type or task queue otherwise looks like a
//! slow run. durable-workflow/.github#921 holds the rule and the texts that all
//! SDKs share. A wait also outlasts an outage of the Server
//! (durable-workflow/.github#928).

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::Value;

use crate::console::without_subscriber;
use crate::{
    path_segment, Client, Error, RequestProtocol, Result, WorkflowDescription, WorkflowHandle,
    WorkflowTerminalKind, WorkflowTerminalOutcome,
};

const WARN_AFTER: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(30)];
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MOST_NAMED_TYPES: usize = 10;
const FIRST_OUTAGE_DELAY: Duration = Duration::from_millis(500);
const LONGEST_OUTAGE_DELAY: Duration = Duration::from_secs(5);

/// The delay after `last`. Delays are short at first, so that the result of a
/// short run arrives when it ends.
pub(crate) fn next_poll_delay(last: Option<Duration>, longest: Duration) -> Duration {
    last.map_or(Duration::from_millis(50), |last| last * 3 / 2)
        .min(longest)
}

#[derive(Deserialize)]
struct Run {
    workflow_type: String,
    task_queue: String,
    wait_kind: Option<String>,
    wait_reason: Option<String>,
}

#[derive(Deserialize)]
struct Queue {
    name: String,
    pollers: Vec<Poller>,
    stats: Stats,
}

#[derive(Deserialize)]
struct Poller {
    status: String,
    #[serde(default)]
    supported_workflow_types: Vec<String>,
    #[serde(default)]
    supported_activity_types: Vec<String>,
}

#[derive(Deserialize)]
struct Stats {
    type_coverage: TypeCoverage,
}

#[derive(Deserialize)]
struct TypeCoverage {
    by_type: Vec<UncoveredType>,
}

#[derive(Deserialize)]
struct UncoveredType {
    task_kind: String,
    #[serde(rename = "type")]
    name: String,
    reason: String,
}

/// Asks the Server at set times whether a worker can take the run's next task.
pub(crate) struct WaitingRun<'a> {
    client: &'a Client,
    workflow_id: &'a str,
    started: Instant,
    /// When to ask, and whether to log the answer.
    checks: Vec<(Duration, bool)>,
    missing: Option<String>,
}

impl<'a> WaitingRun<'a> {
    pub(crate) fn new(
        client: &'a Client,
        workflow_id: &'a str,
        timeout: Duration,
        log_last: bool,
    ) -> Self {
        // `log_last`: the error at the caller's timeout can't carry the last answer.
        let last = timeout - (timeout / 5).min(Duration::from_secs(1));
        let mut checks: Vec<_> = WARN_AFTER
            .into_iter()
            .filter(|at| *at < last)
            .map(|at| (at, true))
            .collect();
        checks.push((last, log_last));
        Self {
            client,
            workflow_id,
            started: Instant::now(),
            checks,
            missing: None,
        }
    }

    /// Shorten `delay`, so that the next question isn't late.
    pub(crate) fn delay(&self, delay: Duration) -> Duration {
        self.checks.first().map_or(delay, |(at, _)| {
            delay.min(at.saturating_sub(self.started.elapsed()))
        })
    }

    pub(crate) async fn check(&mut self, run_id: Option<&str>) {
        if self
            .checks
            .first()
            .is_none_or(|(at, _)| self.started.elapsed() < *at)
        {
            return;
        }
        let (_, warn) = self.checks.remove(0);
        // Only a hint: without an answer, the wait goes on.
        self.missing = self.ask(run_id).await.unwrap_or_default();
        if let (true, Some(missing)) = (warn, &self.missing) {
            let workflow_id = self.workflow_id;
            tracing::warn!(target: "durable_workflow::client", "workflow \"{workflow_id}\" waits: {missing}");
            without_subscriber(|| format!("workflow \"{workflow_id}\" waits: {missing}"));
        }
    }

    pub(crate) fn explained(&self, message: String) -> String {
        match &self.missing {
            Some(missing) => format!("{message}: {missing}"),
            None => message,
        }
    }

    async fn ask(&self, run_id: Option<&str>) -> Result<Option<String>> {
        let mut path = format!(
            "/workflows/{}",
            path_segment("workflow_id", self.workflow_id)?
        );
        if let Some(run_id) = run_id {
            path.push_str("/runs/");
            path.push_str(&path_segment("run_id", run_id)?);
        }
        let run: Run = self.read(&path).await?;
        let queue = path_segment("task_queue", &run.task_queue)?;
        let queue: Queue = self.read(&format!("/task-queues/{queue}")).await?;
        Ok(describe_missing_worker(&run, &queue))
    }

    async fn read<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.client
            .request_json_with_timeout(
                reqwest::Method::GET,
                path,
                RequestProtocol::ControlPlane,
                Option::<&Value>::None,
                REQUEST_TIMEOUT,
            )
            .await
    }
}

/// The reason of a wait that ended before the run did.
pub(crate) const RESULT_WAIT_TIMEOUT: &str = "result_wait_timeout";

/// What a caller gets to know when its wait ends before the run.
pub(crate) fn gave_up(timeout: Duration) -> String {
    format!(
        "no result within {timeout:?}; the run goes on. To wait longer, set \
         WorkflowResultOptions::timeout"
    )
}

/// `Error::Timeout` has no text.
pub(crate) fn log_gave_up(workflow_id: &str, timeout: Duration) {
    let message = gave_up(timeout);
    tracing::warn!(target: "durable_workflow::client", "workflow \"{workflow_id}\": {message}");
    without_subscriber(|| format!("workflow \"{workflow_id}\": {message}"));
}

/// The delay that the Server names, if it didn't answer or can't answer now.
fn unanswered(error: &Error) -> Option<Duration> {
    let (status, body) = match error {
        Error::Transport(error) => {
            return (error.is_timeout()
                || error.is_connect()
                || error.is_request()
                || error.is_body())
            .then_some(Duration::ZERO);
        }
        Error::Http { status, body } => (status.as_u16(), serde_json::from_str(body).ok()),
        Error::Protocol(failure) => (failure.status, Some(failure.body.clone())),
        _ => return None,
    };
    let named = body
        .as_ref()
        .and_then(|body: &Value| body.get("retry_after_seconds"))
        .and_then(Value::as_u64)
        .unwrap_or_default();
    matches!(status, 429 | 502..=504).then(|| Duration::from_secs(named))
}

/// Repeats the reads of one waiting call until the Server answers again or the
/// caller's timeout is over.
pub(crate) struct Outage {
    waits: String,
    started: Instant,
    timeout: Duration,
    answered: Instant,
    delay: Option<Duration>,
}

impl Outage {
    pub(crate) fn new(waits: String, timeout: Duration) -> Self {
        let now = Instant::now();
        Self {
            waits,
            started: now,
            timeout,
            answered: now,
            delay: None,
        }
    }

    pub(crate) async fn describe(
        &mut self,
        handle: &WorkflowHandle,
        run_id: Option<&str>,
    ) -> Result<WorkflowDescription> {
        loop {
            let read = match run_id {
                Some(run_id) => {
                    let client = &handle.client;
                    client
                        .describe_workflow_run(&handle.workflow_id, run_id)
                        .await
                }
                None => handle.describe().await,
            };
            match read {
                Ok(description) => {
                    self.answered = Instant::now();
                    self.delay = None;
                    return Ok(description);
                }
                Err(error) => match self.outlast(&error).await {
                    Outlasted::ReadAgain => {}
                    Outlasted::Refused => return Err(error),
                    Outlasted::TimedOut(message) => {
                        return Err(Error::WorkflowTimedOut(Box::new(WorkflowTerminalOutcome {
                            kind: WorkflowTerminalKind::TimedOut,
                            workflow_id: handle.workflow_id.clone(),
                            run_id: run_id.map(str::to_owned),
                            reason: "result_wait_timeout".to_owned(),
                            failure_category: Some("client_timeout".to_owned()),
                            failure_id: None,
                            exception_type: None,
                            exception_class: None,
                            non_retryable: None,
                            message: Some(message),
                            exception: None,
                            raw: Value::Null,
                        })))
                    }
                },
            }
        }
    }

    /// Wait before the next read, or say why there is none.
    pub(crate) async fn outlast(&mut self, error: &Error) -> Outlasted {
        let Some(named) = unanswered(error) else {
            return Outlasted::Refused;
        };
        let waits = &self.waits;
        let left = self.left();
        if left.is_zero() {
            let away = self.answered.elapsed().as_secs_f64().round();
            return Outlasted::TimedOut(format!(
                "the Server hasn't answered for {away} s: {error}"
            ));
        }
        if self.delay.is_none() {
            tracing::warn!(target: "durable_workflow::client", "{waits}: the Server doesn't answer, the client keeps asking: {error}");
            without_subscriber(|| {
                format!("{waits}: the Server doesn't answer, the client keeps asking: {error}")
            });
        }
        let delay = self.delay.map_or(FIRST_OUTAGE_DELAY, |last| {
            (last * 2).min(LONGEST_OUTAGE_DELAY)
        });
        self.delay = Some(delay);
        tokio::time::sleep(delay.max(named).min(left)).await;
        Outlasted::ReadAgain
    }

    /// The rest of the caller's timeout.
    pub(crate) fn left(&self) -> Duration {
        self.timeout.saturating_sub(self.started.elapsed())
    }
}

pub(crate) enum Outlasted {
    ReadAgain,
    /// The Server answered. Its error ends the wait.
    Refused,
    /// The caller's timeout is over. The text says how long the Server was away.
    TimedOut(String),
}

/// Find the run's next task among the types that no worker of its queue takes.
fn describe_missing_worker(run: &Run, queue: &Queue) -> Option<String> {
    let wait_reason = run.wait_reason.as_deref().unwrap_or_default();
    queue.stats.type_coverage.by_type.iter().find_map(|entry| {
        let workflow = match entry.task_kind.as_str() {
            "workflow" => true,
            "activity" => false,
            _ => return None,
        };
        let waits = if workflow {
            run.wait_kind.as_deref() == Some("workflow-task") && entry.name == run.workflow_type
        } else {
            wait_reason.split_whitespace().any(|word| word == entry.name)
        };
        match entry.reason.as_str() {
            _ if !waits => None,
            "no_active_pollers" => Some(format!(
                "no worker polls the task queue \"{}\" yet",
                queue.name
            )),
            "unsupported_type" => Some(format!(
                "no worker on the task queue \"{}\" runs the {} type \"{}\" yet; its workers run {}",
                queue.name,
                entry.task_kind,
                entry.name,
                known_types(&queue.pollers, workflow)
            )),
            _ => None,
        }
    })
}

fn known_types(pollers: &[Poller], workflow: bool) -> String {
    let known: BTreeSet<&String> = pollers
        .iter()
        .filter(|poller| poller.status == "active")
        .flat_map(|poller| {
            if workflow {
                &poller.supported_workflow_types
            } else {
                &poller.supported_activity_types
            }
        })
        .collect();
    if known.is_empty() {
        return if workflow {
            "no workflows"
        } else {
            "no activities"
        }
        .to_owned();
    }
    let mut text = known
        .iter()
        .take(MOST_NAMED_TYPES)
        .map(|name| format!("\"{name}\""))
        .collect::<Vec<_>>()
        .join(", ");
    if known.len() > MOST_NAMED_TYPES {
        text.push_str(&format!(" and {} more", known.len() - MOST_NAMED_TYPES));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(kind: &str, reason: &str) -> Run {
        serde_json::from_value(json!({"workflow_type": "greter", "task_queue": "hello",
            "wait_kind": kind, "wait_reason": reason}))
        .expect("run")
    }

    fn queue(kind: &str, name: &str, reason: &str, known: Value) -> Queue {
        serde_json::from_value(json!({
            "name": "hello",
            "pollers": [
                {"status": "stale", "supported_workflow_types": ["gone"], "supported_activity_types": ["gone"]},
                {"status": "active", "supported_workflow_types": known, "supported_activity_types": known},
            ],
            "stats": {"type_coverage": {"by_type": [{"task_kind": kind, "type": name, "reason": reason}]}},
        }))
        .expect("queue")
    }

    #[test]
    fn the_texts_are_the_ones_that_all_sdks_share() {
        let workflow = || run("workflow-task", "Workflow task ready");
        let activity = || run("activity", "Waiting for activity gret");
        let twelve: Vec<_> = ('a'..='l').map(String::from).collect();
        for (run, queue, expected) in [
            (
                workflow(),
                queue("workflow", "greter", "unsupported_type", json!(["greeter"])),
                Some(
                    r#"no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "greeter""#,
                ),
            ),
            (
                activity(),
                queue(
                    "activity",
                    "gret",
                    "unsupported_type",
                    json!(["wave", "greet"]),
                ),
                Some(
                    r#"no worker on the task queue "hello" runs the activity type "gret" yet; its workers run "greet", "wave""#,
                ),
            ),
            (
                activity(),
                queue("activity", "gret", "unsupported_type", json!([])),
                Some(
                    r#"no worker on the task queue "hello" runs the activity type "gret" yet; its workers run no activities"#,
                ),
            ),
            (
                workflow(),
                queue("workflow", "greter", "no_active_pollers", json!([])),
                Some(r#"no worker polls the task queue "hello" yet"#),
            ),
            (
                workflow(),
                queue("workflow", "greter", "unsupported_type", json!(twelve)),
                Some(
                    r#"no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "a", "b", "c", "d", "e", "f", "g", "h", "i", "j" and 2 more"#,
                ),
            ),
            // Another run's task says nothing about this one.
            (
                workflow(),
                queue("workflow", "other", "unsupported_type", json!([])),
                None,
            ),
            (
                workflow(),
                queue("activity", "greter", "unsupported_type", json!([])),
                None,
            ),
        ] {
            assert_eq!(describe_missing_worker(&run, &queue).as_deref(), expected);
        }
    }

    #[test]
    fn the_questions_come_before_the_callers_timeout() {
        let client = Client::new("http://unused.example").expect("client");
        let times = |timeout| {
            WaitingRun::new(&client, "order", Duration::from_millis(timeout), false).checks
        };
        let at = Duration::from_millis;
        assert_eq!(times(1_000), [(at(800), false)]);
        assert_eq!(times(30_000), [(at(5_000), true), (at(29_000), false)]);
        assert_eq!(
            times(60_000),
            [(at(5_000), true), (at(30_000), true), (at(59_000), false)]
        );
    }

    /// Answers one connection per status; 0 closes it without an answer, and
    /// the last status answers every further one.
    fn server(answers: &'static [u16]) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        std::thread::spawn(move || {
            for (index, connection) in listener.incoming().enumerate() {
                let mut connection = connection.expect("connection");
                let status = answers[index.min(answers.len() - 1)];
                let mut request = [0; 4096];
                let _ = connection.read(&mut request);
                if status == 0 {
                    continue;
                }
                let body = if status == 200 {
                    r#"{"workflow_id":"order","run_id":"run","workflow_type":"flow","status":"completed"}"#
                } else {
                    r#"{"reason":"storage_unavailable"}"#
                };
                let _ = write!(
                    connection,
                    "HTTP/1.1 {status} Status\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        format!("http://{address}")
    }

    async fn wait(answers: &'static [u16], timeout: Duration) -> Result<Value> {
        let options = crate::WorkflowResultOptions {
            timeout,
            ..crate::WorkflowResultOptions::default()
        };
        let handle = Client::new(server(answers))
            .expect("client")
            .workflow_handle("order", Some("run".to_owned()));
        handle.result_selected_run(options).await
    }

    #[tokio::test]
    async fn a_waiting_client_outlasts_an_outage() {
        let result = wait(&[503, 0, 502, 200], Duration::from_secs(20)).await;
        assert!(result.is_ok(), "{result:?}");
    }

    #[tokio::test]
    async fn the_error_at_the_timeout_says_how_long_the_server_was_away() {
        let error = wait(&[504], Duration::from_millis(1_200))
            .await
            .expect_err("the Server stays away");
        let Error::WorkflowTimedOut(outcome) = &error else {
            panic!("{error:?}");
        };
        let message = outcome.message.as_deref().unwrap_or_default();
        assert!(
            message.starts_with("the Server hasn't answered for 1 s: http 504"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn another_answer_ends_the_wait() {
        for status in [401_u16, 403, 404, 500] {
            let answers: &'static [u16] = Box::leak(Box::new([503, status]));
            let started = Instant::now();
            let error = wait(answers, Duration::from_secs(20))
                .await
                .expect_err("refused");
            assert!(started.elapsed() < Duration::from_secs(5), "{status}");
            assert!(!matches!(error, Error::WorkflowTimedOut(_)), "{error:?}");
        }
    }

    #[test]
    fn the_first_reads_follow_each_other_fast() {
        let longest = Duration::from_millis(500);
        let mut last = None;
        let mut delays = Vec::new();
        for _ in 0..8 {
            let delay = next_poll_delay(last, longest);
            delays.push(delay.as_millis());
            last = Some(delay);
        }
        assert_eq!(delays, [50, 75, 112, 168, 253, 379, 500, 500]);
        assert_eq!(next_poll_delay(None, Duration::ZERO), Duration::ZERO);
    }
}
