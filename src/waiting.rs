//! Why an open run waits, when no worker can take its next task.
//!
//! A mistyped workflow type, activity type or task queue otherwise looks like a
//! slow run. durable-workflow/.github#921 holds the rule and the texts that all
//! SDKs share.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::Value;

use crate::console::without_subscriber;
use crate::{path_segment, Client, RequestProtocol, Result};

const WARN_AFTER: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(30)];
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MOST_NAMED_TYPES: usize = 10;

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
