use super::run::{child_failure, End, Run, Step};
use super::{TestingError, WorkflowEnvironment, WorkflowHistory};
use crate::activity_error::ActivityFailureReport;
use crate::{
    decode_task_avro_arguments, encode_typed_envelope, json, local_activity,
    normalize_avro_arguments, ActivityContext, AvroValue, Error, Result, Value, Worker,
    DEFAULT_CODEC,
};
use serde::Serialize;
use std::time::Duration;

pub(super) struct Budget {
    remaining: usize,
    limit: usize,
}

impl Budget {
    pub(super) fn spend(&mut self) -> Result<()> {
        if self.remaining == 0 {
            return Err(TestingError::StepLimit(self.limit).into());
        }
        self.remaining -= 1;
        Ok(())
    }
}

/// The seconds that the Server waits after each failed attempt, if the policy
/// names no waits. The last one repeats.
const DEFAULT_WAITS: [u64; 8] = [1, 2, 4, 8, 16, 32, 64, 100];

/// How an attempt of an activity ended.
pub(super) enum Attempt {
    /// The event that ends the activity.
    Ended(&'static str, Value),
    /// The payload of `ActivityRetryScheduled`, and when the next one follows.
    Failed {
        message: String,
        retry: Value,
        wait: Duration,
    },
}

impl WorkflowEnvironment {
    /// Run one registered activity attempt, including its normal argument/result
    /// conversion. Heartbeats are captured locally. This method does not retry;
    /// workflow execution applies the workflow's activity retry policy.
    pub async fn run_activity<T: Serialize>(&self, name: &str, input: T) -> Result<Value> {
        self.run_activity_avro_value(name, AvroValue::from_serialize(&input)?)
            .await?
            .into_json()
    }

    pub async fn run_activity_avro_value(&self, name: &str, input: AvroValue) -> Result<AvroValue> {
        self.worker.validate_registration()?;
        activity_attempt(
            &self.worker,
            name,
            input,
            crate::ActivityRetryInfo::new(1, None),
            "offline-activity",
            &self.worker.task_queue,
            false,
        )
        .await
    }

    /// Run a workflow without a Server and return its result or its error.
    ///
    /// The workflow's code runs with the same engine as on a worker. Activities
    /// call the registered handler or its mock, and are tried again as their
    /// retry policy says, or without a limit if it names none. Child
    /// workflows need [`Self::mock_child_workflow`].
    ///
    /// The run has a clock of its own that jumps to the next timer, so a test
    /// never waits. [`Self::signal_after`] and [`Self::cancel_after`] reach the
    /// run at a time that you choose.
    ///
    /// These need a Server and return [`Error::Testing`]: cancelling a
    /// cancellation scope, or a run that waits inside one, worker sessions, and
    /// calls to a Nexus service. Timeouts of activities have no effect here.
    pub async fn run_workflow<T: Serialize>(&mut self, name: &str, input: T) -> Result<Value> {
        self.last_history = None;
        self.run_workflow_avro_value(name, AvroValue::from_serialize(&input)?)
            .await?
            .into_json()
    }

    pub async fn run_workflow_avro_value(
        &mut self,
        name: &str,
        input: AvroValue,
    ) -> Result<AvroValue> {
        self.last_history = None;
        self.sent_signals.clear();
        let mut inputs = std::mem::take(&mut self.inputs);
        self.worker.validate_registration()?;
        let mut arguments = encode_typed_envelope(&normalize_avro_arguments(input), DEFAULT_CODEC)?;
        let mut name = name.to_owned();
        let mut started = self.start_time.unwrap_or_else(jiff::Timestamp::now);
        let mut budget = Budget {
            remaining: self.max_steps,
            limit: self.max_steps,
        };
        for number in 1.. {
            let run_id = match number {
                1 => "offline-run".to_owned(),
                _ => format!("offline-run-{number}"),
            };
            let mut run = Run::new(self, &name, arguments, &run_id, started, inputs)?;
            let end = run.drive(&mut budget).await;
            let Run {
                history,
                sent_signals,
                ..
            } = run;
            started = history.last_time().unwrap_or(started);
            self.last_history = Some(history);
            self.sent_signals.extend(sent_signals);
            match end? {
                End::Returned(result) => return result,
                End::ContinuedAsNew(command, left) => {
                    if let Some(next) = command["workflow_type"].as_str() {
                        next.clone_into(&mut name);
                    }
                    arguments = command["arguments"].clone();
                    inputs = left;
                }
            }
        }
        unreachable!("the step limit ends a chain of runs")
    }

    /// Complete the payload of an activity's `ActivityScheduled` event.
    pub(super) fn describe_activity(
        &self,
        command: &Value,
        payload: &mut Value,
        sequence: u64,
    ) -> Result<()> {
        if command.get("worker_session").is_some() {
            return Err(TestingError::UnsupportedCommand("worker session".into()).into());
        }
        let local = command["type"] == "record_local_activity";
        // What the policy doesn't name, as the Server fills it in.
        let max_attempts = command["retry_policy"]["max_attempts"].as_u64();
        let (max_attempts, waits) = if local {
            (Some(max_attempts.unwrap_or(1)), json!([]))
        } else {
            (max_attempts, json!(DEFAULT_WAITS))
        };
        payload["activity_execution_id"] = json!(format!("offline-activity-{sequence}"));
        payload["activity"] = json!({
            "queue":command.get("queue").cloned().unwrap_or_else(||json!(self.worker.task_queue)),
            "retry_policy":{
                "snapshot_version":1,"max_attempts":max_attempts,
                "backoff_seconds":command["retry_policy"].get("backoff_seconds").cloned().unwrap_or(waits),
                "non_retryable_error_types":command["retry_policy"].get("non_retryable_error_types").cloned().unwrap_or_else(||json!([])),
                "start_to_close_timeout":command["start_to_close_timeout"],
                "schedule_to_start_timeout":command["schedule_to_start_timeout"],
                "schedule_to_close_timeout":command["schedule_to_close_timeout"],
                "heartbeat_timeout":command["heartbeat_timeout"],
            },
            "execution_mode":if local {Some("local")} else {None},
            "arguments":command["arguments"],
        });
        Ok(())
    }

    /// Run a mocked child workflow. `None` if it never finishes.
    pub(super) async fn run_child(
        &self,
        step: &Step,
        budget: &mut Budget,
    ) -> Result<Option<(&'static str, Value)>> {
        let name = step.command["workflow_type"].as_str().unwrap_or_default();
        let Some(mock) = self.child_mocks.get(name) else {
            return Err(TestingError::MissingChildMock(name.into()).into());
        };
        let Some(mock) = mock else { return Ok(None) };
        let arguments = decode_task_avro_arguments(step.command.get("arguments"), DEFAULT_CODEC)?
            .into_json()?;
        let policy = &step.command["retry_policy"];
        let mut attempts = policy["max_attempts"].as_u64().unwrap_or(1);
        loop {
            budget.spend()?;
            match mock(arguments.clone()).await {
                Ok(result) => {
                    let output =
                        encode_typed_envelope(&AvroValue::from_serialize(&result)?, DEFAULT_CODEC)?;
                    return Ok(Some(("ChildRunCompleted", json!({"output": output}))));
                }
                Err(error) => {
                    let failure = child_failure(&error);
                    let kind = failure["exception_type"].as_str().unwrap_or_default();
                    attempts = attempts.saturating_sub(1);
                    if attempts == 0
                        || failure["non_retryable"] == true
                        || excluded_failure(policy, kind)
                    {
                        return Ok(Some(("ChildRunFailed", failure)));
                    }
                }
            }
        }
    }

    /// Run one attempt of an activity.
    pub(super) async fn run_activity_step(&self, step: &Step) -> Result<Attempt> {
        let (command, sequence) = (&step.command, step.sequence);
        let mut payload = step.payload.clone();
        let local = command["type"] == "record_local_activity";
        let fallback = if local {
            "RustActivityError"
        } else {
            "RustActivityFailure"
        };
        let name = command["activity_type"].as_str().unwrap_or_default();
        let identity = format!("offline-activity-{sequence}");
        let args = decode_task_avro_arguments(command.get("arguments"), DEFAULT_CODEC)?;
        let policy = payload["activity"]["retry_policy"].clone();
        let attempt = step.failures.len() as u64 + 1;
        let result = activity_attempt(
            &self.worker,
            name,
            args,
            crate::ActivityRetryInfo::new(attempt, (!local).then(|| policy.clone())),
            &identity,
            command["queue"].as_str().unwrap_or(&self.worker.task_queue),
            local,
        )
        .await;
        payload["attempt_number"] = json!(attempt);
        payload["activity_attempt_id"] = json!(format!("{identity}-attempt-{attempt}"));
        let Err(error) = result else {
            payload["result"] = encode_typed_envelope(&result?, DEFAULT_CODEC)?;
            return Ok(Attempt::Ended("ActivityCompleted", payload));
        };
        // The in-memory runner sends nothing to a Server.
        let report = ActivityFailureReport::from_error(&error, fallback, false);
        let details = if local {
            report.details.and_then(|value| {
                local_activity::failure_details_envelope(
                    value,
                    local_activity::FAILURE_DETAILS_V1_MAX_BYTES,
                )
            })
        } else {
            report.details_envelope()?
        };
        let causes = crate::failure_causes::bounded(
            &report.causes,
            crate::failure_causes::Bounds::native_v1(),
        );
        let mut failure = report.metadata;
        failure.non_retryable |= excluded_failure(&policy, &failure.exception_type);
        let last = policy["max_attempts"]
            .as_u64()
            .is_some_and(|limit| attempt >= limit);
        if !last && !failure.non_retryable {
            return Ok(Attempt::Failed {
                message: failure.message,
                retry: json!({
                    "sequence":sequence,"attempt_number":attempt,"activity_type":name,
                    "activity_execution_id":identity,
                }),
                wait: Duration::from_secs(crate::activity_retry::wait_after(&policy, attempt)),
            });
        }
        if local {
            let messages = || step.failures.iter().chain([&failure.message]);
            let local_attempts: Vec<_> = messages()
                .map(|message| json!({"message": message}))
                .collect();
            let local_messages: Vec<_> = messages()
                .map(|message| crate::failure_reporting::LocalText::new(message))
                .enumerate()
                .collect();
            let mut body = json!({"commands":[{"type":"record_local_activity","message":failure.message,"attempts":local_attempts}]});
            crate::failure_reporting::fit_local(
                &mut body,
                0,
                &local_messages,
                crate::failure_reporting::REQUEST_BYTES,
            )?;
            payload["message"] = json!(crate::failure_reporting::committed_message(
                body["commands"][0]["message"]
                    .as_str()
                    .expect("local failure message")
            ));
        } else {
            let mut body = json!({"failure":{"message":failure.message,"type":failure.exception_type,"non_retryable":failure.non_retryable}});
            let mut report = crate::failure_reporting::Prepared::new(
                &mut body,
                "/worker/activity-tasks/offline/fail",
                crate::failure_reporting::REQUEST_BYTES,
            )?
            .expect("activity report");
            report.encode(&mut body, crate::failure_reporting::REQUEST_BYTES)?;
            payload["message"] = json!(crate::failure_reporting::committed_message(
                body["failure"]["message"]
                    .as_str()
                    .expect("activity failure message")
            ));
            if let Some(diagnostics) = body["failure"].get("diagnostics") {
                payload["diagnostics"] = diagnostics.clone();
            }
        }
        payload["exception_type"] = json!(failure.exception_type);
        payload["non_retryable"] = json!(failure.non_retryable);
        payload["failure_category"] = json!("activity");
        if let Some(details) = details {
            payload["exception"] =
                json!({"details": details, "details_payload_codec": DEFAULT_CODEC});
        }
        if let Some(causes) = causes.filter(|_| !local) {
            payload["exception"]["causes"] = causes;
        }
        Ok(Attempt::Ended("ActivityFailed", payload))
    }
}

/// The whole memo after an update.
pub(super) fn merged_memo(history: &WorkflowHistory, payload: &Value) -> Result<Value> {
    let previous = history
        .events()
        .iter()
        .rev()
        .find(|event| event.event_type == "MemoUpserted");
    let mut merged = match previous {
        Some(event) => crate::decode_memo_history_map(&event.payload["merged"], false)?,
        None => AvroValue::Map(Default::default()),
    };
    let AvroValue::Map(values) = &mut merged else {
        unreachable!("validated memo map");
    };
    let AvroValue::Map(entries) = crate::decode_memo_history_map(&payload["entries"], true)? else {
        unreachable!("validated memo entries");
    };
    for (key, value) in entries {
        if value == AvroValue::Null {
            values.remove(&key);
        } else {
            values.insert(key, value);
        }
    }
    encode_typed_envelope(&merged, DEFAULT_CODEC)
}

fn excluded_failure(policy: &Value, exception_type: &str) -> bool {
    policy["non_retryable_error_types"]
        .as_array()
        .is_some_and(|types| {
            types
                .iter()
                .any(|value| value.as_str() == Some(exception_type))
        })
}

async fn activity_attempt(
    worker: &Worker,
    name: &str,
    args: AvroValue,
    retry_info: crate::ActivityRetryInfo,
    identity: &str,
    queue: &str,
    local: bool,
) -> Result<AvroValue> {
    let handler = worker
        .activities
        .get(name)
        .ok_or_else(|| Error::ActivityNotRegistered(name.into()))?;
    let (heartbeats, _close) = local_activity::Heartbeats::captured_attempt();
    let attempt = retry_info.attempt_number();
    let context = ActivityContext {
        client: worker.client.clone(),
        task_id: identity.into(),
        activity_attempt_id: format!("{identity}-attempt-{attempt}"),
        lease_owner: "offline".into(),
        activity_type: name.into(),
        attempt_number: attempt,
        retry_info,
        heartbeat_resume: Default::default(),
        activity_execution_id: None,
        workflow_id: None,
        run_id: None,
        task_queue: queue.into(),
        worker_id: worker.worker_id.clone(),
        claim_guard: None,
        local_heartbeats: Some(heartbeats),
        worker_session: None,
    };
    worker
        .activity_callback(handler, context, normalize_avro_arguments(args), local)
        .await
}
