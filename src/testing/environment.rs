use super::{run::Input, WorkflowHistory};
use crate::{
    decode_wire_avro_value, encode_avro_value, encode_typed_envelope, normalize_avro_arguments,
    ActivityContext, AvroValue, Client, Error, ExternalSignalOutcome, ReplayFailure, Result, Value,
    Worker, WorkflowContext, DEFAULT_CODEC,
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    time::Duration,
};

/// The outcome of replaying one recorded workflow snapshot.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ReplayReport {
    pub completed: bool,
    pub commands: Vec<Value>,
    /// The steps whose recorded arguments can't be read, for example because
    /// they are encrypted. Replay doesn't compare them.
    pub arguments_not_compared: Vec<String>,
}

/// In-process workflow/activity registration and recorded-history replay.
pub struct WorkflowEnvironment {
    pub(super) worker: Worker,
    pub(super) last_history: Option<WorkflowHistory>,
    pub(super) max_steps: usize,
    accepted_arguments: std::sync::Arc<std::collections::BTreeSet<String>>,
    pub(super) inputs: Vec<(Duration, Input)>,
    pub(super) start_time: Option<jiff::Timestamp>,
    /// Activities that never finish.
    pub(super) open_activities: BTreeSet<String>,
    /// `None` for a child workflow that never finishes.
    pub(super) child_mocks: BTreeMap<String, Option<ChildMock>>,
    pub(super) external_outcomes: BTreeMap<String, ExternalSignalOutcome>,
    pub(super) sent_signals: Vec<SentSignal>,
}

pub(super) type ChildMock =
    Box<dyn Fn(Value) -> Pin<Box<dyn Future<Output = Result<Value>> + Send>> + Send + Sync>;

/// A signal that a workflow sent to another workflow in a test.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct SentSignal {
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub signal_name: String,
    pub arguments: Value,
}

impl WorkflowEnvironment {
    /// Create an environment without contacting any Server.
    pub fn new() -> Result<Self> {
        Ok(Self::from_worker(Worker::new(
            Client::new("http://127.0.0.1:9")?,
            "test",
        )))
    }

    /// Reuse an application's complete registered workflow/activity set.
    /// Execution methods on this environment do not use the Worker's transport.
    pub fn from_worker(mut worker: Worker) -> Self {
        // Nothing here is submitted to a Server. A new external signal reaches
        // the offline executor (an explicit unsupported command) or replay's
        // divergence check instead of the Server capability refusal.
        worker.signal_external_workflow_supported =
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        // Offline replay treats Nexus calls as runnable unless told otherwise.
        worker.service_operations_supported =
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        worker.child_workflow_explicit_id_supported =
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        // The policies that the worker asked for, as a Server confirms them.
        worker.confirmed_parallel_policies = std::sync::Arc::new(std::sync::atomic::AtomicU8::new(
            worker.requested_parallel_policies.0,
        ));
        // A cooperative worker replays as on a Native Server that advertises
        // cancellation scopes (Server #1800), as its registration would.
        if worker.cooperative_cancellation_enabled {
            worker.cooperative_registration_confirmed =
                std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
            worker.cancellation_scopes = std::sync::Arc::new(std::sync::Mutex::new(Some(
                crate::cancellation_scope_capability::ScopeCapability::native_v1(),
            )));
        }
        Self {
            worker,
            last_history: None,
            max_steps: 10_000,
            accepted_arguments: std::sync::Arc::default(),
            inputs: Vec::new(),
            start_time: None,
            open_activities: BTreeSet::new(),
            child_mocks: BTreeMap::new(),
            external_outcomes: BTreeMap::new(),
            sent_signals: Vec::new(),
        }
    }

    /// Access all existing typed, lossless and replayed-state registration APIs.
    pub fn worker_mut(&mut self) -> &mut Worker {
        &mut self.worker
    }

    pub fn register_workflow<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(WorkflowContext, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.worker.register_workflow(name, handler);
    }

    pub fn register_workflow_avro_value<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(WorkflowContext, AvroValue) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<AvroValue>> + Send + 'static,
    {
        self.worker.register_workflow_avro_value(name, handler);
    }

    pub fn register_activity<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(ActivityContext, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.worker.register_activity(name, handler);
    }

    pub fn register_activity_avro_value<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(ActivityContext, AvroValue) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<AvroValue>> + Send + 'static,
    {
        self.worker.register_activity_avro_value(name, handler);
    }

    /// Explicitly replace an activity callback for this environment, retaining
    /// the production Worker's duplicate-registration checks for real handlers.
    pub fn mock_activity<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(ActivityContext, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        let name = name.into();
        let mut mock = Worker::new(self.worker.client.clone(), &self.worker.task_queue);
        mock.register_activity(name.clone(), handler);
        self.worker.activities.insert(
            name.clone(),
            mock.activities.remove(&name).expect("registered mock"),
        );
    }

    /// Lossless fixed-Avro counterpart to [`Self::mock_activity`].
    pub fn mock_activity_avro_value<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(ActivityContext, AvroValue) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<AvroValue>> + Send + 'static,
    {
        let name = name.into();
        let mut mock = Worker::new(self.worker.client.clone(), &self.worker.task_queue);
        mock.register_activity_avro_value(name.clone(), handler);
        self.worker.activities.insert(
            name.clone(),
            mock.activities.remove(&name).expect("registered mock"),
        );
    }

    /// Leave every call of this activity open, for example so that a timer or a
    /// signal wins the race against it.
    pub fn activity_never_finishes(&mut self, name: impl Into<String>) {
        self.open_activities.insert(name.into());
    }

    /// Answer the calls of a child workflow. An error fails the child.
    pub fn mock_child_workflow<F, Fut>(&mut self, workflow_type: impl Into<String>, handler: F)
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.child_mocks.insert(
            workflow_type.into(),
            Some(Box::new(move |arguments| Box::pin(handler(arguments)))),
        );
    }

    /// Leave every run of this child workflow open.
    pub fn child_workflow_never_finishes(&mut self, workflow_type: impl Into<String>) {
        self.child_mocks.insert(workflow_type.into(), None);
    }

    /// Send a signal at the start of the next [`Self::run_workflow`].
    pub fn signal<T: Serialize>(&mut self, name: impl Into<String>, input: T) -> Result<()> {
        self.signal_after(Duration::ZERO, name, input)
    }

    /// Send a signal once so much of the run's time has passed. A timer of an
    /// hour fires before a signal after two hours. If the workflow continues as
    /// new before that, the signal reaches the next run.
    pub fn signal_after<T: Serialize>(
        &mut self,
        delay: Duration,
        name: impl Into<String>,
        input: T,
    ) -> Result<()> {
        let arguments = normalize_avro_arguments(AvroValue::from_serialize(&input)?);
        self.inputs.push((
            delay,
            Input::Signal {
                name: name.into(),
                arguments: encode_typed_envelope(&arguments, DEFAULT_CODEC)?,
            },
        ));
        Ok(())
    }

    /// Request the cancellation of the next run at its start. The step that the
    /// workflow waits for returns an error for which
    /// [`Error::is_cancellation`] is true, and the workflow can clean up.
    ///
    /// Create the environment with [`Self::from_worker`] and a worker that has
    /// [`cooperative_cancellation(true)`](Worker::cooperative_cancellation).
    pub fn cancel(&mut self, reason: impl Into<String>) {
        self.cancel_after(Duration::ZERO, reason);
    }

    /// Like [`Self::cancel`], once so much of the run's time has passed.
    pub fn cancel_after(&mut self, delay: Duration, reason: impl Into<String>) {
        self.inputs.push((
            delay,
            Input::Cancel {
                reason: reason.into(),
            },
        ));
    }

    /// When the next run starts. The default is now.
    /// [`WorkflowContext::replay_now`] moves on from it.
    pub fn start_time(&mut self, time: jiff::Timestamp) {
        self.start_time = Some(time);
    }

    /// Set the outcome of signals to another workflow. Without this call, every
    /// signal is delivered.
    pub fn external_signal_outcome(
        &mut self,
        workflow_id: impl Into<String>,
        outcome: ExternalSignalOutcome,
    ) {
        self.external_outcomes.insert(workflow_id.into(), outcome);
    }

    /// The signals to other workflows of the last [`Self::run_workflow`].
    pub fn sent_signals(&self) -> &[SentSignal] {
        &self.sent_signals
    }

    /// Replay as a Server that does not list `start_service_operation` in its
    /// worker `supported_workflow_task_commands`, such as Native Server
    /// through 3.56.0. A Nexus call with nothing recorded then returns
    /// [`Error::ServiceOperationsUnavailable`] as it did live. The default is
    /// `true`.
    pub fn service_operations_supported(self, supported: bool) -> Self {
        self.worker
            .service_operations_supported
            .store(supported, std::sync::atomic::Ordering::SeqCst);
        self
    }

    /// Replay as a Server that does not advertise
    /// `server_capabilities.cancellation_scopes`, such as Native Server through
    /// 3.57.0. A cancellation scope then returns
    /// `cancellation_scope_execution_not_supported` as it did live. A
    /// cooperative worker's default is `true`.
    pub fn cancellation_scopes_supported(self, supported: bool) -> Self {
        if let Ok(mut scopes) = self.worker.cancellation_scopes.lock() {
            *scopes = (supported && self.worker.cooperative_cancellation_enabled)
                .then(crate::cancellation_scope_capability::ScopeCapability::native_v1);
        }
        self
    }

    pub fn max_steps(mut self, limit: usize) -> Self {
        self.max_steps = limit.max(1);
        self
    }

    /// Name activity types and signals whose arguments may differ from the
    /// recorded ones, for a change that you made on purpose. [`Self::replay`]
    /// reports any other changed argument of an activity, a local activity or
    /// a signal to another workflow.
    pub fn accept_changed_arguments<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.accepted_arguments = std::sync::Arc::new(names.into_iter().map(Into::into).collect());
        self
    }

    pub fn last_history(&self) -> Option<&WorkflowHistory> {
        self.last_history.as_ref()
    }

    /// Replay through the worker's codec, durable-command and marker paths.
    /// Newly emitted durable commands are divergences, including commands added
    /// after the recorded history ended. No activity callbacks are invoked.
    pub fn replay(&self, history: &WorkflowHistory) -> Result<ReplayReport> {
        let _observations = crate::workflow_logging::ReconstructionGuard::enter();
        self.worker.validate_registration()?;
        let mut worker = self.worker.clone();
        let check = crate::argument_comparison::Check::test(self.accepted_arguments.clone());
        worker.argument_check = Some(check.clone());
        if let Some(queue) = &history.task_queue {
            worker.task_queue = queue.clone();
        }
        // A history that records no scoped signal or condition wait may come
        // from a Server that refused them (before Native 3.63.0, Server
        // #1808): replay refuses a new one as that run did.
        let scoped_waits = history.events().iter().any(|event| {
            matches!(
                event.event_type.as_str(),
                "SignalWaitOpened" | "ConditionWaitOpened"
            ) && event.payload["cancellation_scope_id"]
                .as_str()
                .is_some_and(|scope| scope != "root")
        });
        if !scoped_waits {
            let scopes = worker
                .cancellation_scopes
                .lock()
                .ok()
                .and_then(|scopes| scopes.clone());
            worker.cancellation_scopes =
                std::sync::Arc::new(std::sync::Mutex::new(scopes.map(
                    crate::cancellation_scope_capability::ScopeCapability::without_wait_members,
                )));
        }
        // Likewise, a history that records no scoped abandon activity may
        // come from a Server that refused one (before Native 3.67.0, Server
        // #1808).
        let scoped_abandon = history.events().iter().any(|event| {
            event.event_type == "ActivityScheduled"
                && event.payload["activity"]["cancellation_policy"] == "abandon"
                && [
                    &event.payload["cancellation_scope_id"],
                    &event.payload["activity"]["cancellation_scope_id"],
                ]
                .iter()
                .any(|scope| scope.as_str().is_some_and(|scope| scope != "root"))
        });
        if !scoped_abandon {
            let scopes = worker
                .cancellation_scopes
                .lock()
                .ok()
                .and_then(|scopes| scopes.clone());
            worker.cancellation_scopes = std::sync::Arc::new(std::sync::Mutex::new(scopes.map(
                crate::cancellation_scope_capability::ScopeCapability::without_scoped_abandon,
            )));
        }
        worker.ordered_condition_claim.replay_entry = history.replay_entry();
        worker.tracked_replay = history.tracked_replay();
        let scope_history = if worker.tracked_replay.is_some() || history.export_bundle {
            crate::cancellation_scope::HistorySource::PortableExport
        } else {
            crate::cancellation_scope::HistorySource::Worker
        };
        let (decision, sequence, continuation_consumed) = match worker
            .prepare_workflow_task_from_history(history.task.clone(), None, scope_history)?
        {
            crate::PreparedWorkflowTask::Decision(decision) => (decision, 1, false),
            crate::PreparedWorkflowTask::Execution {
                task,
                context,
                mut future,
            } => {
                let sequence = {
                    let state = context
                        .state
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)?;
                    state
                        .recorded_commands
                        .last()
                        .map_or(1, |command| command.sequence().saturating_add(1))
                };
                let outcome = Worker::poll_workflow_future(&context, &mut future)?;
                {
                    let state = context
                        .state
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)?;
                    if !state.local_activity_requests.is_empty() {
                        validate_commands(&state.commands, sequence)?;
                    }
                }
                let decision = worker.finish_workflow_task_execution(&task, &context, outcome)?;
                let continuation_consumed = context
                    .state
                    .lock()
                    .map_err(|_| Error::WorkflowStatePoisoned)?
                    .continue_as_new_consumed;
                (decision, sequence, continuation_consumed)
            }
        };
        if !decision.commands.is_empty() && recorded_structural_limit_failure(history) {
            // The worker failed this run because the Server refused the next
            // completion over a structural limit (completion size or history
            // budget, .github#228). The refused commands were never recorded,
            // so replay reproduces them after the recorded command stream; the
            // recorded failure, not a workflow decision, closed the run.
            return Ok(ReplayReport {
                completed: true,
                commands: decision.commands,
                arguments_not_compared: check.not_compared(),
            });
        }
        validate_commands(&decision.commands, sequence)?;
        validate_terminal(history, &decision.commands, sequence, continuation_consumed)?;
        Ok(ReplayReport {
            completed: continuation_consumed || decision.commands.iter().any(terminal_command),
            commands: decision.commands,
            arguments_not_compared: check.not_compared(),
        })
    }
}

fn terminal_command(command: &Value) -> bool {
    matches!(
        command["type"].as_str(),
        Some("complete_workflow" | "fail_workflow" | "continue_as_new")
    )
}

/// Whether the run closed with the structural-limit failure a Worker records
/// when the Server refuses a completion as too large (413) or over its
/// history-transaction budget (409). Only the SDK writes that failure, and
/// only in place of the refused commands.
fn recorded_structural_limit_failure(history: &WorkflowHistory) -> bool {
    history.events().last().is_some_and(|event| {
        event.event_type == "WorkflowFailed"
            && event.payload["failure_category"] == "structural_limit"
            && event.payload["exception_type"] == "StructuralLimitExceeded"
            && event.payload["message"]
                .as_str()
                .is_some_and(|message| message.starts_with("Structural limit exceeded: "))
    })
}

fn validate_commands(commands: &[Value], sequence: u64) -> Result<()> {
    if let Some(command) = commands.iter().find(|command| !terminal_command(command)) {
        return Err(Error::NonDeterministicReplay(ReplayFailure::new(
            "unrecorded_command",
            Some(sequence),
            Some("end of recorded command stream".into()),
            Some(command.to_string()),
            "workflow produced a command absent from recorded history",
        )));
    }
    Ok(())
}

fn validate_terminal(
    history: &WorkflowHistory,
    commands: &[Value],
    sequence: u64,
    continuation_consumed: bool,
) -> Result<()> {
    let Some((recorded, expected)) =
        history
            .events()
            .iter()
            .rev()
            .find_map(|event| match event.event_type.as_str() {
                "WorkflowCompleted" => Some((event, "complete_workflow")),
                "WorkflowFailed" => Some((event, "fail_workflow")),
                "WorkflowContinuedAsNew" => Some((event, "continue_as_new")),
                _ => None,
            })
    else {
        return Ok(());
    };
    if expected == "continue_as_new" && continuation_consumed && commands.is_empty() {
        return Ok(());
    }
    let command = commands
        .iter()
        .find(|command| command["type"] == expected)
        .ok_or_else(|| {
            Error::NonDeterministicReplay(ReplayFailure::new(
                "workflow_terminal_mismatch",
                Some(sequence),
                Some(expected.into()),
                Some(format!("{commands:?}")),
                format!(
                    "workflow terminal decision differs from {}",
                    recorded.event_type
                ),
            ))
        })?;
    if expected == "complete_workflow" {
        let old = encode_avro_value(&decode_wire_avro_value(
            &recorded.payload["output"],
            DEFAULT_CODEC,
        )?)?;
        let new = encode_avro_value(&decode_wire_avro_value(&command["result"], DEFAULT_CODEC)?)?;
        if old != new {
            return Err(Error::NonDeterministicReplay(ReplayFailure::new(
                "workflow_result_mismatch",
                Some(sequence),
                Some(old.blob),
                Some(new.blob),
                "workflow completion differs from recorded output",
            )));
        }
    }
    Ok(())
}
