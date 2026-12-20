//! Atomic signal-with-start intake (durable-workflow/.github#222, server#1133).
//!
//! One request starts the workflow, or reuses its open run, and records one
//! signal on that run in a single Server transaction. Unlike
//! [`Client::start_workflow`] followed by [`Client::signal_workflow`], the run
//! cannot close in between. Every refusal is atomic: nothing is started,
//! signalled or reserved.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    generated_request_id, normalize_avro_arguments, path_segment, validate_request_id,
    validate_user_signal_name, with_request_id, AvroValue, Boundary, Client, Error,
    RequestProtocol, Result, WorkflowStartOptions,
};

/// The cluster capability that advertises
/// `POST /workflows/{workflow_id}/signal-with-start/{signal_name}`.
pub(crate) const SIGNAL_WITH_START_CAPABILITY: &str = "signal_with_start";

/// How a workflow start handles an open run for the same workflow ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum OpenRunPolicy {
    /// Signal the open run (`use-existing`, the default). Its input,
    /// deadlines and history are unchanged.
    #[default]
    UseExisting,
    /// Refuse an open run with `instance_already_started` (`fail`).
    Fail,
}

impl OpenRunPolicy {
    /// The `duplicate_policy` value sent to the Server.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UseExisting => "use-existing",
            Self::Fail => "fail",
        }
    }
}

/// What a closed current run means for the intake.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClosedRunPolicy {
    /// Refuse with `run_not_active` (the default). A closed run is never
    /// reopened.
    #[default]
    Reject,
    /// Start a fresh run after the closed one with this request's input and
    /// timeouts. The closed run keeps its outcome and history.
    StartNewRun,
}

impl ClosedRunPolicy {
    /// The `closed_run_policy` value sent to the Server.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reject => "reject",
            Self::StartNewRun => "start_new_run",
        }
    }
}

/// Options for [`Client::signal_with_start`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SignalWithStartOptions {
    /// Deadlines, timeout-cleanup allowance, memo and search attributes for a
    /// run the intake starts. A reused open run keeps its own. A start that
    /// reserves cleanup time is refused with
    /// [`Error::TimeoutCleanupNotSupported`] when no live worker on the task
    /// queue advertises timeout cleanup.
    pub start: WorkflowStartOptions,
    pub open_run_policy: OpenRunPolicy,
    pub closed_run_policy: ClosedRunPolicy,
    /// The signal's caller command key (1 to 255 Unicode characters). When
    /// `None`, one `sdk-rust-signal-with-start-<uuid>` key is generated per call.
    pub request_id: Option<String>,
    pub business_key: Option<String>,
}

impl SignalWithStartOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn start(mut self, start: WorkflowStartOptions) -> Self {
        self.start = start;
        self
    }

    pub fn open_run_policy(mut self, policy: OpenRunPolicy) -> Self {
        self.open_run_policy = policy;
        self
    }

    pub fn closed_run_policy(mut self, policy: ClosedRunPolicy) -> Self {
        self.closed_run_policy = policy;
        self
    }

    pub fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    pub fn business_key(mut self, business_key: impl Into<String>) -> Self {
        self.business_key = Some(business_key.into());
        self
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AtomicStart {
    workflow_type: String,
    task_queue: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    execution_timeout_seconds: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    run_timeout_seconds: u64,
    // Prepared commands written before 6.7.0 have neither field.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    memo: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    search_attributes: BTreeMap<String, Value>,
    // Prepared commands written before 6.8.0 have no allowance.
    #[serde(default, skip_serializing_if = "is_zero")]
    timeout_cleanup_seconds: u64,
    duplicate_policy: OpenRunPolicy,
    closed_run_policy: ClosedRunPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    business_key: Option<String>,
}

fn is_zero(seconds: &u64) -> bool {
    *seconds == 0
}

impl AtomicStart {
    pub(super) fn new(
        workflow_type: &str,
        task_queue: &str,
        options: &SignalWithStartOptions,
    ) -> Result<Self> {
        options.start.validate()?;
        Ok(Self {
            workflow_type: workflow_type.into(),
            task_queue: task_queue.into(),
            execution_timeout_seconds: options.start.execution_timeout_seconds,
            run_timeout_seconds: options.start.run_timeout_seconds,
            memo: options.start.memo.clone(),
            search_attributes: options.start.search_attributes.clone(),
            timeout_cleanup_seconds: options.start.timeout_cleanup_seconds,
            duplicate_policy: options.open_run_policy,
            closed_run_policy: options.closed_run_policy,
            business_key: options.business_key.clone(),
        })
    }

    #[cfg(feature = "payload-protection")]
    pub(super) fn validate(&self) -> Result<()> {
        WorkflowStartOptions {
            execution_timeout_seconds: self.execution_timeout_seconds,
            run_timeout_seconds: self.run_timeout_seconds,
            memo: self.memo.clone(),
            search_attributes: self.search_attributes.clone(),
            timeout_cleanup_seconds: self.timeout_cleanup_seconds,
        }
        .validate()
    }

    /// Turn a `timeout_cleanup_not_supported` refusal of this start into
    /// [`Error::TimeoutCleanupNotSupported`] when it reserved cleanup time.
    pub(super) fn refusal(&self, error: Error) -> Error {
        if self.timeout_cleanup_seconds == 0 {
            return error;
        }
        error.into_timeout_cleanup_refusal(&self.task_queue)
    }

    pub(super) fn body(&self, input: &Value, signal_input: &Value, request_id: &str) -> Value {
        let mut fields = json!(self);
        fields["input"] = input.clone();
        fields["signal_input"] = signal_input.clone();
        fields["request_id"] = json!(request_id);
        fields
    }
}

pub(super) fn atomic_signal_path(workflow_id: &str, signal_name: &str) -> Result<String> {
    validate_user_signal_name(signal_name)?;
    Ok(format!(
        "/workflows/{}/signal-with-start/{}",
        path_segment("workflow_id", workflow_id)?,
        path_segment("signal_name", signal_name)?,
    ))
}

impl Client {
    /// Start the workflow or reuse its open run, and signal it, in one Server
    /// transaction (native Server `capabilities.signal_with_start`).
    ///
    /// - No run: a new run starts with `input` and `options.start`; the
    ///   receipt's `start_outcome` is `started_new`.
    /// - An open run, including the newest run after continue-as-new: the
    ///   signal joins it and `start_outcome` is `returned_existing_active`.
    ///   [`OpenRunPolicy::Fail`] refuses it with `instance_already_started`.
    /// - A closed run: refused with `run_not_active` unless
    ///   [`ClosedRunPolicy::StartNewRun`], which starts a fresh run after it
    ///   (`closed_run_id` names the closed run).
    ///
    /// `workflow_type` must be the instance's type and `task_queue` the open
    /// run's queue. The receipt carries the signal's `command_id`,
    /// `command_sequence`, `run_id` and `outcome`, the start's
    /// `start_command_id`, `start_outcome` and `start_command_status`,
    /// `intake_group_id` and `request_id`. A retry with the same key, signal
    /// name, arguments and workflow type returns the original receipt with
    /// `retained: true`, even after the run closed or continued, and starts
    /// nothing.
    /// With payload protection, persist the output of `prepare_signal_with_start`
    /// and resend it with `send_prepared_command` to preserve both ciphertexts
    /// when recovering a request in another process.
    ///
    /// Before sending, the client checks discovery and returns
    /// [`Error::SignalWithStartUnavailable`] when the Server does not
    /// advertise the capability. Every Server refusal is an [`Error::Http`]
    /// whose body `reason` names the cause (for example `run_not_active`,
    /// `workflow_type_conflict`, `task_queue_conflict`, `unknown_signal`); see
    /// [`Error::signal_with_start_refusal`]. Nothing was written for any of
    /// them. An admitted signal is admitted once; effects it triggers still
    /// need their own idempotency.
    #[allow(clippy::too_many_arguments)]
    pub async fn signal_with_start<I: Serialize, S: Serialize>(
        &self,
        workflow_type: &str,
        task_queue: &str,
        workflow_id: &str,
        signal_name: &str,
        input: I,
        signal_input: S,
        options: SignalWithStartOptions,
    ) -> Result<Value> {
        #[cfg(feature = "payload-protection")]
        if self.protection_enabled() {
            let command = self
                .prepare_signal_with_start(
                    workflow_type,
                    task_queue,
                    workflow_id,
                    signal_name,
                    input,
                    signal_input,
                    options,
                )
                .await?;
            return self.send_prepared_command(&command).await;
        }
        let start = AtomicStart::new(workflow_type, task_queue, &options)?;
        let request_id = match &options.request_id {
            Some(request_id) => request_id.clone(),
            None => Self::generate_signal_with_start_request_id(),
        };
        validate_request_id(&request_id)?;
        let path = atomic_signal_path(workflow_id, signal_name)?;
        let input = normalize_avro_arguments(AvroValue::from_serialize(&input)?);
        let signal_input = normalize_avro_arguments(crate::encode_caller_arguments(
            &signal_input,
            "signal",
            signal_name,
        )?);
        let body = start.body(
            &self.encode_client_payload(&input, Boundary::WorkflowInput)?,
            &self.encode_client_payload(&signal_input, Boundary::SignalInput)?,
            &request_id,
        );
        self.require_signal_with_start().await?;
        let body = self.with_observability_context(body);
        let receipt = self
            .request_json(
                reqwest::Method::POST,
                &path,
                RequestProtocol::ControlPlane,
                Some(&body),
            )
            .await
            .map_err(|error| start.refusal(error).with_sent_request_id(&request_id))?;
        Ok(with_request_id(receipt, &request_id))
    }

    /// A fresh caller command key for one logical signal-with-start
    /// (`sdk-rust-signal-with-start-<uuid>`). Obtain it up front and pass it
    /// in [`SignalWithStartOptions::request_id`] so a transport failure does
    /// not lose the key needed for a safe retry.
    pub fn generate_signal_with_start_request_id() -> String {
        generated_request_id("signal-with-start")
    }

    /// Refuse a Server that does not advertise `signal_with_start`. Discovery
    /// runs until a Server advertises it; after that the client remembers it.
    pub(super) async fn require_signal_with_start(&self) -> Result<()> {
        if self.signal_with_start_supported.load(Ordering::SeqCst) {
            return Ok(());
        }
        let discovery = self.cluster_info().await?;
        if discovery["capabilities"][SIGNAL_WITH_START_CAPABILITY] != Value::Bool(true) {
            return Err(Error::SignalWithStartUnavailable);
        }
        self.signal_with_start_supported
            .store(true, Ordering::SeqCst);
        Ok(())
    }
}

impl Error {
    /// The Server's refusal reason when a signal-with-start intake was
    /// refused, such as `run_not_active`, `instance_already_started`,
    /// `workflow_type_conflict`, `task_queue_conflict`,
    /// `workflow_id_reserved_in_namespace`, `unknown_signal`,
    /// `invalid_signal_arguments` or `request_id_conflict`. Nothing was
    /// started, signalled or reserved. `None` for any other error.
    pub fn signal_with_start_refusal(&self) -> Option<String> {
        let body = self.refusal_body()?;
        if body["control_plane"]["operation"] != "signal_with_start" {
            return None;
        }
        body.get("reason")
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty())
            .map(str::to_string)
    }
}

#[cfg(test)]
mod tests;
