use super::*;
use crate::interceptors::CoreProgress;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const CONTROL_BUDGET: Duration = Duration::from_secs(5);
const MAX_REFRESH_PAGES: usize = 128;

#[derive(Clone, Copy)]
enum CooperativePollMode {
    Explicit,
    Managed { tracked: bool },
}

/// Native's 409 while a scoped child's close is not yet resolved (Server #1800).
fn scope_child_completion_pending(error: &Error) -> bool {
    matches!(error, Error::Http { status, body }
        if *status == reqwest::StatusCode::CONFLICT
            && body.contains("cancellation_scope_child_completion_not_established"))
}

pub(super) fn assert_cancellation_scope_replay_supported(
    events: &[HistoryEvent],
    allow_authoring: bool,
    allow_delivery: bool,
) -> Result<()> {
    if allow_delivery && !allow_authoring {
        return Err(Error::CancellationScopeExecutionUnavailable);
    }
    for event in events {
        let scope_marker = matches!(
            event.event_type.as_str(),
            "CancellationScopeRequested"
                | "ScopeCancellationRequested"
                | "CancellationScopeDeliveryPrepared"
                | "CancellationScopeDelivered"
                | "CancellationScopeRequestConflicted"
        );
        let scoped_membership = std::iter::once(&event.payload)
            .chain(
                ["activity", "timer", "child_workflow"]
                    .iter()
                    .filter_map(|name| event.payload.get(name)),
            )
            .any(|payload| {
                payload
                    .get("cancellation_scope_id")
                    .is_some_and(|scope| scope.as_str() != Some("root"))
            });
        if (scope_marker && !allow_delivery)
            || (!allow_authoring
                && (event.event_type == "CancellationScopeOpened" || scoped_membership))
        {
            return Err(Error::CancellationScopeExecutionUnavailable);
        }
    }
    Ok(())
}

/// A delivery acknowledgment bound to one workflow task and durable run.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CancellationDeliveryReceipt {
    pub task_id: String,
    pub run_id: String,
    pub delivery: CancellationDelivery,
}

/// Delivery either commits or parks the parent until canonical child cleanup.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancellationDeliveryReply {
    Delivered(CancellationDeliveryReceipt),
    /// The current claim is completed. Return to polling without publishing
    /// completion or failure. The awaited terminal event wakes a successor claim.
    ClaimReleased {
        task_id: String,
        run_id: String,
    },
}

/// Successful renewal of the exact workflow-task claim with optional observation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkflowTaskHeartbeat {
    pub task_id: String,
    pub workflow_task_attempt: u64,
    pub lease_owner: String,
    pub lease_expires_at: String,
    pub run_status: String,
    pub cancellation_request: Option<CancellationRequest>,
}

/// One actual protocol 1.20 claim and its original pending observation.
///
/// The claim is read-only. Observing a request does not deliver cancellation to
/// workflow code. Canonical history and a committed delivery are still required.
#[derive(Clone, Debug)]
pub struct CooperativeWorkflowTask {
    task: WorkflowTask,
    ordered_condition_claim: condition_input_order::Claim,
    cancellation_request: Option<CancellationRequest>,
    sticky_snapshot: Option<sticky_worker::StickySnapshot>,
    verified_payloads: runtime_payloads::VerifiedPayloads,
    tracked: Option<CooperativeTrackedClaim>,
}

#[derive(Clone, Debug)]
struct CooperativeTrackedClaim {
    snapshot: tracked_history::ClaimSnapshot,
    history: tracked_history::TrackedWorkflowTaskHistory,
}

/// The commands a turn authored before a scope opening or a scope delivery,
/// committed under the claim through the `checkpoint` route (Server #1800)
/// before the opening or delivery. Without it, the turn would complete
/// without the opening, and a prefix that wakes nothing (a side effect, a
/// marker, a memo) would leave the run waiting.
struct ScopePrefix<'a> {
    start: u64,
    boundary: u64,
    commands: &'a [Value],
}

impl<'a> ScopePrefix<'a> {
    fn before_boundary(decision: &'a WorkflowTaskDecision) -> Option<Self> {
        let boundary = decision
            .cancellation_scope_opening
            .as_ref()
            .map(|opening| opening.sequence)
            .or_else(|| {
                decision
                    .cancellation_scope_delivery
                    .as_ref()
                    .map(|delivery| delivery.boundary.sequence)
            })?;
        let commands = &decision.commands;
        if commands.is_empty()
            || commands.len() > 100
            || decision.condition_resolution_confirmation.is_some()
            || !decision.message_stream_cursors.is_empty()
            || !decision.message_stream_waits.is_empty()
            || !commands.iter().all(scope_prefix_command)
        {
            return None;
        }
        let start = boundary
            .checked_sub(commands.len() as u64)
            .filter(|start| *start > 0)?;
        Some(Self {
            start,
            boundary,
            commands,
        })
    }

    /// Checkpoint the prefix, then read the claim's history with it.
    async fn checkpoint(
        &self,
        client: &Client,
        task: &mut WorkflowTask,
        tracked: Option<&CooperativeTrackedClaim>,
    ) -> Result<Option<tracked_history::TrackedWorkflowTaskHistory>> {
        let (owner, run_id) = cancellation_claim(task)?;
        let (owner, run_id) = (owner.to_owned(), run_id.to_owned());
        let checkpoint_id = format!("rust-scope-prefix-{}", self.start);
        let body = json!({
            "checkpoint_id":checkpoint_id, "start_sequence":self.start,
            "lease_owner":owner, "workflow_task_attempt":task.workflow_task_attempt,
            "commands":self.commands,
        });
        let path = format!(
            "/worker/workflow-tasks/{}/cancellation-scopes/checkpoint",
            percent_encode_path_segment(&task.task_id)
        );
        let receipt = tokio::time::timeout(CONTROL_BUDGET, async {
            let send = || {
                client.request_json::<Value, _>(
                    reqwest::Method::POST,
                    &path,
                    RequestProtocol::Worker("1.20"),
                    Some(&body),
                )
            };
            match send().await {
                Err(error) if worker_operation_is_retryable(&error) => send().await,
                result => result,
            }
        })
        .await
        .map_err(|_| Error::Timeout)??;
        if receipt["checkpointed"] != true
            || receipt["duplicate"].as_bool().is_none()
            || receipt.get("reason") != Some(&Value::Null)
            || receipt["task_id"] != task.task_id
            || receipt["workflow_run_id"] != run_id
            || receipt["workflow_task_attempt"] != task.workflow_task_attempt
            || receipt["lease_owner"] != owner
            || receipt["checkpoint_id"] != checkpoint_id
            || receipt["start_sequence"] != self.start
            || receipt["next_sequence"] != self.boundary
            || !receipt["fingerprint"].is_string()
            || !receipt["created_task_ids"].is_array()
        {
            return Err(invalid(
                "checkpoint did not commit the turn's commands before the scope boundary",
            ));
        }
        let tracked_history = match tracked {
            Some(tracked) => {
                let token = text(&receipt, "history_refresh_page_token")?;
                let history = client
                    .refresh_tracked_workflow_task_history(&tracked.snapshot, token)
                    .await?;
                task.history_events = history.events.clone();
                Some(history)
            }
            None => {
                // The legacy start token reads a fresh view under the lease.
                task.history_events.clear();
                task.next_history_page_token = Some("MA==".into());
                client.load_claim_task_history(task).await?;
                None
            }
        };
        for sequence in self.start..self.boundary {
            if !task
                .history_events
                .iter()
                .any(|event| event.payload["sequence"] == sequence)
            {
                return Err(invalid(
                    "checkpoint history omitted a command of the turn's prefix",
                ));
            }
        }
        Ok(tracked_history)
    }
}

/// Commands the checkpoint route commits under a retained claim: not a
/// terminal command, a wait, a local report, a selection cancellation, a
/// scope request, a child start turn or an external signal, which belong to
/// the task's completion.
fn scope_prefix_command(command: &Value) -> bool {
    let kind = command["type"].as_str().unwrap_or_default();
    !matches!(
        kind,
        "" | "record_local_activity"
            | "open_condition_wait"
            | "open_signal_wait"
            | "complete_workflow"
            | "fail_workflow"
            | "continue_as_new"
            | "cancel_selection_operation"
            | "signal_external_workflow"
            | cancellation_scope_capability::REQUEST_COMMAND
    ) && !(kind == "start_child_workflow" && command["await"] == "started")
}

struct StagedScopePrefix<'a> {
    start: u64,
    boundary: u64,
    commands: &'a [Value],
}

impl<'a> StagedScopePrefix<'a> {
    fn before_boundary(
        decision: &'a WorkflowTaskDecision,
        tracked: &CooperativeTrackedClaim,
    ) -> Option<Self> {
        let boundary = decision
            .cancellation_scope_opening
            .as_ref()
            .map(|opening| opening.sequence)
            .or_else(|| {
                decision
                    .cancellation_scope_delivery
                    .as_ref()
                    .map(|delivery| delivery.boundary.sequence)
            })?;
        let commands = &decision.commands;
        let frozen = tracked.history.staged_patch_state.as_ref()?;
        if commands.is_empty()
            || commands.len() > 100
            || decision.condition_resolution_confirmation.is_some()
            || !decision.message_stream_cursors.is_empty()
            || !decision.message_stream_waits.is_empty()
            || commands.iter().any(|command| {
                let readiness = command["change_id"]
                    .as_str()
                    .and_then(|id| frozen.states.get(id));
                command["type"] != "record_version_marker"
                    || command["min_supported"] != -1
                    || command["max_supported"] != 1
                    || !matches!(
                        (readiness, command["version"].as_i64()),
                        (Some(tracked_history::StagedPatchReadiness::Active), Some(1))
                            | (
                                Some(tracked_history::StagedPatchReadiness::Inactive),
                                Some(-1)
                            )
                    )
            })
        {
            return None;
        }
        let start = boundary
            .checked_sub(commands.len() as u64)
            .filter(|start| *start > 0)?;
        Some(Self {
            start,
            boundary,
            commands,
        })
    }

    async fn checkpoint(
        &self,
        client: &Client,
        task: &WorkflowTask,
        tracked: &CooperativeTrackedClaim,
    ) -> Result<tracked_history::TrackedWorkflowTaskHistory> {
        let (owner, run_id) = cancellation_claim(task)?;
        let checkpoint_id = format!("rust-version-prefix-{}", self.start);
        let sorted: Vec<BTreeMap<&str, &Value>> = self
            .commands
            .iter()
            .map(|command| {
                command
                    .as_object()
                    .expect("version marker is an object")
                    .iter()
                    .map(|(key, value)| (key.as_str(), value))
                    .collect()
            })
            .collect();
        let fingerprint = format!("{:x}", Sha256::digest(serde_json::to_vec(&sorted)?));
        let body = json!({
            "checkpoint_id":checkpoint_id, "start_sequence":self.start,
            "lease_owner":owner, "workflow_task_attempt":task.workflow_task_attempt,
            "commands":self.commands,
        });
        let path = format!(
            "/worker/workflow-tasks/{}/cancellation-scopes/checkpoint",
            percent_encode_path_segment(&task.task_id)
        );
        tokio::time::timeout(CONTROL_BUDGET, async {
            let send = || {
                client.request_json::<Value, _>(
                    reqwest::Method::POST,
                    &path,
                    RequestProtocol::Worker(tracked_history::WORKER_PROTOCOL),
                    Some(&body),
                )
            };
            let receipt = match send().await {
                Err(error) if worker_operation_is_retryable(&error) => send().await?,
                result => result?,
            };
            if receipt["checkpointed"] != true
                || receipt["duplicate"].as_bool().is_none()
                || receipt.get("reason") != Some(&Value::Null)
                || receipt["task_id"] != task.task_id
                || receipt["workflow_run_id"] != run_id
                || receipt["workflow_task_attempt"] != task.workflow_task_attempt
                || receipt["lease_owner"] != owner
                || receipt["checkpoint_id"] != checkpoint_id
                || receipt["start_sequence"] != self.start
                || receipt["next_sequence"] != self.boundary
                || receipt["fingerprint"] != fingerprint
                || receipt["created_task_ids"] != json!([])
            {
                return Err(invalid(
                    "checkpoint did not prove the original version marker prefix",
                ));
            }
            let token = text(&receipt, "history_refresh_page_token")?;
            let history = client
                .refresh_tracked_workflow_task_history(&tracked.snapshot, token)
                .await?;
            let appended = history
                .events
                .get(tracked.history.events.len()..)
                .unwrap_or_default();
            for (index, command) in self.commands.iter().enumerate() {
                let sequence = self.start + index as u64;
                if !appended.iter().any(|event| {
                    event.event_type == "VersionMarkerRecorded"
                        && event.payload["sequence"] == sequence
                        && event.payload["staged_workflow_patch"] == true
                        && ["change_id", "version", "min_supported", "max_supported"]
                            .iter()
                            .all(|key| event.payload[*key] == command[*key])
                }) {
                    return Err(invalid(
                        "checkpoint history omitted the original version marker",
                    ));
                }
            }
            Ok(history)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}

impl CooperativeTrackedClaim {
    fn advance(
        &mut self,
        refreshed: tracked_history::TrackedWorkflowTaskHistory,
        declared: &BTreeSet<String>,
        flag_reader: bool,
    ) -> Result<workflow_turn_replay::Replay> {
        if refreshed.events.len() < self.history.events.len()
            || refreshed
                .events
                .iter()
                .zip(&self.history.events)
                .any(|(new, old)| {
                    new.event_type != old.event_type
                        || new.raw != old.raw
                        || (new.payload != old.payload
                            && !gained_late_signal_sequence(old, new, &refreshed.events))
                })
            || refreshed.turns != self.history.turns
            || self.history.applications.iter().any(|input| {
                refreshed
                    .applications
                    .binary_search_by_key(&input.history_sequence, |row| row.history_sequence)
                    .ok()
                    .is_none_or(|index| refreshed.applications[index] != *input)
            })
            || refreshed.applications.iter().any(|input| {
                input.turn_sequence != self.history.current_turn.turn_sequence
                    && self
                        .history
                        .applications
                        .binary_search_by_key(&input.history_sequence, |row| row.history_sequence)
                        .is_err()
            })
        {
            return Err(invalid(
                "retained checkpoint changed the verified workflow history",
            ));
        }
        let replay = workflow_turn_replay::Replay::from_claim(&refreshed, declared, flag_reader)?;
        self.history = refreshed;
        Ok(replay)
    }
}

/// Whether a refreshed `SignalReceived` differs from the retained copy only
/// by the `workflow_sequence` the Server adds once the claim's view holds the
/// signal's application (Server #1878,
/// `docs/contracts/signal-received-late-sequence.md`). The stored event never
/// changes, so any other difference is still a changed history. Where the
/// refreshed history holds the applying `SignalApplied` or
/// `ConditionWaitSatisfied`, the added value must equal its `sequence`.
fn gained_late_signal_sequence(
    retained: &HistoryEvent,
    refreshed: &HistoryEvent,
    history: &[HistoryEvent],
) -> bool {
    let (Some(earlier), Some(later)) =
        (retained.payload.as_object(), refreshed.payload.as_object())
    else {
        return false;
    };
    let Some(sequence) = later
        .get("workflow_sequence")
        .and_then(Value::as_u64)
        .filter(|sequence| *sequence > 0)
    else {
        return false;
    };
    let Some(signal) = tracked_history::signal_id(refreshed) else {
        return false;
    };
    retained.event_type == "SignalReceived"
        && refreshed.event_type == "SignalReceived"
        && !earlier.contains_key("workflow_sequence")
        && later.len() == earlier.len() + 1
        && earlier
            .iter()
            .all(|(name, value)| later.get(name) == Some(value))
        && !history.iter().any(|event| {
            matches!(
                event.event_type.as_str(),
                "SignalApplied" | "ConditionWaitSatisfied"
            ) && tracked_history::signal_id(event) == Some(signal)
                && event
                    .payload
                    .get("sequence")
                    .and_then(Value::as_u64)
                    .is_some_and(|applied| applied != sequence)
        })
}

impl CooperativeWorkflowTask {
    pub fn task(&self) -> &WorkflowTask {
        &self.task
    }

    pub fn cancellation_request(&self) -> Option<&CancellationRequest> {
        self.cancellation_request.as_ref()
    }

    /// Renew this exact claim and retain the first observation's identity/token.
    ///
    /// A refused or malformed renewal leaves the claim and observation intact.
    pub async fn heartbeat(&mut self, client: &Client) -> Result<WorkflowTaskHeartbeat> {
        let receipt = client
            .heartbeat_workflow_task(&self.task, self.cancellation_request.as_ref())
            .await?;
        self.cancellation_request = receipt.cancellation_request.clone();
        Ok(receipt)
    }
}

/// An explicit cooperative poll, including ordinary idle and stop outcomes.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CooperativeWorkflowTaskPoll {
    pub task: Option<CooperativeWorkflowTask>,
    pub outcome: WorkerPollOutcome,
    pub protocol_version: Option<String>,
    pub server_capabilities: Option<Value>,
}

/// Optional reason and runtime-owned cleanup limit for a cooperative request.
#[derive(Clone, Debug, Default, Serialize)]
#[non_exhaustive]
pub struct CooperativeCancellationOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cleanup_timeout_seconds: Option<u64>,
}

impl CooperativeCancellationOptions {
    /// No reason, and the Server's default cleanup limit.
    pub fn new() -> Self {
        Self::default()
    }

    /// The reason recorded with the request.
    pub fn reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    /// How long, in seconds, the cancelled work may run its cleanup.
    pub fn cleanup_timeout_seconds(mut self, seconds: u64) -> Self {
        self.cleanup_timeout_seconds = Some(seconds);
        self
    }
}

/// The Server's original request identity and immutable cleanup deadline.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CancellationRequest {
    pub request_id: String,
    pub requested_at: String,
    pub cleanup_deadline_at: String,
    pub history_refresh_page_token: Option<String>,
    pub context: Option<CancellationContext>,
}

/// Acknowledgment of a request targeting the current durable run.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkflowCancellationRequest {
    pub workflow_id: String,
    pub run_id: String,
    pub duplicate: bool,
    pub cancellation_request: CancellationRequest,
}

/// Cancellation delivered at its committed authored call, with original identity.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("workflow cancellation {request_id} was requested", request_id = .request.request_id)]
#[non_exhaustive]
pub struct CooperativeCancellationRequested {
    pub request: CancellationRequest,
    pub delivery: CancellationDelivery,
}

/// A workflow-local cleanup scope. Dropping it restores cancellation checks.
///
/// This does not renew or extend the Server's original cleanup deadline.
#[derive(Debug)]
pub struct CancellationShield {
    state: Arc<Mutex<WorkflowState>>,
}

impl Drop for CancellationShield {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.lock() {
            state.cancellation_shield_depth = state.cancellation_shield_depth.saturating_sub(1);
        }
    }
}

fn invalid(detail: impl Into<String>) -> Error {
    Error::InvalidCooperativeCancellation(detail.into())
}

fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| invalid(format!("{field} must be a non-empty string")))
}

impl CancellationRequest {
    /// A request with no history page token or authority context.
    pub fn new(
        request_id: impl Into<String>,
        requested_at: impl Into<String>,
        cleanup_deadline_at: impl Into<String>,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            requested_at: requested_at.into(),
            cleanup_deadline_at: cleanup_deadline_at.into(),
            history_refresh_page_token: None,
            context: None,
        }
    }

    /// Why this request was delivered, derived from its canonical context.
    ///
    /// An observation without a canonical context is an ordinary request.
    /// Both causes arrive through [`Error::CooperativeCancellationRequested`].
    pub fn cause(&self) -> CancellationCause {
        self.context
            .as_ref()
            .map_or(CancellationCause::Requested, CancellationContext::cause)
    }

    pub(super) fn preserve_observation(&self, current: &Self) -> Result<Self> {
        self.validate_observation()?;
        current.validate_observation()?;
        if self.request_id != current.request_id
            || wire_time::parse_instant(&self.requested_at).unwrap()
                != wire_time::parse_instant(&current.requested_at).unwrap()
            || wire_time::parse_instant(&self.cleanup_deadline_at).unwrap()
                != wire_time::parse_instant(&current.cleanup_deadline_at).unwrap()
        {
            return Err(invalid(
                "observation changed the original request or cleanup deadline",
            ));
        }
        Ok(self.clone())
    }

    pub(super) fn validate_observation(&self) -> Result<()> {
        Self::from_observation(&json!({
            "request_id":self.request_id, "requested_at":self.requested_at,
            "cleanup_deadline_at":self.cleanup_deadline_at,
            "history_refresh_page_token":self.history_refresh_page_token,
        }))
        .map(|_| ())
    }

    pub(crate) fn from_observation(value: &Value) -> Result<Self> {
        let requested_at = text(value, "requested_at")?;
        let cleanup_deadline_at = text(value, "cleanup_deadline_at")?;
        let requested = wire_time::parse_instant(requested_at)
            .ok_or_else(|| invalid("requested_at must be a timestamp with a timezone"))?;
        let deadline = wire_time::parse_instant(cleanup_deadline_at)
            .ok_or_else(|| invalid("cleanup_deadline_at must be a timestamp with a timezone"))?;
        if deadline <= requested {
            return Err(invalid("cleanup deadline must follow the original request"));
        }
        Ok(Self {
            request_id: text(value, "request_id")?.to_owned(),
            requested_at: requested_at.to_owned(),
            cleanup_deadline_at: cleanup_deadline_at.to_owned(),
            history_refresh_page_token: Some(text(value, "history_refresh_page_token")?.to_owned()),
            context: None,
        })
    }
}

const REQUEST_EVENT: &str = "CooperativeCancellationRequested";
const DELIVERY_EVENT: &str = "CooperativeCancellationDelivered";
const MAX_SEQUENCE: u64 = i64::MAX as u64;

/// The authored durable call where canonical cancellation is delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CancellationCallKind {
    Activity,
    LocalActivity,
    Timer,
    Condition,
    Signal,
    Child,
    Parallel,
    SelectionHandle,
    ServiceOperation,
}

/// One committed delivery marker, bound to the original cancellation request.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CancellationDelivery {
    pub request_id: String,
    pub sequence: u64,
    pub call_kind: CancellationCallKind,
    pub sequence_span: u64,
    pub operation_sequence: Option<u64>,
    pub operation_sequence_span: u64,
}

fn positive(value: &Value, field: &str, maximum: u64) -> Result<u64> {
    value
        .as_u64()
        .filter(|number| (1..=maximum).contains(number))
        .ok_or_else(|| {
            invalid(format!(
                "{field} must be a positive integer within {maximum}"
            ))
        })
}

impl CancellationDelivery {
    pub(crate) fn from_payload(value: &Value) -> Result<Self> {
        let sequence = positive(&value["sequence"], "sequence", MAX_SEQUENCE)?;
        let call_kind: CancellationCallKind = serde_json::from_value(value["call_kind"].clone())
            .map_err(|_| invalid("delivery must name a supported durable call kind"))?;
        let span = positive(
            value.get("sequence_span").unwrap_or(&json!(1)),
            "sequence_span",
            1000,
        )?;
        let operation_span = positive(
            value.get("operation_sequence_span").unwrap_or(&json!(1)),
            "operation_sequence_span",
            1000,
        )?;
        let operation = value
            .get("operation_sequence")
            .filter(|value| !value.is_null());
        if (call_kind != CancellationCallKind::Parallel && span != 1)
            || sequence > MAX_SEQUENCE - span
        {
            return Err(invalid(
                "delivery call span is invalid or overflows the portable sequence range",
            ));
        }
        let operation_sequence = if call_kind == CancellationCallKind::SelectionHandle {
            let base = positive(
                operation.unwrap_or(&Value::Null),
                "operation_sequence",
                MAX_SEQUENCE,
            )?;
            if base >= sequence || operation_span > sequence - base {
                return Err(invalid(
                    "selection handle must name a complete earlier operation range",
                ));
            }
            Some(base)
        } else {
            if operation.is_some() || operation_span != 1 {
                return Err(invalid(
                    "only selection handles may name an operation range",
                ));
            }
            None
        };
        Ok(Self {
            request_id: text(value, "workflow_command_id")?.to_owned(),
            sequence,
            call_kind,
            sequence_span: span,
            operation_sequence,
            operation_sequence_span: operation_span,
        })
    }

    fn range(&self) -> (u64, u64) {
        self.operation_sequence
            .map_or((self.sequence, self.sequence_span), |base| {
                (base, self.operation_sequence_span)
            })
    }

    /// Whether a sequence belongs to the canonical interrupted operation range.
    pub fn interrupts(&self, sequence: u64) -> bool {
        let (base, span) = self.range();
        sequence >= base && sequence - base < span
    }
}

/// Validated canonical cancellation state for one workflow run.
///
/// An observation identifies a request. Only its committed delivery marker
/// authorizes interruption at an authored call. Earlier results retain priority.
#[derive(Clone, Debug)]
pub struct CancellationHistory {
    pub request: Option<CancellationRequest>,
    pub delivery: Option<CancellationDelivery>,
    pub request_index: usize,
    pub delivery_index: Option<usize>,
    resolved_before_request: BTreeSet<u64>,
    latest_condition_sequences_before_request: BTreeMap<u64, u64>,
    failed_before_request: BTreeSet<u64>,
    selected_before_request: BTreeSet<(u64, u64)>,
}

impl CancellationHistory {
    pub(super) fn bind_commands(
        &self,
        mut commands: Vec<RecordedCommand>,
    ) -> Result<Vec<RecordedCommand>> {
        let Some(delivery) = &self.delivery else {
            return Ok(commands);
        };
        if delivery.call_kind == CancellationCallKind::Parallel {
            let index = commands.partition_point(|command| command.sequence() < delivery.sequence);
            let end = commands.partition_point(|command| {
                command.sequence() < delivery.sequence + delivery.sequence_span
            });
            if commands.get(index).map(RecordedCommand::sequence) != Some(delivery.sequence) {
                let previous = index
                    .checked_sub(1)
                    .map_or(0, |index| commands[index].sequence());
                if previous.checked_add(1) != Some(delivery.sequence) {
                    return Err(invalid_recorded_history(
                        "cooperative_cancellation_call_mismatch",
                        delivery.sequence,
                        "next authored parallel group",
                        "missing earlier call",
                        "parallel cancellation marker skips an unrecorded authored command",
                    ));
                }
            }
            let original = commands.drain(index..end).collect();
            commands.insert(
                index,
                RecordedCommand::CancellationGroup {
                    sequence: delivery.sequence,
                    span: delivery.sequence_span,
                    original,
                },
            );
            // Physical condition reopens retain the group's authored identity
            // but can lie beyond its original sequence span. Bind unresolved
            // reopens as well, so replay consumes the latest wait at delivery.
            for command in &mut commands[index + 1..] {
                let RecordedCommand::ConditionWait {
                    sequence,
                    parallel_group_path: Some(path),
                    ..
                } = command
                else {
                    continue;
                };
                if self.resolved_before_request.contains(sequence)
                    || !path.first().is_some_and(|group| {
                        group.parallel_group_base_sequence == delivery.sequence
                            && group.parallel_group_size as u64 == delivery.sequence_span
                    })
                {
                    continue;
                }
                *command = RecordedCommand::CancellationBoundary {
                    sequence: *sequence,
                    call_kind: CancellationCallKind::Condition,
                    original: Some(Box::new(command.clone())),
                };
            }
            return Ok(commands);
        }
        if !matches!(
            delivery.call_kind,
            CancellationCallKind::Activity
                | CancellationCallKind::Timer
                | CancellationCallKind::Condition
                | CancellationCallKind::Signal
                | CancellationCallKind::Child
                | CancellationCallKind::SelectionHandle
                | CancellationCallKind::ServiceOperation
        ) {
            return Ok(commands);
        }
        let index = commands.partition_point(|command| command.sequence() < delivery.sequence);
        let original = if commands
            .get(index)
            .is_some_and(|command| command.sequence() == delivery.sequence)
        {
            Some(Box::new(commands.remove(index)))
        } else {
            let previous = index
                .checked_sub(1)
                .map_or(0, |index| commands[index].sequence());
            if previous.checked_add(1) != Some(delivery.sequence) {
                return Err(invalid_recorded_history(
                    "cooperative_cancellation_call_mismatch",
                    delivery.sequence,
                    "next authored durable call",
                    "missing earlier call",
                    "cancellation marker skips an unrecorded authored command",
                ));
            }
            None
        };
        commands.insert(
            index,
            RecordedCommand::CancellationBoundary {
                sequence: delivery.sequence,
                call_kind: delivery.call_kind,
                original,
            },
        );
        Ok(commands)
    }

    /// Read canonical markers without replacing original request identity.
    pub fn from_events(
        events: &[HistoryEvent],
        run_id: &str,
        observation: Option<&CancellationRequest>,
    ) -> Result<Self> {
        Self::read(events, run_id, observation).map_err(|error| {
            invalid_recorded_history(
                "cooperative_cancellation_history_invalid",
                0,
                "one canonical request and matching authored delivery",
                "invalid cancellation history",
                &error.to_string(),
            )
        })
    }

    fn read(
        events: &[HistoryEvent],
        run_id: &str,
        observation: Option<&CancellationRequest>,
    ) -> Result<Self> {
        if let Some(observed) = observation {
            let requested = wire_time::parse_instant(&observed.requested_at)
                .ok_or_else(|| invalid("observed request timestamp is invalid"))?;
            let deadline = wire_time::parse_instant(&observed.cleanup_deadline_at)
                .ok_or_else(|| invalid("observed cleanup deadline is invalid"))?;
            if observed.request_id.trim().is_empty()
                || deadline <= requested
                || observed
                    .history_refresh_page_token
                    .as_ref()
                    .is_some_and(|token| token.trim().is_empty())
            {
                return Err(invalid(
                    "observed request identity, deadline or history token is invalid",
                ));
            }
        }
        let mut state = Self {
            request: observation.cloned().map(|mut request| {
                request.context = None;
                request
            }),
            delivery: None,
            request_index: events.len(),
            delivery_index: None,
            resolved_before_request: BTreeSet::new(),
            latest_condition_sequences_before_request: BTreeMap::new(),
            failed_before_request: BTreeSet::new(),
            selected_before_request: BTreeSet::new(),
        };
        let mut saw_request = false;
        for (index, event) in events.iter().enumerate() {
            if !matches!(event.event_type.as_str(), REQUEST_EVENT | DELIVERY_EVENT) {
                continue;
            }
            let request_id = text(&event.payload, "workflow_command_id")?;
            let event_run = text(&event.payload, "workflow_run_id")?;
            if event
                .raw
                .get("workflow_command_id")
                .is_some_and(|value| value.as_str() != Some(request_id))
                || (!run_id.is_empty() && event_run != run_id)
            {
                return Err(invalid(
                    "canonical event does not match its request or workflow run",
                ));
            }
            if event.event_type == REQUEST_EVENT {
                if saw_request || state.delivery.is_some() {
                    return Err(invalid("history must contain one request before delivery"));
                }
                let recorded_at = event
                    .raw
                    .get("recorded_at")
                    .or_else(|| event.raw.get("timestamp"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid("canonical request lacks its recorded timestamp"))?;
                let requested = wire_time::parse_instant(recorded_at)
                    .ok_or_else(|| invalid("canonical request timestamp is invalid"))?;
                let deadline_text = text(&event.payload, "cleanup_deadline_at")?;
                let deadline = wire_time::parse_instant(deadline_text)
                    .ok_or_else(|| invalid("canonical cleanup deadline is invalid"))?;
                let context = event
                    .payload
                    .get("cancellation")
                    .map(CancellationContext::from_value)
                    .transpose()?;
                if let Some(context) = &context {
                    let local = context.lineage().last().unwrap();
                    if context.request_id() != request_id
                        || local.workflow_run_id() != event_run
                        || event
                            .payload
                            .get("workflow_instance_id")
                            .is_some_and(|instance| {
                                instance.as_str() != Some(local.workflow_instance_id())
                            })
                        || context.deadline_instant() != deadline
                        || context.requested_instant() > requested
                        || event
                            .payload
                            .get("reason")
                            .is_some_and(|reason| match reason {
                                Value::Null => context.reason().is_some(),
                                Value::String(reason) => Some(reason.as_str()) != context.reason(),
                                _ => true,
                            })
                    {
                        return Err(invalid(
                            "canonical cancellation context does not match its request event",
                        ));
                    }
                } else if deadline <= requested {
                    return Err(invalid(
                        "canonical cleanup deadline must follow the request",
                    ));
                }
                if let Some(observed) = observation {
                    let observed_deadline = wire_time::parse_instant(&observed.cleanup_deadline_at)
                        .ok_or_else(|| invalid("observed cleanup deadline is invalid"))?;
                    if observed.request_id != request_id || observed_deadline != deadline {
                        return Err(invalid(
                            "observation changes the original request or cleanup deadline",
                        ));
                    }
                }
                if context.is_some() || observation.is_none() {
                    state.request = Some(CancellationRequest {
                        request_id: request_id.to_owned(),
                        requested_at: context.as_ref().map_or_else(
                            || recorded_at.to_owned(),
                            |context| wire_time::format_micros(context.requested_instant()),
                        ),
                        cleanup_deadline_at: deadline_text.to_owned(),
                        history_refresh_page_token: observation
                            .and_then(|request| request.history_refresh_page_token.clone()),
                        context,
                    });
                }
                state.request_index = index;
                saw_request = true;
            } else {
                if !saw_request || state.delivery.is_some() {
                    return Err(invalid(
                        "delivery requires one earlier request and one marker",
                    ));
                }
                let delivery = CancellationDelivery::from_payload(&event.payload)?;
                if state
                    .request
                    .as_ref()
                    .map(|request| request.request_id.as_str())
                    != Some(delivery.request_id.as_str())
                {
                    return Err(invalid("delivery names a different original request"));
                }
                if let Some(snapshot) = event.payload.get("cancellation") {
                    let context = CancellationContext::from_value(snapshot)?;
                    if state
                        .request
                        .as_ref()
                        .and_then(|request| request.context.as_ref())
                        != Some(&context)
                    {
                        return Err(invalid(
                            "delivery changes the canonical cancellation context",
                        ));
                    }
                }
                state.delivery = Some(delivery);
                state.delivery_index = Some(index);
            }
        }
        if state.request.is_none() {
            return Ok(state);
        }
        let mut condition_occurrences = BTreeMap::new();
        for event in &events[..state.request_index] {
            if matches!(
                event.event_type.as_str(),
                "SelectionResolved" | "SelectionOperationCancelled"
            ) {
                let (base_field, span_field) = if event.event_type == "SelectionResolved" {
                    ("selection_group_base_sequence", "selection_group_size")
                } else {
                    ("member_base_sequence", "member_size")
                };
                if let (Ok(base), Ok(span)) = (
                    positive(&event.payload[base_field], base_field, MAX_SEQUENCE),
                    positive(&event.payload[span_field], span_field, 1000),
                ) {
                    if base <= MAX_SEQUENCE - span {
                        if event.event_type == "SelectionResolved" {
                            state.selected_before_request.insert((base, span));
                        } else {
                            state.resolved_before_request.extend(base..base + span);
                        }
                    }
                }
            }
            let Ok(sequence) = positive(&event.payload["sequence"], "sequence", MAX_SEQUENCE)
            else {
                continue;
            };
            // Groups deliver at their original authored span. Scalar condition
            // delivery already names the pending physical sequence directly.
            if event.event_type == "ConditionWaitOpened"
                && (event.payload["parallel_group_id"].is_string()
                    || event.payload["parallel_group_path"]
                        .as_array()
                        .is_some_and(|path| !path.is_empty()))
            {
                if let Some(occurrence) = event.payload["condition_wait_occurrence_id"].as_str() {
                    let authored = *condition_occurrences.entry(occurrence).or_insert(sequence);
                    state
                        .latest_condition_sequences_before_request
                        .insert(authored, sequence);
                }
            }
            if matches!(
                event.event_type.as_str(),
                "ActivityCompleted"
                    | "ActivityFailed"
                    | "ActivityCancelled"
                    | "ActivityTimedOut"
                    | "TimerFired"
                    | "TimerCancelled"
                    | "ConditionWaitSatisfied"
                    | "ConditionWaitTimedOut"
                    | "SignalApplied"
                    | "ChildRunCompleted"
                    | "ChildRunFailed"
                    | "ChildRunCancelled"
                    | "ChildRunTerminated"
                    | "ServiceCallCompleted"
                    | "ServiceCallFailed"
                    | "ServiceCallCancelled"
            ) {
                state.resolved_before_request.insert(sequence);
                if matches!(
                    event.event_type.as_str(),
                    "ActivityFailed"
                        | "ActivityCancelled"
                        | "ActivityTimedOut"
                        | "ChildRunFailed"
                        | "ChildRunCancelled"
                        | "ChildRunTerminated"
                        | "ServiceCallFailed"
                        | "ServiceCallCancelled"
                ) {
                    state.failed_before_request.insert(sequence);
                }
            }
        }
        if let Some(delivery) = &state.delivery {
            let (base, span) = delivery.range();
            if !state.range_eligible(base, span) {
                return Err(invalid(
                    "delivery cannot replace an earlier committed result",
                ));
            }
        }
        Ok(state)
    }

    fn range_eligible(&self, sequence: u64, span: u64) -> bool {
        (1..=1000).contains(&span)
            && sequence > 0
            && sequence <= MAX_SEQUENCE - span
            && !(sequence..sequence + span).all(|sequence| {
                let latest = self
                    .latest_condition_sequences_before_request
                    .get(&sequence)
                    .unwrap_or(&sequence);
                self.resolved_before_request.contains(latest)
            })
            && !(sequence..sequence + span)
                .any(|sequence| self.failed_before_request.contains(&sequence))
            && !self.selected_before_request.contains(&(sequence, span))
    }

    /// Whether an unresolved authored call may deliver the pending request.
    pub fn eligible(&self, sequence: u64, span: u64) -> bool {
        self.request.is_some() && self.delivery.is_none() && self.range_eligible(sequence, span)
    }
}

impl WorkflowState {
    fn next_cancellation_sequence(&self) -> Result<u64> {
        self.recorded_commands.get(self.command_cursor).map_or_else(
            || {
                self.max_recorded_sequence()
                    .checked_add(self.commands.len() as u64)
                    .and_then(|sequence| sequence.checked_add(1))
                    .filter(|sequence| *sequence < MAX_SEQUENCE)
                    .ok_or_else(|| invalid("authored cancellation sequence overflowed"))
            },
            |command| Ok(command.sequence()),
        )
    }

    pub(super) fn prepare_cancellation_delivery(
        &mut self,
        delivery: CancellationDelivery,
    ) -> Result<bool> {
        if !self.cancellation_delivery_enabled || self.cancellation_shield_depth > 0 {
            return Ok(false);
        }
        self.assert_root_cancellation_membership()?;
        if self.cancellation_delivery_intent.is_some() {
            self.matched_recorded_pending = true;
            return Ok(true);
        }
        let (base, span) = delivery.range();
        if !self.cancellation_history.eligible(base, span) {
            return Ok(false);
        }
        let payload = json!({
            "workflow_command_id":delivery.request_id, "sequence":delivery.sequence,
            "call_kind":delivery.call_kind, "sequence_span":delivery.sequence_span,
            "operation_sequence":delivery.operation_sequence,
            "operation_sequence_span":delivery.operation_sequence_span,
        });
        CancellationDelivery::from_payload(&payload)?;
        self.cancellation_delivery_command_count = self.commands.len();
        self.cancellation_delivery_intent = Some(delivery);
        self.matched_recorded_pending = true;
        Ok(true)
    }

    fn assert_root_cancellation_membership(&self) -> Result<()> {
        if self
            .scope_delivery
            .as_ref()
            .is_some_and(|replay| replay.active_scope != "root")
        {
            return Err(Error::CancellationScopeExecutionUnavailable);
        }
        Ok(())
    }

    /// Whether a call already chose where this task delivers a cancellation.
    pub(super) fn cancellation_delivery_pending(&self) -> bool {
        self.cancellation_delivery_intent.is_some()
            || self
                .scope_delivery
                .as_ref()
                .is_some_and(|replay| replay.intent.is_some())
    }

    pub(super) fn prepare_scalar_cancellation(
        &mut self,
        index: usize,
        kind: CancellationCallKind,
        group_path: &[ParallelGroupMetadata],
    ) -> Result<bool> {
        if self.prepare_scalar_scope_cancellation(index, kind, group_path)? {
            return Ok(true);
        }
        if !self.cancellation_delivery_enabled || self.cancellation_shield_depth > 0 {
            return Ok(false);
        }
        // A call in a scope takes only its scopes' cancellations. Native
        // carries the run's cancellation into each unshielded scope as a
        // scope request (or records the scope's competing root), and the
        // run's own reaches the next call outside every scope.
        if self
            .scope_delivery
            .as_ref()
            .is_some_and(|replay| replay.active_scope != "root")
        {
            return Ok(false);
        }
        // Group leaves validate their recorded calls before the enclosing
        // parallel/select future suspends. They never choose scalar delivery.
        if !group_path.is_empty() && self.cancellation_delivery_intent.is_none() {
            return Ok(false);
        }
        let Some(request) = self.cancellation_history.request.as_ref() else {
            return Ok(false);
        };
        let sequence = self.recorded_commands.get(index).map_or_else(
            || self.next_cancellation_sequence(),
            |command| Ok(command.sequence()),
        )?;
        let pending = self.prepare_cancellation_delivery(CancellationDelivery {
            request_id: request.request_id.clone(),
            sequence,
            call_kind: kind,
            sequence_span: 1,
            operation_sequence: None,
            operation_sequence_span: 1,
        })?;
        if pending && index < self.recorded_commands.len() {
            self.command_cursor = index + 1;
        }
        Ok(pending)
    }

    pub(super) fn prepare_group_cancellation(
        &mut self,
        descriptors: &[ParallelDescriptor],
    ) -> Result<()> {
        let Some(request) = self.cancellation_history.request.as_ref() else {
            return Ok(());
        };
        let Some(group) = descriptors.first().and_then(|leaf| leaf.group_path.first()) else {
            return Ok(());
        };
        self.prepare_cancellation_delivery(CancellationDelivery {
            request_id: request.request_id.clone(),
            sequence: group.parallel_group_base_sequence,
            call_kind: CancellationCallKind::Parallel,
            sequence_span: descriptors.len() as u64,
            operation_sequence: None,
            operation_sequence_span: 1,
        })?;
        Ok(())
    }

    pub(super) fn prepare_selection_handle_cancellation(
        &mut self,
        handle: &DurableOperationHandle,
    ) -> Result<bool> {
        if !self.cancellation_delivery_enabled || self.cancellation_shield_depth > 0 {
            return Ok(false);
        }
        validate_selection_delivery_handle(self, handle)?;
        if !self
            .cancellation_history
            .eligible(handle.base_sequence, handle.size as u64)
        {
            return Ok(false);
        }
        let request_id = self
            .cancellation_history
            .request
            .as_ref()
            .expect("eligible request")
            .request_id
            .clone();
        self.prepare_cancellation_delivery(CancellationDelivery {
            request_id,
            sequence: self.next_cancellation_sequence()?,
            call_kind: CancellationCallKind::SelectionHandle,
            sequence_span: 1,
            operation_sequence: Some(handle.base_sequence),
            operation_sequence_span: handle.size as u64,
        })
    }

    pub(super) fn expand_cancellation_group(
        &mut self,
        descriptors: &[ParallelDescriptor],
    ) -> Result<()> {
        let Some(RecordedCommand::CancellationGroup {
            sequence,
            span,
            original,
        }) = self.recorded_commands.get(self.command_cursor).cloned()
        else {
            return Ok(());
        };
        self.validate_cancellation_call(
            sequence,
            CancellationCallKind::Parallel,
            CancellationCallKind::Parallel,
        )?;
        if descriptors.len() as u64 != span {
            return Err(invalid_recorded_history(
                "cooperative_cancellation_call_mismatch",
                sequence,
                &format!("parallel group with {span} durable leaves"),
                &format!("{} durable leaves", descriptors.len()),
                "authored parallel group span differs from its committed cancellation",
            ));
        }
        let mut original = original.into_iter().peekable();
        let mut leaves = Vec::with_capacity(descriptors.len());
        for descriptor in descriptors {
            let leaf_sequence = sequence + descriptor.offset as u64;
            let command = if original.peek().map(RecordedCommand::sequence) == Some(leaf_sequence) {
                original.next()
            } else {
                None
            };
            if self
                .cancellation_history
                .resolved_before_request
                .contains(&leaf_sequence)
            {
                let command = command.ok_or_else(|| {
                    invalid_recorded_history(
                        "cooperative_cancellation_call_mismatch",
                        leaf_sequence,
                        "recorded earlier result",
                        "missing durable call",
                        "parallel cancellation cannot discard an earlier committed result",
                    )
                })?;
                leaves.push(command);
                continue;
            }
            let kind = match &descriptor.operation {
                ParallelOperation::Activity { .. } => CancellationCallKind::Activity,
                ParallelOperation::ChildWorkflow { .. } => CancellationCallKind::Child,
                ParallelOperation::Timer(_) => CancellationCallKind::Timer,
                ParallelOperation::Signal(_) => CancellationCallKind::Signal,
                ParallelOperation::Condition { .. } => CancellationCallKind::Condition,
                ParallelOperation::Group(_) => unreachable!("descriptor is a durable leaf"),
            };
            leaves.push(RecordedCommand::CancellationBoundary {
                sequence: leaf_sequence,
                call_kind: kind,
                original: command.map(Box::new),
            });
        }
        self.recorded_commands
            .splice(self.command_cursor..=self.command_cursor, leaves);
        Ok(())
    }

    pub(super) fn cancellation_error(&mut self) -> Error {
        if self.cancellation_consumed {
            let event = self
                .cancellation_history
                .delivery_index
                .and_then(|index| self.history_events.get(index).cloned());
            self.observe_cancellation_delivery(event.as_ref());
        }
        match (
            &self.cancellation_history.request,
            &self.cancellation_history.delivery,
        ) {
            (Some(request), Some(delivery)) => {
                let mut request = request.clone();
                request.context = request
                    .context
                    .map(|context| context.with_replay(replay_clock::active_binding()));
                Error::CooperativeCancellationRequested(Box::new(
                    CooperativeCancellationRequested {
                        request,
                        delivery: delivery.clone(),
                    },
                ))
            }
            _ => Error::WorkflowCancellationRequested(WorkflowCancellationRequested),
        }
    }

    fn validate_cancellation_call(
        &self,
        sequence: u64,
        kind: CancellationCallKind,
        recorded_kind: CancellationCallKind,
    ) -> Result<()> {
        if kind != recorded_kind || self.cancellation_shield_depth > 0 {
            return Err(invalid_recorded_history(
                "cooperative_cancellation_call_mismatch",
                sequence,
                "matching unshielded authored call",
                &format!("{kind:?}"),
                "committed cancellation call kind or cleanup scope changed",
            ));
        }
        Ok(())
    }

    pub(super) fn cancellation_replay_command(
        &mut self,
        index: usize,
        kind: CancellationCallKind,
    ) -> Result<Option<RecordedCommand>> {
        match self.recorded_commands.get(index).cloned() {
            Some(RecordedCommand::CancellationBoundary {
                sequence,
                call_kind,
                original,
            }) => {
                if let Some(original) = original {
                    return Ok(Some(*original));
                }
                self.replay_scope_cancellation_at(index, kind)?;
                self.assert_root_cancellation_membership()?;
                self.validate_cancellation_call(sequence, kind, call_kind)?;
                self.cancellation_consumed = true;
                self.cancel_requested = true;
                self.command_cursor = index + 1;
                Err(self.cancellation_error())
            }
            command => Ok(command),
        }
    }

    pub(super) fn replay_cancellation_at(
        &mut self,
        index: usize,
        kind: CancellationCallKind,
    ) -> Result<()> {
        self.replay_scope_cancellation_at(index, kind)?;
        if let Some(RecordedCommand::CancellationBoundary {
            sequence,
            call_kind,
            ..
        }) = self.recorded_commands.get(index)
        {
            self.assert_root_cancellation_membership()?;
            self.validate_cancellation_call(*sequence, kind, *call_kind)?;
            self.cancellation_consumed = true;
            self.cancel_requested = true;
            self.command_cursor = index + 1;
            return Err(self.cancellation_error());
        }
        Ok(())
    }

    pub(super) fn replay_selection_handle_cancellation(
        &mut self,
        handle: &DurableOperationHandle,
    ) -> Result<()> {
        let Some(RecordedCommand::CancellationBoundary {
            sequence,
            call_kind,
            original,
        }) = self.recorded_commands.get(self.command_cursor)
        else {
            return Ok(());
        };
        self.validate_cancellation_call(
            *sequence,
            CancellationCallKind::SelectionHandle,
            *call_kind,
        )?;
        let delivery = self
            .cancellation_history
            .delivery
            .as_ref()
            .expect("bound canonical delivery");
        if original.is_some()
            || delivery.operation_sequence != Some(handle.base_sequence)
            || delivery.operation_sequence_span != handle.size as u64
        {
            return Err(invalid_recorded_history(
                "cooperative_cancellation_call_mismatch",
                *sequence,
                "selection handle for the committed operation range",
                &format!("{}:{}", handle.base_sequence, handle.size),
                "cancellation delivery targets a different authored selection member",
            ));
        }
        validate_selection_delivery_handle(self, handle)?;
        self.replay_cancellation_at(self.command_cursor, CancellationCallKind::SelectionHandle)
    }
}

impl WorkflowContext {
    /// Original immutable metadata, visible only at committed delivery.
    pub fn cancellation_context(&self) -> Result<Option<CancellationContext>> {
        let state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        Ok(
            if state.cancellation_consumed && self.cancellation_scope_id == "root" {
                state
                    .cancellation_history
                    .request
                    .as_ref()
                    .and_then(|request| request.context.clone())
                    .map(|context| context.with_replay(Some(Arc::downgrade(&self.state))))
            } else {
                None
            },
        )
    }

    /// Shield explicit cleanup from repeated cancellation checks.
    ///
    /// Keep the returned guard alive across cleanup awaits. Scopes can nest.
    /// The Server retains and enforces the original immutable cleanup deadline.
    pub fn cancellation_shield(&self) -> Result<CancellationShield> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        state.cancellation_shield_depth = state
            .cancellation_shield_depth
            .checked_add(1)
            .ok_or_else(|| invalid("cancellation shield nesting overflowed"))?;
        Ok(CancellationShield {
            state: Arc::clone(&self.state),
        })
    }
}

pub(super) fn supports_protocol(version: &str) -> bool {
    let Some((major, minor)) = version.split_once('.') else {
        return false;
    };
    major == "1"
        && !minor.is_empty()
        && minor.bytes().all(|byte| byte.is_ascii_digit())
        && minor.parse::<u64>().is_ok_and(|minor| minor >= 20)
}

fn require_discovery(info: &Value) -> Result<()> {
    let protocol = &info["worker_protocol"];
    if protocol["server_capabilities"]["cooperative_cancellation"].as_bool() != Some(true)
        || !protocol["version"].as_str().is_some_and(supports_protocol)
    {
        return Err(Error::CooperativeCancellationUnavailable(
            "runtime discovery must explicitly advertise support and compatible protocol 1.20"
                .to_string(),
        ));
    }
    Ok(())
}

fn acknowledgment(
    value: &Value,
    workflow_id: &str,
    selected_run: Option<&str>,
) -> Result<WorkflowCancellationRequest> {
    if value["accepted"].as_bool() != Some(true)
        || text(value, "workflow_id")? != workflow_id
        || selected_run.is_some_and(|run| value["run_id"].as_str() != Some(run))
    {
        return Err(invalid(
            "acknowledgment does not match the accepted workflow/run request",
        ));
    }
    Ok(WorkflowCancellationRequest {
        workflow_id: workflow_id.to_owned(),
        run_id: text(value, "run_id")?.to_owned(),
        duplicate: value["duplicate"]
            .as_bool()
            .ok_or_else(|| invalid("duplicate must be a boolean"))?,
        cancellation_request: CancellationRequest::from_observation(
            &value["cancellation_request"],
        )?,
    })
}

impl Client {
    /// Report a stopped and dropped remote callback under its original claim.
    ///
    /// Call only after callback execution has ended. This explicit protocol 1.20
    /// operation preserves the original cancellation request and grants no lease
    /// or result publication authority. The request has one five-second budget.
    pub async fn acknowledge_activity_cancellation(
        &self,
        task_id: &str,
        activity_attempt_id: &str,
        lease_owner: &str,
        request_id: &str,
    ) -> Result<Value> {
        if [task_id, activity_attempt_id, lease_owner, request_id]
            .iter()
            .any(|value| value.trim().is_empty() || value.len() > 255)
        {
            return Err(invalid(
                "activity stop receipt requires bounded original claim and request identities",
            ));
        }
        tokio::time::timeout(CONTROL_BUDGET, async {
            let value: Value = activity_task_response(
                self.request_json(
                    reqwest::Method::POST,
                    &format!("/worker/activity-tasks/{}/acknowledge-cancellation", percent_encode_path_segment(task_id)),
                    RequestProtocol::Worker("1.20"),
                    Some(&json!({"activity_attempt_id":activity_attempt_id,"lease_owner":lease_owner,"request_id":request_id})),
                ).await,
                "acknowledge-cancellation", task_id, activity_attempt_id,
            )?;
            if value["task_id"].as_str() != Some(task_id)
                || value["activity_attempt_id"].as_str() != Some(activity_attempt_id)
                || value["lease_owner"].as_str() != Some(lease_owner)
                || value["request_id"].as_str() != Some(request_id)
                || value["acknowledged"].as_bool() != Some(true)
                || value["duplicate"].as_bool().is_none()
                || value.get("reason") != Some(&Value::Null)
                || value["heartbeat_recorded"].as_bool() != Some(false)
                || text(&value, "history_event_id").is_err()
            {
                return Err(invalid("activity callback-stop acknowledgment did not prove the original claim and receipt"));
            }
            Ok(value)
        }).await.map_err(|_| Error::Timeout)?
    }

    /// Observe an exact activity attempt without renewing its lease or progress.
    ///
    /// This explicit worker-protocol 1.20 operation has one five-second budget.
    /// A pending workflow request alone does not cancel an activity. Its reply
    /// reports the runtime's current continuation authority after delivery.
    pub async fn activity_task_status(
        &self,
        task_id: &str,
        activity_attempt_id: &str,
        lease_owner: &str,
    ) -> Result<Value> {
        if [task_id, activity_attempt_id, lease_owner]
            .iter()
            .any(|value| value.trim().is_empty())
        {
            return Err(invalid("activity observation requires the actual claim"));
        }
        tokio::time::timeout(CONTROL_BUDGET, async {
            let value: Value = activity_task_response(
                self.request_json(
                    reqwest::Method::POST,
                    &format!(
                        "/worker/activity-tasks/{}/status",
                        percent_encode_path_segment(task_id)
                    ),
                    RequestProtocol::Worker("1.20"),
                    Some(&json!({
                        "activity_attempt_id":activity_attempt_id,"lease_owner":lease_owner
                    })),
                )
                .await,
                "status",
                task_id,
                activity_attempt_id,
            )?;
            if value["task_id"].as_str() != Some(task_id)
                || value["activity_attempt_id"].as_str() != Some(activity_attempt_id)
                || value["lease_owner"].as_str() != Some(lease_owner)
                || value["can_continue"].as_bool().is_none()
                || value["cancel_requested"].as_bool().is_none()
                || value["heartbeat_recorded"].as_bool() != Some(false)
            {
                return Err(invalid(
                    "activity observation did not acknowledge the exact claim",
                ));
            }
            Ok(value)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Acquire a claim with protocol 1.20 and retain its pending observation.
    ///
    /// The Server must have admitted a capable worker registration. This method
    /// registers no capability and does not change ordinary [`Worker`] polling.
    /// It never substitutes a worker ID for a missing lease owner or invents a
    /// task attempt. Poll retries reuse one request ID. Poll and history loading
    /// share one long-poll budget plus five seconds, with at most 128 pages.
    /// Managed Workers separately budget claimed hydration using the Client
    /// timeout while maintaining task authority.
    pub async fn poll_cooperative_workflow_task(
        &self,
        worker_id: &str,
        task_queue: &str,
        timeout: Duration,
    ) -> Result<CooperativeWorkflowTaskPoll> {
        self.poll_cooperative_workflow_task_with_request_id(
            worker_id,
            task_queue,
            timeout,
            &unique_request_id("rust-workflow-poll"),
            1,
            CooperativePollMode::Explicit,
        )
        .await
    }

    async fn poll_cooperative_workflow_task_with_request_id(
        &self,
        worker_id: &str,
        task_queue: &str,
        timeout: Duration,
        poll_request_id: &str,
        transport_retries: usize,
        mode: CooperativePollMode,
    ) -> Result<CooperativeWorkflowTaskPoll> {
        if worker_id.trim().is_empty()
            || task_queue.trim().is_empty()
            || poll_request_id.trim().is_empty()
        {
            return Err(invalid(
                "cooperative polling requires a worker and task queue",
            ));
        }
        let budget = timeout
            .checked_add(CONTROL_BUDGET)
            .ok_or_else(|| invalid("cooperative poll timeout exceeds its supported budget"))?;
        let body = json!({
            "worker_id":worker_id, "task_queue":task_queue,
            "poll_request_id":poll_request_id,
            "timeout_seconds":long_poll_timeout_seconds(timeout),
            "history_page_size":WORKFLOW_HISTORY_PAGE_SIZE,
            "build_id":self.worker_build_id,
        });
        let deadline = tokio::time::Instant::now() + budget;
        let tracked = matches!(mode, CooperativePollMode::Managed { tracked: true });
        let protocol = if tracked {
            RequestProtocol::Worker(tracked_history::WORKER_PROTOCOL)
        } else {
            RequestProtocol::Worker("1.20")
        };
        let mut value: Value = tokio::time::timeout(
            budget,
            self.poll_request_json_unresolved(
                "/worker/workflow-tasks/poll",
                protocol,
                &body,
                budget,
                transport_retries,
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        let hydration =
            workflow_hydration::HydrationClaim::from_poll(&value, worker_id, &self.namespace)?
                .map(workflow_hydration::HydrationClaim::cooperative);
        let loading = workflow_hydration::HydrationClaim::protect(hydration, self, async {
            let mut verified_payloads = runtime_payloads::VerifiedPayloads::new();
            self.resolve_runtime_payloads_with_cache(
                &mut value,
                "/worker/workflow-tasks/poll",
                RequestProtocol::Worker("1.20"),
                &mut verified_payloads,
            )
            .await?;
            let mut response: PollWorkflowTaskResponse = serde_json::from_value(value.clone())
                .map_err(|_| invalid("cooperative poll returned a malformed envelope or task"))?;
            let outcome = response.outcome();
            let task = if let Some(task) = response.task.take() {
                let (owner, _) = cancellation_claim(&task)?;
                if owner != worker_id
                    || value["task"]["workflow_task_attempt"].as_u64()
                        != Some(task.workflow_task_attempt)
                {
                    return Err(invalid(
                        "cooperative poll did not return the caller's actual owner and attempt",
                    ));
                }
                let cancellation_request = match value["task"].get("cancellation_request") {
                    None | Some(Value::Null) => None,
                    Some(observation) => Some(CancellationRequest::from_observation(observation)?),
                };
                let mut claim = CooperativeWorkflowTask {
                    task,
                    ordered_condition_claim: condition_input_order::read_claim(&value["task"])
                        .map_err(|_| {
                            invalid(
                                "cooperative poll returned an invalid condition admission snapshot",
                            )
                        })?,
                    cancellation_request,
                    sticky_snapshot: None,
                    verified_payloads,
                    tracked: None,
                };
                let task_wire = &value["task"];
                if task_wire.get("workflow_task_turn").is_some() {
                    if !tracked {
                        return Err(invalid(
                            "tracked workflow claim requires acknowledged protocol 1.24",
                        ));
                    }
                    let snapshot = tracked_history::ClaimSnapshot::read(task_wire)?;
                    let (history, sticky_snapshot) = self
                        .load_tracked_history(&claim.task, task_wire, worker_id)
                        .await?;
                    claim.task.history_events = history.events.clone();
                    claim.task.next_history_page_token = None;
                    claim.sticky_snapshot = sticky_snapshot;
                    claim.tracked = Some(CooperativeTrackedClaim { snapshot, history });
                } else if self.sticky_cache.is_some() {
                    claim.sticky_snapshot = Some(
                        self.load_sticky_history(&mut claim.task, task_wire, worker_id)
                            .await?,
                    );
                } else {
                    self.load_cooperative_claim_history(&mut claim).await?;
                }
                Some(claim)
            } else {
                None
            };
            Ok(CooperativeWorkflowTaskPoll {
                task,
                outcome,
                protocol_version: response.protocol_version,
                server_capabilities: response.server_capabilities,
            })
        });
        let (mut loaded, pending) = if matches!(mode, CooperativePollMode::Managed { .. }) {
            loading.await?
        } else {
            tokio::time::timeout_at(deadline, loading)
                .await
                .map_err(|_| Error::Timeout)??
        };
        if let (Some(claim), Some(pending)) = (loaded.task.as_mut(), pending) {
            claim.cancellation_request = Some(pending);
        }
        if loaded.task.is_some() {
            self.worker_dispatch_metrics.ready_age(
                "workflow",
                task_queue,
                metrics::ready_age_from_poll(&value),
            );
        }
        Ok(loaded)
    }

    async fn load_cooperative_claim_history(
        &self,
        claim: &mut CooperativeWorkflowTask,
    ) -> Result<()> {
        self.load_claim_task_history(&mut claim.task).await
    }

    /// Page the claim's history from `task.next_history_page_token` into
    /// `task.history_events`, under the claim's lease.
    async fn load_claim_task_history(&self, task: &mut WorkflowTask) -> Result<()> {
        let (owner, _) = cancellation_claim(task)?;
        let owner = owner.to_owned();
        let mut token = task.next_history_page_token.clone();
        let mut seen = BTreeSet::new();
        while let Some(current) = token.take() {
            if current.trim().is_empty()
                || seen.len() >= MAX_REFRESH_PAGES
                || !seen.insert(current.clone())
            {
                return Err(invalid(
                    "claim history exceeded its page bound or returned an invalid/repeated token",
                ));
            }
            let body = json!({
                "lease_owner":owner,"workflow_task_attempt":task.workflow_task_attempt,
                "next_history_page_token":current,"history_page_size":WORKFLOW_HISTORY_PAGE_SIZE,
            });
            let value: Value = self
                .request_json(
                    reqwest::Method::POST,
                    &format!(
                        "/worker/workflow-tasks/{}/history",
                        percent_encode_path_segment(&task.task_id)
                    ),
                    RequestProtocol::Worker("1.20"),
                    Some(&body),
                )
                .await?;
            if value["task_id"].as_str() != Some(task.task_id.as_str())
                || value["workflow_task_attempt"].as_u64() != Some(task.workflow_task_attempt)
            {
                return Err(invalid(
                    "claim history changed the selected task or attempt",
                ));
            }
            let events = value["history_events"]
                .as_array()
                .ok_or_else(|| invalid("claim history page must contain an event array"))?;
            if events.len() > WORKFLOW_HISTORY_PAGE_SIZE {
                return Err(invalid(
                    "claim history page exceeds its requested event limit",
                ));
            }
            token = match value.get("next_history_page_token") {
                Some(Value::Null) => None,
                Some(Value::String(next)) if !next.trim().is_empty() && !events.is_empty() => {
                    Some(next.clone())
                }
                _ => return Err(invalid("claim history page token or progress is invalid")),
            };
            let page: WorkflowTaskHistoryPage = serde_json::from_value(value)
                .map_err(|_| invalid("claim history page contains malformed fields or events"))?;
            if page
                .history_events
                .iter()
                .any(|event| event.event_type.trim().is_empty())
            {
                return Err(invalid("claim history event type must be non-empty"));
            }
            task.append_history_page(page);
        }
        Ok(())
    }

    /// Renew the exact selected workflow-task lease using worker protocol 1.20.
    ///
    /// The reply must acknowledge the actual task, owner and attempt. Renewal
    /// neither commits cancellation delivery nor extends its cleanup deadline.
    pub async fn heartbeat_workflow_task(
        &self,
        task: &WorkflowTask,
        original: Option<&CancellationRequest>,
    ) -> Result<WorkflowTaskHeartbeat> {
        self.heartbeat_workflow_task_with_protocol(task, original, "1.20")
            .await
    }

    pub(super) async fn heartbeat_workflow_task_with_protocol(
        &self,
        task: &WorkflowTask,
        original: Option<&CancellationRequest>,
        protocol: &'static str,
    ) -> Result<WorkflowTaskHeartbeat> {
        let (owner, _) = cancellation_claim(task)?;
        if let Some(original) = original {
            original.validate_observation()?;
        }
        tokio::time::timeout(CONTROL_BUDGET, async {
            let response: Value = self.request_json(
                reqwest::Method::POST,
                &format!("/worker/workflow-tasks/{}/heartbeat", percent_encode_path_segment(&task.task_id)),
                RequestProtocol::Worker(protocol),
                Some(&json!({"lease_owner":owner,"workflow_task_attempt":task.workflow_task_attempt})),
            ).await?;
            if response["task_id"].as_str() != Some(task.task_id.as_str())
                || response["workflow_task_attempt"].as_u64() != Some(task.workflow_task_attempt)
                || response["lease_owner"].as_str() != Some(owner)
                || response["renewed"].as_bool() != Some(true)
                || response.get("reason") != Some(&Value::Null)
                || response["task_status"].as_str() != Some("leased")
            {
                return Err(invalid("workflow heartbeat did not acknowledge the exact leased claim"));
            }
            let expires = text(&response, "lease_expires_at")?;
            if !wire_time::is_valid(expires) {
                return Err(invalid("workflow heartbeat lease expiry must include a timezone"));
            }
            let run_status = text(&response, "run_status")?;
            if !matches!(run_status, "pending" | "running" | "waiting") {
                return Err(invalid("workflow heartbeat did not acknowledge an active run"));
            }
            let cancellation_request = match response.get("cancellation_request") {
                None | Some(Value::Null) if original.is_none() => None,
                None | Some(Value::Null) => return Err(invalid("workflow heartbeat omitted its original pending request")),
                Some(observation) => {
                    let current = CancellationRequest::from_observation(observation)?;
                    Some(match original {
                        Some(original) => original.preserve_observation(&current)?,
                        None => current,
                    })
                },
            };
            Ok(WorkflowTaskHeartbeat {
                task_id:task.task_id.clone(), workflow_task_attempt:task.workflow_task_attempt,
                lease_owner:owner.to_owned(), lease_expires_at:expires.to_owned(),
                run_status:run_status.to_owned(), cancellation_request,
            })
        }).await.map_err(|_| Error::Timeout)?
    }

    /// Commit cooperative delivery on the exact selected workflow-task claim.
    ///
    /// This explicit worker-protocol 1.20 operation renews no lease and advertises
    /// no worker capability. The Server requires a previously admitted capable
    /// claim. Reload canonical history before exposing cancellation to workflow
    /// code, including when an acknowledgment is lost. A cancellation wait explicitly
    /// releases the claim and must return the worker to polling.
    pub async fn deliver_workflow_cancellation(
        &self,
        task: &WorkflowTask,
        delivery: &CancellationDelivery,
    ) -> Result<CancellationDeliveryReply> {
        let (owner, run_id) = cancellation_claim(task)?;
        let body = json!({
            "lease_owner":owner, "workflow_task_attempt":task.workflow_task_attempt,
            "request_id":delivery.request_id, "sequence":delivery.sequence,
            "call_kind":delivery.call_kind, "sequence_span":delivery.sequence_span,
            "operation_sequence":delivery.operation_sequence,
            "operation_sequence_span":delivery.operation_sequence_span
        });
        let mut payload = body.clone();
        payload["workflow_command_id"] = json!(delivery.request_id);
        if CancellationDelivery::from_payload(&payload)? != *delivery {
            return Err(invalid(
                "delivery must name a valid authored operation range",
            ));
        }
        tokio::time::timeout(CONTROL_BUDGET, async {
            let path = format!(
                "/worker/workflow-tasks/{}/deliver-cancellation",
                percent_encode_path_segment(&task.task_id)
            );
            let response: Value = self
                .request_json(
                    reqwest::Method::POST,
                    &path,
                    RequestProtocol::Worker("1.20"),
                    Some(&body),
                )
                .await?;
            if response["delivered"].as_bool() == Some(false)
                && match response["reason"].as_str() {
                    Some("cancellation_waiting_for_service_operation") => {
                        delivery.call_kind == CancellationCallKind::ServiceOperation
                    }
                    Some("cancellation_waiting_for_child") => matches!(
                        delivery.call_kind,
                        CancellationCallKind::Child
                            | CancellationCallKind::Parallel
                            | CancellationCallKind::SelectionHandle
                    ),
                    Some("cancellation_waiting_for_activity") => matches!(
                        delivery.call_kind,
                        CancellationCallKind::Activity
                            | CancellationCallKind::LocalActivity
                            | CancellationCallKind::Parallel
                            | CancellationCallKind::SelectionHandle
                    ),
                    _ => false,
                }
                && response["claim_released"].as_bool() == Some(true)
                && response["task_id"].as_str() == Some(task.task_id.as_str())
                && response["workflow_run_id"].as_str() == Some(run_id)
                && [
                    "request_id",
                    "sequence",
                    "call_kind",
                    "sequence_span",
                    "operation_sequence",
                    "operation_sequence_span",
                ]
                .iter()
                .all(|field| response.get(*field).is_none_or(Value::is_null))
            {
                return Ok(CancellationDeliveryReply::ClaimReleased {
                    task_id: task.task_id.clone(),
                    run_id: run_id.to_owned(),
                });
            }
            if response["delivered"].as_bool() != Some(true)
                || response["task_id"].as_str() != Some(task.task_id.as_str())
                || response["workflow_run_id"].as_str() != Some(run_id)
                || response.get("reason") != Some(&Value::Null)
                || [
                    "sequence_span",
                    "operation_sequence",
                    "operation_sequence_span",
                ]
                .iter()
                .any(|field| response.get(*field).is_none())
            {
                return Err(invalid(
                    "delivery acknowledgment does not match the selected task/run",
                ));
            }
            let mut recorded = response.clone();
            recorded["workflow_command_id"] = response["request_id"].clone();
            if CancellationDelivery::from_payload(&recorded)? != *delivery {
                return Err(invalid(
                    "delivery acknowledgment changed its authored operation range",
                ));
            }
            Ok(CancellationDeliveryReply::Delivered(
                CancellationDeliveryReceipt {
                    task_id: task.task_id.clone(),
                    run_id: run_id.to_owned(),
                    delivery: delivery.clone(),
                },
            ))
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Reload canonical history with the Server-issued token and exact claim.
    ///
    /// The refresh has one five-second budget, at most 128 pages, and the existing
    /// SDK page-size limit. Invalid, repeated or non-progressing tokens and pages
    /// fail closed. This returns fresh history without modifying the caller's
    /// previous task snapshot or its original request identity.
    pub async fn refresh_workflow_cancellation_history(
        &self,
        task: &WorkflowTask,
        observation: &CancellationRequest,
    ) -> Result<Vec<HistoryEvent>> {
        self.refresh_workflow_cancellation_history_with_cache(
            task,
            observation,
            &mut runtime_payloads::VerifiedPayloads::new(),
        )
        .await
    }

    async fn refresh_workflow_cancellation_history_with_cache(
        &self,
        task: &WorkflowTask,
        observation: &CancellationRequest,
        verified_payloads: &mut runtime_payloads::VerifiedPayloads,
    ) -> Result<Vec<HistoryEvent>> {
        let (owner, run_id) = cancellation_claim(task)?;
        observation.validate_observation()?;
        let first_token = observation
            .history_refresh_page_token
            .clone()
            .expect("validated history token");
        tokio::time::timeout(CONTROL_BUDGET, async {
            let path = format!("/worker/workflow-tasks/{}/history", percent_encode_path_segment(&task.task_id));
            let mut token = Some(first_token);
            let mut seen = BTreeSet::new();
            let mut history = Vec::new();
            while let Some(current) = token.take() {
                if seen.len() >= MAX_REFRESH_PAGES || !seen.insert(current.clone()) {
                    return Err(invalid("canonical history refresh exceeded its page bound or repeated a token"));
                }
                let body = json!({
                    "lease_owner":owner, "workflow_task_attempt":task.workflow_task_attempt,
                    "next_history_page_token":current, "history_page_size":WORKFLOW_HISTORY_PAGE_SIZE,
                });
                let mut page: Value = self.request_json_unresolved_with_timeout(
                    reqwest::Method::POST, &path, RequestProtocol::Worker("1.20"), Some(&body),
                    CONTROL_BUDGET,
                ).await?;
                self.resolve_runtime_payloads_with_cache(&mut page, &path, RequestProtocol::Worker("1.20"), verified_payloads).await?;
                if page["task_id"].as_str() != Some(task.task_id.as_str())
                    || page["workflow_task_attempt"].as_u64() != Some(task.workflow_task_attempt)
                {
                    return Err(invalid("canonical history page changed the selected task/attempt"));
                }
                let events = page["history_events"].as_array().ok_or_else(|| invalid("canonical history page must contain an event array"))?;
                if events.len() > WORKFLOW_HISTORY_PAGE_SIZE {
                    return Err(invalid("canonical history page exceeds its requested event limit"));
                }
                token = match page.get("next_history_page_token") {
                    Some(Value::Null) => None,
                    Some(Value::String(next)) if !next.is_empty() && !events.is_empty() => Some(next.clone()),
                    _ => return Err(invalid("canonical history page token or progress is invalid")),
                };
                for event in events {
                    let event: HistoryEvent = serde_json::from_value(event.clone()).map_err(|_| invalid("canonical history page contains a malformed event"))?;
                    if event.event_type.trim().is_empty() {
                        return Err(invalid("canonical history event type must be non-empty"));
                    }
                    history.push(event);
                }
            }
            let canonical = CancellationHistory::from_events(&history, run_id, Some(observation))?;
            if canonical.request_index >= history.len() {
                return Err(invalid("canonical refresh omitted the original request event"));
            }
            Ok(history)
        }).await.map_err(|_| Error::Timeout)?
    }

    /// Request bounded workflow-authored cleanup on a capable runtime.
    ///
    /// This is separate from terminal cancellation. Discovery must advertise
    /// cooperative support and compatible protocol 1.20. The Server also
    /// refuses an active workflow claim that cannot deliver cooperation.
    /// Repeated requests retain its original request identity and deadline.
    pub async fn request_workflow_cancellation(
        &self,
        workflow_id: &str,
        options: CooperativeCancellationOptions,
    ) -> Result<WorkflowCancellationRequest> {
        self.request_workflow_cancellation_target(workflow_id, None, options)
            .await
    }

    /// Request cleanup only if the selected run remains current.
    pub async fn request_workflow_run_cancellation(
        &self,
        workflow_id: &str,
        run_id: &str,
        options: CooperativeCancellationOptions,
    ) -> Result<WorkflowCancellationRequest> {
        self.request_workflow_cancellation_target(workflow_id, Some(run_id), options)
            .await
    }

    async fn request_workflow_cancellation_target(
        &self,
        workflow_id: &str,
        run_id: Option<&str>,
        options: CooperativeCancellationOptions,
    ) -> Result<WorkflowCancellationRequest> {
        let mut path = format!("/workflows/{}", path_segment("workflow_id", workflow_id)?);
        if let Some(run_id) = run_id {
            path.push_str(&format!("/runs/{}", path_segment("run_id", run_id)?));
        }
        path.push_str("/request-cancellation");
        if workflow_id.trim().is_empty() || run_id.is_some_and(|id| id.trim().is_empty()) {
            return Err(invalid(
                "workflow and selected run identities must be non-empty",
            ));
        }
        if options
            .cleanup_timeout_seconds
            .is_some_and(|seconds| !(1..=3600).contains(&seconds))
            || options
                .reason
                .as_ref()
                .is_some_and(|reason| reason.chars().count() > 1000)
        {
            return Err(invalid(
                "cleanup timeout must be 1..3600 seconds and reason at most 1000 characters",
            ));
        }

        // Bound discovery, mutation and any storage retry by one total budget.
        tokio::time::timeout(CONTROL_BUDGET, async {
            let info: Value = self
                .request_json(
                    reqwest::Method::GET,
                    "/cluster/info",
                    RequestProtocol::ControlPlane,
                    Option::<&Value>::None,
                )
                .await?;
            require_discovery(&info)?;
            let response: Value = self
                .request_json(
                    reqwest::Method::POST,
                    &path,
                    RequestProtocol::ControlPlane,
                    Some(&options),
                )
                .await?;
            acknowledgment(&response, workflow_id, run_id)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}

impl Worker {
    pub(super) async fn settle_cooperative_activity(
        &self,
        task: worker_session::SessionActivityTask,
        task_metrics: &mut crate::metrics::WorkerObservation,
    ) -> Result<ManagedPollOutcome> {
        let session = self.track_session_task(task.worker_session.as_ref())?;
        let lease_deadline = task.lease_deadline;
        let metadata = task.invocation(session);
        let label =
            crate::console::ActivityLabel::of(&task.task).with_retries(&metadata.retry_info);
        let task = task.task;
        let guard = ActivityClaimGuard::new(&self.client, &task, &self.worker_id)?
            .claimed_until(lease_deadline);
        let _abandon_on_drop = AbandonActivityOnDrop(guard.clone());
        if guard.observe().await.is_err() {
            return Ok(ManagedPollOutcome::Handled);
        }
        let mut callback_started = false;
        let result = {
            let invocation = self.execute_cooperative_activity_task(
                &task,
                &guard,
                &mut callback_started,
                metadata,
            );
            // The activity goes on while a slow Server answers.
            let claim_lost = async {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if guard.observe().await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                biased;
                result = invocation => Some(result),
                () = claim_lost => None,
            }
        };
        // The invocation and its callback future are dropped before any receipt.
        let Some(result) = result else {
            if callback_started {
                guard.acknowledge_stopped().await?;
            }
            return Ok(ManagedPollOutcome::Handled);
        };
        // Both genuine application failures and successful results need current
        // authority before result upload or completion/failure publication.
        if matches!(result, Err(Error::ActivityExecutionAbandoned(_)))
            || guard.observe().await.is_err()
        {
            if callback_started {
                guard.acknowledge_stopped().await?;
            }
            return Ok(ManagedPollOutcome::Handled);
        }
        let mut task_outcome = if result.is_ok() {
            "completed"
        } else {
            "failed"
        };
        let settled = match result {
            Ok(value) => {
                let (settlement, too_large) = self
                    .settle_activity_completion(
                        &guard.task_id,
                        &guard.attempt_id,
                        &guard.owner,
                        lease_deadline,
                        &value,
                        &task.payload_codec,
                    )
                    .await?;
                if too_large {
                    task_outcome = "failed";
                }
                settlement
            }
            Err(error) if worker_storage_admission_body(&error).is_some() => return Err(error),
            Err(error) => {
                self.log_failed_activity(&label, &error);
                let failure = crate::activity_error::ActivityFailureReport::remote_wire(
                    &error,
                    "RustActivityFailure",
                    self.client.protection_enabled(),
                    self.client.failure_reports.causes.bounds(),
                )?;
                self.settle_activity_report(
                    crate::ActivityReport::Failed,
                    &guard.task_id,
                    &guard.attempt_id,
                    &guard.owner,
                    lease_deadline,
                    || {
                        self.client.fail_activity_task_with_failure(
                            &guard.task_id,
                            &guard.attempt_id,
                            &guard.owner,
                            failure.clone(),
                        )
                    },
                )
                .await?
            }
        };
        // The activity can end between two looks at its claim, without having
        // noticed its cancellation. The Server then drops the outcome, and holds
        // the run's cancellation until it knows that the activity has stopped.
        if settled == crate::ActivitySettlement::Closed && guard.observe().await.is_err() {
            if let Err(error) = guard.acknowledge_stopped().await {
                tracing::warn!(
                    target: "durable_workflow::worker",
                    worker_id = %self.worker_id,
                    task_id = %guard.task_id,
                    %error,
                    "the stop of a cancelled activity could not be acknowledged"
                );
            }
        }
        task_metrics.outcome(match settled {
            crate::ActivitySettlement::Recorded => task_outcome,
            crate::ActivitySettlement::Closed if task_outcome == "failed" => task_outcome,
            _ => "expired",
        });
        Ok(ManagedPollOutcome::Handled)
    }

    async fn execute_cooperative_activity_task(
        &self,
        task: &ActivityTask,
        guard: &ActivityClaimGuard,
        callback_started: &mut bool,
        invocation: worker_session::ActivityInvocation,
    ) -> Result<AvroValue> {
        #[cfg(feature = "telemetry")]
        if let Some(telemetry) = self.telemetry.as_ref().filter(|_| {
            !self
                .client
                .observability_context_supported
                .load(Ordering::SeqCst)
        }) {
            return telemetry
                .run(
                    "durable.activity.task",
                    self.activity_telemetry_fields(task),
                    false,
                    self.execute_cooperative_activity_task_inner(
                        task,
                        guard,
                        callback_started,
                        invocation,
                    ),
                )
                .await;
        }
        self.execute_cooperative_activity_task_inner(task, guard, callback_started, invocation)
            .await
    }

    async fn execute_cooperative_activity_task_inner(
        &self,
        task: &ActivityTask,
        guard: &ActivityClaimGuard,
        callback_started: &mut bool,
        invocation: worker_session::ActivityInvocation,
    ) -> Result<AvroValue> {
        let worker_session::ActivityInvocation {
            worker_session,
            hydration_claim,
            retry_info,
            heartbeat_resume,
        } = invocation;
        validate_activity_task_payloads(task)?;
        let handler = self
            .activities
            .get(&task.activity_type)
            .ok_or_else(|| Error::ActivityNotRegistered(task.activity_type.clone()))?;
        let args = decode_task_avro_arguments(task.arguments.as_ref(), &task.payload_codec)?;
        let context = ActivityContext {
            client: self.client.clone(),
            task_id: guard.task_id.clone(),
            activity_attempt_id: guard.attempt_id.clone(),
            lease_owner: guard.owner.clone(),
            activity_type: task.activity_type.clone(),
            attempt_number: task.attempt_number,
            retry_info,
            heartbeat_resume,
            activity_execution_id: task.activity_execution_id.clone(),
            workflow_id: task.workflow_id.clone(),
            run_id: task.run_id.clone(),
            task_queue: self.task_queue.clone(),
            worker_id: self.worker_id.clone(),
            claim_guard: Some(guard.clone()),
            local_heartbeats: None,
            worker_session,
        };
        if let Some(claim) = &hydration_claim {
            claim.confirm(&self.client).await?;
        }
        guard.boundary()?;
        *callback_started = true;
        #[cfg(feature = "telemetry")]
        if let Some(telemetry) = self.telemetry.as_ref().filter(|_| {
            self.client
                .observability_context_supported
                .load(Ordering::SeqCst)
        }) {
            return telemetry
                .run_observed(
                    "durable.activity.task",
                    self.activity_telemetry_fields(task),
                    false,
                    self.activity_observations(task),
                    async { self.activity_callback(handler, context, args, false).await },
                )
                .await;
        }
        self.activity_callback(handler, context, args, false).await
    }

    pub(super) async fn poll_cooperative_workflow_once(&self) -> Result<ManagedPollOutcome> {
        let registration = self
            .staged_registration
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .clone();
        let mut poll_metrics = self.metrics.worker(false, "workflow", &self.task_queue);
        let poll_request_id = unique_request_id("rust-workflow-poll");
        let response = self
            .retry_worker_operation(|| {
                self.client.poll_cooperative_workflow_task_with_request_id(
                    &self.worker_id,
                    &self.task_queue,
                    self.poll_timeout,
                    &poll_request_id,
                    0,
                    CooperativePollMode::Managed {
                        tracked: registration.is_some(),
                    },
                )
            })
            .await;
        poll_metrics.poll(&response, |value| value.outcome.clone());
        drop(poll_metrics);
        if matches!(response, Err(Error::WorkflowHydrationFaultSettled)) {
            return Ok(ManagedPollOutcome::Handled);
        }
        let Some(response) = self.settle_worker_poll_response(response).await? else {
            return Ok(ManagedPollOutcome::Idle);
        };
        if response.outcome.should_stop() {
            return Ok(ManagedPollOutcome::Stop);
        }
        let memo_updates_supported =
            runtime_supports_workflow_memo_updates(response.server_capabilities.as_ref());
        self.observe_workflow_poll_capabilities(response.server_capabilities.as_ref());
        let Some(claim) = response.task else {
            return Ok(ManagedPollOutcome::Idle);
        };
        self.client.release_worker_poll();
        let mut task_metrics = self.metrics.worker(true, "workflow", &self.task_queue);
        task_metrics.outcome("failed");
        let claimed_task = crate::task_containment::ClaimedWorkflowTask::new(
            self,
            &claim.task,
            claim.sticky_snapshot.as_ref(),
        );
        let claimed = Box::pin(async {
            // Anchor the immutable cleanup deadline once, before replay. Deferring
            // completion must not grant another cleanup budget on each retry.
            let mut completion_worker = self.clone();
            if let (Some(request), Some(admission)) = (
                claim.cancellation_request.as_ref(),
                completion_worker.client.worker_storage_admission.as_mut(),
            ) {
                let deadline = wire_time::parse_instant(&request.cleanup_deadline_at)
                    .ok_or_else(|| invalid("invalid original cleanup deadline"))?;
                let monotonic_now = tokio::time::Instant::now();
                let now = wire_time::now().ok_or(Error::Timeout)?;
                let remaining = wire_time::until(deadline, now).unwrap_or(Duration::ZERO);
                admission.workflow_completion_retry_deadline = Some(monotonic_now + remaining);
            }
            let initial_replay = claim
                .tracked
                .as_ref()
                .map(|tracked| {
                    let registration = registration.as_ref().ok_or_else(|| {
                        invalid("tracked workflow claim requires acknowledged protocol 1.24")
                    })?;
                    workflow_turn_replay::Replay::from_claim(
                        &tracked.history,
                        &registration.declared,
                        registration.flag_reader,
                    )
                })
                .transpose();
            // An uncertain observation, delivery or canonical refresh cannot become
            // an application failure or be published as a workflow-task decision.
            let context = self.workflow_task_interceptor_context(&claim.task);
            let replay = match initial_replay {
                Ok(initial) => {
                    completion_worker.tracked_replay = initial.map(Arc::new);
                    self.intercept_workflow_task_tracked(
                        context,
                        completion_worker
                            .replay_cooperative_workflow_claim(&claim, registration.as_ref()),
                    )
                    .await
                }
                Err(error) => (Err(error), CoreProgress::NotStarted),
            };
            let decision = match replay {
                (Ok(Some(decision)), _) => Ok(decision),
                (Ok(None), _) => return Ok(ManagedPollOutcome::Handled),
                (
                    Err(Error::UnsupportedStagedWorkflowPatch {
                        change_id,
                        recorded_version,
                    }),
                    _,
                ) => {
                    let registration = registration.as_ref().ok_or_else(|| {
                        invalid("tracked workflow claim requires acknowledged protocol 1.24")
                    })?;
                    self.discard_sticky_snapshot(claim.sticky_snapshot.as_ref())?;
                    match registration
                        .release_workflow(&self.client, &claim.task, &change_id, recorded_version)
                        .await
                    {
                        Ok(()) => task_metrics.outcome("released"),
                        Err(error)
                            if workflow_task_report_is_settled(
                                &error,
                                &claim.task.task_id,
                                claim.task.workflow_task_attempt,
                                claim.task.run_id.as_deref(),
                            ) =>
                        {
                            task_metrics.outcome("expired")
                        }
                        Err(error) => return self.abandon_claim(&claim.task.task_id, error),
                    }
                    return Ok(ManagedPollOutcome::Handled);
                }
                // No workflow code ran. An unconfirmed release stays a worker
                // error and never becomes an ordinary task failure.
                (
                    Err(Error::UnsupportedSdkBehaviorFlag {
                        flag_id,
                        turn_sequence,
                    }),
                    CoreProgress::NotStarted,
                ) => {
                    let registration = registration.as_ref().ok_or_else(|| {
                        invalid("tracked workflow claim requires acknowledged protocol 1.24")
                    })?;
                    self.discard_sticky_snapshot(claim.sticky_snapshot.as_ref())?;
                    match registration
                        .release_unsupported_flag(
                            &self.client,
                            &claim.task,
                            &flag_id,
                            turn_sequence,
                        )
                        .await
                    {
                        Ok(()) => task_metrics.outcome("released"),
                        Err(error)
                            if workflow_task_report_is_settled(
                                &error,
                                &claim.task.task_id,
                                claim.task.workflow_task_attempt,
                                claim.task.run_id.as_deref(),
                            ) =>
                        {
                            task_metrics.outcome("expired")
                        }
                        Err(error) => return self.abandon_claim(&claim.task.task_id, error),
                    }
                    return Ok(ManagedPollOutcome::Handled);
                }
                // An interceptor failure after a completed replay, or before the
                // replay began, fails only this workflow task; nothing is recorded.
                // A replay dropped partway through a delivery stays uncertain.
                (
                    Err(error @ Error::WorkflowTaskInterceptor(_)),
                    CoreProgress::Completed | CoreProgress::NotStarted,
                ) => Err(error),
                (Err(error), CoreProgress::Completed) if is_payload_replay_fault(&error) => {
                    Err(error)
                }
                (Err(error), _) => return Err(error),
            };
            let (owner, _) = cancellation_claim(&claim.task)?;
            if let Err(error) = &decision {
                self.log_failed_workflow_task(&claimed_task, error);
            }
            let task_outcome = crate::metrics::workflow_task_outcome(decision.as_ref().ok());
            let settled = completion_worker
                .settle_workflow_task_decision(
                    &claim.task.task_id,
                    owner,
                    claim.task.workflow_task_attempt,
                    claim.task.run_id.as_deref(),
                    decision,
                    memo_updates_supported,
                    claim.sticky_snapshot.clone(),
                )
                .await;
            if settled.is_ok() {
                task_metrics.outcome(task_outcome);
            }
            settled
        });
        let claimed = self.catch_task_panic(claimed).await;
        self.contain_workflow_task(claimed_task, claimed).await
    }

    async fn replay_cooperative_workflow_claim(
        &self,
        claim: &CooperativeWorkflowTask,
        registration: Option<&workflow_turn_replay::Registration>,
    ) -> Result<Option<WorkflowTaskDecision>> {
        let mut worker = self.clone();
        worker.ordered_condition_claim = claim.ordered_condition_claim.clone();
        let mut verified_payloads = claim.verified_payloads.clone();
        let (owner, run_id) = cancellation_claim(&claim.task)?;
        if owner != self.worker_id {
            return Err(invalid(
                "cooperative replay requires this worker's actual claim",
            ));
        }
        let mut task = claim.task.clone();
        let mut tracked = claim.tracked.clone();
        let observation = claim.cancellation_request.as_ref();
        if let Some(observation) = observation {
            worker
                .refresh_cooperative_history(
                    &mut task,
                    observation,
                    &mut tracked,
                    registration,
                    &mut verified_payloads,
                )
                .await?;
        } else {
            let canonical = CancellationHistory::from_events(&task.history_events, run_id, None)?;
            if canonical.request.is_some() {
                return Err(invalid(
                    "cooperative replay omitted its original pending observation",
                ));
            }
        }

        for _ in 0..1000 {
            let mut decision = match observation {
                Some(observation) => worker.execute_workflow_task_decision_with_cancellation(
                    task.clone(),
                    Some(observation),
                )?,
                None => worker.execute_workflow_task_decision(task.clone())?,
            };
            if decision.confirm_before_claim_boundary() {
                return Ok(Some(decision));
            }
            if let (None, Some(tracked)) = (observation, tracked.as_mut()) {
                if let Some(prefix) = StagedScopePrefix::before_boundary(&decision, tracked) {
                    let history = prefix.checkpoint(&self.client, &task, tracked).await?;
                    worker.apply_cooperative_refresh(
                        &mut task,
                        Some(tracked),
                        registration,
                        Some(history),
                        Vec::new,
                    )?;
                    continue;
                }
            }
            if observation.is_none() {
                if let Some(prefix) = ScopePrefix::before_boundary(&decision) {
                    let history = prefix
                        .checkpoint(&self.client, &mut task, tracked.as_ref())
                        .await?;
                    let events = task.history_events.clone();
                    worker.apply_cooperative_refresh(
                        &mut task,
                        tracked.as_mut(),
                        registration,
                        history,
                        || events,
                    )?;
                    continue;
                }
            }
            let snapshot = tracked.as_ref().map(|tracked| &tracked.snapshot);
            if let Some(intent) = decision.cancellation_scope_delivery.as_ref() {
                if !decision.commands.is_empty() {
                    decision.cancellation_scope_delivery = None;
                    return Ok(Some(decision));
                }
                let mut budget = CancellationScopeDeliveryBudget::new();
                budget.restrict_instant(intent.context.deadline_instant())?;
                let (prepared, _) = self
                    .client
                    .prepare_cancellation_scope_with_history(
                        &task,
                        &intent.context,
                        &intent.boundary,
                        &budget,
                        snapshot,
                    )
                    .await?;
                budget.restrict_instant(prepared.authority_deadline_instant())?;
                let (delivered, history) = match self
                    .client
                    .deliver_cancellation_scope_with_history(&task, &prepared, &budget, snapshot)
                    .await
                {
                    // A `wait_cancellation_completed` child (or one that had
                    // closed) holds the barrier until its close is resolved.
                    // Complete this turn without commands: the child's close
                    // wakes the run, and replay delivers again at the same call.
                    Err(error) if scope_child_completion_pending(&error) => {
                        decision.cancellation_scope_delivery = None;
                        return Ok(Some(decision));
                    }
                    delivered => delivered?,
                };
                worker.apply_cooperative_refresh(
                    &mut task,
                    tracked.as_mut(),
                    registration,
                    history,
                    || delivered.history().to_vec(),
                )?;
                continue;
            }
            // A scope can open until the run's cancellation is delivered. An
            // unshielded one takes the pending request at once, and the next
            // replay delivers it at the first wait inside the scope.
            if let (None, Some(opening)) = (
                decision.cancellation_delivery.as_ref(),
                decision.cancellation_scope_opening.as_ref(),
            ) {
                if !decision.commands.is_empty() {
                    decision.cancellation_scope_opening = None;
                    return Ok(Some(decision));
                }
                let (receipt, history) = self
                    .client
                    .open_cancellation_scope_with_history(
                        &task,
                        opening.sequence,
                        &opening.parent_scope_id,
                        opening.shield_parent,
                        snapshot,
                    )
                    .await?;
                worker.apply_cooperative_refresh(
                    &mut task,
                    tracked.as_mut(),
                    registration,
                    history,
                    || receipt.history().to_vec(),
                )?;
                continue;
            }
            let Some(observation) = observation else {
                return Ok(Some(decision));
            };
            let Some(intent) = decision.cancellation_delivery.as_ref() else {
                return Ok(Some(decision));
            };
            if !decision.commands.is_empty() {
                // Commit earlier commands before delivering at the next durable call.
                decision.cancellation_delivery = None;
                return Ok(Some(decision));
            }
            if intent.call_kind == CancellationCallKind::ServiceOperation
                && !self.nexus_registration_confirmed.load(Ordering::SeqCst)
            {
                return Err(Error::CooperativeCancellationUnavailable(
                    "nexus_cooperative_cancellation_not_supported: new delivery requires confirmed Nexus registration".into(),
                ));
            }
            let delivery_error = match self
                .client
                .deliver_workflow_cancellation(&claim.task, intent)
                .await
            {
                Ok(CancellationDeliveryReply::ClaimReleased { .. }) => return Ok(None),
                Ok(CancellationDeliveryReply::Delivered(_)) => None,
                Err(error) => Some(error),
            };
            worker
                .refresh_cooperative_history(
                    &mut task,
                    observation,
                    &mut tracked,
                    registration,
                    &mut verified_payloads,
                )
                .await?;
            let canonical =
                CancellationHistory::from_events(&task.history_events, run_id, Some(observation))?;
            if canonical.delivery.as_ref() != Some(intent) {
                return Err(delivery_error.unwrap_or_else(|| {
                    invalid(
                        "canonical history did not prove the exact intended cancellation delivery",
                    )
                }));
            }
        }
        Err(invalid(
            "workflow replay did not converge on its canonical cancellation boundary",
        ))
    }

    async fn refresh_cooperative_history(
        &mut self,
        task: &mut WorkflowTask,
        observation: &CancellationRequest,
        tracked: &mut Option<CooperativeTrackedClaim>,
        registration: Option<&workflow_turn_replay::Registration>,
        verified_payloads: &mut runtime_payloads::VerifiedPayloads,
    ) -> Result<()> {
        if let Some(tracked) = tracked {
            let (_, run_id) = cancellation_claim(task)?;
            observation.validate_observation()?;
            let token = observation
                .history_refresh_page_token
                .as_deref()
                .ok_or_else(|| invalid("cooperative observation is missing its history cursor"))?;
            let history = tokio::time::timeout(
                CONTROL_BUDGET,
                self.client
                    .refresh_tracked_workflow_task_history(&tracked.snapshot, token),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            CancellationHistory::from_events(&history.events, run_id, Some(observation))?;
            self.apply_cooperative_refresh(
                task,
                Some(tracked),
                registration,
                Some(history),
                Vec::new,
            )
        } else {
            let legacy = self
                .client
                .refresh_workflow_cancellation_history_with_cache(
                    task,
                    observation,
                    verified_payloads,
                )
                .await?;
            self.apply_cooperative_refresh(task, None, None, None, || legacy)
        }
    }

    fn apply_cooperative_refresh(
        &mut self,
        task: &mut WorkflowTask,
        tracked: Option<&mut CooperativeTrackedClaim>,
        registration: Option<&workflow_turn_replay::Registration>,
        history: Option<tracked_history::TrackedWorkflowTaskHistory>,
        legacy: impl FnOnce() -> Vec<HistoryEvent>,
    ) -> Result<()> {
        task.history_events = match (tracked, history) {
            (Some(tracked), Some(history)) => {
                let registration = registration.ok_or_else(|| {
                    invalid("tracked workflow claim requires acknowledged protocol 1.24")
                })?;
                self.tracked_replay = Some(Arc::new(tracked.advance(
                    history,
                    &registration.declared,
                    registration.flag_reader,
                )?));
                tracked.history.events.clone()
            }
            (None, None) => legacy(),
            _ => {
                return Err(invalid(
                    "retained refresh changed the negotiated workflow history protocol",
                ))
            }
        };
        task.total_history_events = None;
        task.history_size_bytes = None;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(super) struct ActivityClaimGuard {
    client: Client,
    task_id: String,
    attempt_id: String,
    owner: String,
    active: Arc<AtomicBool>,
    cancellation_receipt: Arc<Mutex<Option<Value>>>,
    claim: Arc<Mutex<ConfirmedClaim>>,
}

/// What the Server last said about a claim.
#[derive(Debug, Default)]
struct ConfirmedClaim {
    until: Option<tokio::time::Instant>,
    unanswered_since: Option<tokio::time::Instant>,
}

struct AbandonActivityOnDrop(ActivityClaimGuard);

impl Drop for AbandonActivityOnDrop {
    fn drop(&mut self) {
        self.0.abandon();
    }
}

impl ActivityClaimGuard {
    pub(super) fn new(client: &Client, task: &ActivityTask, worker_id: &str) -> Result<Self> {
        let owner = task.lease_owner.as_deref().unwrap_or_default();
        let attempt = task
            .activity_attempt_id
            .as_deref()
            .or(task.attempt_id.as_deref())
            .unwrap_or_default();
        if task.task_id.trim().is_empty()
            || attempt.trim().is_empty()
            || owner.trim().is_empty()
            || owner != worker_id
            || matches!((&task.activity_attempt_id, &task.attempt_id), (Some(left), Some(right)) if left != right)
        {
            return Err(invalid(
                "activity execution requires the worker's actual immutable claim",
            ));
        }
        Ok(Self {
            client: client.clone(),
            task_id: task.task_id.clone(),
            attempt_id: attempt.to_owned(),
            owner: owner.to_owned(),
            active: Arc::new(AtomicBool::new(true)),
            cancellation_receipt: Arc::new(Mutex::new(None)),
            claim: Arc::default(),
        })
    }

    /// The end of the claim, as the Server gave it with the task.
    pub(super) fn claimed_until(self, until: Option<tokio::time::Instant>) -> Self {
        if let Ok(mut claim) = self.claim.lock() {
            claim.until = until;
        }
        self
    }

    /// Whether the claim still holds although a request about it got no usable
    /// answer. An outage says nothing about the claim, which holds until the
    /// lease or deadline ends that the Server last confirmed.
    fn outlasts(&self, error: &Error) -> bool {
        let Ok(mut claim) = self.claim.lock() else {
            return false;
        };
        let now = tokio::time::Instant::now();
        if !self.active.load(Ordering::SeqCst)
            || !self.client.outlasts(error)
            || claim.until.is_none_or(|until| until <= now)
        {
            return false;
        }
        if claim.unanswered_since.is_none() {
            claim.unanswered_since = Some(now);
            tracing::warn!(
                target: "durable_workflow::worker",
                task_id = %self.task_id,
                %error,
                "the Server doesn't answer for a running activity, which goes on while its claim lasts"
            );
        }
        true
    }

    fn confirmed(&self, remaining: Duration) {
        if let Ok(mut claim) = self.claim.lock() {
            let now = tokio::time::Instant::now();
            claim.until = now.checked_add(remaining);
            if let Some(since) = claim.unanswered_since.take() {
                tracing::info!(
                    target: "durable_workflow::worker",
                    task_id = %self.task_id,
                    unanswered_seconds = now.saturating_duration_since(since).as_secs(),
                    "the Server answers for a running activity again"
                );
            }
        }
    }

    fn abandon(&self) {
        self.active.store(false, Ordering::SeqCst);
    }

    /// Caller has already dropped the callback future. Never restores authority.
    async fn acknowledge_stopped(&self) -> Result<()> {
        self.abandon();
        let receipt = self
            .cancellation_receipt
            .lock()
            .map_err(|_| invalid("activity cancellation receipt lock was poisoned"))?
            .clone();
        let Some(receipt) = receipt else {
            return Ok(());
        };
        // The run waits for this confirmation until its cleanup time is over.
        let cleanup = remaining(text(&receipt, "cleanup_deadline_at")?)?;
        let until = tokio::time::Instant::now() + cleanup.unwrap_or_default();
        let mut failures = 0;
        while let Err(error) = self
            .client
            .acknowledge_activity_cancellation(
                &self.task_id,
                &self.attempt_id,
                &self.owner,
                text(&receipt, "request_id")?,
            )
            .await
        {
            failures += 1;
            let delay = worker_outage_delay(failures);
            let stopping = self
                .client
                .worker_storage_admission
                .as_ref()
                .is_some_and(|value| value.stop.load(Ordering::SeqCst));
            if stopping
                || !self.client.outlasts(&error)
                || tokio::time::Instant::now() + delay >= until
            {
                return Err(error);
            }
            tokio::time::sleep(delay).await;
        }
        Ok(())
    }

    fn retain_cancellation_receipt(&self, value: &Value) -> Result<()> {
        if value["can_continue"].as_bool() != Some(false)
            || value["cancel_requested"].as_bool() != Some(true)
        {
            return Ok(());
        }
        let Some(receipt) = value
            .get("cancellation_acknowledgement")
            .filter(|receipt| receipt.is_object())
        else {
            return Ok(());
        };
        if !matches!(
            receipt["callback_state"].as_str(),
            Some("unknown" | "stopped")
        ) || [
            "request_id",
            "root_request_id",
            "cleanup_deadline_at",
            "cancellation_history_event_id",
        ]
        .iter()
        .any(|field| text(receipt, field).is_err())
            || !wire_time::is_valid(text(receipt, "cleanup_deadline_at")?)
        {
            return Ok(());
        }
        let mut retained = self
            .cancellation_receipt
            .lock()
            .map_err(|_| invalid("activity cancellation receipt lock was poisoned"))?;
        if let Some(original) = retained.as_ref() {
            if [
                "request_id",
                "root_request_id",
                "cleanup_deadline_at",
                "cancellation_history_event_id",
            ]
            .iter()
            .any(|field| original[*field] != receipt[*field])
            {
                return Err(invalid(
                    "activity cancellation observation changed its original identity or deadline",
                ));
            }
        } else {
            *retained = Some(receipt.clone());
        }
        Ok(())
    }

    fn boundary(&self) -> Result<()> {
        if !self.active.load(Ordering::SeqCst) {
            self.abandon();
            return Err(Error::ActivityExecutionAbandoned(
                "callback completed or was abandoned".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn observe(&self) -> Result<()> {
        self.boundary()?;
        let result = self
            .client
            .activity_task_status(&self.task_id, &self.attempt_id, &self.owner)
            .await
            .and_then(|value| {
                self.retain_cancellation_receipt(&value)?;
                if value["can_continue"].as_bool() != Some(true)
                    || value["cancel_requested"].as_bool() != Some(false)
                    || value.get("reason") != Some(&Value::Null)
                    || value["task_status"].as_str() != Some("leased")
                    || value["attempt_status"].as_str() != Some("running")
                    || value["activity_status"].as_str() != Some("running")
                {
                    return Err(invalid("activity observation refused continuation"));
                }
                let mut bounds = vec![text(&value, "lease_expires_at")?];
                if let Some(deadlines) = value.get("deadlines").filter(|v| !v.is_null()) {
                    if !deadlines.is_object() {
                        return Err(invalid("activity execution deadlines must be an object"));
                    }
                    for kind in ["heartbeat", "start_to_close", "schedule_to_close"] {
                        if let Some(deadline) = deadlines.get(kind).filter(|v| !v.is_null()) {
                            bounds.push(
                                deadline
                                    .as_str()
                                    .ok_or_else(|| invalid("invalid activity deadline"))?,
                            );
                        }
                    }
                }
                if let Some(session) = value.get("worker_session").filter(|v| !v.is_null()) {
                    if session["status"].as_str() != Some("active")
                        || session["lease_owner"].as_str() != Some(self.owner.as_str())
                    {
                        return Err(invalid(
                            "activity no longer owns its required worker session",
                        ));
                    }
                    bounds.push(text(session, "lease_expires_at")?);
                    bounds.push(text(session, "ttl_expires_at")?);
                }
                let mut lasts = Duration::MAX;
                for bound in bounds {
                    lasts = lasts.min(remaining(bound)?.ok_or_else(|| {
                        invalid("activity ownership or execution deadline elapsed")
                    })?);
                }
                self.boundary()?;
                self.confirmed(lasts);
                Ok(())
            });
        result.or_else(|error| {
            if self.outlasts(&error) {
                return Ok(());
            }
            self.abandon();
            Err(Error::ActivityExecutionAbandoned(error.to_string()))
        })
    }

    pub(super) async fn heartbeat<T: Serialize>(
        &self,
        context: &ActivityContext,
        details: T,
    ) -> Result<ActivityHeartbeatResponse> {
        if context.task_id != self.task_id
            || context.activity_attempt_id != self.attempt_id
            || context.lease_owner != self.owner
            || context.worker_id != self.owner
        {
            self.abandon();
            return Err(Error::ActivityExecutionAbandoned(
                "activity context changed its original claim".into(),
            ));
        }
        self.observe().await?;
        let result = tokio::time::timeout(CONTROL_BUDGET, async {
            let details = AvroValue::from_serialize(&details)?.into_json()?;
            self.boundary()?;
            let value: Value = self.client.request_json(
                reqwest::Method::POST,
                &format!("/worker/activity-tasks/{}/heartbeat", percent_encode_path_segment(&self.task_id)),
                RequestProtocol::Worker("1.20"),
                Some(&json!({"activity_attempt_id":self.attempt_id,"lease_owner":self.owner,"details":details})),
            ).await?;
            if value["task_id"].as_str() != Some(self.task_id.as_str())
                || value["activity_attempt_id"].as_str() != Some(self.attempt_id.as_str())
                || value["lease_owner"].as_str() != Some(self.owner.as_str())
                || value["can_continue"].as_bool() != Some(true)
                || value["cancel_requested"].as_bool() != Some(false)
                || value["heartbeat_recorded"].as_bool() != Some(true)
            {
                return Err(invalid("activity heartbeat lost its original claim"));
            }
            if let Some(session) = context.worker_session() {
                session.track(&value["worker_session"])?;
            }
            serde_json::from_value(value).map_err(Error::from)
        }).await.map_err(|_| Error::Timeout).and_then(|result| result);
        let response = result.or_else(|error| {
            if self.outlasts(&error) {
                return Ok(ActivityHeartbeatResponse {
                    cancel_requested: false,
                    heartbeat_recorded: false,
                    can_continue: Some(true),
                    reason: None,
                    run_closed_reason: None,
                    run_closed_at: None,
                    lease_expires_at: None,
                    last_heartbeat_at: None,
                });
            }
            self.abandon();
            Err(Error::ActivityExecutionAbandoned(error.to_string()))
        })?;
        self.observe().await?;
        Ok(response)
    }
}

/// The time until `bound`, or `None` when it is over.
fn remaining(bound: &str) -> Result<Option<Duration>> {
    let deadline = wire_time::parse_instant(bound)
        .ok_or_else(|| invalid("activity deadline must include a timezone"))?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid("activity observation clock precedes the epoch"))?;
    let millis = i128::from(deadline.as_millisecond())
        - i128::try_from(now.as_millis()).unwrap_or(i128::MAX);
    Ok(u64::try_from(millis)
        .ok()
        .filter(|millis| *millis > 0)
        .map(Duration::from_millis))
}

pub(super) fn cancellation_claim(task: &WorkflowTask) -> Result<(&str, &str)> {
    let owner = task
        .lease_owner
        .as_deref()
        .filter(|owner| !owner.trim().is_empty());
    let run = task.run_id.as_deref().filter(|run| !run.trim().is_empty());
    if task.task_id.trim().is_empty()
        || task.workflow_task_attempt == 0
        || task.workflow_task_attempt > MAX_SEQUENCE
    {
        return Err(invalid(
            "cancellation transport requires a valid task and attempt",
        ));
    }
    Ok((
        owner.ok_or_else(|| invalid("cancellation transport requires the actual lease owner"))?,
        run.ok_or_else(|| invalid("cancellation transport requires the selected durable run"))?,
    ))
}

impl WorkflowHandle {
    /// Request bounded cleanup for whichever run is current.
    pub async fn request_cancellation(
        &self,
        options: CooperativeCancellationOptions,
    ) -> Result<WorkflowCancellationRequest> {
        self.client
            .request_workflow_cancellation(&self.workflow_id, options)
            .await
    }

    /// Request bounded cleanup only while this handle's selected run is current.
    pub async fn request_selected_run_cancellation(
        &self,
        options: CooperativeCancellationOptions,
    ) -> Result<WorkflowCancellationRequest> {
        let run_id = self
            .run_id
            .as_deref()
            .ok_or_else(|| invalid("selected run_id is required"))?;
        self.client
            .request_workflow_run_cancellation(&self.workflow_id, run_id, options)
            .await
    }
}

#[cfg(test)]
mod reopen_order_tests {
    use super::*;

    // #193 review: the next authored sequence follows the highest recorded
    // sequence even when grouped reopens are consumed out of sequence order.
    #[test]
    fn next_sequence_follows_the_highest_recorded_sequence() {
        let mut state = WorkflowState::new(
            crate::one_sided_grouped_reopen_history(Vec::new()),
            "rust-workers".to_string(),
            crate::DEFAULT_CODEC.to_string(),
            None,
        )
        .expect("one-sided grouped reopen history");
        let consumed = state
            .recorded_commands
            .iter()
            .map(RecordedCommand::sequence)
            .collect::<Vec<_>>();
        assert_eq!(consumed, vec![1, 3, 2]);
        state.command_cursor = state.recorded_commands.len();
        assert_eq!(
            state.next_cancellation_sequence().expect("next sequence"),
            4
        );
    }
}

#[cfg(test)]
mod scope_prefix_tests {
    use super::*;

    fn decision(commands: Vec<Value>, opening_sequence: u64) -> WorkflowTaskDecision {
        WorkflowTaskDecision {
            commands,
            condition_resolution_confirmation: None,
            message_stream_cursors: Vec::new(),
            message_stream_waits: Vec::new(),
            cancellation_delivery: None,
            cancellation_scope_opening: Some(cancellation_scope::CancellationScopeOpening {
                sequence: opening_sequence,
                parent_scope_id: "root".into(),
                shield_parent: false,
                command_count: 0,
            }),
            cancellation_scope_delivery: None,
        }
    }

    #[test]
    fn a_side_effect_and_operations_before_an_opening_are_checkpointed() {
        let prefix = decision(
            vec![
                json!({"type":"record_side_effect","result":{"codec":"avro","blob":"AA=="}}),
                json!({"type":"start_timer","delay_seconds":1}),
                json!({"type":"schedule_activity","activity_type":"a"}),
            ],
            4,
        );
        let checkpoint = ScopePrefix::before_boundary(&prefix).expect("checkpointed prefix");
        assert_eq!((checkpoint.start, checkpoint.boundary), (1, 4));
        assert_eq!(checkpoint.commands.len(), 3);
    }

    #[test]
    fn completion_only_commands_keep_the_opening_for_a_later_turn() {
        for command in [
            json!({"type":"open_signal_wait","signal_name":"go"}),
            json!({"type":"open_condition_wait"}),
            json!({"type":"record_local_activity"}),
            json!({"type":"request_scope_cancellation","scope_id":"s"}),
            json!({"type":"cancel_selection_operation"}),
            json!({"type":"signal_external_workflow"}),
            json!({"type":"start_child_workflow","await":"started"}),
        ] {
            let prefix = decision(
                vec![json!({"type":"record_side_effect"}), command.clone()],
                3,
            );
            assert!(ScopePrefix::before_boundary(&prefix).is_none(), "{command}");
        }
        // Nothing to checkpoint, or no boundary.
        assert!(ScopePrefix::before_boundary(&decision(Vec::new(), 1)).is_none());
        let mut plain = decision(vec![json!({"type":"start_timer"})], 2);
        plain.cancellation_scope_opening = None;
        assert!(ScopePrefix::before_boundary(&plain).is_none());
        // A prefix longer than the sequences before the boundary is invalid.
        assert!(ScopePrefix::before_boundary(&decision(
            vec![json!({"type":"start_timer"}), json!({"type":"start_timer"})],
            2
        ))
        .is_none());
    }
}

#[cfg(test)]
#[path = "tests/cooperative_late_signal_sequence.rs"]
mod late_signal_sequence_tests;

#[cfg(test)]
#[path = "tests/scope_opened_after_the_request.rs"]
mod scope_opened_after_the_request_tests;
