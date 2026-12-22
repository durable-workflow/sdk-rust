use super::*;
use crate::cancellation_scope_capability::ScopeCapability;

const OPEN_BUDGET: Duration = Duration::from_secs(5);
const MAX_SCOPE_SEQUENCE: u64 = i64::MAX as u64;
const MAX_HISTORY_PAGES: usize = 128;

fn invalid() -> Error {
    Error::InvalidCooperativeCancellation("invalid canonical cancellation scope opening".into())
}

fn identity(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 255
}

fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value[field]
        .as_str()
        .filter(|value| identity(value))
        .ok_or_else(invalid)
}

#[derive(Clone, Debug)]
pub(super) struct CanonicalScopeOpening {
    pub scope_id: String,
    pub parent_scope_id: String,
    pub shield_parent: bool,
}

#[derive(Clone, Default, Debug)]
pub(super) struct CancellationScopeHistory {
    pub openings: BTreeMap<u64, CanonicalScopeOpening>,
    pub memberships: BTreeMap<u64, String>,
}

#[derive(Clone, Copy)]
pub(super) enum HistorySource {
    Worker,
    PortableExport,
}

fn invalid_history(detail: &str) -> Error {
    invalid_recorded_history(
        "invalid_cancellation_scope_history",
        0,
        "canonical scope tree and original membership",
        "invalid history",
        detail,
    )
}

fn starts_with_workflow_start(events: &[HistoryEvent]) -> bool {
    events
        .first()
        .is_some_and(|event| event.event_type == "WorkflowStarted")
        || (events
            .first()
            .is_some_and(|event| event.event_type == "StartAccepted")
            && events
                .get(1)
                .is_some_and(|event| event.event_type == "WorkflowStarted"))
}

impl CancellationScopeHistory {
    pub fn read(events: &[HistoryEvent], run_id: &str) -> Result<Self> {
        Self::read_from(events, run_id, HistorySource::Worker)
    }

    pub(super) fn read_from(
        events: &[HistoryEvent],
        run_id: &str,
        source: HistorySource,
    ) -> Result<Self> {
        let has_scopes = events
            .iter()
            .any(|event| event.event_type == "CancellationScopeOpened");
        if has_scopes && !starts_with_workflow_start(events) {
            return Err(invalid_history(
                "scope history lacks its original workflow start",
            ));
        }
        let mut history = Self::default();
        let mut event_ids = BTreeSet::new();
        let mut scopes = BTreeMap::new();
        let namespace = events.first().and_then(|event| event.raw.get("namespace"));
        // A portable export describes a single run and omits per-event
        // namespaces. The Worker API must still provide them on every event.
        let omits_namespace =
            matches!(source, HistorySource::PortableExport) && namespace.is_none();
        let mut last_event_sequence = 0;
        let mut last_opening = 0;
        for event in events {
            if has_scopes {
                let event_id = event
                    .raw
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|value| identity(value))
                    .ok_or_else(|| invalid_history("missing canonical event identity"))?;
                let sequence = event
                    .raw
                    .get("sequence")
                    .and_then(Value::as_u64)
                    .filter(|value| *value > last_event_sequence && *value <= MAX_SCOPE_SEQUENCE)
                    .ok_or_else(|| invalid_history("canonical event order changed"))?;
                let incoming_namespace = event.raw.get("namespace");
                if !omits_namespace
                    && !incoming_namespace
                        .and_then(Value::as_str)
                        .is_some_and(identity)
                {
                    return Err(invalid_history("missing canonical namespace"));
                }
                if !event_ids.insert(event_id)
                    || namespace != incoming_namespace
                    || !event.payload.is_object()
                    || event.event_type.trim().is_empty()
                {
                    return Err(invalid_history(
                        "canonical event identity, namespace or payload changed",
                    ));
                }
                last_event_sequence = sequence;
            }
            let payload = &event.payload;
            let sequence = payload["sequence"]
                .as_u64()
                .filter(|value| *value > 0 && *value <= MAX_SCOPE_SEQUENCE);
            if event.event_type == "CancellationScopeOpened" {
                let scope_id = text(payload, "scope_id")
                    .map_err(|_| invalid_history("invalid scope identity"))?;
                let parent = text(payload, "parent_scope_id")
                    .map_err(|_| invalid_history("invalid parent identity"))?;
                let sequence =
                    sequence.ok_or_else(|| invalid_history("invalid authored opening sequence"))?;
                let shield = payload["shield_parent"]
                    .as_bool()
                    .ok_or_else(|| invalid_history("invalid shielding"))?;
                if payload["schema"] != "durable-workflow.cancellation-scope/v1"
                    || run_id.is_empty()
                    || payload["workflow_run_id"].as_str() != Some(run_id)
                    || scope_id == "root"
                    || scopes.contains_key(scope_id)
                    || (parent != "root" && !scopes.contains_key(parent))
                    || sequence <= last_opening
                    || history.memberships.contains_key(&sequence)
                {
                    return Err(invalid_history("invalid canonical opening tree"));
                }
                scopes.insert(scope_id, sequence);
                last_opening = sequence;
                history.openings.insert(
                    sequence,
                    CanonicalScopeOpening {
                        scope_id: scope_id.into(),
                        parent_scope_id: parent.into(),
                        shield_parent: shield,
                    },
                );
                continue;
            }
            let admission = matches!(
                event.event_type.as_str(),
                "ActivityScheduled"
                    | "TimerScheduled"
                    | "ChildWorkflowScheduled"
                    | "ConditionWaitOpened"
                    | "SignalWaitOpened"
            );
            let operation = admission
                || matches!(
                    event.event_type.as_str(),
                    "ActivityStarted"
                        | "ActivityCompleted"
                        | "ActivityFailed"
                        | "ActivityTimedOut"
                        | "ActivityCancelled"
                        | "ActivityRetryScheduled"
                        | "TimerFired"
                        | "TimerCancelled"
                        | "ChildRunStarted"
                        | "ChildRunCompleted"
                        | "ChildRunFailed"
                        | "ChildRunCancelled"
                        | "ChildRunTerminated"
                        | "ConditionWaitSatisfied"
                        | "ConditionWaitTimedOut"
                        | "ConditionWaitCancelled"
                        | "SignalWaitReceived"
                        | "SignalWaitTimedOut"
                        | "SignalWaitCancelled"
                );
            if !operation {
                continue;
            }
            let mut membership: Option<&str> = None;
            for snapshot in std::iter::once(payload).chain(
                ["activity", "timer", "child_workflow"]
                    .iter()
                    .filter_map(|name| payload.get(name)),
            ) {
                let Some(value) = snapshot.get("cancellation_scope_id") else {
                    continue;
                };
                let incoming = value
                    .as_str()
                    .filter(|value| identity(value))
                    .ok_or_else(|| invalid_history("invalid operation scope membership"))?;
                if membership.is_some_and(|previous| previous != incoming) {
                    return Err(invalid_history("contradictory operation scope membership"));
                }
                membership = Some(incoming);
            }
            if membership.is_none() && !admission {
                continue;
            }
            let membership = membership.unwrap_or("root");
            if membership != "root"
                && !sequence.is_some_and(|sequence| {
                    scopes
                        .get(membership)
                        .is_some_and(|opening| *opening < sequence)
                })
            {
                return Err(invalid_history(
                    "operation scope was not opened before original admission",
                ));
            }
            let Some(sequence) = sequence else {
                continue;
            };
            if history.openings.contains_key(&sequence)
                || history
                    .memberships
                    .get(&sequence)
                    .is_some_and(|previous| previous != membership)
            {
                return Err(invalid_history(
                    "operation changed its original scope membership",
                ));
            }
            history.memberships.insert(sequence, membership.into());
        }
        Ok(history)
    }
}

#[derive(Clone, Debug)]
pub(super) struct CancellationScopeOpening {
    pub sequence: u64,
    pub parent_scope_id: String,
    pub shield_parent: bool,
    pub command_count: usize,
}

impl WorkflowContext {
    pub(super) fn validate_scope_membership(
        &self,
        state: &mut WorkflowState,
        cursor: usize,
    ) -> Result<()> {
        if !state.allow_cancellation_scope_authoring {
            return Ok(());
        }
        if let Some(replay) = &mut state.scope_delivery {
            replay.active_scope = self.cancellation_scope_id.clone();
        }
        if cursor < state.recorded_commands.len() {
            self.end_step_after_delivery(state)?;
        }
        if let Some(recorded) = state.recorded_commands.get(cursor) {
            let sequence = recorded.sequence();
            if !state.cancellation_scope_memberships.contains_key(&sequence)
                && state
                    .scope_delivery
                    .as_ref()
                    .is_some_and(|replay| replay.cancels_active_scope_at(sequence))
            {
                // The delivery took the place of a step that was never sent, so
                // history knows only the cancelled scope: this one or one
                // around it.
                return Ok(());
            }
            let original = state
                .cancellation_scope_memberships
                .get(&sequence)
                .map(String::as_str)
                .or_else(|| {
                    state
                        .scope_delivery
                        .as_ref()
                        .and_then(|replay| replay.canonical.deliveries.get(&sequence))
                        .map(|delivered| delivered.context.scope_id())
                })
                .unwrap_or("root");
            if original != self.cancellation_scope_id {
                return Err(invalid_recorded_history(
                    "cancellation_scope_membership_changed",
                    sequence,
                    original,
                    &self.cancellation_scope_id,
                    "operation changed the scope where it was created",
                ));
            }
        }
        Ok(())
    }

    /// Put a new command in this context's scope, or refuse a member that
    /// Native's scope contract does not admit, before anything is sent.
    pub(super) fn apply_scope_membership(
        &self,
        state: &mut WorkflowState,
        command: &mut serde_json::Map<String, Value>,
        member: ScopeMember,
    ) -> Result<()> {
        if self.cancellation_scope_id == "root" {
            return Ok(());
        }
        self.end_step_after_delivery(state)?;
        if let Err(error) = admit_member(member, command, state.cancellation_scopes.as_ref()) {
            state.refuse_step(error);
            return Err(Error::CancellationScopeExecutionUnavailable);
        }
        command.insert(
            "cancellation_scope_id".into(),
            json!(self.cancellation_scope_id),
        );
        Ok(())
    }

    /// Open a cancellation scope, then run `body` with a context in it.
    ///
    /// Activities, timers, child workflows and (on Native 3.63.0 and later)
    /// signal and condition waits started from the body's context belong to
    /// the scope, also when they are awaited later. Inside the body,
    /// [`WorkflowContext::current_cancellation_scope`] returns a handle that can
    /// [`CancellationScope::cancel`] it. With `shield_parent` the scope is
    /// outside the propagation of its parent's cancellation, for cleanup.
    ///
    /// Needs a cooperative worker ([`Worker::cooperative_cancellation`]) and a
    /// Server with version 1 of `server_capabilities.cancellation_scopes`.
    /// Otherwise the workflow task fails with
    /// [`Error::CancellationScopeExecutionUnavailable`], which the workflow's code
    /// doesn't get. The Server retries the task, and a worker that supports
    /// scopes goes on with the run.
    ///
    /// After the scope's cancellation arrived, no new step starts in it: each one
    /// returns the same [`Error::CancellationScopeRequested`] at once. Run cleanup
    /// after the scope, or under [`WorkflowContext::cancellation_shield`].
    pub async fn cancellation_scope<F, Fut, T>(&self, shield_parent: bool, body: F) -> Result<T>
    where
        F: FnOnce(WorkflowContext) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let scope = self.open_cancellation_scope(shield_parent).await?;
        body(scope.ctx).await
    }

    /// Open a cancellation scope under this context's scope and return its handle.
    ///
    /// The opening is durable: replay returns the same scope. Start the scope's
    /// work from [`CancellationScope::context`], and cancel it with
    /// [`CancellationScope::cancel`]. Needs the same capability as
    /// [`WorkflowContext::cancellation_scope`].
    pub async fn open_cancellation_scope(&self, shield_parent: bool) -> Result<CancellationScope> {
        let scope_id = ScopeOpeningCall {
            ctx: self.clone(),
            shield_parent,
        }
        .await?;
        let mut scoped = self.clone();
        scoped.cancellation_scope_id = scope_id;
        Ok(CancellationScope { ctx: scoped })
    }

    /// The cancellation scope this context's operations join, or `None` at the
    /// workflow's root.
    pub fn current_cancellation_scope(&self) -> Option<CancellationScope> {
        (self.cancellation_scope_id != "root").then(|| CancellationScope { ctx: self.clone() })
    }

    /// Author `call`'s command in this workflow turn without waiting for its
    /// result, and return a future for the result.
    ///
    /// Workflow code awaits one call at a time, so use this to start several
    /// activities, timers or child workflows (for example in a cancellation
    /// scope) before awaiting any of them. Calls are started in the order of
    /// these calls, so replay sees the same commands.
    pub fn start<F>(&self, mut call: F) -> StartedCall<F>
    where
        F: Future + Unpin,
    {
        let output = match Pin::new(&mut call).poll(&mut TaskContext::from_waker(noop_waker_ref()))
        {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        };
        StartedCall { call, output }
    }
}

/// A call started with [`WorkflowContext::start`]. Await it for the call's result.
#[must_use = "await a started call to read its result"]
pub struct StartedCall<F: Future> {
    call: F,
    output: Option<F::Output>,
}

impl<F: Future + Unpin> Future for StartedCall<F>
where
    F::Output: Unpin,
{
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        if let Some(output) = self.output.take() {
            return Poll::Ready(output);
        }
        Pin::new(&mut self.call).poll(cx)
    }
}

/// Native's scope member rules: refuse what `cancellation_scopes` version 1
/// does not admit before anything is sent.
fn admit_member(
    member: ScopeMember,
    command: &serde_json::Map<String, Value>,
    capability: Option<&ScopeCapability>,
) -> Result<()> {
    let refused = |detail: &str| Err(Error::CancellationScopeMemberRefused(detail.into()));
    match member {
        ScopeMember::LocalActivity => {
            return refused(
                "a local activity can't run in a cancellation scope; call it outside the scope or use a remote activity",
            );
        }
        // Native 3.63.0 lists both waits as members (Server #1808).
        ScopeMember::SignalWait => {
            if !capability.is_some_and(|capability| capability.admits_member("signal_wait")) {
                return Err(wait_refusal(member));
            }
        }
        ScopeMember::ConditionWait => {
            if !capability.is_some_and(|capability| capability.admits_member("condition_wait")) {
                return Err(wait_refusal(member));
            }
        }
        ScopeMember::Activity => {
            let policy = command
                .get("cancellation_policy")
                .and_then(Value::as_str)
                .unwrap_or("try_cancel");
            // Native 3.67.0 lists abandon (Server #1808). Earlier Servers
            // refuse a scoped abandon activity.
            if policy == "abandon"
                && !capability.is_some_and(|capability| capability.admits_activity_policy(policy))
            {
                return refused(
                    "a scoped activity uses CancellationPolicy::Abandon only when the Server lists abandon in cancellation_scopes.activity_cancellation_policies (Native 3.67.0 and later); use TryCancel or WaitCancellationCompleted, or start the activity outside the scope",
                );
            }
            if let Some(capability) = capability {
                if !capability.admits_member("activity")
                    || !capability.admits_activity_policy(policy)
                {
                    return refused(&format!(
                        "the Server's cancellation_scopes does not admit a scoped activity with policy {policy}"
                    ));
                }
            }
        }
        ScopeMember::Timer => {
            if capability.is_some_and(|capability| !capability.admits_member("timer")) {
                return refused("the Server's cancellation_scopes does not admit a scoped timer");
            }
        }
        ScopeMember::ChildWorkflow => {
            // Only Native's advertised scopes run scoped children.
            let Some(capability) = capability else {
                return Err(Error::CancellationScopeExecutionUnavailable);
            };
            let policy = command
                .get("cancellation_policy")
                .and_then(Value::as_str)
                .unwrap_or("abandon");
            if !capability.admits_member("child_workflow")
                || !capability.admits_child_policy(policy)
            {
                return refused(&format!(
                    "the Server's cancellation_scopes does not admit a scoped child workflow with policy {policy}"
                ));
            }
        }
    }
    Ok(())
}

/// The refusal of a signal or condition wait in a scope, on a Server whose
/// `cancellation_scopes` does not list it as a member.
pub(super) fn wait_refusal(member: ScopeMember) -> Error {
    let (wait, kind, outside) = match member {
        ScopeMember::SignalWait => ("signal wait", "signal_wait", "signal"),
        _ => ("condition wait", "condition_wait", "condition"),
    };
    Error::CancellationScopeMemberRefused(format!(
        "a {wait} joins a cancellation scope only when the Server lists {kind} in cancellation_scopes.member_kinds (Native 3.63.0 and later); wait for the {outside} outside the scope"
    ))
}

/// The scope kinds a command can join, for Native's member refusals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ScopeMember {
    Activity,
    LocalActivity,
    Timer,
    ChildWorkflow,
    SignalWait,
    ConditionWait,
}

/// A durable cancellation scope (Server #1800, `cancellation_scopes` version 1).
///
/// Work started from [`CancellationScope::context`] joins the scope:
/// activities, timers, child workflows and, when the Server lists them as
/// members (Native 3.63.0 and later), signal and condition waits.
/// [`CancellationScope::cancel`] requests the scope's cancellation. The
/// request is recorded when the workflow task completes. The Server then
/// fences the scope's activities, timers and open waits, and asks its child
/// workflows to cancel under their `cancellation_policy`. On a later workflow task the call the workflow is
/// awaiting in the scope returns [`Error::CancellationScopeRequested`]. The
/// rest of the workflow keeps running.
#[derive(Clone)]
pub struct CancellationScope {
    ctx: WorkflowContext,
}

impl std::fmt::Debug for CancellationScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancellationScope")
            .field("scope_id", &self.ctx.cancellation_scope_id)
            .finish()
    }
}

/// The longest reason a scope request takes, in characters.
const MAX_REQUEST_REASON: usize = 1000;
/// The cleanup budget a scope request takes, in seconds.
const CLEANUP_TIMEOUT_SECONDS: std::ops::RangeInclusive<u64> = 1..=3600;

impl CancellationScope {
    /// The Server's scope identity, recorded in history.
    pub fn id(&self) -> &str {
        &self.ctx.cancellation_scope_id
    }

    /// A workflow context whose activities, timers, child workflows and waits
    /// join this scope.
    pub fn context(&self) -> &WorkflowContext {
        &self.ctx
    }

    /// Request this scope's cancellation, with the Server's default cleanup
    /// budget (30 seconds).
    ///
    /// The request is recorded when the workflow task completes, at this
    /// call's place in the workflow's command order. The cancellation reaches
    /// workflow code later, as [`Error::CancellationScopeRequested`] from the
    /// scope's call that the workflow is awaiting. Requesting a scope that
    /// already holds a request (from an earlier call or the run's own
    /// cancellation) records the request and keeps the first one.
    pub fn cancel(&self, reason: Option<&str>) -> Result<()> {
        self.request(reason, None)
    }

    /// [`CancellationScope::cancel`] with a cleanup budget of 1 to 3600
    /// seconds. The run's execution and run deadlines still cap it.
    pub fn cancel_with_cleanup_timeout(
        &self,
        reason: Option<&str>,
        cleanup_timeout: Duration,
    ) -> Result<()> {
        self.request(reason, Some(cleanup_timeout))
    }

    fn request(&self, reason: Option<&str>, cleanup_timeout: Option<Duration>) -> Result<()> {
        let cleanup_timeout_seconds = request_arguments(reason, cleanup_timeout)?;
        let scope_id = self.id();
        let mut state = self
            .ctx
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        if state.cancellation_scopes.is_none() {
            state.refuse_step(Error::CancellationScopeExecutionUnavailable);
            return Err(Error::CancellationScopeExecutionUnavailable);
        }
        if let Some(recorded) = state.recorded_commands.get(state.command_cursor).cloned() {
            return match recorded {
                RecordedCommand::ScopeCancellationRequest {
                    scope_id: original, ..
                } if original == scope_id => {
                    state.command_cursor += 1;
                    Ok(())
                }
                RecordedCommand::ScopeCancellationRequest {
                    sequence,
                    scope_id: original,
                } => Err(invalid_recorded_history(
                    "scope_cancellation_request_changed",
                    sequence,
                    &original,
                    scope_id,
                    "workflow code requested another scope's cancellation than history recorded",
                )),
                other => Err(command_mismatch(&other, "scope cancellation request")),
            };
        }
        let mut command =
            json!({"type": cancellation_scope_capability::REQUEST_COMMAND, "scope_id": scope_id});
        if let Some(reason) = reason {
            command["reason"] = json!(reason);
        }
        if let Some(seconds) = cleanup_timeout_seconds {
            command["cleanup_timeout_seconds"] = json!(seconds);
        }
        state.commands.push(command);
        Ok(())
    }
}

/// Validate a scope request's reason and cleanup budget, and return the
/// budget in whole seconds (rounded up).
pub(super) fn request_arguments(
    reason: Option<&str>,
    cleanup_timeout: Option<Duration>,
) -> Result<Option<u64>> {
    if reason.is_some_and(|reason| reason.chars().count() > MAX_REQUEST_REASON) {
        return Err(Error::InvalidCooperativeCancellation(format!(
            "invalid_scope_cancellation_request: a scope cancellation reason is at most {MAX_REQUEST_REASON} characters"
        )));
    }
    cleanup_timeout
        .map(|timeout| {
            let seconds = timeout
                .as_secs()
                .saturating_add(u64::from(timeout.subsec_nanos() > 0));
            CLEANUP_TIMEOUT_SECONDS
                .contains(&seconds)
                .then_some(seconds)
                .ok_or_else(|| {
                    Error::InvalidCooperativeCancellation(
                        "invalid_scope_cancellation_request: a scope cleanup timeout is 1 to 3600 seconds".into(),
                    )
                })
        })
        .transpose()
}

/// `ScopeCancellationRequested` step events as recorded commands at their
/// authored sequences (Server #1800).
pub(super) fn recorded_scope_requests(
    events: &[HistoryEvent],
    scopes: &CancellationScopeHistory,
    run_id: &str,
) -> Result<Vec<RecordedCommand>> {
    let mut requests = Vec::new();
    // An update handler's requests are not workflow code's steps (#551).
    let updates = crate::update_scope::update_request_sequences(events);
    for event in events.iter().filter(|event| {
        event.event_type == "ScopeCancellationRequested"
            && !event.payload["sequence"]
                .as_u64()
                .is_some_and(|sequence| updates.contains(&sequence))
    }) {
        let payload = &event.payload;
        let sequence = payload["sequence"]
            .as_u64()
            .filter(|sequence| *sequence > 0 && *sequence <= MAX_SCOPE_SEQUENCE);
        let scope_id = payload["scope_id"].as_str().filter(|value| identity(value));
        let (Some(sequence), Some(scope_id)) = (sequence, scope_id) else {
            return Err(invalid_history("invalid scope cancellation request step"));
        };
        let opened_before = scopes
            .openings
            .iter()
            .any(|(opening, scope)| *opening < sequence && scope.scope_id == scope_id);
        if payload["schema"] != "durable-workflow.scope-cancellation-request/v1"
            || payload["workflow_run_id"].as_str() != Some(run_id)
            || !matches!(
                payload["request_outcome"].as_str(),
                Some("accepted" | "existing")
            )
            || !opened_before
        {
            return Err(invalid_history(
                "scope cancellation request names no scope opened before it",
            ));
        }
        requests.push(RecordedCommand::ScopeCancellationRequest {
            sequence,
            scope_id: scope_id.into(),
        });
    }
    Ok(requests)
}

struct ScopeOpeningCall {
    ctx: WorkflowContext,
    shield_parent: bool,
}

impl Future for ScopeOpeningCall {
    type Output = Result<String>;

    fn poll(self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let mut state = match self.ctx.state.lock() {
            Ok(state) => state,
            Err(_) => return Poll::Ready(Err(Error::WorkflowStatePoisoned)),
        };
        if !state.allow_cancellation_scope_authoring {
            state.refuse_step(Error::CancellationScopeExecutionUnavailable);
            return state.end_step(Error::CancellationScopeExecutionUnavailable);
        }
        let parent = self.ctx.opening_parent(&state, self.shield_parent);
        if parent == self.ctx.cancellation_scope_id {
            if let Err(error) = self.ctx.end_step_after_delivery(&mut state) {
                return state.end_step(error);
            }
        }
        if state.cancellation_consumed {
            return Poll::Ready(Err(Error::CancellationScopeExecutionUnavailable));
        }
        if state
            .cancellation_scope_opening
            .as_ref()
            .is_some_and(|opening| opening.command_count != state.commands.len())
        {
            return Poll::Ready(Err(invalid_history(
                "workflow authored commands after an uncommitted opening",
            )));
        }
        let sequence = (state.command_cursor as u64)
            .saturating_add(state.commands.len() as u64)
            .saturating_add(1);
        if let Some(recorded) = state.recorded_commands.get(state.command_cursor).cloned() {
            return match recorded {
                RecordedCommand::CancellationScope {
                    sequence: original,
                    scope_id,
                    parent_scope_id,
                    shield_parent,
                } if original == sequence
                    && parent_scope_id == parent
                    && shield_parent == self.shield_parent =>
                {
                    state.command_cursor += 1;
                    Poll::Ready(Ok(scope_id))
                }
                recorded => Poll::Ready(Err(invalid_recorded_history(
                    "cancellation_scope_opening_changed",
                    sequence,
                    "original scope opening, parent and shielding",
                    recorded.shape(),
                    "authored cancellation scope differs from committed history",
                ))),
            };
        }
        if state.history_events.iter().any(|event| {
            matches!(
                event.event_type.as_str(),
                "WorkflowCompleted"
                    | "WorkflowFailed"
                    | "WorkflowCancelled"
                    | "WorkflowTerminated"
                    | "WorkflowContinuedAsNew"
            )
        }) {
            return Poll::Ready(Err(invalid_recorded_history(
                "cancellation_scope_opening_changed",
                sequence,
                "original scope opening",
                "closed history",
                "closed history cannot admit an unrecorded scope",
            )));
        }
        state.cancellation_scope_opening = Some(CancellationScopeOpening {
            sequence,
            parent_scope_id: parent,
            shield_parent: self.shield_parent,
            command_count: state.commands.len(),
        });
        Poll::Pending
    }
}

/// A scope opening proved against complete history on its original claim.
/// This proof does not advertise scoped workflow execution support.
#[derive(Clone, Debug)]
pub struct CancellationScopeOpenReceipt {
    scope_id: String,
    history_event_id: String,
    sequence: u64,
    parent_scope_id: String,
    shield_parent: bool,
    duplicate: bool,
    history: Vec<HistoryEvent>,
}

impl CancellationScopeOpenReceipt {
    pub fn scope_id(&self) -> &str {
        &self.scope_id
    }
    pub fn history_event_id(&self) -> &str {
        &self.history_event_id
    }
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn parent_scope_id(&self) -> &str {
        &self.parent_scope_id
    }
    pub fn shield_parent(&self) -> bool {
        self.shield_parent
    }
    pub fn duplicate(&self) -> bool {
        self.duplicate
    }
    pub fn history(&self) -> &[HistoryEvent] {
        &self.history
    }

    fn acknowledge<'a>(receipt: &'a Value, expected: &Value) -> Result<&'a str> {
        if expected
            .as_object()
            .ok_or_else(invalid)?
            .iter()
            .any(|(key, value)| key != "namespace" && receipt.get(key) != Some(value))
            || receipt["opened"].as_bool() != Some(true)
            || receipt["duplicate"].as_bool().is_none()
            || receipt["claim_released"].as_bool() != Some(false)
            || receipt.get("created_task_ids") != Some(&json!([]))
            || receipt.get("reason") != Some(&Value::Null)
            || text(receipt, "scope_id")? == "root"
        {
            return Err(invalid());
        }
        text(receipt, "history_event_id")?;
        receipt["history_refresh_page_token"]
            .as_str()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(invalid)
    }

    fn from_history(receipt: &Value, events: &[Value], expected: &Value) -> Result<Self> {
        Self::acknowledge(receipt, expected)?;
        let kind = |index: usize| {
            events
                .get(index)
                .and_then(|event| event.get("event_type").or_else(|| event.get("type")))
                .and_then(Value::as_str)
        };
        if kind(0) != Some("WorkflowStarted")
            && !(kind(0) == Some("StartAccepted") && kind(1) == Some("WorkflowStarted"))
        {
            return Err(invalid());
        }
        let mut event_ids = BTreeSet::new();
        let mut scopes = BTreeSet::new();
        let mut last_event_sequence = 0;
        let mut last_scope_sequence = 0;
        let mut found = false;
        let mut history = Vec::with_capacity(events.len());
        for event in events {
            let event_id = text(event, "id")?;
            let event_sequence = event["sequence"].as_u64().ok_or_else(invalid)?;
            let payload = &event["payload"];
            let event_kind = event
                .get("event_type")
                .or_else(|| event.get("type"))
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(invalid)?;
            if !event_ids.insert(event_id)
                || event_sequence <= last_event_sequence
                || event_sequence > MAX_SCOPE_SEQUENCE
                || event.get("namespace") != expected.get("namespace")
                || !payload.is_object()
            {
                return Err(invalid());
            }
            last_event_sequence = event_sequence;
            if event_kind == "CancellationScopeOpened" {
                let scope_id = text(payload, "scope_id")?;
                let parent = text(payload, "parent_scope_id")?;
                let sequence = payload["sequence"].as_u64().ok_or_else(invalid)?;
                if payload["schema"] != "durable-workflow.cancellation-scope/v1"
                    || payload.get("workflow_run_id") != expected.get("workflow_run_id")
                    || scope_id == "root"
                    || scopes.contains(scope_id)
                    || (parent != "root" && !scopes.contains(parent))
                    || payload["shield_parent"].as_bool().is_none()
                    || sequence <= last_scope_sequence
                    || sequence > MAX_SCOPE_SEQUENCE
                {
                    return Err(invalid());
                }
                scopes.insert(scope_id);
                last_scope_sequence = sequence;
                if Some(event_id) == receipt["history_event_id"].as_str() {
                    if ["scope_id", "sequence", "parent_scope_id", "shield_parent"]
                        .iter()
                        .any(|field| payload.get(*field) != receipt.get(*field))
                    {
                        return Err(invalid());
                    }
                    found = true;
                }
            }
            history.push(serde_json::from_value(event.clone()).map_err(|_| invalid())?);
        }
        if !found {
            return Err(invalid());
        }
        CancellationScopeHistory::read(&history, text(expected, "workflow_run_id")?)
            .map_err(|_| invalid())?;
        Ok(Self {
            scope_id: text(receipt, "scope_id")?.into(),
            history_event_id: text(receipt, "history_event_id")?.into(),
            sequence: receipt["sequence"].as_u64().ok_or_else(invalid)?,
            parent_scope_id: text(receipt, "parent_scope_id")?.into(),
            shield_parent: receipt["shield_parent"].as_bool().ok_or_else(invalid)?,
            duplicate: receipt["duplicate"].as_bool().ok_or_else(invalid)?,
            history,
        })
    }
}

impl Client {
    /// Open a scope and prove its canonical identity on the original claim.
    ///
    /// This explicit protocol 1.20 operation keeps one five-second budget for
    /// lost acknowledgement recovery and all history pages. No lease, worker
    /// capability or cancellation execution authority is added by this proof.
    pub async fn open_cancellation_scope_on_claim(
        &self,
        task: &WorkflowTask,
        sequence: u64,
        parent_scope_id: &str,
        shield_parent: bool,
    ) -> Result<CancellationScopeOpenReceipt> {
        self.open_cancellation_scope_with_history(
            task,
            sequence,
            parent_scope_id,
            shield_parent,
            None,
        )
        .await
        .map(|(receipt, _)| receipt)
    }

    pub(super) async fn open_cancellation_scope_with_history(
        &self,
        task: &WorkflowTask,
        sequence: u64,
        parent_scope_id: &str,
        shield_parent: bool,
        tracked: Option<&tracked_history::ClaimSnapshot>,
    ) -> Result<(
        CancellationScopeOpenReceipt,
        Option<tracked_history::TrackedWorkflowTaskHistory>,
    )> {
        let (owner, run_id) = cooperative_cancellation::cancellation_claim(task)?;
        if [
            task.task_id.as_str(),
            owner,
            run_id,
            parent_scope_id,
            self.namespace.as_str(),
        ]
        .iter()
        .any(|value| !identity(value))
            || sequence == 0
            || sequence > MAX_SCOPE_SEQUENCE
        {
            return Err(invalid());
        }
        let expected = json!({"task_id":task.task_id, "workflow_run_id":run_id,
            "lease_owner":owner, "workflow_task_attempt":task.workflow_task_attempt,
            "sequence":sequence, "parent_scope_id":parent_scope_id,
            "shield_parent":shield_parent, "namespace":self.namespace});
        let path = format!(
            "/worker/workflow-tasks/{}",
            percent_encode_path_segment(&task.task_id)
        );
        let body = json!({"lease_owner":owner, "workflow_task_attempt":task.workflow_task_attempt,
            "sequence":sequence, "parent_scope_id":parent_scope_id,"shield_parent":shield_parent});
        tokio::time::timeout(OPEN_BUDGET, async {
            let open_path = format!("{path}/cancellation-scopes/open");
            let request = || self.request_json::<Value, _>(reqwest::Method::POST,
                &open_path, RequestProtocol::Worker("1.20"), Some(&body));
            let receipt = match request().await {
                Err(error) if worker_operation_is_retryable(&error) => request().await?,
                result => result?,
            };
            let first = CancellationScopeOpenReceipt::acknowledge(&receipt, &expected)?;
            if let Some(claim) = tracked {
                let history = self.refresh_tracked_workflow_task_history(claim, first).await?;
                let events = history.events.iter().map(serde_json::to_value)
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let proved = CancellationScopeOpenReceipt::from_history(&receipt, &events, &expected)?;
                return Ok((proved, Some(history)));
            }
            let mut token = Some(first.to_owned());
            let mut seen = BTreeSet::new();
            let mut events = Vec::new();
            while let Some(current) = token.take() {
                if seen.len() >= MAX_HISTORY_PAGES || !seen.insert(current.clone()) { return Err(invalid()); }
                let page: Value = self.request_json(reqwest::Method::POST, &format!("{path}/history"),
                    RequestProtocol::Worker("1.20"), Some(&json!({"lease_owner":owner,
                        "workflow_task_attempt":task.workflow_task_attempt, "next_history_page_token":current,
                        "history_page_size":WORKFLOW_HISTORY_PAGE_SIZE}))).await?;
                if page["task_id"].as_str() != Some(task.task_id.as_str())
                    || page["workflow_task_attempt"].as_u64() != Some(task.workflow_task_attempt)
                { return Err(invalid()); }
                let batch = page["history_events"].as_array().ok_or_else(invalid)?;
                if batch.len() > WORKFLOW_HISTORY_PAGE_SIZE || batch.iter().any(|event| !event.is_object()) {
                    return Err(invalid());
                }
                token = match page.get("next_history_page_token") {
                    Some(Value::Null) => None,
                    Some(Value::String(next)) if !next.trim().is_empty() && !batch.is_empty() => Some(next.clone()),
                    _ => return Err(invalid()),
                };
                events.extend(batch.iter().cloned());
            }
            CancellationScopeOpenReceipt::from_history(&receipt, &events, &expected)
                .map(|proved| (proved, None))
        }).await.map_err(|_| Error::Timeout)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(policy: Option<&str>) -> serde_json::Map<String, Value> {
        let mut command = serde_json::Map::new();
        if let Some(policy) = policy {
            command.insert("cancellation_policy".into(), json!(policy));
        }
        command
    }

    fn refusal(member: ScopeMember, policy: Option<&str>) -> String {
        match admit_member(
            member,
            &command(policy),
            Some(&ScopeCapability::native_v1()),
        ) {
            Err(Error::CancellationScopeMemberRefused(detail)) => detail,
            other => panic!("{member:?} with {policy:?} was not refused: {other:?}"),
        }
    }

    #[test]
    fn native_scopes_admit_activities_timers_and_children() {
        let native = ScopeCapability::native_v1();
        for (member, policy) in [
            (ScopeMember::Activity, None),
            (ScopeMember::Activity, Some("try_cancel")),
            (ScopeMember::Activity, Some("wait_cancellation_completed")),
            // Native 3.67.0 lists abandon for scoped activities (Server #1808).
            (ScopeMember::Activity, Some("abandon")),
            (ScopeMember::Timer, None),
            (ScopeMember::ChildWorkflow, None),
            (ScopeMember::ChildWorkflow, Some("try_cancel")),
            (
                ScopeMember::ChildWorkflow,
                Some("wait_cancellation_completed"),
            ),
            (ScopeMember::ChildWorkflow, Some("abandon")),
            // Native 3.63.0 lists both waits (Server #1808).
            (ScopeMember::SignalWait, None),
            (ScopeMember::ConditionWait, None),
        ] {
            admit_member(member, &command(policy), Some(&native))
                .unwrap_or_else(|error| panic!("{member:?} {policy:?}: {error}"));
        }
    }

    #[test]
    fn waits_local_activities_and_abandoned_activities_are_refused() {
        // A Server before Native 3.63.0 lists no wait member.
        let earlier = ScopeCapability::native_v1().without_wait_members();
        for (member, kind) in [
            (ScopeMember::SignalWait, "signal_wait"),
            (ScopeMember::ConditionWait, "condition_wait"),
        ] {
            assert!(matches!(
                admit_member(member, &command(None), Some(&earlier)),
                Err(Error::CancellationScopeMemberRefused(detail)) if detail.contains(kind)
            ));
        }
        assert!(refusal(ScopeMember::LocalActivity, None).contains("local activity"));
        // A Server before Native 3.67.0 does not list abandon.
        let earlier = ScopeCapability::native_v1().without_scoped_abandon();
        assert!(matches!(
            admit_member(ScopeMember::Activity, &command(Some("abandon")), Some(&earlier)),
            Err(Error::CancellationScopeMemberRefused(detail))
                if detail.contains("Abandon") && detail.contains("activity_cancellation_policies")
        ));
        admit_member(
            ScopeMember::Activity,
            &command(Some("try_cancel")),
            Some(&earlier),
        )
        .expect("try_cancel stays admitted");
        // Without the capability the same members are still refused.
        assert!(matches!(
            admit_member(ScopeMember::SignalWait, &command(None), None),
            Err(Error::CancellationScopeMemberRefused(_))
        ));
        assert!(matches!(
            admit_member(ScopeMember::Activity, &command(Some("abandon")), None),
            Err(Error::CancellationScopeMemberRefused(detail)) if detail.contains("Abandon")
        ));
        let error = Error::CancellationScopeMemberRefused("detail".into());
        assert!(error
            .to_string()
            .starts_with("cancellation_scope_member_not_supported: "));
    }

    #[test]
    fn a_scoped_child_needs_the_advertised_capability() {
        assert!(matches!(
            admit_member(ScopeMember::ChildWorkflow, &command(None), None),
            Err(Error::CancellationScopeExecutionUnavailable)
        ));
        let unsupported = Error::CancellationScopeExecutionUnavailable.to_string();
        assert!(unsupported.starts_with("cancellation_scope_execution_not_supported: Rust worker"));
        assert!(unsupported.contains("server_capabilities.cancellation_scopes version 1"));
    }

    #[test]
    fn a_request_takes_a_short_reason_and_a_bounded_cleanup_budget() {
        assert_eq!(request_arguments(None, None).unwrap(), None);
        assert_eq!(
            request_arguments(Some("customer withdrew"), Some(Duration::from_secs(120))).unwrap(),
            Some(120)
        );
        assert_eq!(
            request_arguments(None, Some(Duration::from_millis(1500))).unwrap(),
            Some(2)
        );
        assert_eq!(
            request_arguments(Some(&"é".repeat(1000)), Some(Duration::from_secs(3600))).unwrap(),
            Some(3600)
        );
        for (reason, timeout) in [
            (Some("x".repeat(1001)), None),
            (None, Some(Duration::ZERO)),
            (None, Some(Duration::from_secs(3601))),
        ] {
            let error = request_arguments(reason.as_deref(), timeout).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("invalid_scope_cancellation_request"),
                "{error}"
            );
        }
    }
}
