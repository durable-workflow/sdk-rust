use super::*;

const OPEN_BUDGET: Duration = Duration::from_secs(5);
const MAX_SCOPE_SEQUENCE: u64 = i64::MAX as u64;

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

/// The workflow-task command that requests a scope's cancellation.
pub(crate) const REQUEST_COMMAND: &str = "request_scope_cancellation";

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
        if member == ScopeMember::LocalActivity
            && state.end_at_uncovered_step(cancelled_scope::UncoveredStep::LocalActivity)
        {
            return Err(Error::CancellationScopeExecutionUnavailable);
        }
        if let Err(error) = admit_member(member) {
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
    /// Activities, timers, child workflows, signal and condition waits started from the body's context belong to
    /// the scope, also when they are awaited later. Inside the body,
    /// [`WorkflowContext::current_cancellation_scope`] returns a handle that can
    /// [`CancellationScope::cancel`] it. With `shield_parent` the scope is
    /// outside the propagation of its parent's cancellation, for cleanup.
    ///
    /// After the scope's cancellation arrived, no new step starts in it: each one
    /// returns the same [`Error::CancellationScopeRequested`] at once. Run cleanup
    /// in the body under [`WorkflowContext::cancellation_shield`], or after the scope.
    ///
    /// A step that is still open when the scope's cancellation is delivered gives the
    /// workflow that cancellation, at each await, then and later, also in a shield:
    /// never its own result, and never a failure of its own. The step at which the
    /// workflow gets the cancellation counts as open, even if it had just ended. With
    /// `WaitCancellationCompleted`, the Server asks the step to stop and delivers the
    /// cancellation when it has ended, however it ended. Any other step that ended by
    /// itself before the delivery keeps its result or its failure. A step with the
    /// policy `Abandon` runs to its end, but the workflow never gets its result. A
    /// started group or race that is still open gives the cancellation as a whole.
    ///
    /// If the whole run is cancelled, its cancellation arrives with the scope's
    /// error where that leaves the outermost scope, also as the `source()` of
    /// another error. The steps after it are cleanup steps and need no shield. If
    /// the body handles the error, the next step outside gets the run's own.
    pub async fn cancellation_scope<F, Fut, T>(&self, shield_parent: bool, body: F) -> Result<T>
    where
        F: FnOnce(WorkflowContext) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let scope = self.open_scope(shield_parent).await?;
        let id = scope.ctx.cancellation_scope_id.clone();
        self.run_scope_body(&id, body(scope.ctx)).await
    }

    /// Open a cancellation scope under this context's scope and return its handle.
    ///
    /// The opening is durable: replay returns the same scope. Start the scope's
    /// work from [`CancellationScope::context`], and cancel it with
    /// [`CancellationScope::cancel`]. Needs the same capability as
    /// [`WorkflowContext::cancellation_scope`].
    #[deprecated(
        note = "this scope has no end, so a cleanup after it needs a shield; use `cancellation_scope`"
    )]
    pub async fn open_cancellation_scope(&self, shield_parent: bool) -> Result<CancellationScope> {
        self.open_scope(shield_parent).await
    }

    async fn open_scope(&self, shield_parent: bool) -> Result<CancellationScope> {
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
        self.begin_start();
        let output = match Pin::new(&mut call).poll(&mut TaskContext::from_waker(noop_waker_ref()))
        {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        };
        let seen = self.hold_what_start_saw();
        let arrives = self.hold_cancellation_of_start();
        let step = self.end_start(output.is_none());
        let leaves = output.is_some()
            && self
                .state
                .lock()
                .is_ok_and(|state| state.starting.leaves_scope);
        StartedCall {
            call,
            output,
            step,
            seen: seen.map(|seen| (self.clone(), seen)),
            arrives: arrives.then(|| self.clone()),
            leaves: leaves.then(|| self.clone()),
            cancelled: false,
        }
    }
}

/// A call started with [`WorkflowContext::start`]. Await it for the call's result.
#[must_use = "await a started call to read its result"]
pub struct StartedCall<F: Future> {
    call: F,
    output: Option<F::Output>,
    /// Where a cancellation can arrive while the workflow awaits this call.
    step: Option<started_step::StartedStep>,
    /// The step's end, if history has that before the workflow awaits it.
    seen: Option<(WorkflowContext, replay_clock::Seen)>,
    /// Set if the output is the run's cancellation.
    arrives: Option<WorkflowContext>,
    /// Set if the output is the run's cancellation, from the call's scope.
    leaves: Option<WorkflowContext>,
    /// Whether the scope's cancellation arrives here in place of the output.
    cancelled: bool,
}

impl<F: Future + Unpin> Future for StartedCall<F>
where
    F::Output: Unpin,
{
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        if let Some(ctx) = &self.leaves {
            match ctx.leave_scope_after_start() {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) => {}
                // The output's type is the caller's, so the task fails instead.
                Poll::Ready(Err(error)) => {
                    if let Ok(mut state) = ctx.state.lock() {
                        state.refuse_step(error);
                    }
                    return Poll::Pending;
                }
            }
            self.leaves = None;
        }
        // The step ended after its scope's cancellation was requested. So the
        // cancellation arrives here, as if it were still open.
        if self.output.is_some() && self.step.take().is_some_and(|step| step.awaited()) {
            self.cancelled = true;
        }
        if self.cancelled {
            return Poll::Pending;
        }
        if let Some(output) = self.output.take() {
            if let Some((ctx, seen)) = self.seen.take() {
                ctx.see_what_start_saw(seen);
            }
            if let Some(ctx) = self.arrives.take() {
                ctx.see_cancellation_of_start();
            }
            return Poll::Ready(output);
        }
        let output = Pin::new(&mut self.call).poll(cx);
        // The end of a condition counts here as it will once history has it.
        let step = self.step.as_ref();
        if let Some(step) = step.filter(|step| output.is_pending() || step.sent_an_end()) {
            self.cancelled = step.awaited() && output.is_ready();
        }
        if self.cancelled {
            return Poll::Pending;
        }
        output
    }
}

/// A local activity runs in the worker, so the Server can't cancel it with a scope.
fn admit_member(member: ScopeMember) -> Result<()> {
    if matches!(member, ScopeMember::LocalActivity) {
        return Err(Error::CancellationScopeMemberRefused(
            "a local activity can't run in a cancellation scope; call it outside the scope, or run an ordinary activity there with ctx.activity(...)".into(),
        ));
    }
    Ok(())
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

/// A durable cancellation scope (Server #1800).
///
/// Work started from [`CancellationScope::context`] joins the scope:
/// activities, timers, child workflows, and signal and condition waits.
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
    ///
    /// It reaches every open activity and child workflow that was started in the
    /// scope, whoever awaits it: a dropped call, the loser of a selection, the
    /// members of a failed group, and also if the workflow ends right after it.
    /// A step with the policy `Abandon` runs on.
    pub fn cancel(&self, reason: Option<&str>) -> Result<()> {
        self.ctx.or_fault(self.request(reason, None))
    }

    /// [`CancellationScope::cancel`] with a cleanup budget of 1 to 3600
    /// seconds. The run's execution and run deadlines still cap it.
    pub fn cancel_with_cleanup_timeout(
        &self,
        reason: Option<&str>,
        cleanup_timeout: Duration,
    ) -> Result<()> {
        self.ctx
            .or_fault(self.request(reason, Some(cleanup_timeout)))
    }

    fn request(&self, reason: Option<&str>, cleanup_timeout: Option<Duration>) -> Result<()> {
        let cleanup_timeout_seconds = request_arguments(reason, cleanup_timeout)?;
        let scope_id = self.id();
        let mut state = self
            .ctx
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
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
        let mut command = json!({"type": REQUEST_COMMAND, "scope_id": scope_id});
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
    // The Server would refuse the whole workflow task, each time.
    if reason.is_some_and(|reason| reason.contains('\0')) {
        return Err(Error::InvalidCooperativeCancellation(
            "invalid_scope_cancellation_request: a scope cancellation reason must not contain a NUL character".into(),
        ));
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

    fn poll(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let outcome = self.as_mut().poll_step();
        self.ctx.unless_fault(outcome)
    }
}

impl ScopeOpeningCall {
    fn poll_step(self: Pin<&mut Self>) -> Poll<Result<String>> {
        let mut state = match self.ctx.state.lock() {
            Ok(state) => state,
            Err(_) => return Poll::Ready(Err(Error::WorkflowStatePoisoned)),
        };
        // A recorded scope stays shielded, or not, as it began. In a cancelled
        // scope only a shielded one opens, so there the next one isn't this one.
        let opens = self.shield_parent || !self.ctx.scope_is_over(&state);
        let shield_parent = match state.recorded_commands.get(state.command_cursor) {
            Some(RecordedCommand::CancellationScope { shield_parent, .. }) if opens => {
                *shield_parent
            }
            _ => self.shield_parent || self.ctx.opens_shielded(&state),
        };
        let parent = self.ctx.opening_parent(&state, shield_parent);
        if parent == self.ctx.cancellation_scope_id {
            if let Err(error) = self.ctx.end_step_after_delivery(&mut state) {
                return state.end_step(error);
            }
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
        let sequence = match state.recorded_commands.get(state.command_cursor) {
            Some(recorded) => recorded.sequence(),
            None => state.next_sequence().unwrap_or(u64::MAX),
        };
        if let Some(recorded) = state.recorded_commands.get(state.command_cursor).cloned() {
            return match recorded {
                RecordedCommand::CancellationScope {
                    scope_id,
                    parent_scope_id,
                    ..
                } if parent_scope_id == parent => {
                    state.command_cursor += 1;
                    state.scope_opened(&scope_id, &parent, shield_parent);
                    Poll::Ready(Ok(scope_id))
                }
                recorded => Poll::Ready(Err(invalid_recorded_history(
                    "cancellation_scope_opening_changed",
                    sequence,
                    "original scope opening and parent",
                    recorded.shape(),
                    "authored cancellation scope differs from committed history",
                ))),
            };
        }
        if state.observation_terminal {
            return Poll::Ready(Err(invalid_recorded_history(
                "cancellation_scope_opening_changed",
                sequence,
                "original scope opening",
                "closed history",
                "closed history cannot admit an unrecorded scope",
            )));
        }
        if state.opening_waits_for_delivery(&parent) {
            return Poll::Pending;
        }
        state.cancellation_scope_opening = Some(CancellationScopeOpening {
            sequence,
            parent_scope_id: parent,
            shield_parent,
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
        self.open_cancellation_scope_with_history(task, sequence, parent_scope_id, shield_parent)
            .await
    }

    pub(super) async fn open_cancellation_scope_with_history(
        &self,
        task: &WorkflowTask,
        sequence: u64,
        parent_scope_id: &str,
        shield_parent: bool,
    ) -> Result<CancellationScopeOpenReceipt> {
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
        let managed = self.has_workflow_task_lease();
        let open_path = format!("{path}/cancellation-scopes/open");
        let work = async {
            let receipt = self
                .workflow_task_or_direct_post(&open_path, "1.20", &body, true)
                .await?;
            let first = CancellationScopeOpenReceipt::acknowledge(&receipt, &expected)?;
            let claim = history_loader::HistoryClaim::workflow_task(task, owner);
            let events = self
                .read_history_pages(&claim, Vec::new(), Some(first.to_owned()), None, None)
                .await
                .map_err(|error| match error {
                    Error::Codec(_) => invalid(),
                    error => error,
                })?;
            CancellationScopeOpenReceipt::from_history(&receipt, &events, &expected)
        };
        if managed {
            work.await
        } else {
            tokio::time::timeout(OPEN_BUDGET, work)
                .await
                .map_err(|_| Error::Timeout)?
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scope_takes_every_member_but_a_local_activity() {
        for member in [
            ScopeMember::Activity,
            ScopeMember::Timer,
            ScopeMember::ChildWorkflow,
            ScopeMember::SignalWait,
            ScopeMember::ConditionWait,
        ] {
            admit_member(member).unwrap_or_else(|error| panic!("{member:?}: {error}"));
        }
        let error = admit_member(ScopeMember::LocalActivity).unwrap_err();
        assert!(
            matches!(&error, Error::CancellationScopeMemberRefused(detail)
            if detail.contains("local activity"))
        );
        assert!(error
            .to_string()
            .starts_with("cancellation_scope_member_not_supported: "));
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
            (Some("a\0b".to_owned()), None),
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
