//! Steps that [`WorkflowContext::start`] only starts. A cancellation arrives
//! where the workflow waits, never at such a step (sdk-rust#746).

use super::*;

/// Where a cancellation can arrive while the workflow awaits a started step.
#[derive(Clone, Debug)]
struct Place {
    scope: String,
    sequence: u64,
    kind: CancellationCallKind,
    span: u64,
}

/// The step that `start` polls for the first time.
#[derive(Debug, Default)]
pub(super) struct Starting {
    now: bool,
    /// How many commands the task had before the step.
    commands_before: usize,
    place: Option<Place>,
    /// Whether the step belongs to a scope whose cancellation can arrive now.
    in_cancelled_scope: bool,
    open_in_cancelled_scopes: Vec<Place>,
    /// Whether a new step took the cancellation of its scope when it started.
    /// The workflow doesn't see that until it awaits the step.
    delivers: bool,
}

/// A started step that's still open.
#[derive(Debug)]
pub(super) struct StartedStep {
    state: Weak<Mutex<WorkflowState>>,
    place: Place,
    /// Where its commands begin, if this task sends them.
    unsent_from: Option<usize>,
}

impl WorkflowContext {
    pub(super) fn begin_start(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.starting.now = true;
            state.starting.commands_before = state.commands.len();
            state.starting.place = None;
            state.starting.in_cancelled_scope = false;
            state.starting.delivers |= !state.scope_delivers();
        }
    }

    pub(super) fn end_start(&self, open: bool) -> Option<StartedStep> {
        let mut state = self.state.lock().ok()?;
        state.starting.now = false;
        state.starting.delivers &= state.scope_delivers();
        let place = state.starting.place.take().filter(|_| open)?;
        if state.starting.in_cancelled_scope {
            state.starting.open_in_cancelled_scopes.push(place.clone());
        }
        let before = state.starting.commands_before;
        Some(StartedStep {
            state: Arc::downgrade(&self.state),
            place,
            unsent_from: (state.commands.len() > before).then_some(before),
        })
    }

    /// The workflow waits, and no call took a cancellation. If it waits outside
    /// a scope that was cancelled, a started step in the scope takes the
    /// scope's cancellation, so that the Server cancels the scope's steps.
    pub(super) fn deliver_to_started_steps(&self) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        if let Some(sent) = state.sent_before_a_start() {
            state
                .local_activity_requests
                .retain(|request| request.command_index < sent);
        }
        if !state.local_activity_requests.is_empty() {
            return Ok(());
        }
        for place in std::mem::take(&mut state.starting.open_in_cancelled_scopes) {
            if state.cancellation_delivery_pending() || state.cancellation_scope_opening.is_some() {
                break;
            }
            if state.scope_request_passed_by_older_run(&place.scope) {
                continue;
            }
            // Respect the shield active where the workflow waits (sdk-rust#764):
            // a shield holds delivery back until it ends instead of restoring
            // the earlier shield depth where the step started.
            if state.prepare_started_cancellation(
                &place.scope,
                place.sequence,
                place.kind,
                place.span,
            )? {
                // `place` is already recorded in history, so any newly authored
                // commands in this task come after it and will be re-emitted
                // after the scope cancellation is delivered (sdk-rust#747).
                state.commands.clear();
                if let Some(intent) = state
                    .scope_delivery
                    .as_mut()
                    .and_then(|replay| replay.intent.as_mut())
                {
                    intent.command_count = 0;
                }
            }
        }
        Ok(())
    }
}

impl StartedStep {
    /// The workflow awaits the step and it's still open: a cancellation that
    /// was requested arrives here.
    pub(super) fn awaited(&self) {
        let Some(state) = self.state.upgrade() else {
            return;
        };
        let Ok(mut state) = state.lock() else {
            return;
        };
        if let Err(error) = self.take_cancellation(&mut state) {
            state.refuse_step(error);
        }
    }

    fn take_cancellation(&self, state: &mut WorkflowState) -> Result<()> {
        if state.cancellation_delivery_pending() || state.cancellation_scope_opening.is_some() {
            return Ok(());
        }
        let place = &self.place;
        let delivers = state.prepare_started_cancellation(
            &place.scope,
            place.sequence,
            place.kind,
            place.span,
        )?;
        if let Some(from) = self.unsent_from.filter(|_| delivers) {
            // The Server doesn't know the step yet, so it never starts. Steps
            // started after it get their commands from the next task.
            state.commands.truncate(from);
            state.cancellation_delivery_command_count = from;
            state
                .local_activity_requests
                .retain(|request| request.command_index < from);
        }
        Ok(())
    }
}

impl Starting {
    pub(super) fn now(&self) -> bool {
        self.now
    }
}

impl WorkflowState {
    fn scope_delivers(&self) -> bool {
        let delivery = self.scope_delivery.as_ref();
        delivery.is_some_and(|replay| replay.intent.is_some())
    }

    /// How many commands go out if a step took a cancellation when it started.
    /// The workflow went on, and writes the others again in the next task.
    pub(super) fn sent_before_a_start(&self) -> Option<usize> {
        let intent = self.scope_delivery.as_ref()?.intent.as_ref()?;
        self.starting.delivers.then_some(intent.command_count)
    }

    fn note_started(&mut self, place: Place, in_cancelled_scope: bool) {
        // A group comes before its members.
        if self.starting.place.is_none() {
            self.starting.place = Some(place);
            self.starting.in_cancelled_scope = in_cancelled_scope;
        }
    }

    /// Whether the workflow only starts the call where the run's cancellation
    /// could arrive.
    pub(super) fn only_starts(&mut self, delivery: &CancellationDelivery) -> bool {
        if !self.starting.now {
            return false;
        }
        let place = Place {
            scope: "root".into(),
            sequence: delivery.sequence,
            kind: delivery.call_kind,
            span: delivery.sequence_span,
        };
        self.note_started(place, false);
        true
    }

    /// The same for a scope's cancellation. A step that history doesn't have
    /// yet can't start in a cancelled scope, so it takes the cancellation. So
    /// does a step where the Server already prepared the delivery.
    pub(super) fn only_starts_in_scope(
        &mut self,
        index: usize,
        sequence: u64,
        kind: CancellationCallKind,
        span: u64,
        request: &cancellation_scope_history::ScopeRequest,
    ) -> bool {
        if !self.starting.now || index >= self.recorded_commands.len() {
            return false;
        }
        let prepared = self.scope_prepared_at(request, sequence, kind, span);
        let shielded = self.shield_holds(&request.context);
        let scope = self
            .scope_delivery
            .as_ref()
            .map_or("root", |replay| replay.active_scope.as_str())
            .to_owned();
        let place = Place {
            scope,
            sequence,
            kind,
            span,
        };
        // Keep the open unshielded step even when `scope.cancel()` is authored
        // later in the same replay pass (sdk-rust#747); `prepare_started_cancellation`
        // verifies `scope_request_authored` once replay suspends.
        self.note_started(place, !shielded);
        !prepared
    }

    /// Whether the Server prepared the delivery of `request` at this step.
    pub(super) fn scope_prepared_at(
        &self,
        request: &cancellation_scope_history::ScopeRequest,
        sequence: u64,
        kind: CancellationCallKind,
        span: u64,
    ) -> bool {
        self.scope_delivery
            .as_ref()
            .and_then(|replay| {
                replay
                    .canonical
                    .preparations
                    .get(request.context.scope_id())
            })
            .is_some_and(|prepared| {
                let boundary = &prepared.boundary;
                boundary.sequence == sequence
                    && boundary.call_kind == kind
                    && boundary.sequence_span == span
            })
    }
}
