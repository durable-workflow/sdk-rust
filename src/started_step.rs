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
    /// The request to cancel the scope of the step, and whether a shield holds
    /// it back. The workflow can reach the request after the step (sdk-rust#747).
    request: Option<(String, bool)>,
    /// The open steps with such a request.
    requested: Vec<(Place, String, bool)>,
    /// Whether the step ended with the cancellation of its scope, which is
    /// also the run's. The workflow doesn't see that until it awaits the step.
    pub(super) leaves_scope: bool,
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
    shielded: bool,
}

impl WorkflowContext {
    pub(super) fn begin_start(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.starting.now = true;
            state.starting.commands_before = state.commands.len();
            state.starting.place = None;
            state.starting.request = None;
            state.starting.leaves_scope = false;
            state.starting.delivers |= !state.scope_delivers();
        }
    }

    pub(super) fn end_start(&self, open: bool) -> Option<StartedStep> {
        let mut state = self.state.lock().ok()?;
        state.starting.now = false;
        state.starting.delivers &= state.scope_delivers();
        let place = state.starting.place.take().filter(|_| open)?;
        if let Some((request, shielded)) = state.starting.request.take() {
            let step = (place.clone(), request, shielded);
            state.starting.requested.push(step);
        }
        let before = state.starting.commands_before;
        Some(StartedStep {
            state: Arc::downgrade(&self.state),
            place,
            unsent_from: (state.commands.len() > before).then_some(before),
            shielded: state.cancellation_shield_depth > 0,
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
        state.drop_commands_after_delivery();
        if !state.local_activity_requests.is_empty() {
            return Ok(());
        }
        let steps = std::mem::take(&mut state.starting.requested);
        // With the delivery, the Server cancels every step of the scope, also
        // one in a shield. So a scope with such a step waits for the workflow.
        let shielded = |id: &str| steps.iter().any(|(_, of, shielded)| *shielded && of == id);
        for (place, request, _) in &steps {
            if shielded(request) {
                continue;
            }
            if state.cancellation_delivery_pending() || state.cancellation_scope_opening.is_some() {
                break;
            }
            // A shield around the wait holds the delivery back until it ends.
            state.prepare_started_cancellation(
                &place.scope,
                place.sequence,
                place.kind,
                place.span,
            )?;
        }
        state.drop_commands_after_delivery();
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
            // started after it get their commands from the next task. But a
            // local activity after it that ran must not run again: then the
            // commands up to that one go out, and the next task delivers. So
            // does a step from a shield, where it starts in a cancelled run too.
            let kept = if self.shielded {
                state.commands.len()
            } else {
                state.after_local_activities(from)
            };
            state.commands.truncate(kept);
            state.cancellation_delivery_command_count = kept;
            state
                .local_activity_requests
                .retain(|request| request.command_index < kept);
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

    /// History can have the step that takes a scope's cancellation. Then what
    /// this task has written comes after the delivery, and the workflow writes
    /// it again after it (sdk-rust#747). Only a local activity that ran must not
    /// run again, so the commands up to it go out before the delivery.
    fn drop_commands_after_delivery(&mut self) {
        let replay = self.scope_delivery.as_ref();
        let Some(intent) = replay.and_then(|replay| replay.intent.as_ref()) else {
            return;
        };
        let at = Some(intent.boundary.sequence);
        let mut events = self.history_events.iter();
        if !events.any(|event| event.payload["sequence"].as_u64() == at) {
            return;
        }
        let kept = self.after_local_activities(0);
        self.commands.truncate(kept);
        self.local_activity_requests
            .retain(|request| request.command_index < kept);
        let next = self.next_sequence();
        let replay = self.scope_delivery.as_mut();
        if let Some(intent) = replay.and_then(|replay| replay.intent.as_mut()) {
            intent.command_count = kept;
            intent.commands_end = next;
        }
    }

    /// Whether the run's cancellation was delivered at the recorded step at
    /// `index`, which the workflow starts in a shield. It arrives where the
    /// workflow awaits the step after the shield.
    pub(super) fn delivered_after_the_shield(&self, index: usize) -> bool {
        self.starting.now
            && self.cancellation_shield_depth > 0
            && matches!(
                self.recorded_commands.get(index),
                Some(
                    RecordedCommand::CancellationBoundary { .. }
                        | RecordedCommand::CancellationGroup { .. }
                )
            )
    }

    /// The run's cancellation, if history has its delivery at this step, which
    /// the workflow started in a shield and awaits now.
    pub(super) fn delivered_to_started(
        &mut self,
        sequence: u64,
        kind: CancellationCallKind,
    ) -> Option<Error> {
        let delivery = self.cancellation_history.delivery.as_ref()?;
        let passed = self.recorded_commands[..self.command_cursor]
            .iter()
            .any(|command| command.sequence() == sequence);
        if self.cancellation_consumed
            || self.cancellation_shield_depth > 0
            || !passed
            || (delivery.sequence, delivery.call_kind) != (sequence, kind)
        {
            return None;
        }
        self.cancellation_consumed = true;
        self.cancel_requested = true;
        Some(self.cancellation_error())
    }

    /// Where the commands after the last local activity that ran begin, but not
    /// before `from`.
    fn after_local_activities(&self, from: usize) -> usize {
        let waits = |index| {
            let mut requests = self.local_activity_requests.iter();
            requests.any(|request| request.command_index == index)
        };
        let ran = (from..self.commands.len()).rfind(|&index| {
            self.commands[index]["type"] == "record_local_activity" && !waits(index)
        });
        ran.map_or(from, |index| index + 1)
    }

    /// How many commands go out if a step took a cancellation when it started.
    /// The workflow went on, and writes the others again in the next task.
    pub(super) fn sent_before_a_start(&self) -> Option<usize> {
        let intent = self.scope_delivery.as_ref()?.intent.as_ref()?;
        self.starting.delivers.then_some(intent.command_count)
    }

    fn note_started(&mut self, place: Place, request: Option<(String, bool)>) {
        // A group comes before its members.
        if self.starting.place.is_none() {
            self.starting.place = Some(place);
            self.starting.request = request;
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
        self.note_started(place, None);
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
        let id = request.context.request_id().to_owned();
        self.note_started(place, Some((id, shielded)));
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
