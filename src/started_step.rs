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
    /// How far the workflow had come in history before the step.
    seen_before: replay_clock::Seen,
    /// Whether the run's cancellation had arrived before the step.
    cancelled_before: bool,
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
            state.starting.seen_before = state.replay_clock.seen();
            state.starting.cancelled_before = state.cancel_requested;
            state.starting.place = None;
            state.starting.request = None;
            state.starting.leaves_scope = false;
            state.starting.delivers |= !state.scope_delivers();
        }
    }

    /// History can have the end of the step already, which the first run only
    /// sees where it awaits the step. So its time and place count from there, too.
    pub(super) fn hold_what_start_saw(&self) -> Option<replay_clock::Seen> {
        let mut state = self.state.lock().ok()?;
        let before = state.starting.seen_before;
        state.replay_clock.set_back(before)
    }

    pub(super) fn see_what_start_saw(&self, seen: replay_clock::Seen) {
        if let Ok(mut state) = self.state.lock() {
            state.replay_clock.advance(Some(seen));
        }
    }

    /// The same if history has the run's cancellation at the step: the workflow
    /// can ask for it only from where it awaits the step.
    pub(super) fn hold_cancellation_of_start(&self) -> bool {
        self.state.lock().is_ok_and(|mut state| {
            let arrives = state.cancel_requested && !state.starting.cancelled_before;
            state.cancel_requested &= !arrives;
            arrives
        })
    }

    pub(super) fn see_cancellation_of_start(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.cancel_requested = true;
        }
    }

    pub(super) fn end_start(&self, open: bool) -> Option<StartedStep> {
        let mut state = self.state.lock().ok()?;
        state.starting.now = false;
        state.starting.delivers &= state.scope_delivers();
        let place = state.starting.place.take()?;
        let request = state.starting.request.take();
        // The run's cancellation can arrive at a step that ended after the request.
        let of_the_run = place.scope == "root"
            && state
                .cancellation_history
                .eligible(place.sequence, place.span);
        if !open && request.is_none() && !of_the_run {
            return None;
        }
        if let Some((request, shielded)) = request.filter(|_| open) {
            let step = (place.clone(), request, shielded);
            state.starting.requested.push(step);
        }
        let before = state.starting.commands_before;
        Some(StartedStep {
            state: Arc::downgrade(&self.state),
            place,
            unsent_from: (state.commands.len() > before).then_some(before),
            shielded: state.shielded_from_the_run(),
        })
    }

    /// The workflow waits, and no call took a cancellation. If it waits outside
    /// a scope that was cancelled, a started step in the scope takes the
    /// scope's cancellation, so that the Server cancels the scope's steps. The
    /// same holds if it `ends` while an activity or a child workflow is open.
    pub(super) fn deliver_to_started_steps(&self, ends: bool) -> Result<()> {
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
        state.waits_in_its_scopes(true);
        let steps = std::mem::take(&mut state.starting.requested);
        // With the delivery, the Server cancels every step of the scope, also
        // one in a shield. So a scope with such a step waits for the workflow.
        let shielded = |id: &str| steps.iter().any(|(_, of, shielded)| *shielded && of == id);
        for (place, request, _) in &steps {
            if shielded(request) || (ends && !state.request_stops_a_step(request)) {
                continue;
            }
            if state.goes_on_without_a_boundary() {
                break;
            }
            // A shield in the scope holds the delivery back until it ends.
            state.prepare_started_cancellation(
                &place.scope,
                place.sequence,
                place.kind,
                place.span,
            )?;
        }
        state.waits_in_its_scopes(false);
        state.drop_commands_after_delivery();
        Ok(())
    }

    /// Whether this task cancels a scope whose activities or child workflows
    /// are still open.
    pub(super) fn cancels_open_steps(&self) -> Result<bool> {
        let state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        Ok(state
            .commands
            .iter()
            .filter(|command| command["type"] == cancellation_scope::REQUEST_COMMAND)
            .filter_map(|command| command["scope_id"].as_str())
            .any(|scope| state.has_open_steps(scope)))
    }
}

/// Whether a cancellation of its scope leaves this step running.
fn abandoned(event: &HistoryEvent) -> bool {
    [&event.payload, &event.payload["activity"]]
        .iter()
        .any(|step| step["cancellation_policy"] == "abandon")
}

impl StartedStep {
    /// Whether a condition in the step became true in this task.
    pub(super) fn sent_an_end(&self) -> bool {
        let step = self.place.sequence..self.place.sequence + self.place.span;
        let state = self.state.upgrade();
        state.is_some_and(|state| {
            let state = state.lock();
            state.is_ok_and(|state| state.sent_condition_ends().any(|end| step.contains(&end)))
        })
    }

    /// The workflow awaits the step, and it's open or ended after a cancellation
    /// was requested: the cancellation arrives here.
    pub(super) fn awaited(&self) -> bool {
        let Some(state) = self.state.upgrade() else {
            return false;
        };
        let Ok(mut state) = state.lock() else {
            return false;
        };
        self.take_cancellation(&mut state).unwrap_or_else(|error| {
            state.refuse_step(error);
            true
        })
    }

    fn take_cancellation(&self, state: &mut WorkflowState) -> Result<bool> {
        if state.goes_on_without_a_boundary() {
            return Ok(false);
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
            // local activity or side effect after it must not run again: then the
            // commands up to that one go out, and the next task delivers. So
            // does a step from a shield, where it starts in a cancelled run too.
            let kept = if self.shielded {
                state.commands.len()
            } else {
                state.after_what_ran(from)
            };
            state.commands.truncate(kept);
            state.cancellation_delivery_command_count = kept;
            state
                .local_activity_requests
                .retain(|request| request.command_index < kept);
        }
        Ok(delivers)
    }
}

impl Starting {
    pub(super) fn now(&self) -> bool {
        self.now
    }
}

impl WorkflowState {
    /// Whether the workflow goes on although history lacks something that it
    /// waits for: the delivery of a cancellation or the opening of a scope.
    /// The worker drops what comes now, and runs the workflow again.
    pub(super) fn goes_on_without_a_boundary(&self) -> bool {
        self.cancellation_delivery_pending() || self.cancellation_scope_opening.is_some()
    }

    fn scope_delivers(&self) -> bool {
        let delivery = self.scope_delivery.as_ref();
        delivery.is_some_and(|replay| replay.intent.is_some())
    }

    /// History can have the step that takes a scope's cancellation. Then what
    /// this task has written comes after the delivery, and the workflow writes
    /// it again after it (sdk-rust#747). Only a local activity or side effect that
    /// ran must not run again, so the commands up to it go out before the delivery.
    fn drop_commands_after_delivery(&mut self) {
        let replay = self.scope_delivery.as_ref();
        let Some(intent) = replay.and_then(|replay| replay.intent.as_ref()) else {
            return;
        };
        let at = Some(intent.boundary.sequence);
        let mut events = self.history_events.iter();
        if !events.any(|event| durable_event_sequence(event) == at) {
            return;
        }
        let kept = self.after_what_ran(0);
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

    /// Whether a cancellation was delivered at the recorded step at `index`,
    /// which the workflow starts in a shield. It arrives where the workflow
    /// awaits the step after the shield.
    pub(super) fn delivered_after_the_shield(&self, index: usize) -> bool {
        let Some(command) = self.recorded_commands.get(index) else {
            return false;
        };
        if !self.starting.now {
            return false;
        }
        if let Some(context) = self.scope_delivery_at(command.sequence()) {
            return self.shield_holds(context);
        }
        self.shielded_from_the_run()
            && matches!(
                command,
                RecordedCommand::CancellationBoundary { .. }
                    | RecordedCommand::CancellationGroup { .. }
            )
    }

    /// The cancellation, if history has its delivery at this step of `scope`,
    /// which the workflow started in a shield and awaits now.
    pub(super) fn delivered_to_started(
        &mut self,
        scope: &str,
        sequence: u64,
        kind: CancellationCallKind,
    ) -> Option<Error> {
        if let Some(context) = self.scope_delivery_at(sequence) {
            let own = self.request_of_the_workflow(context.scope_id());
            if self.shield_holds(context) && own.is_none()
                || !self.scope_request_authored(context.request_id())
            {
                return None;
            }
            self.scope_delivery.as_mut()?.active_scope = scope.to_owned();
            return self
                .consume_scope_delivery(sequence, kind)
                .unwrap_or_else(Some);
        }
        let delivery = self.cancellation_history.delivery.as_ref()?;
        let passed = self.recorded_commands[..self.command_cursor]
            .iter()
            .any(|command| command.sequence() == sequence);
        if self.cancellation_consumed
            || self.shielded_from_the_run()
            || !passed
            || (delivery.sequence, delivery.call_kind) != (sequence, kind)
        {
            return None;
        }
        self.cancellation_consumed = true;
        self.cancel_requested = true;
        Some(self.cancellation_error())
    }

    /// Where in history the workflow cancelled `scope` itself, if it has left it.
    fn request_of_the_workflow(&self, scope: &str) -> Option<usize> {
        let mut events = self.history_events.iter();
        let asked = events.position(|event| {
            event.event_type == "ScopeCancellationRequested" && event.payload["scope_id"] == scope
        });
        asked.filter(|_| self.has_left(scope))
    }

    /// The cancellation that arrives where the workflow waits for a step of
    /// `scope`, which it started before. A shield around the wait holds it back.
    /// But if the workflow has left a scope and cancels it, that reaches its
    /// steps in a shield, too. The run can have been cancelled before: then the
    /// request counts from the workflow's own on.
    pub(super) fn request_at_started(
        &self,
        scope: &str,
        in_time: impl Fn(&cancellation_scope_history::ScopeRequest) -> bool,
    ) -> Result<Option<cancellation_scope_history::ScopeRequest>> {
        let Some(replay) = &self.scope_delivery else {
            return Ok(None);
        };
        let pending = replay
            .canonical
            .pending_request_for_scope(scope, &replay.tree, in_time)?;
        if pending.is_none_or(|request| !self.shield_holds(&request.context)) {
            return Ok(pending.cloned());
        }
        let mut found = None;
        let mut scope = scope;
        while let Some(opening) = replay
            .tree
            .openings
            .values()
            .find(|opening| opening.scope_id == scope)
        {
            let request = replay.canonical.pending_requests.get(scope);
            if let (Some(asked), Some(request)) = (self.request_of_the_workflow(scope), request) {
                let mut request = request.clone();
                request.history_index = asked;
                found = Some(request);
            }
            if opening.shield_parent {
                break;
            }
            scope = &opening.parent_scope_id;
        }
        Ok(found)
    }

    /// Where the commands after the last local activity or side effect that ran
    /// begin, but not before `from`.
    fn after_what_ran(&self, from: usize) -> usize {
        let waits = |index| {
            let mut requests = self.local_activity_requests.iter();
            requests.any(|request| request.command_index == index)
        };
        let ran = (from..self.commands.len()).rfind(|&index| {
            let kind = &self.commands[index]["type"];
            kind == "record_side_effect" || kind == "record_local_activity" && !waits(index)
        });
        ran.map_or(from, |index| index + 1)
    }

    /// How many commands go out if a step took a cancellation when it started.
    /// The workflow went on, and writes the others again in the next task.
    pub(super) fn sent_before_a_start(&self) -> Option<usize> {
        let intent = self.scope_delivery.as_ref()?.intent.as_ref()?;
        self.starting.delivers.then_some(intent.command_count)
    }

    /// Whether the scope's cancellation with this ID would stop a step, or has
    /// already begun to.
    fn request_stops_a_step(&self, request: &str) -> bool {
        let Some(replay) = &self.scope_delivery else {
            return false;
        };
        let history = &replay.canonical;
        history
            .pending_requests
            .iter()
            .filter(|(_, pending)| pending.context.request_id() == request)
            .any(|(scope, _)| {
                history.preparations.contains_key(scope) || self.has_open_steps(scope)
            })
    }

    /// Whether cancelling `scope` would stop an activity or a child workflow.
    fn has_open_steps(&self, scope: &str) -> bool {
        let Some(replay) = &self.scope_delivery else {
            return false;
        };
        if replay.contexts.contains_key(scope) {
            return false;
        }
        // The scopes in it that aren't shielded, in the order they opened.
        let mut scopes = BTreeSet::from([scope]);
        for opening in replay.tree.openings.values() {
            if !opening.shield_parent && scopes.contains(opening.parent_scope_id.as_str()) {
                scopes.insert(&opening.scope_id);
            }
        }
        let ended: BTreeSet<_> = self
            .history_events
            .iter()
            .filter(|event| cancellation_scope_replay::scope_operation_terminal(&event.event_type))
            .filter_map(durable_event_sequence)
            .collect();
        let in_history = self.history_events.iter().any(|event| {
            matches!(
                event.event_type.as_str(),
                "ActivityScheduled" | "ChildWorkflowScheduled"
            ) && !abandoned(event)
                && durable_event_sequence(event).is_some_and(|sequence| {
                    let member = self.cancellation_scope_memberships.get(&sequence);
                    member.is_some_and(|scope| scopes.contains(scope.as_str()))
                        && !ended.contains(&sequence)
                        && !replay.reached(sequence)
                })
        });
        in_history
            || self.commands.iter().any(|command| {
                matches!(
                    command["type"].as_str(),
                    Some("schedule_activity" | "start_child_workflow")
                ) && command["cancellation_policy"] != "abandon"
                    && command["cancellation_scope_id"]
                        .as_str()
                        .is_some_and(|scope| scopes.contains(scope))
            })
    }

    /// Whether history has this step with the policy to survive a cancellation.
    pub(super) fn abandoned_step(&self, sequence: u64) -> bool {
        self.history_events
            .iter()
            .any(|event| durable_event_sequence(event) == Some(sequence) && abandoned(event))
    }

    /// A member of a group that the workflow went on after. See
    /// [`WorkflowContext::deliver_to_started_steps`].
    pub(super) fn leave_step_open(
        &mut self,
        sequence: u64,
        kind: CancellationCallKind,
        request: &cancellation_scope_history::ScopeRequest,
    ) {
        let replay = self.scope_delivery.as_ref();
        let place = Place {
            scope: replay.map_or("root", |replay| &replay.active_scope).into(),
            sequence,
            kind,
            span: 1,
        };
        let shielded = self.shield_holds(&request.context);
        let id = request.context.request_id().to_owned();
        self.starting.requested.push((place, id, shielded));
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
    /// yet can't start in a cancelled scope, so it takes the cancellation.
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
        true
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
