//! Scope delivery: replaying a scope's recorded cancellation request and
//! raising it at the recorded awaited call.

use super::*;
use crate::cancellation_scope_history::{
    boundary_scope_states, CommittedCancellationScopeHistory, ScopeBoundary, ScopeRequest,
};
use crate::cooperative_cancellation::{
    ended_in_a_task, is_local_activity, leaf_call_kind, race_won_by_condition,
};
use crate::wire_time::Timestamp;

/// A cancellation scope's cancellation, raised at the scope call the workflow
/// was awaiting when the Server delivered it (as
/// [`Error::CancellationScopeRequested`]).
///
/// `context` holds the request's reason, cleanup budget and scope ancestry.
/// `delivery` names the awaited call. Code outside the scope keeps running.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("scope cancellation {request_id} was requested", request_id = .context.request_id())]
pub struct CancellationScopeRequested {
    pub context: ScopedCancellationContext,
    pub delivery: CancellationDelivery,
}

#[derive(Clone, Debug)]
pub(super) struct ScopeDeliveryIntent {
    pub context: ScopedCancellationContext,
    pub boundary: CancellationDelivery,
    pub command_count: usize,
    /// The sequence after the commands, if they come after the boundary.
    pub commands_end: Option<u64>,
}

#[derive(Debug)]
pub(super) struct ScopeReplay {
    pub canonical: CommittedCancellationScopeHistory,
    pub tree: cancellation_scope::CancellationScopeHistory,
    pub active_scope: String,
    pub consumed: BTreeSet<u64>,
    pub contexts: BTreeMap<String, (ScopedCancellationContext, Timestamp)>,
    pub boundary_states: BoundaryStates,
    pub cleanup_timers: BTreeMap<u64, Value>,
    pub intent: Option<ScopeDeliveryIntent>,
    /// Requests workflow code authored (`ScopeCancellationRequested` with
    /// `request_outcome: accepted`), by request id, at their step sequence.
    /// Replay delivers such a request only after it has replayed the step.
    pub authored: BTreeMap<String, u64>,
    /// Sequences that update handlers took to request a cancellation.
    update_requests: BTreeSet<u64>,
    /// Signal and condition waits a scope's delivery cancelled
    /// (`SignalWaitCancelled` or `ConditionWaitCancelled` with a scope
    /// block, Server #1808), by the wait's sequence, with the wait's scope.
    pub cancelled_waits: BTreeMap<u64, String>,
    /// Where a cancellation began at a member of a group, by the member's sequence. Only a
    /// member that the workflow left open gets one ([`WorkflowState::leave_open`]).
    left_members: BTreeSet<u64>,
    /// The steps that a delivered cancellation of their scope has reached. A
    /// later one of a scope around it has nothing left to do there.
    reached: BTreeMap<u64, Reached>,
    /// By cancelled scope: the last step that history has before the delivery.
    pub last_before_delivery: BTreeMap<String, u64>,
}

/// How a delivered cancellation of its scope found a step.
#[derive(Debug)]
struct Reached {
    /// The step of the delivery.
    delivery: u64,
    /// [`WorkflowContext::cancellation_scope`] has the rule for an open step.
    open: bool,
}

fn invalid(sequence: u64, detail: &str) -> Error {
    invalid_recorded_history(
        "cancellation_scope_call_mismatch",
        sequence,
        "original scoped call",
        "changed call or authority",
        detail,
    )
}

/// By the scope whose cancellation is delivered: each scope that it reaches.
type BoundaryStates = BTreeMap<String, BTreeMap<String, (ScopedCancellationContext, Timestamp)>>;

/// By each scope that a delivered cancellation reaches: the last step that
/// history has before the delivery. Side effects, version markers and requests
/// don't count: the cancellation never ends such a call.
fn last_before_delivery(
    history: &[HistoryEvent],
    boundary_states: &BoundaryStates,
) -> BTreeMap<String, u64> {
    let (mut last, mut by_scope) = (0, BTreeMap::new());
    for event in history {
        let kind = event.event_type.as_str();
        if kind == "CancellationScopeDelivered" {
            let scopes = event.payload["scope_id"]
                .as_str()
                .and_then(|scope| boundary_states.get(scope));
            for scope in scopes.into_iter().flat_map(BTreeMap::keys) {
                by_scope.entry(scope.clone()).or_insert(last);
            }
        } else if kind.ends_with("Scheduled") || kind.ends_with("Opened") {
            last = last.max(durable_event_sequence(event).unwrap_or(0));
        }
    }
    by_scope
}

/// The steps that had begun when the cancellation of their scope was delivered.
fn steps_reached(
    history: &[HistoryEvent],
    canonical: &CommittedCancellationScopeHistory,
    boundary_states: &BoundaryStates,
    tree: &cancellation_scope::CancellationScopeHistory,
) -> BTreeMap<u64, Reached> {
    if canonical.deliveries.is_empty() {
        return BTreeMap::new();
    }
    let (mut places, mut ends) = (HashMap::new(), HashMap::new());
    for (place, event) in history.iter().enumerate() {
        places.entry(event.raw["id"].as_str()).or_insert(place);
        let kind = event.event_type.as_str();
        if scope_operation_terminal(kind) || kind.ends_with("WaitCancelled") {
            if let Some(sequence) = durable_event_sequence(event) {
                ends.entry(sequence).or_insert(place);
            }
        }
    }
    let at = |event: &HistoryEvent| places.get(&event.raw["id"].as_str()).copied();
    let mut deliveries: Vec<_> = canonical
        .deliveries
        .values()
        .filter_map(|delivered| {
            let scope = delivered.context.scope_id();
            let prepared = at(&canonical.preparations.get(scope)?.event)?;
            let (at, scopes) = (at(&delivered.event)?, boundary_states.get(scope)?);
            Some((prepared, at, &delivered.boundary, scopes))
        })
        .collect();
    // The first one counts, and it can begin at a later step than the next one.
    deliveries.sort_by_key(|(_, delivered, ..)| *delivered);
    let reached = |(begin, event): (usize, &HistoryEvent)| {
        let begins = matches!(
            event.event_type.as_str(),
            "ActivityScheduled"
                | "TimerScheduled"
                | "ChildWorkflowScheduled"
                | "SignalWaitOpened"
                | "ConditionWaitOpened"
        );
        let sequence = durable_event_sequence(event).filter(|_| begins)?;
        let scope = tree.memberships.get(&sequence)?;
        let (prepared, delivered, boundary, _) = deliveries
            .iter()
            .find(|(_, delivered, _, scopes)| begin < *delivered && scopes.contains_key(scope))?;
        let end = ends.get(&sequence).copied();
        // The delivery waits until such a step has stopped.
        let waits = [&event.payload, &event.payload["activity"]]
            .iter()
            .any(|step| step["cancellation_policy"] == "wait_cancellation_completed");
        let stopped = end.is_some_and(|end| history[end].event_type.ends_with("Cancelled"));
        let open_at = |place: &usize| begin < *place && end.is_none_or(|end| *place < end);
        let open = open_at(delivered)
            || (waits || stopped) && open_at(prepared)
            || boundary.interrupts(sequence);
        let delivery = boundary.sequence;
        Some((sequence, Reached { delivery, open }))
    };
    history.iter().enumerate().filter_map(reached).collect()
}

fn scalar(kind: CancellationCallKind) -> bool {
    matches!(
        kind,
        CancellationCallKind::Activity
            | CancellationCallKind::Timer
            | CancellationCallKind::Condition
            | CancellationCallKind::Signal
            | CancellationCallKind::Child
    )
}

pub(super) fn scope_operation_terminal(kind: &str) -> bool {
    matches!(
        kind,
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
    )
}

fn validate_scoped_group_definition(
    descriptor: &ParallelDescriptor,
    recorded: &RecordedCommand,
) -> Result<()> {
    let sequence = recorded.sequence();
    let path = match (&descriptor.operation, recorded) {
        (
            ParallelOperation::Activity { activity_type, .. },
            RecordedCommand::Activity {
                activity_type: original_type,
                execution_mode: original_mode,
                parallel_group_path,
                ..
            },
        ) => {
            if original_type
                .as_ref()
                .is_some_and(|original| original != activity_type)
            {
                return Err(invalid(
                    sequence,
                    "scoped activity changed its original type",
                ));
            }
            if !original_mode.matches_current(&RecordedSnapshotValue::Known(None)) {
                return Err(invalid(
                    sequence,
                    "scoped activity changed its original execution mode",
                ));
            }
            parallel_group_path
        }
        (
            ParallelOperation::Timer(_),
            RecordedCommand::Timer {
                parallel_group_path,
                ..
            },
        ) => parallel_group_path,
        (
            ParallelOperation::ChildWorkflow {
                workflow_type,
                options,
                ..
            },
            RecordedCommand::ChildWorkflow {
                workflow_type: original_type,
                requested_child_id,
                parallel_group_path,
                ..
            },
        ) => {
            if original_type
                .as_ref()
                .is_some_and(|original| original != workflow_type)
            {
                return Err(invalid(
                    sequence,
                    "scoped child changed its original workflow type",
                ));
            }
            ensure_child_id_matches(sequence, requested_child_id, options)?;
            parallel_group_path
        }
        (
            ParallelOperation::Condition { options, .. },
            RecordedCommand::ConditionWait {
                condition_key,
                predicate_identity,
                parallel_group_path,
                ..
            },
        ) => {
            let options = options
                .validate()
                .map_err(Error::InvalidConditionWaitOptions)?;
            if condition_key.as_deref() != Some(options.condition_key.as_str())
                || predicate_identity != &options.predicate_identity
            {
                return Err(invalid(
                    sequence,
                    "scoped condition changed its original key or predicate identity",
                ));
            }
            // Delivery interrupts the original occurrence without evaluating the predicate.
            parallel_group_path
        }
        (
            ParallelOperation::Signal(signal_name),
            RecordedCommand::SignalWait {
                signal_name: original,
                parallel_group_path,
                ..
            },
        ) => {
            if original != signal_name {
                return Err(invalid(
                    sequence,
                    "scoped signal wait changed its original signal name",
                ));
            }
            parallel_group_path
        }
        _ => {
            return Err(invalid(
                sequence,
                "scoped group changed its original member kind",
            ))
        }
    };
    ensure_parallel_path_matches(sequence, path.as_deref(), &descriptor.group_path)
}

fn step_failed(event: &str) -> bool {
    matches!(
        event,
        "ActivityFailed"
            | "ActivityCancelled"
            | "ActivityTimedOut"
            | "ChildRunFailed"
            | "ChildRunCancelled"
            | "ChildRunTerminated"
    )
}

impl ScopeReplay {
    /// Whether the delivery recorded at `sequence` cancels the scope whose code
    /// runs, as its own scope or as one around it.
    pub fn cancels_active_scope_at(&self, sequence: u64) -> bool {
        self.canonical
            .deliveries
            .get(&sequence)
            .is_some_and(|delivered| {
                self.boundary_states[delivered.context.scope_id()].contains_key(&self.active_scope)
            })
    }

    pub fn read(
        history: &[HistoryEvent],
        tree: &cancellation_scope::CancellationScopeHistory,
        run: &str,
        workflow: &str,
        source: cancellation_scope::HistorySource,
    ) -> Result<Self> {
        let canonical =
            CommittedCancellationScopeHistory::read_from(history, run, workflow, source)?;
        // Server #1808: a scope's delivery never fences an `abandon`
        // activity, as Native refuses such a history.
        for scheduled in history.iter().filter(|event| {
            event.event_type == "ActivityScheduled"
                && event.payload["activity"]["cancellation_policy"] == "abandon"
        }) {
            let sequence = durable_event_sequence(scheduled);
            if history.iter().any(|event| {
                event.event_type == "ActivityCancelled"
                    && event.payload.get("cancellation_scope").is_some()
                    && durable_event_sequence(event) == sequence
            }) {
                return Err(invalid(
                    sequence.unwrap_or_default(),
                    "a scope fenced an abandon activity",
                ));
            }
        }
        let mut boundary_states = BTreeMap::new();
        for preparation in canonical.preparations.values() {
            let boundary = &preparation.boundary;
            let supported = if boundary.call_kind == CancellationCallKind::Parallel {
                history
                    .iter()
                    .filter(|event| {
                        durable_event_sequence(event)
                            .is_some_and(|sequence| boundary.interrupts(sequence))
                    })
                    .all(|event| match event.event_type.as_str() {
                        "ActivityScheduled" => !is_local_activity(event),
                        _ => true,
                    })
            } else if boundary.call_kind == CancellationCallKind::SelectionHandle {
                // A selection handle awaited after its selection resolved
                // (Server #1808) names the member's operation range.
                boundary.operation_sequence.is_some()
            } else {
                scalar(boundary.call_kind)
                    && boundary.sequence_span == 1
                    && boundary.operation_sequence.is_none()
            };
            if !supported {
                return Err(Error::CancellationScopeExecutionUnavailable);
            }
            let states = boundary_scope_states(&preparation.context, &preparation.event.payload)?;
            for event in history
                .iter()
                .take_while(|row| row.raw["id"] != preparation.event.raw["id"])
            {
                if event.event_type == "ActivityScheduled"
                    && durable_event_sequence(event)
                        .and_then(|sequence| tree.memberships.get(&sequence))
                        .is_some_and(|scope| states.contains_key(scope))
                    && is_local_activity(event)
                {
                    return Err(Error::CancellationScopeExecutionUnavailable);
                }
            }
            boundary_states.insert(preparation.context.scope_id().to_owned(), states);
        }
        // A scope keeps the cancellation that reached it first. A later one of a
        // scope around it is only about the others (sdk-rust#740).
        let mut deliveries: Vec<_> = canonical.deliveries.values().collect();
        deliveries.sort_by_key(|delivery| delivery.event.raw["sequence"].as_u64());
        let mut delivered_scopes = BTreeSet::new();
        for delivery in deliveries {
            let own = delivery.context.scope_id();
            if delivered_scopes.contains(own) {
                return Err(Error::CancellationScopeExecutionUnavailable);
            }
            if let Some(states) = boundary_states.get_mut(own) {
                states.retain(|scope, _| delivered_scopes.insert(scope.clone()));
            }
        }
        let updates = crate::update_scope::update_request_sequences(history);
        let left_members = history
            .iter()
            .filter(|row| !row.payload["parallel_group_path"].is_null())
            .filter_map(durable_event_sequence)
            .filter(|sequence| {
                canonical.preparations.values().any(|prepared| {
                    prepared.boundary.sequence == *sequence && scalar(prepared.boundary.call_kind)
                })
            })
            .collect();
        let reached = steps_reached(history, &canonical, &boundary_states, tree);
        let last_before_delivery = last_before_delivery(history, &boundary_states);
        Ok(Self {
            left_members,
            reached,
            last_before_delivery,
            canonical,
            tree: tree.clone(),
            active_scope: "root".into(),
            consumed: BTreeSet::new(),
            contexts: BTreeMap::new(),
            boundary_states,
            cleanup_timers: history.iter().filter(|row| row.event_type == "TimerScheduled")
                .filter_map(|row| row.payload.get("cancellation_cleanup").map(|snapshot|
                    (row.payload["sequence"].as_u64().unwrap(), json!({"scope_id":snapshot["scope_id"],
                     "request_id":snapshot["request_id"], "delivery_history_event_id":snapshot["delivery_history_event_id"]})))).collect(),
            update_requests: updates.clone(),
            intent: None,
            authored: history
                .iter()
                .filter(|row| {
                    row.event_type == "ScopeCancellationRequested"
                        && row.payload["request_outcome"] == "accepted"
                        && !row.payload["sequence"]
                            .as_u64()
                            .is_some_and(|sequence| updates.contains(&sequence))
                })
                .filter_map(|row| {
                    Some((
                        row.payload["request_id"].as_str()?.to_owned(),
                        row.payload["sequence"].as_u64()?,
                    ))
                })
                .collect(),
            cancelled_waits: history
                .iter()
                .filter(|row| {
                    matches!(
                        row.event_type.as_str(),
                        "SignalWaitCancelled" | "ConditionWaitCancelled"
                    ) && row.payload.get("cancellation_scope").is_some()
                })
                .filter_map(|row| {
                    Some((
                        row.payload["sequence"].as_u64()?,
                        row.payload["cancellation_scope"]["scope_id"]
                            .as_str()?
                            .to_owned(),
                    ))
                })
                .collect(),
        })
    }

    pub(super) fn consumed_delivery_for_scope(&self, scope: &str) -> Option<&ScopeBoundary> {
        self.canonical.deliveries.values().find(|delivery| {
            self.consumed.contains(&delivery.boundary.sequence)
                && self.boundary_states[delivery.context.scope_id()].contains_key(scope)
        })
    }

    pub fn requested_by_update(&self, sequence: u64) -> bool {
        self.update_requests.contains(&sequence)
    }

    /// Whether the cancellation of its scope found this step open.
    fn found_open(&self, sequence: u64) -> bool {
        self.reached.get(&sequence).is_some_and(|step| step.open)
    }

    /// Whether the cancellation of its scope has already reached this step.
    pub(super) fn reached(&self, sequence: u64) -> bool {
        self.reached.contains_key(&sequence)
    }

    /// Forget the end of each step that the delivery found open, so that it
    /// looks open: awaiting it gives the scope's cancellation.
    pub fn forget_ends(&self, commands: &mut [RecordedCommand]) {
        for command in commands {
            if !self.found_open(command.sequence()) {
                continue;
            }
            match command {
                RecordedCommand::Activity {
                    outcome,
                    result_history_sequence,
                    parallel_group_path: None,
                    ..
                } => (*outcome, *result_history_sequence) = (None, None),
                RecordedCommand::ChildWorkflow {
                    outcome,
                    result_history_sequence,
                    parallel_group_path: None,
                    ..
                } => (*outcome, *result_history_sequence) = (None, None),
                RecordedCommand::Timer {
                    fired,
                    parallel_group_path: None,
                    ..
                } => *fired = false,
                _ => {}
            }
        }
    }

    pub fn bind_commands(
        &self,
        commands: &mut Vec<RecordedCommand>,
        sequences: std::ops::Range<u64>,
    ) -> Result<()> {
        for (&sequence, delivered) in self.canonical.deliveries.range(sequences) {
            let requested = |sequence| self.requested_by_update(sequence);
            let index = commands.partition_point(|command| command.sequence() < sequence);
            if delivered.boundary.call_kind == CancellationCallKind::Parallel {
                let end = commands.partition_point(|command| {
                    delivered.boundary.interrupts(command.sequence())
                        || command.sequence() < sequence
                });
                let original: Vec<_> = commands.drain(index..end).collect();
                // A group the cancellation reached before it was scheduled
                // has no members, but it keeps its sequences.
                let unscheduled = original.is_empty()
                    && RecordedCommand::follows(commands, index, sequence, requested);
                if (!unscheduled && original.len() as u64 != delivered.boundary.sequence_span)
                    || original
                        .iter()
                        .enumerate()
                        .any(|(offset, command)| command.sequence() != sequence + offset as u64)
                {
                    return Err(invalid(
                        sequence,
                        "scope delivery omits an original group member",
                    ));
                }
                commands.insert(
                    index,
                    RecordedCommand::CancellationGroup {
                        sequence,
                        span: delivered.boundary.sequence_span,
                        original,
                    },
                );
                continue;
            }
            if self.left_members.contains(&sequence) {
                // The workflow had left the group. Replay takes this delivery
                // where the workflow awaits a step of the scope, not here.
                continue;
            }
            let original = if commands
                .get(index)
                .is_some_and(|command| command.sequence() == sequence)
            {
                Some(Box::new(commands.remove(index)))
            } else {
                if !RecordedCommand::follows(commands, index, sequence, requested) {
                    return Err(invalid(
                        sequence,
                        "scope delivery skips an earlier authored call",
                    ));
                }
                None
            };
            commands.insert(
                index,
                RecordedCommand::CancellationBoundary {
                    sequence,
                    call_kind: delivered.boundary.call_kind,
                    original,
                },
            );
        }
        Ok(())
    }
}

impl WorkflowState {
    /// Validate the whole group before exposing cancellation to application code.
    pub(super) fn prepare_parallel_scope_cancellation(
        &mut self,
        descriptors: &[ParallelDescriptor],
    ) -> Result<bool> {
        let Some(replay) = &self.scope_delivery else {
            return Ok(false);
        };
        let index = self.command_cursor;
        let sequence = descriptors[0].group_path[0].parallel_group_base_sequence;
        let delivered = replay.canonical.deliveries.get(&sequence);
        if let Some(delivered) = delivered.filter(|_| !replay.left_members.contains(&sequence)) {
            let delivered = delivered.clone();
            let held = self.delivered_after_the_shield(index);
            if !replay.boundary_states[delivered.context.scope_id()]
                .contains_key(&replay.active_scope)
                || self.shield_holds(&delivered.context) && !held
                || delivered.boundary.call_kind != CancellationCallKind::Parallel
            {
                return Err(invalid(
                    sequence,
                    "scoped group changed its original membership, kind or shielding",
                ));
            }
            let Some(RecordedCommand::CancellationGroup { span, original, .. }) =
                self.recorded_commands.get(index).cloned()
            else {
                return Err(invalid(
                    sequence,
                    "scoped group crossed its original delivery boundary",
                ));
            };
            if span != descriptors.len() as u64 {
                return Err(invalid(sequence, "scoped group changed its original span"));
            }
            let original = if original.is_empty() {
                (sequence..sequence + span)
                    .map(|sequence| RecordedCommand::CancellationBoundary {
                        sequence,
                        call_kind: CancellationCallKind::Parallel,
                        original: None,
                    })
                    .collect()
            } else {
                self.validate_scoped_group_members(descriptors, &original)?;
                original
            };
            self.recorded_commands.splice(index..=index, original);
            if held {
                return Ok(false);
            }
            return self
                .replay_scope_cancellation_at(index, CancellationCallKind::Parallel)
                .map(|()| false);
        }
        if replay.intent.is_some() {
            return Ok(true);
        }
        let span = descriptors.len() as u64;
        let in_time = |request: &ScopeRequest| {
            !self.group_ended_before(&descriptors[0].group_path[0], request)
                && self.in_time(sequence..sequence + span, request)
        };
        let Some(request) = replay
            .canonical
            .pending_request_for_scope(&replay.active_scope, &replay.tree, in_time)?
            .cloned()
        else {
            return Ok(false);
        };
        if !replay.contexts.contains_key(request.context.scope_id())
            && self.group_ended_before(&descriptors[0].group_path[0], &request)
        {
            self.leave_open(descriptors, sequence, &request);
            return Ok(false);
        }
        let replay = self.scope_delivery.as_ref().expect("read above");
        if replay.contexts.contains_key(request.context.scope_id()) {
            return Ok(false);
        }
        let kind = CancellationCallKind::Parallel;
        let starts = self.only_starts_in_scope(index, sequence, kind, span, &request);
        if !starts && self.shield_holds(&request.context) {
            return Ok(false);
        }
        if starts || !self.scope_request_authored(request.context.request_id()) {
            // A started group that's prepared as the boundary stays open until
            // the workflow made the request again and awaits the group.
            let prepared = self.scope_prepared_at(&request, sequence, kind, span);
            if prepared {
                self.matched_recorded_pending = true;
                self.command_cursor = scoped_group_end(
                    &self.recorded_commands,
                    index,
                    sequence,
                    span,
                    &descriptors[0].group_path[0].parallel_group_id,
                );
            }
            return Ok(prepared);
        }
        if !self.in_time(sequence..sequence + span, &request) {
            return Ok(false);
        }
        // Recorded commands are in replay order, where a grouped condition
        // member's reopens follow it (#193), so select the original members by
        // sequence rather than by position.
        let original = scoped_group_originals(&self.recorded_commands, sequence, span);
        if !original.is_empty() || index < self.recorded_commands.len() {
            self.validate_scoped_group_members(descriptors, &original)?;
        }
        let boundary = CancellationDelivery {
            request_id: request.context.request_id().into(),
            sequence,
            call_kind: CancellationCallKind::Parallel,
            sequence_span: span,
            operation_sequence: None,
            operation_sequence_span: 1,
        };
        let boundary = self.delivery_begins(
            boundary,
            request.context.scope_id(),
            "prepared scope changed its original authored group",
        )?;
        self.deliver_at(request.context, boundary);
        self.command_cursor = scoped_group_end(
            &self.recorded_commands,
            index,
            sequence,
            span,
            &descriptors[0].group_path[0].parallel_group_id,
        );
        Ok(true)
    }

    /// The workflow goes on after this group, and some members can still be
    /// open. The first of them takes the scope's cancellation if the workflow
    /// waits elsewhere or ends, so that the Server cancels the scope's steps.
    fn leave_open(
        &mut self,
        descriptors: &[ParallelDescriptor],
        base: u64,
        request: &ScopeRequest,
    ) {
        for descriptor in descriptors {
            let sequence = base + descriptor.offset as u64;
            let kind = leaf_call_kind(&descriptor.operation);
            // A timer or a wait does nothing that a cancellation has to stop.
            let runs = matches!(
                kind,
                CancellationCallKind::Activity | CancellationCallKind::Child
            );
            let takes_it = match self.prepared_step(request) {
                Some(prepared) => prepared == sequence,
                None => {
                    !self.ended_before(sequence, request)
                        && !self.passed_since(sequence, request)
                        && !self.abandoned_step(sequence)
                }
            };
            if runs && takes_it {
                self.leave_step_open(sequence, kind, request);
            }
        }
    }

    /// Whether the cancellation that `request` asks for can still be delivered at
    /// one of these steps.
    fn in_time(&self, mut steps: std::ops::Range<u64>, request: &ScopeRequest) -> bool {
        steps.any(|step| !self.ended_before(step, request) && !self.passed_since(step, request))
    }

    /// Whether this request comes too late for the step: it had ended, or the
    /// cancellation of a scope further in has already reached it.
    fn ended_before(&self, sequence: u64, request: &ScopeRequest) -> bool {
        let replay = self.scope_delivery.as_ref();
        if replay.is_some_and(|replay| replay.reached(sequence)) {
            return true;
        }
        self.history_events
            .iter()
            .take(request.history_index)
            .any(|event| {
                durable_event_sequence(event) == Some(sequence)
                    && scope_operation_terminal(&event.event_type)
            })
    }

    /// Whether the task that the worker had when the request came went on past
    /// this step. A delivery that is already prepared keeps its place.
    fn passed_since(&self, sequence: u64, request: &ScopeRequest) -> bool {
        !self.scope_is_prepared(request)
            && self.history_events.iter().any(|event| {
                durable_event_sequence(event) == Some(sequence) && ended_in_a_task(event)
            })
    }

    fn scope_is_prepared(&self, request: &ScopeRequest) -> bool {
        self.prepared_step(request).is_some()
    }

    fn prepared_step(&self, request: &ScopeRequest) -> Option<u64> {
        let preparations = &self.scope_delivery.as_ref()?.canonical.preparations;
        let prepared = preparations.get(request.context.scope_id())?;
        Some(prepared.boundary.sequence)
    }

    /// Whether the workflow left this group before the scope was cancelled,
    /// although some members were still open: a selection had its winner, or a
    /// failed member had ended an ordinary group. A later cancellation is then
    /// delivered at the call the workflow waits for now.
    fn group_ended_before(&self, group: &ParallelGroupMetadata, request: &ScopeRequest) -> bool {
        let base = group.parallel_group_base_sequence;
        let selection = group.parallel_group_id.starts_with("select-calls:");
        let size = group.parallel_group_size as u64;
        let settles = !selection && self.recorded_parallel_policies.settles_within(base, size);
        let prepared = self.scope_is_prepared(request);
        self.history_events
            .iter()
            .enumerate()
            .any(|(index, event)| {
                let earlier = index < request.history_index;
                if selection {
                    return event.event_type == "SelectionResolved"
                        && (earlier || !prepared && race_won_by_condition(event))
                        && event.payload["selection_group_base_sequence"].as_u64() == Some(base);
                }
                earlier
                    && !settles
                    && step_failed(&event.event_type)
                    && durable_event_sequence(event)
                        .is_some_and(|sequence| sequence >= base && sequence - base < size)
            })
    }

    /// A member of this started group or race that the cancellation of its
    /// scope found open, if the group was open then, too. The group is then
    /// cancelled as a whole, also if other members had ended. Members can
    /// belong to different scopes: a cleanup's timer stays in the cancelled one.
    /// A member of a race is a group of its own.
    fn group_found_open(
        &self,
        base: u64,
        size: u64,
        selection: bool,
    ) -> Option<(u64, &CancellationDelivery)> {
        let replay = self.scope_delivery.as_ref()?;
        let members = base..base + size;
        let (&member, found) = replay
            .reached
            .range(members.clone())
            .find(|(_, step)| step.open)?;
        let delivered = &replay.canonical.deliveries[&found.delivery];
        let settles = self.recorded_parallel_policies.settles_within(base, size);
        let ended = |event: &HistoryEvent| {
            if selection {
                return event.event_type == "SelectionResolved"
                    && event.payload["selection_group_base_sequence"].as_u64() == Some(base);
            }
            !settles
                && step_failed(&event.event_type)
                && durable_event_sequence(event).is_some_and(|sequence| {
                    members.contains(&sequence) && !replay.found_open(sequence)
                })
        };
        let ended_before = self
            .history_events
            .iter()
            .take_while(|event| event.raw["id"] != delivered.event.raw["id"])
            .any(ended);
        (!ended_before).then_some((member, &delivered.boundary))
    }

    /// The winner of the selection at `base`. Members of a selection that was
    /// cancelled can end late, and then history has its winner behind that of a
    /// later one.
    pub(super) fn selection_marker(&self, base: u64) -> Option<&SelectionMarker> {
        self.selection_markers
            .iter()
            .find(|marker| marker.selection_group_base_sequence == base)
    }

    /// Leave the selection at `base` behind.
    pub(super) fn pass_selection(&mut self, base: u64) {
        self.selection_markers
            .retain(|marker| marker.selection_group_base_sequence != base);
    }

    fn validate_scoped_group_members(
        &self,
        descriptors: &[ParallelDescriptor],
        original: &[RecordedCommand],
    ) -> Result<()> {
        if descriptors.len() != original.len() {
            return Err(invalid(
                descriptors[0].group_path[0].parallel_group_base_sequence,
                "scoped group omits an original admitted member",
            ));
        }
        let replay = self.scope_delivery.as_ref().unwrap();
        for (descriptor, recorded) in descriptors.iter().zip(original) {
            let sequence =
                descriptor.group_path[0].parallel_group_base_sequence + descriptor.offset as u64;
            if recorded.sequence() != sequence
                || replay.tree.memberships.get(&sequence).map(String::as_str)
                    != Some(replay.active_scope.as_str())
            {
                return Err(invalid(
                    sequence,
                    "scoped group changed its original member address",
                ));
            }
            validate_scoped_group_definition(descriptor, recorded)?;
        }
        Ok(())
    }

    pub(super) fn scope_cleanup_timer_proof(&self, scope: &str) -> Result<Option<Value>> {
        let Some(replay) = &self.scope_delivery else {
            return Ok(None);
        };
        if !replay
            .contexts
            .get(scope)
            .is_some_and(|(context, _)| self.shield_holds(context))
        {
            return Ok(None);
        }
        let delivered = replay.consumed_delivery_for_scope(scope).ok_or_else(|| {
            Error::InvalidCooperativeCancellation(
                "scoped cleanup lacks its consumed original delivery".into(),
            )
        })?;
        Ok(Some(
            json!({"scope_id":delivered.context.scope_id(), "request_id":delivered.context.request_id(),
            "delivery_history_event_id":delivered.event.raw["id"]}),
        ))
    }

    pub(super) fn validate_scope_cleanup_timer(&self, scope: &str, sequence: u64) -> Result<()> {
        let original = self
            .scope_delivery
            .as_ref()
            .and_then(|replay| replay.cleanup_timers.get(&sequence));
        // The delivery can be at a step that the workflow started before the
        // timer. Then the timer isn't part of the cleanup.
        let row =
            |matches: &dyn Fn(&HistoryEvent) -> bool| self.history_events.iter().position(matches);
        let scheduled = row(&|event| {
            event.event_type == "TimerScheduled" && durable_event_sequence(event) == Some(sequence)
        });
        let delivered = self
            .scope_delivery
            .as_ref()
            .and_then(|replay| replay.consumed_delivery_for_scope(scope))
            .and_then(|delivered| row(&|event| event.raw["id"] == delivered.event.raw["id"]));
        if original.is_none() && delivered > scheduled && scheduled.is_some() {
            return Ok(());
        }
        if original != self.scope_cleanup_timer_proof(scope)?.as_ref() {
            return Err(invalid(
                sequence,
                "cleanup timer changed its original delivery or shielding",
            ));
        }
        Ok(())
    }

    pub(super) fn prepare_scalar_scope_cancellation(
        &mut self,
        index: usize,
        kind: CancellationCallKind,
        path: &[ParallelGroupMetadata],
    ) -> Result<bool> {
        let Some(replay) = &self.scope_delivery else {
            return Ok(false);
        };
        if replay.intent.is_some() {
            self.matched_recorded_pending = true;
            return Ok(true);
        }
        let recorded = self.recorded_commands.get(index);
        let sequence = recorded.map(RecordedCommand::sequence);
        let in_time = |request: &ScopeRequest| {
            let too_late = |group| self.group_ended_before(group, request);
            sequence.is_none_or(|sequence| self.in_time(sequence..sequence + 1, request))
                && !path.first().is_some_and(too_late)
        };
        let Some(request) = replay.canonical.pending_request_for_scope(
            &replay.active_scope,
            &replay.tree,
            in_time,
        )?
        else {
            return Ok(false);
        };
        if replay.contexts.contains_key(request.context.scope_id()) {
            return Ok(false);
        }
        let in_time = in_time(request);
        let request = &request.clone();
        let sequence = sequence.map_or_else(|| self.next_scope_cancellation_sequence(), Ok)?;
        let starts = self.only_starts_in_scope(index, sequence, kind, 1, request);
        if !starts && self.shield_holds(&request.context) {
            return Ok(false);
        }
        if starts || !self.scope_request_authored(request.context.request_id()) {
            // A call that only starts here, and that the delivery was prepared
            // at, stays open until it is awaited: a delivery that waited for a
            // child's close is delivered there.
            let prepared_here = path.is_empty()
                && index < self.recorded_commands.len()
                && self.scope_prepared_at(request, sequence, kind, 1);
            if prepared_here {
                self.matched_recorded_pending = true;
                self.command_cursor = index + 1;
            }
            return Ok(prepared_here);
        }
        if !in_time {
            return Ok(false);
        }
        if !scalar(kind) || !path.is_empty() {
            return Err(Error::CancellationScopeExecutionUnavailable);
        }
        let boundary = CancellationDelivery {
            request_id: request.context.request_id().into(),
            sequence,
            call_kind: kind,
            sequence_span: 1,
            operation_sequence: None,
            operation_sequence_span: 1,
        };
        let boundary = self.delivery_begins(
            boundary,
            request.context.scope_id(),
            "prepared scope changed its original authored boundary",
        )?;
        self.deliver_at(request.context.clone(), boundary);
        if index < self.recorded_commands.len() {
            self.command_cursor = index + 1;
        }
        Ok(true)
    }

    /// Where history records the delivery of a scope's cancellation at a step.
    fn scope_delivered_at(&self, sequence: u64) -> Option<usize> {
        self.history_events.iter().position(|event| {
            event.event_type == "CancellationScopeDelivered"
                && event.payload["sequence"].as_u64() == Some(sequence)
        })
    }

    /// A selection handle awaited in a scope (Server #1808): the selection
    /// resolved earlier, and its member is still open. Replays a scope
    /// delivery recorded at this await, and raises the scope's cancellation
    /// for a member whose scope was delivered elsewhere. Otherwise prepares a
    /// delivery here when the handle's scope holds an undelivered request
    /// and the Server's `delivery_call_kinds` lists `selection_handle`.
    /// `Ok(true)` means that delivery is pending at this handle.
    pub(super) fn scope_selection_handle(
        &mut self,
        handle: &DurableOperationHandle,
    ) -> Result<bool> {
        let scope = handle.ctx.cancellation_scope_id.clone();
        let Some(replay) = self.scope_delivery.as_mut() else {
            return Ok(false);
        };
        let cursor = self.command_cursor;
        if let Some(RecordedCommand::CancellationBoundary {
            sequence,
            call_kind: CancellationCallKind::SelectionHandle,
            original: None,
        }) = self.recorded_commands.get(cursor).cloned()
        {
            if let Some(delivered) = replay.canonical.deliveries.get(&sequence).cloned() {
                if delivered.boundary.operation_sequence != Some(handle.base_sequence)
                    && self.member_ended_before(handle, self.scope_delivered_at(sequence))
                {
                    return Ok(false);
                }
                if delivered.boundary.operation_sequence != Some(handle.base_sequence)
                    || delivered.boundary.operation_sequence_span != handle.size as u64
                {
                    return Err(invalid(
                        sequence,
                        "scope delivery targets another selection member",
                    ));
                }
                validate_selection_delivery_handle(self, handle)?;
                return self
                    .replay_scope_cancellation_at(cursor, CancellationCallKind::SelectionHandle)
                    .map(|()| false);
            }
        }
        // The member's scope was delivered at another call: an open member
        // was fenced with it.
        let intended = replay.intent.is_some();
        if let Some(cancelled) = self.cancelled_while_left_open(handle, &scope) {
            return cancelled;
        }
        // Also in a shield: a cleanup can await the loser of the scope's race.
        if let Some((member, _)) =
            self.group_found_open(handle.base_sequence, handle.size as u64, false)
        {
            let scope = self.cancellation_scope_memberships[&member].clone();
            if self.scope_delivered(&scope) {
                return Err(self.scope_cancellation(&scope, &handle.ctx.state)?);
            }
        }
        if intended {
            self.matched_recorded_pending = true;
            return Ok(true);
        }
        let base = handle.base_sequence;
        let in_time = |request: &ScopeRequest| {
            let mut members = base..base + handle.size as u64;
            !members.any(|sequence| self.ended_before(sequence, request))
        };
        let Some(request) = self.request_at_started(&scope, in_time)? else {
            return Ok(false);
        };
        let replay = self.scope_delivery.as_ref().unwrap();
        if replay.contexts.contains_key(request.context.scope_id())
            || !self.scope_request_authored(request.context.request_id())
        {
            return Ok(false);
        }
        if !in_time(&request) {
            return Ok(false);
        }
        validate_selection_delivery_handle(self, handle)?;
        let sequence = self.recorded_commands.get(cursor).map_or_else(
            || self.next_scope_cancellation_sequence(),
            |command| Ok(command.sequence()),
        )?;
        let boundary = CancellationDelivery {
            request_id: request.context.request_id().into(),
            sequence,
            call_kind: CancellationCallKind::SelectionHandle,
            sequence_span: 1,
            operation_sequence: Some(handle.base_sequence),
            operation_sequence_span: handle.size as u64,
        };
        let boundary = self.delivery_begins(
            boundary,
            request.context.scope_id(),
            "prepared scope changed its original selection handle",
        )?;
        self.deliver_at(request.context, boundary);
        Ok(true)
    }

    /// The workflow awaits a member whose scope's cancellation began at a step
    /// that the workflow had left open. A member that ended before that still
    /// has its own result. `None` if there is no such cancellation.
    fn cancelled_while_left_open(
        &mut self,
        handle: &DurableOperationHandle,
        scope: &str,
    ) -> Option<Result<bool>> {
        let replay = self.scope_delivery.as_ref()?;
        let prepared = replay
            .canonical
            .preparations
            .values()
            .find(|prepared| {
                replay.left_members.contains(&prepared.boundary.sequence)
                    && replay.boundary_states[prepared.context.scope_id()].contains_key(scope)
            })?
            .clone();
        if self.shield_holds(&prepared.context) {
            return None;
        }
        let began = self
            .history_events
            .iter()
            .position(|event| event.raw["id"] == prepared.event.raw["id"]);
        if self.member_ended_before(handle, began) {
            return Some(Ok(false));
        }
        let (sequence, kind) = (prepared.boundary.sequence, prepared.boundary.call_kind);
        if !replay.canonical.deliveries.contains_key(&sequence) {
            self.deliver_at(prepared.context, prepared.boundary);
            return Some(Ok(true));
        }
        if !replay.consumed.contains(&sequence) {
            let cancelled = self.consume_scope_delivery(sequence, kind);
            self.see_scope_cancellation(scope);
            return match cancelled {
                Ok(cancelled) => cancelled.map(Err),
                Err(error) => Some(Err(error)),
            };
        }
        Some(
            self.scope_cancellation(scope, &handle.ctx.state)
                .and_then(Err),
        )
    }

    /// Where the cancellation of `scope` is delivered: `here`, where the workflow
    /// waits now, or at the step before it that the delivery was prepared at.
    fn delivery_begins(
        &self,
        here: CancellationDelivery,
        scope: &str,
        changed: &str,
    ) -> Result<CancellationDelivery> {
        let replay = self.scope_delivery.as_ref();
        let Some(prepared) = replay.and_then(|replay| replay.canonical.preparations.get(scope))
        else {
            return Ok(here);
        };
        if prepared.boundary != here && !self.passed(prepared.boundary.sequence) {
            return Err(invalid(here.sequence, changed));
        }
        Ok(prepared.boundary.clone())
    }

    fn passed(&self, sequence: u64) -> bool {
        self.recorded_commands[..self.command_cursor]
            .iter()
            .any(|command| command.sequence() == sequence)
    }

    /// Whether a new scope in `parent` has to wait, because the cancellation of
    /// `parent` is prepared at an earlier step: until it's delivered there, the
    /// Server opens no scope in it, also not in a shield.
    pub(super) fn opening_waits_for_delivery(&mut self, parent: &str) -> bool {
        let Some(replay) = &self.scope_delivery else {
            return false;
        };
        let canonical = &replay.canonical;
        let prepared = canonical.preparations.values().find(|prepared| {
            let sequence = prepared.boundary.sequence;
            !canonical.deliveries.contains_key(&sequence)
                && self.passed(sequence)
                && replay.boundary_states[prepared.context.scope_id()].contains_key(parent)
        });
        let Some(prepared) = prepared.cloned() else {
            return false;
        };
        if replay.intent.is_none() {
            self.deliver_at(prepared.context, prepared.boundary);
        }
        true
    }

    /// The workflow waits at this step for the cancellation. If a delivery has
    /// begun in a scope inside this one, that ends first: the Server delivers
    /// from the inside out. The step there takes it (`deliver_to_started_steps`).
    fn deliver_at(&mut self, context: ScopedCancellationContext, boundary: CancellationDelivery) {
        self.matched_recorded_pending = true;
        if self.delivery_begun_inside(context.scope_id()) {
            return;
        }
        let command_count = self.commands.len();
        if let Some(replay) = &mut self.scope_delivery {
            replay.intent = Some(ScopeDeliveryIntent {
                context,
                boundary,
                command_count,
                commands_end: None,
            });
        }
    }

    fn delivery_begun_inside(&self, scope: &str) -> bool {
        let Some(replay) = &self.scope_delivery else {
            return false;
        };
        let around = |inner: &str| {
            let mut openings = replay.tree.openings.values();
            openings
                .find(|opening| opening.scope_id == inner && !opening.shield_parent)
                .map(|opening| opening.parent_scope_id.as_str())
        };
        let canonical = &replay.canonical;
        canonical.preparations.values().any(|prepared| {
            !canonical
                .deliveries
                .contains_key(&prepared.boundary.sequence)
                && std::iter::successors(around(prepared.context.scope_id()), |id| around(id))
                    .any(|id| id == scope)
        })
    }

    /// Whether `scope` (or an ancestor it isn't shielded from) holds a
    /// request that replay has not delivered yet.
    pub(super) fn scope_request_pending(&self, scope: &str, sequence: u64) -> Result<bool> {
        if scope == "root" {
            return Ok(false);
        }
        let Some(replay) = &self.scope_delivery else {
            return Ok(false);
        };
        Ok(replay
            .canonical
            .pending_request_for_scope(scope, &replay.tree, |request| {
                self.in_time(sequence..sequence + 1, request)
            })?
            .is_some_and(|request| {
                !replay.contexts.contains_key(request.context.scope_id())
                    && !self.shield_holds(&request.context)
            }))
    }

    /// Whether replay has reached the step where workflow code requested
    /// `request_id`. A request made by workflow code is never delivered
    /// before its own request in workflow order. Other requests (a run
    /// cancellation's, or a request the scope already held) are not steps.
    pub(super) fn scope_request_authored(&self, request_id: &str) -> bool {
        let Some(step) = self
            .scope_delivery
            .as_ref()
            .and_then(|replay| replay.authored.get(request_id))
        else {
            return true;
        };
        self.recorded_commands
            .iter()
            .take(self.command_cursor)
            .any(|command| {
                matches!(command, RecordedCommand::ScopeCancellationRequest { sequence, .. }
                    if sequence == step)
            })
    }

    /// A call started earlier and awaited now (see [`WorkflowContext::start`])
    /// is the boundary where a pending scope's or the run's cancellation is
    /// delivered. The command cursor stays where replay has reached.
    pub(super) fn prepare_started_cancellation(
        &mut self,
        scope: &str,
        sequence: u64,
        kind: CancellationCallKind,
        span: u64,
    ) -> Result<bool> {
        if let Some(replay) = &mut self.scope_delivery {
            replay.active_scope = scope.to_owned();
            if replay.intent.is_some() {
                self.matched_recorded_pending = true;
                return Ok(true);
            }
            let in_time = |request: &ScopeRequest| self.in_time(sequence..sequence + span, request);
            if let Some(request) = self.request_at_started(scope, in_time)? {
                let replay = self.scope_delivery.as_ref().unwrap();
                if !replay.contexts.contains_key(request.context.scope_id())
                    && self.scope_request_authored(request.context.request_id())
                    && self.in_time(sequence..sequence + span, &request)
                {
                    if !scalar(kind) && kind != CancellationCallKind::Parallel {
                        return Err(Error::CancellationScopeExecutionUnavailable);
                    }
                    let boundary = self.delivery_begins(
                        CancellationDelivery {
                            request_id: request.context.request_id().into(),
                            sequence,
                            call_kind: kind,
                            sequence_span: span,
                            operation_sequence: None,
                            operation_sequence_span: 1,
                        },
                        request.context.scope_id(),
                        "prepared scope changed its original awaited call",
                    )?;
                    self.deliver_at(request.context, boundary);
                    return Ok(true);
                }
            }
        }
        if scope != "root" {
            return Ok(false);
        }
        let Some(request) = self.cancellation_history.request.as_ref() else {
            return Ok(false);
        };
        let delivery = CancellationDelivery {
            request_id: request.request_id.clone(),
            sequence,
            call_kind: kind,
            sequence_span: span,
            operation_sequence: None,
            operation_sequence_span: 1,
        };
        self.prepare_cancellation_delivery(delivery)
    }

    fn next_scope_cancellation_sequence(&self) -> Result<u64> {
        self.next_sequence()
            .filter(|sequence| *sequence < i64::MAX as u64)
            .ok_or_else(|| invalid(0, "scope cancellation authored sequence overflowed"))
    }

    pub(super) fn replay_scope_cancellation_at(
        &mut self,
        index: usize,
        kind: CancellationCallKind,
    ) -> Result<()> {
        match self.consume_scope_delivery_at(index, kind)? {
            Some(cancelled) => Err(cancelled),
            None => Ok(()),
        }
    }

    /// Consume the committed scope delivery recorded at `index`, if any, and
    /// return the scope's cancellation that awaiting the call raises.
    fn consume_scope_delivery_at(
        &mut self,
        index: usize,
        kind: CancellationCallKind,
    ) -> Result<Option<Error>> {
        let Some(sequence) = self
            .recorded_commands
            .get(index)
            .map(RecordedCommand::sequence)
        else {
            return Ok(None);
        };
        if self.delivered_after_the_shield(index) {
            return Ok(None);
        }
        let own = self.scope_delivery_at(sequence);
        if own.is_some_and(|context| self.shield_holds(context)) {
            return Err(invalid(
                sequence,
                "committed scope delivery changed its original shielding",
            ));
        }
        let error = self.consume_scope_delivery(sequence, kind)?;
        if error.is_none() {
            return Ok(None);
        }
        let span = match kind {
            CancellationCallKind::Parallel => {
                let replay = self.scope_delivery.as_ref().expect("consumed above");
                replay.canonical.deliveries[&sequence]
                    .boundary
                    .sequence_span
            }
            _ => 1,
        };
        self.command_cursor = if kind == CancellationCallKind::Parallel {
            // A condition that a signal left false was opened again. Those
            // openings follow the group's original members (sdk-rust#701).
            let group_id = self
                .recorded_commands
                .iter()
                .skip(index)
                .take(span as usize)
                .find_map(|command| match command {
                    RecordedCommand::ConditionWait {
                        parallel_group_path: Some(path),
                        ..
                    } => path.first().map(|entry| entry.parallel_group_id.clone()),
                    _ => None,
                });
            match group_id {
                Some(id) => scoped_group_end(&self.recorded_commands, index, sequence, span, &id),
                None => index + span as usize,
            }
        } else {
            index + 1
        };
        Ok(error)
    }

    /// The scope's cancellation of the task that still has to see its delivery
    /// at `sequence`, or at the group that this step belongs to.
    /// A member that its group left behind doesn't take one: the workflow gets
    /// that where it waits next.
    pub(super) fn scope_delivery_at(&self, sequence: u64) -> Option<&ScopedCancellationContext> {
        let replay = self.scope_delivery.as_ref()?;
        let (first, delivered) = replay.canonical.deliveries.range(..=sequence).next_back()?;
        let covers = delivered.boundary.call_kind != CancellationCallKind::SelectionHandle
            && sequence < first + delivered.boundary.sequence_span
            && !replay.consumed.contains(first)
            && !replay.left_members.contains(first);
        covers.then_some(&delivered.context)
    }

    /// The workflow sees the cancellation of `scope`, which it received before.
    pub(super) fn see_scope_cancellation(&mut self, scope: &str) {
        let replay = self.scope_delivery.as_ref();
        let delivered = replay.and_then(|replay| replay.consumed_delivery_for_scope(scope));
        if let Some(event) = delivered.map(|delivered| delivered.event.clone()) {
            self.observe_cancellation_delivery(Some(&event));
        }
    }

    /// The place in history where the cancellation of `scope` arrived.
    pub(super) fn scope_cancelled_at(&self, scope: &str) -> Option<u64> {
        let replay = self.scope_delivery.as_ref()?;
        let delivered = replay.consumed_delivery_for_scope(scope)?;
        delivered.event.raw["sequence"].as_u64()
    }

    /// Whether the cancellation of `scope` arrived so far. Replay can know of it
    /// before the workflow gets there: if a member that the workflow left took it,
    /// or a step that the workflow started and awaits later.
    pub(super) fn scope_cancellation_arrived(&self, scope: &str) -> bool {
        let Some(replay) = &self.scope_delivery else {
            return false;
        };
        replay.contexts.contains_key(scope)
            && replay
                .consumed_delivery_for_scope(scope)
                .is_none_or(|delivered| self.has_come_to(&delivered.event))
    }

    pub(super) fn consume_scope_delivery(
        &mut self,
        sequence: u64,
        kind: CancellationCallKind,
    ) -> Result<Option<Error>> {
        let Some(replay) = &self.scope_delivery else {
            return Ok(None);
        };
        let Some(delivered) = replay.canonical.deliveries.get(&sequence).cloned() else {
            return Ok(None);
        };
        let left = replay.left_members.contains(&sequence);
        if replay.consumed.contains(&sequence)
            || delivered.boundary.call_kind != kind
            || !left
                && !replay.boundary_states[delivered.context.scope_id()]
                    .contains_key(&replay.active_scope)
        {
            return Err(invalid(
                sequence,
                "committed scope delivery changed its original call or membership",
            ));
        }
        // A member that the workflow left takes it while the workflow waits
        // elsewhere. So that's not where the workflow sees it.
        if !left {
            self.observe_cancellation_delivery(Some(&delivered.event));
        }
        let replay = self.scope_delivery.as_mut().unwrap();
        replay.consumed.insert(sequence);
        let states = replay.boundary_states[delivered.context.scope_id()].clone();
        replay
            .contexts
            .extend(states.into_iter().map(|(scope, (context, authority))| {
                match delivered.cleanup_ends {
                    Some(end) => (scope, (context.ending_at(end), end)),
                    None => (scope, (context, authority)),
                }
            }));
        // The member's own scope can have its cancellation from before. Then this
        // one only reaches the scopes around it.
        let Some((active_context, _)) = replay.contexts.get(&replay.active_scope).cloned() else {
            return Ok(None);
        };
        Ok(Some(Error::CancellationScopeRequested(Box::new(
            CancellationScopeRequested {
                context: active_context.with_replay(replay_clock::active_binding()),
                delivery: delivered.boundary,
            },
        ))))
    }
}

impl WorkflowContext {
    /// A recorded signal or condition wait that its scope's delivery
    /// cancelled (Server #1808). Once replay has consumed that delivery,
    /// awaiting the wait returns the scope's cancellation (`Some(Err(..))`).
    /// Before then (a wait started earlier, cancelled by a delivery at a later
    /// call) the wait is still open here (`Some(Ok(()))`). `None` for a wait
    /// that no scope cancelled.
    pub(super) fn scope_cancelled_wait(
        &self,
        state: &WorkflowState,
        sequence: u64,
    ) -> Option<Result<()>> {
        let replay = state.scope_delivery.as_ref()?;
        let scope = replay.cancelled_waits.get(&sequence)?;
        if scope != &self.cancellation_scope_id {
            return Some(Err(invalid(
                sequence,
                "scoped wait cancellation names another scope than the wait",
            )));
        }
        let Some((context, _)) = replay.contexts.get(scope) else {
            return Some(Ok(()));
        };
        Some(Err(match replay.consumed_delivery_for_scope(scope) {
            Some(delivered) => {
                Error::CancellationScopeRequested(Box::new(CancellationScopeRequested {
                    context: context
                        .clone()
                        .with_replay(Some(Arc::downgrade(&self.state))),
                    delivery: delivered.boundary.clone(),
                }))
            }
            None => Error::InvalidCooperativeCancellation(
                "scoped request lacks its consumed original delivery".into(),
            ),
        }))
    }

    /// Poll a call that matched an open recorded command earlier in this
    /// replay. Its result can't arrive in this replay, but awaiting it can be
    /// a cancellation boundary.
    pub(super) fn poll_started_call<T>(
        &self,
        sequence: Option<u64>,
        kind: CancellationCallKind,
    ) -> Poll<Result<T>> {
        let Some(sequence) = sequence else {
            return Poll::Pending;
        };
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(_) => return Poll::Ready(Err(Error::WorkflowStatePoisoned)),
        };
        // The scope's cancellation was delivered at another call: awaiting any
        // other call that it found open returns it too, also in a shield. Only
        // a timer of the cleanup began after it.
        let scope = &self.cancellation_scope_id;
        let replay = state.scope_delivery.as_ref();
        let cleans_up = replay.is_some_and(|replay| replay.cleanup_timers.contains_key(&sequence));
        if state.scope_delivered(scope) && !cleans_up {
            return Poll::Ready(state.scope_cancellation(scope, &self.state).and_then(Err));
        }
        if let Some(error) = state.delivered_to_started(&self.cancellation_scope_id, sequence, kind)
        {
            return Poll::Ready(Err(error));
        }
        match state.prepare_started_cancellation(&self.cancellation_scope_id, sequence, kind, 1) {
            Ok(_) => Poll::Pending,
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    /// Whether the scope's cancellation found this started group or race open.
    /// Then the group returns it, or is pending until the workflow has it. Ask
    /// after the members fit their history.
    pub(super) fn group_is_cancelled(
        &self,
        base: u64,
        size: usize,
        selection: bool,
    ) -> Result<bool> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        let found = state.group_found_open(base, size as u64, selection);
        // The group itself takes a delivery that begins at it.
        let Some((member, _)) = found.filter(|(_, delivery)| !delivery.interrupts(base)) else {
            return Ok(false);
        };
        let scope = state.cancellation_scope_memberships[&member].clone();
        if state.scope_delivered(&scope) {
            return Err(state.scope_cancellation(&scope, &self.state)?);
        }
        state.matched_recorded_pending = true;
        state.observation_pending = true;
        Ok(true)
    }

    /// Original metadata only after consuming this context's committed scope delivery.
    #[doc(hidden)]
    pub fn scoped_cancellation_context(&self) -> Result<Option<ScopedCancellationContext>> {
        let state = self
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        Ok(state
            .scope_delivery
            .as_ref()
            .and_then(|replay| replay.contexts.get(&self.cancellation_scope_id))
            .map(|(context, _)| {
                context
                    .clone()
                    .with_replay(Some(Arc::downgrade(&self.state)))
            }))
    }
}

/// The group's original members, by sequence `base..base + span`.
fn scoped_group_originals(
    commands: &[RecordedCommand],
    base: u64,
    span: u64,
) -> Vec<RecordedCommand> {
    (base..base.saturating_add(span))
        .filter_map(|sequence| {
            commands
                .iter()
                .find(|command| command.sequence() == sequence)
                .cloned()
        })
        .collect()
}

/// The cursor just past the group's commands starting at `index`: its original
/// members and any grouped condition reopens of the same group, which replay
/// order places next to them.
fn scoped_group_end(
    commands: &[RecordedCommand],
    index: usize,
    base: u64,
    span: u64,
    group_id: &str,
) -> usize {
    let owned = |command: &RecordedCommand| {
        (base..base.saturating_add(span)).contains(&command.sequence())
            || matches!(
                command,
                RecordedCommand::ConditionWait { parallel_group_path: Some(path), .. }
                    if path.first().is_some_and(|entry| entry.parallel_group_id == group_id)
            )
    };
    index
        + commands
            .iter()
            .skip(index)
            .take_while(|command| owned(command))
            .count()
}
