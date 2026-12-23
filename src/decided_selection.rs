//! A selection that is decided when it begins (.github#942).
//!
//! If a member already has its result, it wins at once, the first one in the
//! list, and the selection starts nothing: a condition that holds, or a signal
//! that has arrived. Opened, its wait would miss the signal, because the
//! Server only wakes a run for a later one.
//!
//! The worker records the winner as a side effect that only this module writes
//! and reads. Without it, replay couldn't tell such a selection from the next
//! one, and a predicate that reads a later signal could name another winner.
//!
//! Releases up to 6.11.1 opened every member in any case. A selection that was
//! recorded that way replays as it was recorded.

use super::*;

/// The key that marks the recorded side effect. Its value is the member's index.
const WINNER: &str = "durable_workflow.selection_winner";
/// The ID of the signal that won.
const SIGNAL: &str = "signal_id";

/// What the recorded side effect says about a selection.
struct Record {
    index: usize,
    signal: Option<String>,
}

impl Record {
    fn read(value: &AvroValue) -> Option<Self> {
        let AvroValue::Map(entries) = value else {
            return None;
        };
        let Some(AvroValue::Long(index)) = entries.get(WINNER) else {
            return None;
        };
        Some(Self {
            index: usize::try_from(*index).ok()?,
            signal: match entries.get(SIGNAL) {
                Some(AvroValue::String(id)) => Some(id.clone()),
                _ => None,
            },
        })
    }

    fn value(&self) -> AvroValue {
        let index = i64::try_from(self.index).unwrap_or(i64::MAX);
        let mut entries = BTreeMap::from([(WINNER.to_owned(), AvroValue::Long(index))]);
        if let Some(id) = &self.signal {
            entries.insert(SIGNAL.to_owned(), AvroValue::String(id.clone()));
        }
        AvroValue::Map(entries)
    }

    fn at_cursor(state: &WorkflowState) -> Option<(u64, Self)> {
        match state.recorded_commands.get(state.command_cursor)? {
            RecordedCommand::SideEffect { sequence, value } => {
                Self::read(value).map(|record| (*sequence, record))
            }
            _ => None,
        }
    }
}

/// Whether a recorded side effect belongs to a selection, not to the workflow.
pub(super) fn is_record(value: &AvroValue) -> bool {
    Record::read(value).is_some()
}

/// The sequence of the next step, if it records a decided selection.
pub(super) fn recorded_sequence(state: &WorkflowState) -> Option<u64> {
    Record::at_cursor(state).map(|(sequence, _)| sequence)
}

/// How a new selection begins.
pub(super) enum Start {
    /// No member is decided, so all of them start.
    Open,
    /// A signal of the selection has arrived, and the Server delivers it in the
    /// next workflow task. Until then nothing starts.
    Wait,
    Decided(Box<SelectionResult>),
}

/// A member of a decided selection.
enum Member {
    /// Another member had already won.
    Unstarted(Box<ParallelOperation>),
    /// The workflow awaited it afterwards, which started it.
    Leaf(Box<ParallelLeafCall>),
    Group(Box<ParallelCall>),
    Succeeded(ParallelResult),
    Failed(Error),
    Cancelled,
}

#[derive(Clone)]
pub(super) struct UnstartedMember(Arc<Mutex<Member>>);

impl UnstartedMember {
    fn new(member: Member) -> Self {
        Self(Arc::new(Mutex::new(member)))
    }

    /// Cancel a member that never started. One that started afterwards is an
    /// ordinary operation and goes on.
    pub(super) fn cancel(&self) -> Result<()> {
        let mut member = self.0.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
        if matches!(*member, Member::Unstarted(_)) {
            *member = Member::Cancelled;
        }
        Ok(())
    }

    /// Start the member when it is first awaited, once.
    pub(super) fn poll(
        &self,
        handle: &DurableOperationHandle,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<ParallelResult>> {
        let mut member = self.0.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
        if matches!(*member, Member::Unstarted(_)) {
            let Member::Unstarted(operation) = std::mem::replace(&mut *member, Member::Cancelled)
            else {
                unreachable!("matched an unstarted member");
            };
            *member = match *operation {
                ParallelOperation::Group(children) => {
                    Member::Group(Box::new(ParallelCall::new(handle.ctx.clone(), children)))
                }
                operation => Member::Leaf(Box::new(parallel_leaf_call(
                    &handle.ctx,
                    operation,
                    Vec::new(),
                ))),
            };
        }
        let outcome = match &mut *member {
            Member::Leaf(call) => call
                .poll_avro_value(cx)
                .map(|outcome| outcome.and_then(ParallelAvroResult::into_json_result)),
            Member::Group(call) => Pin::new(call.as_mut())
                .poll(cx)
                .map_ok(ParallelResult::Group)
                .map_err(|error| match error {
                    // As for a group that lost after it had started.
                    Error::ParallelFailed(failure) => *failure.cause,
                    error => error,
                }),
            Member::Succeeded(value) => return Poll::Ready(Ok(value.clone())),
            Member::Failed(error) => {
                return Poll::Ready(Err(again(error).unwrap_or_else(|| cancelled(handle))))
            }
            Member::Cancelled | Member::Unstarted(_) => return Poll::Ready(Err(cancelled(handle))),
        };
        if let Poll::Ready(outcome) = &outcome {
            *member = match outcome {
                Ok(value) => Member::Succeeded(value.clone()),
                Err(error) => again(error).map_or(Member::Cancelled, Member::Failed),
            };
        }
        outcome
    }
}

/// The same failure for another await of its handle.
fn again(error: &Error) -> Option<Error> {
    match error {
        Error::ActivityFailed(failure) => Some(Error::ActivityFailed(failure.clone())),
        Error::ChildWorkflowFailed(failure) => Some(Error::ChildWorkflowFailed(failure.clone())),
        _ => None,
    }
}

fn cancelled(handle: &DurableOperationHandle) -> Error {
    Error::DurableOperationCancelled(DurableOperationCancelled {
        selection_group_id: handle.selection_group_id.clone(),
        member_key: handle.key.clone(),
        member_index: handle.index,
        operation_kind: handle.kind.clone(),
        operation_identity: handle.identity.clone(),
    })
}

/// Whether the leaf is a condition that holds. An invalid or failing one is
/// reported by its own wait.
fn holds(leaf: &ParallelDescriptor) -> bool {
    match &leaf.operation {
        ParallelOperation::Condition { options, predicate } => {
            let _clock = replay_clock::Guard::unavailable();
            options.validate().is_ok() && predicate().unwrap_or(false)
        }
        _ => false,
    }
}

fn leaves<'a>(
    descriptors: &'a [ParallelDescriptor],
    member: &SelectionMemberPlan,
) -> &'a [ParallelDescriptor] {
    &descriptors[member.leaf_start..member.leaf_start + member.size]
}

/// A member as the workflow wrote it.
fn authored(
    shape: &ParallelShape,
    leaves: &mut impl Iterator<Item = ParallelOperation>,
) -> ParallelOperation {
    match shape {
        ParallelShape::Leaf => leaves.next().expect("one operation per leaf"),
        ParallelShape::Group(children) => ParallelOperation::Group(
            children
                .iter()
                .map(|child| authored(child, leaves))
                .collect(),
        ),
    }
}

impl SelectCall {
    /// The result of a selection that history records as decided when it began.
    pub(super) fn recorded_decision(
        &self,
        descriptors: &mut Vec<ParallelDescriptor>,
        members: &[SelectionMemberPlan],
    ) -> Result<Option<SelectionResult>> {
        let mut state = self
            .ctx
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        let Some((sequence, record)) = Record::at_cursor(&state) else {
            return Ok(None);
        };
        let changed = || {
            invalid_recorded_history(
                "selection_member_shape_mismatch",
                sequence,
                "winner member matching current workflow code",
                &format!("member {}", record.index),
                "recorded selection winner differs from the authored member identity",
            )
        };
        let member = members.get(record.index).ok_or_else(changed)?;
        let leaves = leaves(descriptors, member);
        let signal = match (&leaves[0].operation, &record.signal) {
            (ParallelOperation::Signal(name), Some(id)) if member.kind == "signal" => {
                let signal = state.untaken_signal(name, id)?.ok_or_else(changed)?;
                state.take_early_signal(name, &signal.arguments)?;
                Some(signal)
            }
            (_, None)
                if leaves
                    .iter()
                    .all(|leaf| matches!(leaf.operation, ParallelOperation::Condition { .. })) =>
            {
                None
            }
            _ => return Err(changed()),
        };
        state.command_cursor += 1;
        drop(state);
        self.decided(record.index, signal, descriptors, members)
            .map(Some)
    }

    /// Look at a new selection's members before any of them starts.
    pub(super) fn start(
        &self,
        descriptors: &mut Vec<ParallelDescriptor>,
        members: &[SelectionMemberPlan],
    ) -> Result<Start> {
        let mut arriving = false;
        for (index, member) in members.iter().enumerate() {
            let leaves = leaves(descriptors, member);
            let signal = match &leaves[0].operation {
                ParallelOperation::Signal(name) if member.kind == "signal" => {
                    let state = self
                        .ctx
                        .state
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)?;
                    let signal = state.early_signal(name)?;
                    arriving |= signal.is_none() && state.awaits_signal_delivery(name);
                    if signal.is_none() {
                        continue;
                    }
                    signal
                }
                _ if leaves.iter().all(holds) => None,
                _ => continue,
            };
            let mut state = self
                .ctx
                .state
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?;
            // A query sees the run as its last task left it.
            if replay_clock::observation_mode(&self.ctx) == Some(true) {
                return Ok(Start::Wait);
            }
            state.reject_unrecorded_probe_side_effect()?;
            let record = Record {
                index,
                signal: signal.as_ref().map(|signal| signal.id.clone()),
            };
            let result = encode_typed_envelope(&record.value(), &state.payload_codec)?;
            state
                .commands
                .push(json!({"type": "record_side_effect", "result": result}));
            if let (Some(signal), ParallelOperation::Signal(name)) = (&signal, &leaves[0].operation)
            {
                state.take_early_signal(name, &signal.arguments)?;
            }
            drop(state);
            return self
                .decided(index, signal, descriptors, members)
                .map(|result| Start::Decided(Box::new(result)));
        }
        Ok(if arriving { Start::Wait } else { Start::Open })
    }

    fn decided(
        &self,
        index: usize,
        signal: Option<early_signal::EarlySignal>,
        descriptors: &mut Vec<ParallelDescriptor>,
        members: &[SelectionMemberPlan],
    ) -> Result<SelectionResult> {
        let group_id = format!(
            "select-calls:{}:{}",
            members[0].base_sequence,
            descriptors.len()
        );
        let conditions = descriptors
            .iter()
            .filter(|leaf| matches!(leaf.operation, ParallelOperation::Condition { .. }))
            .count() as u64;
        parallel_conditions::take_occurrences(&self.ctx, conditions)?;
        let value = match signal {
            Some(signal) => ParallelAvroResult::Signal(signal.arguments.values),
            None => parallel_results_for_shape(
                &members[index].shape,
                &mut std::iter::repeat_with(|| {
                    ParallelAvroResult::Condition(ConditionWaitResult::Satisfied)
                }),
            ),
        }
        .into_json_result()?;
        let mut operations = std::mem::take(descriptors)
            .into_iter()
            .map(|descriptor| descriptor.operation);
        let handles = members
            .iter()
            .map(|member| {
                let operation = authored(&member.shape, &mut operations);
                DurableOperationHandle {
                    ctx: self.ctx.clone(),
                    key: member.key.clone(),
                    index: member.index,
                    kind: member.kind.clone(),
                    identity: format!("unstarted:{}", member.index),
                    base_sequence: member.base_sequence,
                    size: member.size,
                    selection_group_id: group_id.clone(),
                    shape: member.shape.clone(),
                    unstarted: Some(UnstartedMember::new(if member.index == index {
                        Member::Succeeded(value.clone())
                    } else {
                        Member::Unstarted(Box::new(operation))
                    })),
                }
            })
            .collect::<Vec<_>>();
        let winner = handles[index].clone();
        Ok(SelectionResult {
            key: winner.key.clone(),
            index,
            kind: winner.kind.clone(),
            identity: winner.identity.clone(),
            value: Some(value),
            failure: None,
            winner,
            handles,
        })
    }
}
