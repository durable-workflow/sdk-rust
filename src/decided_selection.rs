//! A selection that is decided when it begins (.github#942), and what becomes
//! of the conditions of a member that loses.
//!
//! If a member already has its result, it wins at once, the first one in the
//! list, and the selection starts nothing else: a signal that has arrived, a
//! condition that is true or has no time to wait, or a group of such
//! conditions. The workflow awaits this member alone. In history it's a step of
//! its own, without the selection, and replay finds the winner by it.
//!
//! The end of a selection ends the waits of its losing conditions. Awaiting
//! such a handle waits for the condition anew.

use super::*;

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

pub(super) fn cancelled(handle: &DurableOperationHandle) -> Error {
    Error::DurableOperationCancelled(DurableOperationCancelled {
        selection_group_id: handle.selection_group_id.clone(),
        member_key: handle.key.clone(),
        member_index: handle.index,
        operation_kind: handle.kind.clone(),
        operation_identity: handle.identity.clone(),
    })
}

/// Whether the leaf is a condition that is decided. An invalid or failing one is
/// reported by its own wait.
fn is_decided(ctx: &WorkflowContext, leaf: &ParallelDescriptor) -> bool {
    match &leaf.operation {
        ParallelOperation::Condition { options, predicate } => {
            options.validate().is_ok_and(|options| {
                options.timeout_seconds == Some(0)
                    || applied_messages::evaluate(ctx, predicate.as_ref(), true).unwrap_or(false)
            })
        }
        _ => false,
    }
}

/// Whether the next recorded step is this lone condition.
fn is_recorded(leaf: &ParallelDescriptor, key: Option<&str>, identity: &str) -> bool {
    match &leaf.operation {
        ParallelOperation::Condition { options, .. } => {
            key == Some(options.condition_key.as_str()) && identity == options.predicate_identity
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

/// The recorded step that a lone member's delivery of a cancellation covers.
fn uncovered(command: &RecordedCommand) -> &RecordedCommand {
    match command {
        RecordedCommand::CancellationBoundary {
            original: Some(original),
            ..
        } => original,
        command => command,
    }
}

impl SelectCall {
    /// The winner that history shows for a selection that was decided when it
    /// began, or `None` if its members started.
    pub(super) fn recorded_member(
        &self,
        descriptors: &[ParallelDescriptor],
        members: &[SelectionMemberPlan],
    ) -> Result<Option<usize>> {
        let state = self
            .ctx
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        let Some(next) = state.recorded_commands.get(state.command_cursor) else {
            return Ok(None);
        };
        let named = |wanted: &str| {
            members.iter().position(|member| {
                matches!(&leaves(descriptors, member)[0].operation,
                    ParallelOperation::Signal(name) if member.kind == "signal" && name == wanted)
            })
        };
        let (key, identity, size) = match uncovered(next) {
            RecordedCommand::SideEffect { value, .. } => {
                let name =
                    applied_messages::taken_id(value).and_then(|id| state.received_signal_name(id));
                return Ok(name.and_then(named));
            }
            RecordedCommand::SignalWait {
                signal_name,
                parallel_group_path: None,
                ..
            } => return Ok(named(signal_name)),
            RecordedCommand::ConditionWait {
                condition_key,
                predicate_identity,
                parallel_group_path,
                ..
            } => {
                let size = match parallel_group_path.as_deref().and_then(<[_]>::first) {
                    None => None,
                    Some(group) if group.parallel_group_mode.is_none() => {
                        Some(group.parallel_group_size)
                    }
                    Some(_) => return Ok(None),
                };
                (condition_key.clone(), predicate_identity.clone(), size)
            }
            _ => return Ok(None),
        };
        drop(state);
        let mut recorded = members.iter().filter(|member| {
            let group = (member.kind == "group").then_some(member.size);
            size == group && is_recorded(&leaves(descriptors, member)[0], key.as_deref(), &identity)
        });
        let first = recorded.next();
        // Two conditions can look alike. The one that won was true.
        let decided = first.into_iter().chain(recorded).find(|member| {
            leaves(descriptors, member)
                .iter()
                .all(|leaf| is_decided(&self.ctx, leaf))
        });
        Ok(decided.or(first).map(|member| member.index))
    }

    /// Look at a new selection's members before any of them starts.
    pub(super) fn newly_decided_member(
        &self,
        descriptors: &[ParallelDescriptor],
        members: &[SelectionMemberPlan],
    ) -> Result<Option<usize>> {
        // A query sees the run as its last task left it.
        if replay_clock::observation_mode(&self.ctx) == Some(true) {
            return Ok(None);
        }
        for member in members {
            let leaves = leaves(descriptors, member);
            let decided = match &leaves[0].operation {
                ParallelOperation::Signal(name) if member.kind == "signal" => {
                    let state = self
                        .ctx
                        .state
                        .lock()
                        .map_err(|_| Error::WorkflowStatePoisoned)?;
                    state.early_signal(name)?.is_some() || state.has_waiting_signal(name)
                }
                _ => leaves.iter().all(|leaf| is_decided(&self.ctx, leaf)),
            };
            if decided {
                return Ok(Some(member.index));
            }
        }
        Ok(None)
    }

    /// The handles of a selection whose member `index` won when it began.
    pub(super) fn unstarted_handles(
        &self,
        descriptors: Vec<ParallelDescriptor>,
        members: &[SelectionMemberPlan],
    ) -> Vec<DurableOperationHandle> {
        let group_id = format!(
            "select-calls:{}:{}",
            members[0].base_sequence,
            descriptors.len()
        );
        let mut operations = descriptors
            .into_iter()
            .map(|descriptor| descriptor.operation);
        members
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
                    unstarted: Some(UnstartedMember::new(Member::Unstarted(Box::new(operation)))),
                    lost: None,
                }
            })
            .collect()
    }

    /// Delete this in the first release after the one for Server 3.77.0: the
    /// result of a selection whose winner SDK 6.16.0 recorded as a side effect.
    pub(super) fn earlier_decision(
        &self,
        descriptors: &[ParallelDescriptor],
        members: &[SelectionMemberPlan],
    ) -> Result<Option<(usize, UnstartedMember)>> {
        let mut state = self
            .ctx
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        let Some(RecordedCommand::SideEffect { sequence, value }) =
            state.recorded_commands.get(state.command_cursor)
        else {
            return Ok(None);
        };
        let Some((index, signal)) = earlier_histories::recorded_winner(value) else {
            return Ok(None);
        };
        let sequence = *sequence;
        let changed = || {
            invalid_recorded_history(
                "selection_member_shape_mismatch",
                sequence,
                "winner member matching current workflow code",
                &format!("member {index}"),
                "recorded selection winner differs from the authored member identity",
            )
        };
        let member = members.get(index).ok_or_else(changed)?;
        let leaves = leaves(descriptors, member);
        let value = match (&leaves[0].operation, &signal) {
            (ParallelOperation::Signal(name), Some(id)) if member.kind == "signal" => {
                let signal = state.untaken_signal(name, id)?.ok_or_else(changed)?;
                state.take_early_signal(name, &signal.arguments)?;
                ParallelAvroResult::Signal(signal.arguments.values)
            }
            (_, None)
                if leaves
                    .iter()
                    .all(|leaf| matches!(leaf.operation, ParallelOperation::Condition { .. })) =>
            {
                parallel_results_for_shape(
                    &member.shape,
                    &mut std::iter::repeat_with(|| {
                        ParallelAvroResult::Condition(ConditionWaitResult::Satisfied)
                    }),
                )
            }
            _ => return Err(changed()),
        };
        state.command_cursor += 1;
        state.condition_calls += descriptors
            .iter()
            .filter(|leaf| matches!(leaf.operation, ParallelOperation::Condition { .. }))
            .count() as u64;
        Ok(Some((
            index,
            UnstartedMember::new(Member::Succeeded(value.into_json_result()?)),
        )))
    }
}

/// The conditions of a member that lost its selection, by their sequence.
#[derive(Clone)]
pub(super) struct LostConditions {
    lost: Arc<Mutex<Lost>>,
    count: usize,
}

struct Lost {
    waits: BTreeMap<u64, (ConditionWaitCall, Option<ConditionWaitResult>)>,
    cancelled: bool,
}

impl LostConditions {
    pub(super) fn new(waits: Vec<(u64, ConditionWaitCall)>) -> Option<Self> {
        if waits.is_empty() {
            return None;
        }
        let count = waits.len();
        let waits = waits
            .into_iter()
            .map(|(sequence, call)| (sequence, (call, None)))
            .collect();
        Some(Self {
            lost: Arc::new(Mutex::new(Lost {
                waits,
                cancelled: false,
            })),
            count,
        })
    }

    /// The number of conditions.
    pub(super) fn len(&self) -> usize {
        self.count
    }

    pub(super) fn cancel(&self) -> Result<()> {
        self.lost
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .cancelled = true;
        Ok(())
    }

    /// Wait for the conditions anew. `None` once they are cancelled.
    pub(super) fn poll(
        &self,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<Option<BTreeMap<u64, ConditionWaitResult>>>> {
        let mut lost = self.lost.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
        if lost.cancelled {
            return Poll::Ready(Ok(None));
        }
        let mut waiting = false;
        for (call, result) in lost.waits.values_mut() {
            if result.is_none() {
                match Pin::new(call).poll(cx) {
                    Poll::Ready(outcome) => *result = Some(outcome?),
                    Poll::Pending => waiting = true,
                }
            }
        }
        if waiting {
            return Poll::Pending;
        }
        Poll::Ready(Ok(Some(
            lost.waits
                .iter()
                .filter_map(|(sequence, (_, result))| Some((*sequence, (*result)?)))
                .collect(),
        )))
    }
}
