//! Condition members of a parallel group that already hold.
//!
//! Such a wait sends no command, so history has no record of it. The group's
//! recorded layout counts only the members that open. Each condition still
//! takes its occurrence number, and replay finds the missing members by it.

use std::collections::HashSet;

use super::*;

type Predicate = dyn Fn() -> Result<bool> + Send;

/// A condition member that resolved when the group first evaluated it.
pub(super) struct Settled {
    /// Its position among all the group's durable leaves.
    index: usize,
    pub(super) member_path: Vec<usize>,
    pub(super) result: ConditionWaitResult,
}

/// A group's members after a look at its conditions.
pub(super) struct Conditions {
    /// The members that open, laid out as history records them.
    pub(super) descriptors: Vec<ParallelDescriptor>,
    /// The occurrence of each condition that opens. It is empty when nobody
    /// looked, and each condition then takes its number when first polled.
    pub(super) opened: Vec<String>,
    /// How many conditions resolved without opening.
    pub(super) settled: u64,
    /// The predicates of the opened conditions were false just now.
    pub(super) evaluated: bool,
}

impl Conditions {
    fn unseen(descriptors: Vec<ParallelDescriptor>) -> Self {
        Self {
            descriptors,
            opened: Vec::new(),
            settled: 0,
            evaluated: false,
        }
    }
}

fn holds(predicate: &Predicate) -> Result<bool> {
    let _clock = replay_clock::Guard::unavailable();
    predicate()
}

/// The failure of a wait that history doesn't record and that is false now.
pub(super) fn unrecorded_wait_is_false(ctx: &WorkflowContext, key: &str) -> Error {
    // A scoped wait that history doesn't record was refused when the run
    // executed, on a Server that listed no condition_wait member.
    if ctx.cancellation_scope_id != "root" {
        return cancellation_scope::wait_refusal(cancellation_scope::ScopeMember::ConditionWait);
    }
    Error::NonDeterministicReplay(ReplayFailure::new(
        "condition_wait_unrecorded_but_unsatisfied",
        None,
        Some("a condition satisfied when first evaluated".to_string()),
        Some(format!("condition {key} is false on replay")),
        "history records no wait for this condition, but its predicate is false on replay",
    ))
}

/// The results of opened and settled members in declaration order.
pub(super) fn in_order(
    settled: &[Settled],
    opened: Vec<ParallelAvroResult>,
) -> std::vec::IntoIter<ParallelAvroResult> {
    let mut results = opened;
    // Settled members are in declaration order, so each index is final.
    for member in settled {
        results.insert(member.index, ParallelAvroResult::Condition(member.result));
    }
    results.into_iter()
}

impl ParallelCall {
    /// On replay, settle the conditions that history has no record of.
    pub(super) fn replayed_conditions(
        &mut self,
        descriptors: Vec<ParallelDescriptor>,
        base_sequence: u64,
    ) -> Result<Conditions> {
        // An explicit policy refuses a condition that wouldn't suspend.
        if self.failure_policy.is_some() {
            return Ok(Conditions::unseen(descriptors));
        }
        let ctx = self.ctx.clone();
        let (first, unrecorded) = {
            let state = ctx.state.lock().map_err(|_| Error::WorkflowStatePoisoned)?;
            let first = state.condition_wait_occurrence_counter;
            (first, unrecorded_occurrences(&state, first, &descriptors)?)
        };
        if unrecorded.is_empty() {
            return Ok(Conditions::unseen(descriptors));
        }
        self.settle(
            descriptors,
            base_sequence,
            first,
            |id, options, predicate| {
                if !unrecorded.contains(id) {
                    return Ok(None);
                }
                if holds(predicate)? {
                    return Ok(Some(ConditionWaitResult::Satisfied));
                }
                // Until 6.9.0 a zero timeout in a group recorded nothing.
                if options.timeout == Some(Duration::ZERO) {
                    return Ok(Some(ConditionWaitResult::TimedOut));
                }
                Err(unrecorded_wait_is_false(&ctx, &options.condition_key))
            },
        )
    }

    /// Settle the conditions of a new group that already hold.
    pub(super) fn new_conditions(
        &mut self,
        conditions: Conditions,
        base_sequence: u64,
    ) -> Result<Conditions> {
        let first = {
            let state = self
                .ctx
                .state
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?;
            // A cancellation delivered here comes before any predicate.
            if state.cancellation_delivery_intent.is_some() {
                return Ok(conditions);
            }
            state.condition_wait_occurrence_counter
        };
        // The member's own poll reports invalid options and a failed predicate.
        let mut failed = false;
        let mut conditions = self.settle(
            conditions.descriptors,
            base_sequence,
            first,
            |_, options, predicate| {
                let result = options
                    .validate()
                    .map_err(Error::InvalidConditionWaitOptions)
                    .and_then(|_| holds(predicate));
                failed |= result.is_err();
                Ok(result
                    .unwrap_or(false)
                    .then_some(ConditionWaitResult::Satisfied))
            },
        )?;
        conditions.evaluated = !failed;
        Ok(conditions)
    }

    fn settle(
        &mut self,
        descriptors: Vec<ParallelDescriptor>,
        base_sequence: u64,
        first: u64,
        mut held: impl FnMut(
            &str,
            &ConditionWaitOptions,
            &Predicate,
        ) -> Result<Option<ConditionWaitResult>>,
    ) -> Result<Conditions> {
        let mut conditions = Conditions::unseen(Vec::with_capacity(descriptors.len()));
        for descriptor in descriptors {
            if let ParallelOperation::Condition { options, predicate } = &descriptor.operation {
                let id = occurrence(first, conditions.settled + conditions.opened.len() as u64)?;
                if let Some(result) = held(&id, options, predicate.as_ref())? {
                    conditions.settled += 1;
                    self.settled.push(Settled {
                        index: descriptor.offset,
                        member_path: descriptor.member_path,
                        result,
                    });
                    continue;
                }
                conditions.opened.push(id);
            }
            conditions.descriptors.push(descriptor);
        }
        if conditions.settled != 0 {
            lay_out(&mut conditions.descriptors, base_sequence);
        }
        Ok(conditions)
    }

    /// Take the next occurrence numbers for conditions looked at here.
    pub(super) fn take_occurrences(&self, count: u64) -> Result<()> {
        let mut state = self
            .ctx
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        state.condition_wait_occurrence_counter = state
            .condition_wait_occurrence_counter
            .checked_add(count)
            .ok_or_else(counter_overflowed)?;
        Ok(())
    }
}

/// The occurrences of a replayed group's conditions that history lacks. It is
/// empty for a new group.
fn unrecorded_occurrences(
    state: &WorkflowState,
    first: u64,
    descriptors: &[ParallelDescriptor],
) -> Result<HashSet<String>> {
    let none = HashSet::new();
    match state.recorded_commands.get(state.command_cursor) {
        None => return Ok(none),
        // The group was cancelled where it would have opened, so none of its
        // conditions was evaluated.
        Some(RecordedCommand::CancellationGroup { original, .. })
            if original.is_empty() && state.cancellation_shield_depth == 0 =>
        {
            return Ok(none);
        }
        Some(_) => {}
    }
    let conditions = descriptors
        .iter()
        .filter(|descriptor| matches!(descriptor.operation, ParallelOperation::Condition { .. }))
        .count() as u64;
    let mut unrecorded = (0..conditions)
        .map(|member| occurrence(first, member))
        .collect::<Result<HashSet<_>>>()?;
    for command in state.recorded_commands.iter().skip(state.command_cursor) {
        if unrecorded.is_empty() {
            break;
        }
        remove_recorded(command, &mut unrecorded);
    }
    Ok(unrecorded)
}

fn remove_recorded(command: &RecordedCommand, unrecorded: &mut HashSet<String>) {
    match command {
        RecordedCommand::ConditionWait { occurrence_id, .. } => {
            let numbered = occurrence_id
                .strip_prefix(CONDITION_WAIT_OCCURRENCE_PREFIX)
                .is_some_and(|ordinal| ordinal.parse::<u64>().is_ok());
            if numbered {
                unrecorded.remove(occurrence_id);
            } else {
                // Without its number, it could be any of them.
                unrecorded.clear();
            }
        }
        RecordedCommand::CancellationBoundary {
            original: Some(original),
            ..
        } => remove_recorded(original, unrecorded),
        RecordedCommand::CancellationGroup { original, .. } => {
            for command in original {
                remove_recorded(command, unrecorded);
            }
        }
        _ => {}
    }
}

fn occurrence(first: u64, member: u64) -> Result<String> {
    let ordinal = first.checked_add(member).ok_or_else(counter_overflowed)?;
    Ok(format!("{CONDITION_WAIT_OCCURRENCE_PREFIX}{ordinal}"))
}

fn counter_overflowed() -> Error {
    Error::WorkerLoop("condition wait occurrence counter overflowed".to_string())
}

/// Give the members that open the positions they have in history: as if the
/// other members, and nested groups left without any, were never there.
fn lay_out(descriptors: &mut [ParallelDescriptor], base_sequence: u64) {
    let groups = descriptors
        .iter()
        .map(|descriptor| {
            (0..descriptor.member_path.len())
                .map(|level| group_at(descriptors, &descriptor.member_path[..level]))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    for (offset, (descriptor, groups)) in descriptors.iter_mut().zip(groups).enumerate() {
        descriptor.offset = offset;
        descriptor.group_path = groups
            .into_iter()
            .map(|(start, size, kind)| {
                parallel_group_entry(base_sequence + start as u64, size, offset - start, kind)
            })
            .collect();
    }
}

/// The start, size and kind of the group at `path`.
fn group_at(descriptors: &[ParallelDescriptor], path: &[usize]) -> (usize, usize, &'static str) {
    let mut members = descriptors
        .iter()
        .enumerate()
        .filter(|(_, descriptor)| descriptor.member_path.starts_with(path));
    let Some((start, first)) = members.next() else {
        return (0, 0, "activity");
    };
    let mut kind = parallel_operation_kind(&first.operation).unwrap_or("activity");
    let mut size = 1;
    for (_, member) in members {
        size += 1;
        if parallel_operation_kind(&member.operation) != Some(kind) {
            kind = "mixed";
        }
    }
    (start, size, kind)
}
